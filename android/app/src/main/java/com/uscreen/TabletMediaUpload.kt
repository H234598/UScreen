package com.uscreen

import android.Manifest
import android.annotation.SuppressLint
import android.content.Context
import android.hardware.camera2.CameraCaptureSession
import android.hardware.camera2.CameraCharacteristics
import android.hardware.camera2.CameraDevice
import android.hardware.camera2.CameraManager
import android.hardware.camera2.CaptureRequest
import android.media.AudioAttributes
import android.media.AudioDeviceInfo
import android.media.AudioFormat
import android.media.AudioManager
import android.media.AudioRecord
import android.media.AudioTrack
import android.media.MediaCodec
import android.media.MediaCodecInfo
import android.media.MediaFormat
import android.media.MediaRecorder
import android.os.Build
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.util.Log
import android.util.Range
import android.util.Size
import android.view.Surface
import android.view.WindowManager
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.Job
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withTimeout
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import okio.ByteString.Companion.toByteString
import org.json.JSONObject
import java.io.IOException
import java.net.ProtocolException
import java.net.SocketTimeoutException
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import kotlin.coroutines.resumeWithException

enum class TabletMediaKind(val path: String, val title: String, val permission: String?) {
    MICROPHONE("microphone", "Microphone", Manifest.permission.RECORD_AUDIO),
    CAMERA("camera", "Webcam", Manifest.permission.CAMERA),
    SPEAKER("speaker", "Speaker", null),
}

data class MediaShareStatus(
    val enabled: Boolean = false,
    val message: String? = null,
    val active: Boolean = false,
)

private const val CLIENT_PONG_TIMEOUT = "client_pong_timeout"

internal fun speakerSocketFinishReason(error: Throwable, receivedResponse: Boolean): String = when {
    receivedResponse -> "upgrade_rejected"
    // OkHttp 4.12 uses this prefix for its client-side WebSocket pong deadline.
    error is SocketTimeoutException &&
        error.message?.startsWith("sent ping but didn't receive pong within ") == true -> CLIENT_PONG_TIMEOUT
    error is ProtocolException -> "websocket_protocol_error"
    error is IOException -> "socket_io"
    else -> "websocket_error"
}

internal fun needsSpeakerPongRetryGrace(
    verifiedProfile: SpeakerBufferProfile?,
    reason: String,
    sessionActive: Boolean,
): Boolean = sessionActive && verifiedProfile == SpeakerBufferProfile.BLUETOOTH_PAN && reason == CLIENT_PONG_TIMEOUT

internal enum class SpeakerPongRetry {
    DEFAULT,
    PAN_GRACE,
    PAN_SETUP_CARRYOVER;

    fun afterFailure(
        panPongTimeout: Boolean = false,
        setupTimedOut: Boolean = false,
        active: Boolean = true,
    ): SpeakerPongRetry = when {
        !active -> DEFAULT
        panPongTimeout -> PAN_GRACE
        this == PAN_GRACE && setupTimedOut -> PAN_SETUP_CARRYOVER
        else -> DEFAULT
    }
}

/** Owns one explicitly enabled media device and its separate, authenticated socket. */
@OptIn(ExperimentalCoroutinesApi::class)
internal class TabletMediaUpload(
    private val context: Context,
    private val kind: TabletMediaKind,
    private val secret: String,
    private val frontCamera: Boolean,
) {
    private var upload: Job? = null
    @Volatile private var connection: WebSocket? = null
    private var speakerUnderrunDetails = 0

    fun start(onActive: (String) -> Unit, onFailure: (String, Boolean) -> Unit) {
        upload = CoroutineScope(Dispatchers.IO).launch {
            var nextRetryMs = SPEAKER_INITIAL_RETRY_MS
            var publisherFailures = 0
            var nextPongRetry = SpeakerPongRetry.DEFAULT
            var offerOpus = if (kind == TabletMediaKind.SPEAKER && SpeakerOpusDecoder.supported) SpeakerOpusMode.PAN_72 else null
            while (true) {
                val pongRetry = nextPongRetry
                nextPongRetry = SpeakerPongRetry.DEFAULT
                val attemptClient = if (pongRetry == SpeakerPongRetry.DEFAULT) client else panPongRetryClient
                var activeSince: Long? = null
                var setupTimedOut = false
                val failure = try {
                    shareOnce(offerOpus, attemptClient) {
                        activeSince = System.nanoTime()
                        onActive(it)
                    }
                    return@launch
                } catch (_: TimeoutCancellationException) {
                    setupTimedOut = true
                    MediaConnectionLost("Timed out starting ${kind.title.lowercase()} sharing")
                } catch (error: SpeakerOpusDecoder.Unavailable) {
                    currentCoroutineContext().ensureActive()
                    if (offerOpus == null) throw error
                    offerOpus = error.mode.fallback()
                    Log.w("UScreenMedia", "Retrying tablet speaker after ${error.mode.bitrateKbps} kbit/s Opus decoder failure")
                    onFailure(error.message.orEmpty(), true)
                    continue
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (error: Exception) {
                    error
                }
                currentCoroutineContext().ensureActive()
                if (activeSince?.let { System.nanoTime() - it >= SPEAKER_STABLE_NANOS } == true) {
                    nextRetryMs = SPEAKER_INITIAL_RETRY_MS
                    publisherFailures = 0
                }
                if (failure is MediaConnectionLost && failure.publisherFailed) publisherFailures++
                val retry = kind == TabletMediaKind.SPEAKER && failure is MediaConnectionLost &&
                    publisherFailures <= SPEAKER_MAX_PUBLISHER_RETRIES
                onFailure(failure.message ?: "Could not share ${kind.title.lowercase()}", retry)
                if (!retry) return@launch

                delay(nextRetryMs)
                nextRetryMs = (nextRetryMs * 2).coerceAtMost(SPEAKER_MAX_RETRY_MS)
                nextPongRetry = pongRetry.afterFailure(
                    panPongTimeout = (failure as? MediaConnectionLost)?.panPongTimeout == true,
                    setupTimedOut = setupTimedOut,
                    active = currentCoroutineContext().isActive,
                )
            }
        }
    }

    private class MediaConnectionLost(
        message: String,
        val publisherFailed: Boolean = false,
        val panPongTimeout: Boolean = false,
    ) : IOException(message)
    private data class Ready(
        val device: String,
        val speakerOpus: SpeakerOpusMode?,
        val speakerBuffer: SpeakerBufferProfile,
    )

    private suspend fun shareOnce(
        offerOpus: SpeakerOpusMode?,
        attemptClient: OkHttpClient,
        onActive: (String) -> Unit,
    ) {
        val camera = if (kind == TabletMediaKind.CAMERA) cameraSpec() else null
        val requestSyncFrame = camera?.let { AtomicBoolean() }
        val sessionContext = currentCoroutineContext()
        sessionContext.ensureActive()
        val ready = CompletableDeferred<Ready>()
        val disconnected = CompletableDeferred<Throwable>()
        val speakerFrames = if (kind == TabletMediaKind.SPEAKER) {
            SpeakerPcmQueue(separateStartThreshold = Build.VERSION.SDK_INT >= Build.VERSION_CODES.S)
        } else {
            null
        }
        val speakerFinish = speakerFrames?.let { AtomicReference<String?>() }
        val speakerProofQueued = speakerFrames?.let { AtomicBoolean() }
        val speakerSocketFactory = if (speakerFrames != null && Build.VERSION.SDK_INT <= Build.VERSION_CODES.R) {
            SpeakerSocketFactory()
        } else null
        val mediaClient = speakerSocketFactory?.let { attemptClient.newBuilder().socketFactory(it).build() } ?: attemptClient
        val nonce = ByteArray(32).also { secureRandom.nextBytes(it) }.hex()
        val socket = mediaClient.newWebSocket(
            Request.Builder().url("${TouchCapture.WS_URL}/media/${kind.path}").build(),
            object : WebSocketListener() {
                private var hostVerified = false
                private var speakerReady = false
                private var speakerChunks = false
                private var speakerOpus: SpeakerOpusMode? = null
                private var cameraSync = false
                private var cameraSyncReady = false

                override fun onOpen(webSocket: WebSocket, response: Response) {
                    val hello = JSONObject().put("type", "hello").put("nonce", nonce)
                    if (kind == TabletMediaKind.SPEAKER) hello.put("speaker_chunks", true)
                    if (offerOpus != null) hello.put(SpeakerOpusMode.LEGACY.capability, true)
                    if (offerOpus == SpeakerOpusMode.PAN_72) hello.put(offerOpus.capability, true)
                    if (requestSyncFrame != null) hello.put("camera_sync", true)
                    if (!webSocket.send(hello.toString())) {
                        fail(MediaConnectionLost("Could not authenticate with the host"))
                    }
                }

                override fun onMessage(webSocket: WebSocket, text: String) {
                    val reply = runCatching { JSONObject(text) }.getOrNull()
                    when (reply?.optString("status")) {
                        "challenge" -> {
                            val hostNonce = reply.optString("nonce")
                            val chunks = kind == TabletMediaKind.SPEAKER && reply.optBoolean("speaker_chunks")
                            val sync = reply.optBoolean("camera_sync")
                            if (sync && requestSyncFrame == null) {
                                fail(IllegalStateException("Unsupported UScreen webcam control"))
                                return
                            }
                            val opus = try {
                                SpeakerOpusMode.fromChallenge(
                                    offerOpus, reply.optBoolean(SpeakerOpusMode.LEGACY.capability),
                                    reply.optBoolean(SpeakerOpusMode.PAN_72.capability), chunks,
                                )
                            } catch (_: IllegalArgumentException) {
                                fail(IllegalStateException("Unsupported UScreen speaker format"))
                                return
                            }
                            val framing = when {
                                sync -> ":camera-sync"
                                opus != null -> opus.challengeSuffix
                                chunks -> ":speaker-chunks"
                                else -> ""
                            }
                            val challenge = "uscreen-media-v1:${kind.path}:$nonce:$hostNonce$framing"
                            if (hostVerified || !hostNonce.matches(Regex("[a-f0-9]{64}")) ||
                                !MessageDigest.isEqual(
                                    mac(secret, "$challenge:host").toByteArray(Charsets.US_ASCII),
                                    reply.optString("proof").toByteArray(Charsets.US_ASCII),
                                )
                            ) {
                                fail(IllegalStateException("Could not verify the UScreen host"))
                                return
                            }
                            hostVerified = true
                            speakerChunks = chunks
                            speakerOpus = opus
                            cameraSync = sync
                            val rotation = camera?.rotation ?: 0
                            val auth = JSONObject().put("type", "auth").put("rotation", rotation)
                                .put("proof", mac(secret, "$challenge:tablet:$rotation"))
                            if (!webSocket.send(auth.toString())) {
                                fail(MediaConnectionLost("Could not authenticate with the host"))
                            } else {
                                speakerProofQueued?.set(true)
                            }
                        }
                        "ready" -> {
                            if (hostVerified) {
                                if (ready.isCompleted) return
                                val profile = speakerFrames?.let {
                                    SpeakerBufferProfile.fromReady(
                                        reply.opt("speaker_buffer_ms"), speakerOpus, reply.opt("speaker_buffer_profile"),
                                    )
                                } ?: SpeakerBufferProfile.STANDARD
                                // Publish the authenticated limits before the playback coroutine can resume.
                                speakerFrames?.configure(
                                    profile,
                                    speakerOpus?.let { SpeakerOpusDecoder.PCM_BYTES },
                                )
                                if (profile == SpeakerBufferProfile.STANDARD) speakerSocketFactory?.enableQuickAck()
                                if (ready.complete(Ready(reply.optString("device", kind.title), speakerOpus, profile))) {
                                    speakerReady = speakerFrames != null
                                    cameraSyncReady = cameraSync
                                }
                            } else {
                                fail(IllegalStateException("UScreen host was not authenticated"))
                            }
                        }
                        "camera_sync" -> {
                            if (cameraSyncReady && requestSyncFrame != null) {
                                requestSyncFrame.set(true)
                            } else {
                                fail(IllegalStateException("Unexpected UScreen webcam control"))
                            }
                        }
                        "error" -> {
                            val message = reply.optString("message", "Host rejected sharing")
                            val error = when {
                                hostVerified && speakerFrames != null && reply.optBoolean("retryable") ->
                                    MediaConnectionLost(message)
                                // The host may have lost its PipeWire sink or
                                // started a helper that keeps failing at setup.
                                speakerReady && !reply.has("retryable") ->
                                    MediaConnectionLost(message, publisherFailed = true)
                                else -> IllegalStateException(message)
                            }
                            fail(error, "host_error")
                        }
                        else -> fail(IllegalStateException("Update the UScreen host to enable media sharing"))
                    }
                }

                override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
                    val validSize = speakerOpus?.let { bytes.size == it.packetBytes } ?: run {
                        bytes.size == SPEAKER_PACKET_BYTES ||
                            (speakerChunks && bytes.size in SPEAKER_FRAME_BYTES until SPEAKER_PACKET_BYTES &&
                                bytes.size % SPEAKER_FRAME_BYTES == 0)
                    }
                    if (!speakerReady || !validSize) {
                        fail(IllegalStateException("Invalid UScreen speaker data"))
                        webSocket.cancel()
                        return
                    }
                    speakerFrames?.offer(bytes)
                }

                private fun fail(error: Throwable, reason: String = "media_protocol_error") {
                    speakerFinish?.compareAndSet(null, if (sessionContext.isActive) reason else "local_stop")
                    ready.completeExceptionally(error)
                    disconnected.complete(error)
                    speakerFrames?.close(error)
                }

                override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                    val message = "UScreen media connection closed"
                    fail(
                        if (code == 1000 || code == 1001) MediaConnectionLost(message) else IllegalStateException(message),
                        "remote_close code=$code",
                    )
                    webSocket.close(code, null)
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    val message = "Lost the UScreen media connection"
                    val retryable = response == null && t is IOException && t !is ProtocolException
                    val reason = speakerFinish?.let { speakerSocketFinishReason(t, response != null) } ?: "websocket_error"
                    val verifiedProfile = if (reason == CLIENT_PONG_TIMEOUT && ready.isCompleted && !ready.isCancelled) {
                        ready.getCompleted().speakerBuffer
                    } else {
                        null
                    }
                    fail(
                        if (retryable) MediaConnectionLost(
                            message,
                            panPongTimeout = needsSpeakerPongRetryGrace(verifiedProfile, reason, sessionContext.isActive),
                        ) else IllegalStateException(message),
                        reason,
                    )
                }
            },
        )
        connection = socket
        try {
            currentCoroutineContext().ensureActive()
            if (attemptClient === panPongRetryClient) Log.i("UScreenMedia", "Tablet speaker retry pong deadline=10s")
            val (device, speakerOpus, speakerBuffer) = withTimeout(6000) { ready.await() }
            if (speakerFrames != null) {
                val decoder = speakerOpus?.let { SpeakerOpusDecoder.open(it) }
                decoder.use {
                    val mode = speakerOpus?.let { "opus bitrateKbps=${it.bitrateKbps}" } ?: "pcm"
                    Log.i("UScreenMedia", "Tablet speaker ready, mode=$mode bufferProfile=$speakerBuffer")
                    streamSpeaker(speakerFrames, decoder, speakerBuffer) { onActive(device) }
                }
                return
            }
            val send: (ByteArray, Int) -> Unit = { bytes, length ->
                if (disconnected.isCompleted) throw disconnected.getCompleted()
                val queueLimit = if (camera == null) 24 * 1024 else 256 * 1024
                if (socket.queueSize() + length > queueLimit ||
                    !socket.send(bytes.toByteString(0, length))) {
                    error("Connection is too slow for ${kind.title.lowercase()} sharing")
                }
            }
            if (camera == null) {
                streamMicrophone(send) { onActive(device) }
            } else {
                streamCamera(camera, checkNotNull(requestSyncFrame), send) { onActive(device) }
            }
        } catch (error: Exception) {
            speakerFinish?.compareAndSet(null, when (error) {
                is TimeoutCancellationException -> {
                    val phase = if (speakerProofQueued?.get() == true) "proof_queued" else "before_proof_queued"
                    "setup_timeout phase=$phase"
                }
                is CancellationException -> "local_stop"
                is SpeakerOpusDecoder.Unavailable -> "decoder_unavailable"
                else -> "playback_error"
            })
            throw error
        } finally {
            if (speakerFinish != null) {
                Log.i("UScreenMedia", "Tablet speaker session finished reason=${speakerFinish.get() ?: "completed"}")
            }
            speakerFrames?.cancel()
            socket.cancel()
            connection = null
        }
    }

    fun stop() {
        upload?.cancel()
        // Close the connection immediately while the native device is released.
        connection?.cancel()
        upload = null
    }

    private suspend fun streamSpeaker(
        frames: SpeakerPcmQueue,
        opus: SpeakerOpusDecoder?,
        profile: SpeakerBufferProfile,
        onActive: () -> Unit,
    ) {
        val format = AudioFormat.Builder()
            .setSampleRate(SPEAKER_RATE)
            .setChannelMask(AudioFormat.CHANNEL_OUT_STEREO)
            .setEncoding(AudioFormat.ENCODING_PCM_16BIT)
            .build()
        val minimum = AudioTrack.getMinBufferSize(SPEAKER_RATE, AudioFormat.CHANNEL_OUT_STEREO,
            AudioFormat.ENCODING_PCM_16BIT)
        check(minimum > 0) { "Could not initialize tablet speaker" }
        // A recovery burst can occupy the reserve without delaying the first
        // play() or changing the negotiated network start threshold.
        val capacityFrames = profile.trackCapacityFrames(Build.VERSION.SDK_INT >= Build.VERSION_CODES.S)
        val playback = AudioTrack.Builder()
            .setAudioFormat(format)
            .setAudioAttributes(AudioAttributes.Builder().setUsage(AudioAttributes.USAGE_MEDIA).build())
            .setTransferMode(AudioTrack.MODE_STREAM)
            .setBufferSizeInBytes(maxOf(minimum, capacityFrames * SPEAKER_FRAME_BYTES))
            .build()
        try {
            check(playback.state == AudioTrack.STATE_INITIALIZED) { "Could not initialize tablet speaker" }
            val audio = context.getSystemService(AudioManager::class.java)
            audio?.getDevices(AudioManager.GET_DEVICES_OUTPUTS)
                ?.firstOrNull { it.type == AudioDeviceInfo.TYPE_BUILTIN_SPEAKER }
                ?.let { playback.setPreferredDevice(it) }
            val shortClip = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
                // Use the same nominal reservoir across devices even if the native capacity is larger.
                playback.setStartThresholdInFrames(profile.trackFrames)
                SpeakerShortClipThreshold(
                    { playback.playbackHeadPosition },
                    { playback.startThresholdInFrames },
                    playback::setStartThresholdInFrames,
                )
            } else null
            onActive()
            val startFrames = speakerStartFrames(playback)
            val decode = opus?.let { it::decode } ?: speakerPcmCopy(Build.VERSION.SDK_INT)
            // Staging helped even short writes on the tested Android 9–11
            // devices. On newer Android, use it for full PCM blocks because
            // the extra copy can cost more than it saves on short Opus writes.
            val directPcmSizes = when {
                Build.VERSION.SDK_INT >= Build.VERSION_CODES.S -> SPEAKER_PACKET_BYTES..SPEAKER_PACKET_BYTES
                Build.VERSION.SDK_INT >= Build.VERSION_CODES.P -> SPEAKER_FRAME_BYTES..SPEAKER_PACKET_BYTES
                else -> IntRange.EMPTY
            }
            val directPcm by lazy(LazyThreadSafetyMode.NONE) { ByteBuffer.allocateDirect(SPEAKER_PACKET_BYTES) }
            val packetWriter by lazy(LazyThreadSafetyMode.NONE) { SpeakerPacketWriter() }
            val refillPcm by lazy(LazyThreadSafetyMode.NONE) { ByteArray(capacityFrames * SPEAKER_FRAME_BYTES) }
            var paddingFrames = 0L
            var pendingPadding: SpeakerPaddingEvent? = null
            var lastTrackWriteCompletedNs = 0L
            suspend fun writeTrack(pcm: ByteArray, offset: Int = 0, count: Int = pcm.size) {
                val scratch = if (count in directPcmSizes) directPcm else null
                val direct = prepareSpeakerTrackPcm(scratch, pcm, offset, count)
                writeSpeakerTrack(offset, count) { start, remaining ->
                    if (direct == null) {
                        playback.write(pcm, start, remaining, AudioTrack.WRITE_NON_BLOCKING)
                    } else {
                        playback.write(direct, remaining, AudioTrack.WRITE_NON_BLOCKING)
                    }
                }
                lastTrackWriteCompletedNs = System.nanoTime()
            }
            suspend fun writePadding(bytes: Int, writtenBefore: Int, phase: String) {
                val event = SpeakerPaddingEvent(System.nanoTime(), writtenBefore, bytes / SPEAKER_FRAME_BYTES)
                val headBefore = playback.playbackHeadPosition
                val thresholdBefore = speakerStartFrames(playback)
                writeTrack(ByteArray(bytes))
                val completedNs = lastTrackWriteCompletedNs
                paddingFrames += event.frames
                pendingPadding = event
                val routedType = runCatching { playback.routedDevice?.type }.getOrNull()
                val preferredType = runCatching { playback.preferredDevice?.type }.getOrNull()
                Log.i("UScreenMedia", "Tablet speaker padding: eventNs=${event.startedNs}, phase=$phase, " +
                    "codec=${if (opus != null) "opus" else "pcm"}, receiveMs=${profile.receiveMs}, " +
                    "minimumFrames=${minimum / SPEAKER_FRAME_BYTES}, thresholdFrames=$thresholdBefore, " +
                    "writtenBefore=$writtenBefore, headBefore=$headBefore, frames=${event.frames}, " +
                    "writeUs=${(completedNs - event.startedNs) / 1000}, " +
                    "preferredType=${preferredType ?: "unknown"}, routedType=${routedType ?: "unknown"}")
            }
            Log.i("UScreenMedia", "Tablet speaker buffering: startFrames=$startFrames, " +
                "trackFrames=${playback.bufferSizeInFrames}, receiveMs=${profile.receiveMs}")
            var writtenFrames = primeSpeakerBuffer(
                frames,
                startFrames * SPEAKER_FRAME_BYTES,
                decode,
                ::writeTrack,
                {
                    playback.play()
                    shortClip?.playbackStarted()
                },
                startShortClip = { queued -> shortClip?.lower(queued, playback.playbackHeadPosition) == true },
                writePadding = { bytes -> writePadding(bytes, startFrames - bytes / SPEAKER_FRAME_BYTES, "startup-direct") },
                profile = profile,
            ) / SPEAKER_FRAME_BYTES
            // Return false when a real packet takes priority over padding.
            suspend fun tryPadToThreshold(expectedHead: Int, phase: String): Boolean {
                if (playback.playbackHeadPosition != expectedHead) return true
                val queued = writtenFrames - expectedHead
                val threshold = speakerStartFrames(playback)
                if (queued in 1 until threshold) {
                    val missing = threshold - queued
                    val bytes = missing * SPEAKER_FRAME_BYTES
                    if (!frames.reserveTrackPaddingIfEmpty(bytes)) return false
                    writePadding(bytes, writtenFrames, phase)
                    frames.completeTrackWrite()
                    writtenFrames += missing
                }
                return true
            }
            var timeoutPhase = "startup-threshold-timeout"
            val padAfterThresholdTimeout: suspend (Int) -> Unit = { head -> tryPadToThreshold(head, timeoutPhase) }
            val underruns = SpeakerUnderruns(if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) playback.underrunCount else 0)
            var rebuffer: SpeakerRebuffer? = null
            var refillFrames = 0
            frames.takeArrivalStats()
            val trackStartedNs = System.nanoTime()
            var lastBufferReportNs = trackStartedNs
            val snapshotTrack = {
                if (playback.state == AudioTrack.STATE_INITIALIZED && playback.playState == AudioTrack.PLAYSTATE_PLAYING) {
                    SpeakerTrackSnapshot(writtenFrames, playback.playbackHeadPosition, playback.bufferSizeInFrames)
                } else null
            }
            val receiveSpeakerPacket: suspend () -> ByteString = {
                if (profile.sharesTrackSpace) {
                    frames.receiveWithIdleTrackSpace(profile.trackMs.toLong(), snapshotTrack)
                } else frames.receive()
            }
            val networkPcm = profile.sharesTrackSpace && opus == null
            val sustainedPcmRecovery = profile == SpeakerBufferProfile.HIGH_JITTER && opus == null && shortClip != null
            val sustainedPcmFrames = SpeakerBufferProfile.STANDARD.trackFrames
            var recentPcmFrames = 0
            while (true) {
                var next: ByteString? = null
                val refilling = rebuffer
                if (refilling != null && shortClip?.isPending != true) {
                    val head = playback.playbackHeadPosition
                    // Both frame counters wrap at 32 bits; the pending buffer is small.
                    val queued = writtenFrames - head
                    val threshold = speakerStartFrames(playback)
                    if (head != refilling.head || queued >= threshold) {
                        rebuffer = null
                    } else if (queued > 0) {
                        next = frames.receiveWithin(refilling.packetWaitMillis(System.nanoTime(), frames, queued))
                        if (next == null) {
                            // Unlike initial startup, an active track can
                            // restart from a lower threshold without play().
                            if (playback.playbackHeadPosition == head) {
                                if (shortClip?.lower(queued, head) == true) {
                                    timeoutPhase = "rebuffer-threshold-timeout"
                                } else {
                                    if (!tryPadToThreshold(head, "rebuffer-direct")) {
                                        next = frames.receive()
                                    }
                                }
                            }
                            if (next == null) rebuffer = null
                        }
                    }
                }
                val packet = next ?: shortClip?.receive(frames, receiveSpeakerPacket, padAfterThresholdTimeout)
                    ?: receiveSpeakerPacket()
                val previousTrackWriteCompletedNs = lastTrackWriteCompletedNs
                var recoveryFrames = 0
                var idleHead: Int? = null
                var continuingPcmRun = false
                if (profile.sharesTrackSpace && pendingPadding == null && shortClip?.isPending != true) {
                    val now = System.nanoTime()
                    val gap = now - previousTrackWriteCompletedNs
                    continuingPcmRun = sustainedPcmRecovery && gap in 1 until SPEAKER_DRAINED_GAP_NS
                    val resumedAfterIdle = previousTrackWriteCompletedNs != 0L && gap > profile.receiveMs * 1_000_000L
                    if (resumedAfterIdle || profile.canRecoverDrainedTrack(gap, now - trackStartedNs)) {
                        // The duration of a quiet period does not estimate
                        // network jitter. Use the minimum recovery reserve.
                        val jitterGap = if (resumedAfterIdle) 0L else gap
                        val track = snapshotTrack()
                        if (track != null) recoveryFrames = track.networkRecoveryFrames(jitterGap, capacityFrames)
                        if (track != null && recoveryFrames > 0) {
                            if (resumedAfterIdle) {
                                idleHead = track.playbackHead
                                // Older Android still needs the full native threshold.
                                // Send real audio directly and let rebuffering handle short clips.
                                if (shortClip == null) recoveryFrames = 0
                                else frames.awaitNetworkIdleRefill(packet, recoveryFrames)
                            } else if (opus == null) {
                                val sustainedGapNs = if (sustainedPcmRecovery && recentPcmFrames >= sustainedPcmFrames) {
                                    gap
                                } else 0L
                                frames.awaitNetworkPcmRefill(packet, recoveryFrames, sustainedGapNs)
                            }
                        }
                    }
                }
                // Combine ready PCM at low water. During recovery from a
                // drained Opus track, decode while awaiting the remaining packets.
                val available = if (networkPcm && frames.hasPcmRefill(packet)) {
                    snapshotTrack()?.pcmRefillCapacity(
                        refilling != null || (Build.VERSION.SDK_INT >= Build.VERSION_CODES.N &&
                            playback.underrunCount > underruns.count),
                    ) ?: 0
                } else 0
                val refillBytes = when {
                    opus != null && recoveryFrames > 0 -> frames.decodeOpusRecovery(
                        packet, refillPcm, recoveryFrames, opus::decodeInto, readyOnly = idleHead != null,
                    )
                    available > 0 -> frames.copyPcmRefill(packet, refillPcm, available)
                    else -> 0
                }
                val direct = if (refillBytes == 0 && opus == null && packet.size in directPcmSizes)
                    packetWriter.prepareForPlayback(packet, directPcm) else null
                val pcm = when {
                    refillBytes > 0 -> refillPcm
                    direct == null -> decode(packet)
                    else -> null
                }
                val pcmBytes = if (refillBytes > 0) refillBytes else pcm?.size ?: packet.size
                val padding = pendingPadding
                val nextWriteNs = if (padding != null) System.nanoTime() else 0L
                val headBefore = if (padding != null) playback.playbackHeadPosition else 0
                pendingPadding = null
                if (direct == null) {
                    writeTrack(checkNotNull(pcm), count = pcmBytes)
                } else {
                    writeSpeakerTrack(0, pcmBytes) { _, remaining ->
                        playback.write(direct, remaining, AudioTrack.WRITE_NON_BLOCKING)
                    }
                    lastTrackWriteCompletedNs = System.nanoTime()
                }
                if (padding != null) {
                    val routedType = runCatching { playback.routedDevice?.type }.getOrNull()
                    Log.i("UScreenMedia", "Tablet speaker following PCM: eventNs=${padding.startedNs}, " +
                        "sincePaddingUs=${(nextWriteNs - padding.startedNs) / 1000}, headBefore=$headBefore, " +
                        "padAheadFrames=${padding.remainingAt(headBefore)}, routedType=${routedType ?: "unknown"}")
                }
                val pcmFrames = pcmBytes / SPEAKER_FRAME_BYTES
                writtenFrames += pcmFrames
                if (sustainedPcmRecovery) {
                    if (!continuingPcmRun) recentPcmFrames = 0
                    recentPcmFrames = minOf(recentPcmFrames + pcmFrames, sustainedPcmFrames)
                }
                refillFrames += refillBytes / SPEAKER_FRAME_BYTES
                frames.completeTrackWrite()
                val previousUnderruns = underruns.count
                val currentUnderruns = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) playback.underrunCount else 0
                if (underruns.observe(currentUnderruns)) {
                    val detail = currentUnderruns > 0 && speakerUnderrunDetails < SPEAKER_UNDERRUN_DETAILS
                    val observedNs = if (detail) System.nanoTime() else 0L
                    val head = playback.playbackHeadPosition
                    val newHead = rebuffer?.head != head
                    val receive = if (detail || (newHead && profile != SpeakerBufferProfile.STANDARD)) {
                        frames.observePending()
                    } else null
                    if (newHead) {
                        rebuffer = SpeakerRebuffer(
                            head, profile, previousTrackWriteCompletedNs, lastTrackWriteCompletedNs,
                            receive?.queuedPcmBytes ?: 0,
                        )
                    }
                    if (detail) {
                        speakerUnderrunDetails++
                        // AudioTrack exposes a cumulative count. These values describe this post-write check.
                        val track = SpeakerTrackSnapshot(writtenFrames, head, playback.bufferSizeInFrames)
                        val pending = checkNotNull(receive)
                        val waitMs = rebuffer?.packetWaitMillis(observedNs, frames, track.queuedFrames ?: 0)
                        Log.i("UScreenMedia", "Tablet speaker post-write underrun observation " +
                            "detail=$speakerUnderrunDetails/$SPEAKER_UNDERRUN_DETAILS trackStartedNs=$trackStartedNs, " +
                            "observedNs=$observedNs receiveSampledNs=${pending.sampledNs}, " +
                            "lastReceiveNs=${pending.lastReceiveNs} windowMaxReceiveGapUs=${pending.windowMaxReceiveGapNs / 1_000}, " +
                            "receiveQueuedFrames=${pending.queuedPcmBytes / SPEAKER_FRAME_BYTES}, " +
                            "trackQueuedFrames=${track.queuedFrames ?: -1} trackCapacityFrames=${track.capacityFrames}, " +
                            "trackHeadFrames=$head trackWrittenFrames=$writtenFrames, " +
                            "previousWriteCompletedNs=$previousTrackWriteCompletedNs " +
                            "rebufferWaitMs=$waitMs, " +
                            "lastWriteCompletedNs=$lastTrackWriteCompletedNs underrunsBefore=$previousUnderruns " +
                            "underruns=$currentUnderruns")
                    }
                }
                val idle = idleHead
                if (idle != null && playback.playbackHeadPosition == idle) {
                    if (shortClip?.lower(writtenFrames - idle, idle) == true) {
                        timeoutPhase = "idle-threshold-timeout"
                    } else if (rebuffer?.head != idle) {
                        // Some devices stall at their start threshold without reporting a new underrun.
                        rebuffer = SpeakerRebuffer(idle, profile, previousTrackWriteCompletedNs,
                            lastTrackWriteCompletedNs, receiveQueuedBytes = 0)
                    }
                }
                if (lastTrackWriteCompletedNs - lastBufferReportNs >= SPEAKER_BUFFER_REPORT_NS) {
                    val now = System.nanoTime()
                    val stats = frames.takeArrivalStats()
                    val track = snapshotTrack()
                    Log.i("UScreenMedia", "Tablet speaker buffer counters: " +
                        "windowMs=${(now - lastBufferReportNs) / 1_000_000}, " +
                        "receivedPackets=${stats.packets}, receivedFrames=${stats.pcmBytes / SPEAKER_FRAME_BYTES}, " +
                        "maxReceiveGapUs=${stats.maxGapNs / 1_000}, underruns=${underruns.count}, " +
                        "discardedFrames=${stats.discardedPcmBytes / SPEAKER_FRAME_BYTES}, paddingFrames=$paddingFrames, " +
                        "refillFrames=$refillFrames, " +
                        "underrunsDelta=${underruns.takeWindowCount()}, trackStartedNs=$trackStartedNs, " +
                        "sampleMonotonicNs=$now, " +
                        "receiveQueuedFrames=${stats.queuedPcmBytes / SPEAKER_FRAME_BYTES}, " +
                        "trackQueuedFrames=${track?.queuedFrames ?: -1}, trackCapacityFrames=${track?.capacityFrames ?: -1}")
                    lastBufferReportNs = now
                    refillFrames = 0
                }
            }
        } finally {
            playback.release()
        }
    }

    private fun speakerStartFrames(playback: AudioTrack): Int =
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            minOf(playback.startThresholdInFrames, playback.bufferSizeInFrames)
        } else {
            playback.bufferSizeInFrames
        }

    private suspend inline fun writeSpeakerTrack(
        offset: Int,
        count: Int,
        write: (offset: Int, count: Int) -> Int,
    ) {
        val result = writeSpeakerPcmFully(offset, count, waitForSpace = { delay(it) }, write = write)
        when (result) {
            null -> throw MediaConnectionLost("Tablet speaker stopped accepting PCM")
            AudioTrack.ERROR_DEAD_OBJECT -> throw MediaConnectionLost("Android lost the tablet speaker track")
            else -> check(result >= 0) { "Tablet speaker stopped accepting PCM ($result)" }
        }
    }

    @SuppressLint("MissingPermission")
    private suspend fun streamMicrophone(send: (ByteArray, Int) -> Unit, onActive: () -> Unit) {
        val format = AudioFormat.Builder()
            .setSampleRate(48000)
            .setChannelMask(AudioFormat.CHANNEL_IN_MONO)
            .setEncoding(AudioFormat.ENCODING_PCM_16BIT)
            .build()
        val minBuffer = AudioRecord.getMinBufferSize(48000, format.channelMask, format.encoding)
        check(minBuffer > 0) { "The tablet microphone does not support 48 kHz mono audio" }
        val audio = AudioRecord.Builder()
            .setAudioSource(MediaRecorder.AudioSource.MIC)
            .setAudioFormat(format)
            .setBufferSizeInBytes(maxOf(minBuffer, 3840))
            .build()
        try {
            currentCoroutineContext().ensureActive()
            check(audio.state == AudioRecord.STATE_INITIALIZED) { "Could not open the tablet microphone" }
            audio.startRecording()
            check(audio.recordingState == AudioRecord.RECORDSTATE_RECORDING) { "Could not start the tablet microphone" }
            onActive()
            val buffer = ByteArray(1920)
            while (true) {
                currentCoroutineContext().ensureActive()
                val count = audio.read(buffer, 0, buffer.size, AudioRecord.READ_BLOCKING)
                check(count > 0) { "Tablet microphone stopped (Android error $count)" }
                send(buffer, count)
            }
        } finally {
            runCatching { audio.stop() }
            audio.release()
        }
    }

    private data class CameraSpec(
        val id: String,
        val size: Size,
        val range: Range<Int>?,
        val rotation: Int,
    )

    @Suppress("DEPRECATION")
    private fun cameraSpec(): CameraSpec {
        val manager = context.getSystemService(CameraManager::class.java)
        val facing = if (frontCamera) CameraCharacteristics.LENS_FACING_FRONT else CameraCharacteristics.LENS_FACING_BACK
        for (id in manager.cameraIdList) {
            val characteristics = manager.getCameraCharacteristics(id)
            if (characteristics.get(CameraCharacteristics.LENS_FACING) != facing) continue
            val sizes = characteristics.get(CameraCharacteristics.SCALER_STREAM_CONFIGURATION_MAP)
                ?.getOutputSizes(MediaCodec::class.java) ?: continue
            val size = sizes.filter { it.width <= 1280 && it.height <= 720 }
                .maxByOrNull { it.width * it.height } ?: continue
            val ranges = characteristics.get(CameraCharacteristics.CONTROL_AE_AVAILABLE_TARGET_FPS_RANGES)
            val range = ranges?.filter { it.upper in 15..30 }
                ?.minWithOrNull(compareBy<Range<Int>> { it.upper }.thenByDescending { it.lower })
            val sensor = characteristics.get(CameraCharacteristics.SENSOR_ORIENTATION) ?: 0
            val displayRotation = context.getSystemService(WindowManager::class.java).defaultDisplay.rotation
            val degrees = when (displayRotation) {
                Surface.ROTATION_90 -> 90
                Surface.ROTATION_180 -> 180
                Surface.ROTATION_270 -> 270
                else -> 0
            }
            val rotation = (sensor - degrees * (if (frontCamera) 1 else -1) + 360) % 360
            return CameraSpec(id, size, range, rotation)
        }
        error("No compatible ${if (frontCamera) "front" else "rear"} camera")
    }

    @Suppress("DEPRECATION")
    private suspend fun streamCamera(
        spec: CameraSpec,
        requestSyncFrame: AtomicBoolean,
        send: (ByteArray, Int) -> Unit,
        onActive: () -> Unit,
    ) {
        var encoder: MediaCodec? = null
        var surface: Surface? = null
        var camera: CameraDevice? = null
        var session: CameraCaptureSession? = null
        val failure = CompletableDeferred<Throwable>()
        try {
            // Late Camera2 callbacks must still run after cancellation so
            // their on-cancellation handlers can close the camera/session.
            val handler = Handler(Looper.getMainLooper())
            val codec = MediaCodec.createEncoderByType(MediaFormat.MIMETYPE_VIDEO_AVC)
            encoder = codec
            val format = MediaFormat.createVideoFormat(MediaFormat.MIMETYPE_VIDEO_AVC, spec.size.width, spec.size.height)
            format.setInteger(MediaFormat.KEY_COLOR_FORMAT, MediaCodecInfo.CodecCapabilities.COLOR_FormatSurface)
            format.setInteger(MediaFormat.KEY_BIT_RATE, 1_200_000)
            format.setInteger(MediaFormat.KEY_FRAME_RATE, minOf(24, spec.range?.upper ?: 24))
            format.setInteger(MediaFormat.KEY_I_FRAME_INTERVAL, 1)
            if (Build.VERSION.SDK_INT >= 29) format.setFloat(MediaFormat.KEY_MAX_FPS_TO_ENCODER, 24f)
            codec.configure(format, null, null, MediaCodec.CONFIGURE_FLAG_ENCODE)
            val input = codec.createInputSurface()
            surface = input
            codec.start()

            val opened = withTimeout(5000) { openCamera(spec.id, handler, failure) }
            camera = opened
            val configured = withTimeout(5000) { configureCamera(opened, input, handler) }
            session = configured
            val request = opened.createCaptureRequest(CameraDevice.TEMPLATE_RECORD).apply {
                addTarget(input)
                spec.range?.let { set(CaptureRequest.CONTROL_AE_TARGET_FPS_RANGE, it) }
            }
            configured.setRepeatingRequest(request.build(), null, handler)
            onActive()

            val info = MediaCodec.BufferInfo()
            val chunk = ByteArray(32 * 1024)
            fun sendBuffer(buffer: ByteBuffer) {
                while (buffer.hasRemaining()) {
                    val count = minOf(buffer.remaining(), chunk.size)
                    buffer.get(chunk, 0, count)
                    send(chunk, count)
                }
            }
            while (true) {
                currentCoroutineContext().ensureActive()
                if (failure.isCompleted) throw failure.getCompleted()
                if (requestSyncFrame.getAndSet(false)) {
                    try {
                        codec.setParameters(Bundle().apply { putInt(MediaCodec.PARAMETER_KEY_REQUEST_SYNC_FRAME, 0) })
                    } catch (error: IllegalStateException) {
                        // The normal periodic sync frame remains available.
                        Log.d("UScreenMedia", "Camera sync-frame request was unavailable", error)
                    }
                }
                val index = codec.dequeueOutputBuffer(info, 100_000)
                if (index == MediaCodec.INFO_OUTPUT_FORMAT_CHANGED) {
                    for (key in listOf("csd-0", "csd-1")) {
                        codec.outputFormat.getByteBuffer(key)?.let(::sendBuffer)
                    }
                } else if (index >= 0) {
                    try {
                        // Keep the first keyframe accompanied by the format's SPS/PPS.
                        if (info.size > 0 && info.flags and MediaCodec.BUFFER_FLAG_CODEC_CONFIG == 0) {
                            val buffer = checkNotNull(codec.getOutputBuffer(index))
                            buffer.position(info.offset)
                            buffer.limit(info.offset + info.size)
                            sendBuffer(buffer)
                        }
                    } finally {
                        codec.releaseOutputBuffer(index, false)
                    }
                }
            }
        } finally {
            session?.close()
            camera?.close()
            surface?.release()
            encoder?.release()
        }
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    @SuppressLint("MissingPermission")
    private suspend fun openCamera(id: String, handler: Handler, failure: CompletableDeferred<Throwable>): CameraDevice =
        suspendCancellableCoroutine { result ->
            context.getSystemService(CameraManager::class.java).openCamera(id, object : CameraDevice.StateCallback() {
                override fun onOpened(camera: CameraDevice) = result.resume(camera) { camera.close() }

                private fun failed(camera: CameraDevice, message: String) {
                    camera.close()
                    val error = IllegalStateException(message)
                    if (result.isActive) result.resumeWithException(error) else failure.complete(error)
                }

                override fun onDisconnected(camera: CameraDevice) = failed(camera, "Tablet camera disconnected")
                override fun onError(camera: CameraDevice, error: Int) = failed(camera, "Tablet camera error $error")
            }, handler)
        }

    @OptIn(ExperimentalCoroutinesApi::class)
    @Suppress("DEPRECATION")
    private suspend fun configureCamera(camera: CameraDevice, surface: Surface, handler: Handler): CameraCaptureSession =
        suspendCancellableCoroutine { result ->
            camera.createCaptureSession(listOf(surface), object : CameraCaptureSession.StateCallback() {
                override fun onConfigured(session: CameraCaptureSession) =
                    result.resume(session) { session.close() }

                override fun onConfigureFailed(session: CameraCaptureSession) {
                    session.close()
                    if (result.isActive) result.resumeWithException(IllegalStateException("Could not configure the tablet camera"))
                }
            }, handler)
        }

    companion object {
        private const val SPEAKER_BUFFER_REPORT_NS = 5_000_000_000L
        private const val SPEAKER_UNDERRUN_DETAILS = 16
        private const val SPEAKER_INITIAL_RETRY_MS = 500L
        private const val SPEAKER_MAX_RETRY_MS = 15_000L
        private const val SPEAKER_STABLE_NANOS = 15_000_000_000L
        private const val SPEAKER_MAX_PUBLISHER_RETRIES = 3
        private val secureRandom = SecureRandom()

        private fun ByteArray.hex(): String = joinToString("") { "%02x".format(it.toInt() and 0xff) }

        private fun mac(secret: String, message: String): String {
            val mac = Mac.getInstance("HmacSHA256")
            mac.init(SecretKeySpec(secret.toByteArray(Charsets.US_ASCII), "HmacSHA256"))
            return mac.doFinal(message.toByteArray(Charsets.US_ASCII)).hex()
        }

        private val client = OkHttpClient.Builder()
            .connectTimeout(5, TimeUnit.SECONDS)
            .readTimeout(0, TimeUnit.SECONDS)
            .pingInterval(5, TimeUnit.SECONDS)
            .build()

        private val panPongRetryClient = client.newBuilder()
            .pingInterval(10, TimeUnit.SECONDS)
            .build()
    }
}
