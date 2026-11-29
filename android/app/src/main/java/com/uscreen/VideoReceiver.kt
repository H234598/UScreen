package com.uscreen

import android.media.MediaCodec
import android.media.MediaCodecInfo.CodecCapabilities
import android.media.MediaFormat
import android.os.Build
import android.os.Handler
import android.os.HandlerThread
import android.util.Log
import android.view.Surface
import android.view.SurfaceView
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.io.InputStream
import java.net.InetSocketAddress
import java.net.Socket
import java.net.SocketTimeoutException
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

class VideoReceiver {
    companion object {
        const val HOST = "127.0.0.1"
        const val PORT = 8890
        const val MIME_TYPE = "video/avc"
        const val MIME_TYPE_HEVC = "video/hevc"
        const val TAG = "UScreenVideo"
        const val MAX_FRAME_SIZE = 8 * 1024 * 1024
        private const val STREAM_TIMEOUT_MS = 10_000
        private const val RETRY_DELAY_MS = 500L
        private const val STABLE_OUTPUT_FRAMES = 30
        private const val DECODER_STALL_NANOS = 1_500_000_000L
        const val PACKET_TYPE_CONFIG = 0
        const val PACKET_TYPE_FRAME = 1
        private const val AVC_PARAMETERS = (1 shl 7) or (1 shl 8)
        private const val AVC_IDR = 1 shl 5

        /** Leading SPS/PPS and first VCL in an Annex B access unit. */
        private fun avcStartNals(data: ByteArray, start: Int, end: Int): Int {
            var found = 0
            for (i in start until end - 3) {
                if (data[i] != 0.toByte() || data[i + 1] != 0.toByte() || data[i + 2] != 1.toByte()) continue
                when (val type = data[i + 3].toInt() and 31) {
                    7, 8 -> found = found or (1 shl type)
                    in 1..5 -> return found or (1 shl type)
                }
            }
            return found
        }

        /** type byte + 4-byte big-endian sequence number */
        const val FRAME_HEADER_SIZE = 5

        /**
         * Acknowledge every Nth rendered frame.
         *
         * Every frame: an idle screen only sends ~5fps, so sampling one in four
         * left 6-12 measurements per report window and percentiles that moved
         * several milliseconds run to run — enough noise to read a regression
         * into pure variance. One small websocket message per frame is
         * negligible next to the pen event rate.
         */
        const val ACK_EVERY = 1
        /** Presentation timestamp step per frame, see ptsFor(). */
        const val PTS_STEP_US = 10_000L

        /** Frames of arrival history kept for the decode-time split. */
        const val ARRIVAL_RING = 64
    }

    private var socket: Socket? = null
    private val receiverOwner = Mutex()
    @Volatile private var mediaCodec: MediaCodec? = null
    private var outputThread: Thread? = null
    @Volatile private var lastFailureNanos = 0L
    @Volatile private var isRunning = false
    @Volatile private var codecAlive = false

    var onConnected: (() -> Unit)? = null
    var onDisconnected: (() -> Unit)? = null

    /**
     * Invoked with the host's frame sequence number once that frame is
     * actually on screen. The host times the round trip on its own clock, so
     * no clock synchronisation between the two devices is needed.
     */
    var onFrameRendered: ((seq: Int, decodeUs: Int) -> Unit)? = null

    /// Which bitstream the host is sending. Set from the host's greeting
    /// before the stream starts; the frames carry nothing that says which
    /// codec they are, so guessing wrong means a decoder that never outputs.
    @Volatile var mimeType: String = MIME_TYPE

    /// Session token; written as the first 64 bytes on the socket. The host
    /// sends nothing until it has seen it.
    @Volatile var token: String? = null

    private var frameCallbackThread: HandlerThread? = null
    private val renderedCount = AtomicLong(0)

    /**
     * Output watchdog. The input-side check below catches a decoder that
     * stops taking frames; it does nothing for one that keeps taking them and
     * never puts any on screen, which is what a Galaxy Tab S10 FE+ on Android
     * 16 did — one frame rendered, then silence, while the host kept sending
     * (issue #10). Frames queued since the last output, and when that was.
     */
    private val queuedSinceOutput = AtomicInteger(0)
    /** When the first frame since the decoder last showed one was queued. */
    @Volatile private var firstQueuedNanos = 0L
    @Volatile private var softwareAvc = false
    // Until the first C2 output, only four queued pictures give the decoder
    // a fair start. An IDR alone can precede the next picture by seconds.
    private var softwareStartupWatchNanos: Long? = null
    private var outputStalls = 0
    private var outputsSinceStall = 0
    private var retryImmediately = false
    /**
     * How far down the ladder this decoder has been pushed by stalls:
     * 0 = the device's hardware decoder with low-latency hints, 1 = the same
     * without the hints (they are exactly the kind of thing a decoder can
     * accept and then misbehave on), 2 = Android's software decoder, which is
     * slow at tablet resolutions but decodes anything. Two stalls at a tier
     * move to the next; a picture that is late beats no picture, and which
     * tier finally works says where the fault is.
     */
    @Volatile private var decoderTier = 0

    /**
     * Sequence number ↔ presentation timestamp. The host's sequence number
     * rides in the PTS so the render callback can identify the frame, but a
     * PTS that advances by one microsecond per frame is not a timestamp any
     * decoder has seen before, and some treat it as the frame being late.
     * Ten milliseconds a step is monotonic, plausible, and still divides out.
     */
    private fun ptsFor(seq: Int): Long = (seq.toLong() and 0xFFFFFFFFL) * PTS_STEP_US
    private fun seqFromPts(pts: Long): Int = (pts / PTS_STEP_US).toInt()

    private fun softwareDecoderName(): String =
        if (mimeType == MIME_TYPE_HEVC) "c2.android.hevc.decoder" else "c2.android.avc.decoder"

    /**
     * seq → nanoTime the frame finished arriving, so the render callback can
     * report how much of the end-to-end latency was spent on this device
     * rather than on the wire. Bounded and cheap: a plain ring, since frames
     * are rendered in the order they arrive.
     */
    private val arrivalSeq = IntArray(ARRIVAL_RING)
    private val arrivalNanos = LongArray(ARRIVAL_RING)
    @Volatile private var arrivalWrite = 0

    /**
     * Splits the on-device time into "decoder produced the frame" and "the
     * compositor put it on screen". Without this the two are indistinguishable,
     * and they call for completely different fixes — decoder settings versus
     * refresh rate and composition path.
     */
    private val releaseNanos = LongArray(ARRIVAL_RING)
    private var decodeSumUs = 0L
    private var presentSumUs = 0L
    private var splitCount = 0
    private var lastSplitLogNanos = 0L

    private fun noteReleased(seq: Int) {
        for (n in 0 until ARRIVAL_RING) {
            val i = (arrivalWrite - 1 - n + ARRIVAL_RING * 2) % ARRIVAL_RING
            if (arrivalSeq[i] == seq) {
                releaseNanos[i] = System.nanoTime()
                return
            }
        }
    }

    private fun noteArrival(seq: Int) {
        val i = arrivalWrite % ARRIVAL_RING
        arrivalSeq[i] = seq
        arrivalNanos[i] = System.nanoTime()
        // Wrapped at a multiple of the ring so the lookups' modulo arithmetic
        // stays valid; unbounded, it would go negative after 2^31 frames and
        // index the arrays out of range.
        arrivalWrite = (arrivalWrite + 1) % (ARRIVAL_RING * 1024)
    }

    /** Microseconds between the frame arriving and it being on screen, or -1. */
    private fun decodeMicrosFor(seq: Int): Int {
        for (n in 0 until ARRIVAL_RING) {
            val i = (arrivalWrite - 1 - n + ARRIVAL_RING * 2) % ARRIVAL_RING
            if (arrivalSeq[i] == seq && arrivalNanos[i] != 0L) {
                val now = System.nanoTime()
                val total = ((now - arrivalNanos[i]) / 1000L)
                    .coerceIn(0L, Int.MAX_VALUE.toLong()).toInt()

                // Attribute the time: decode = arrival → buffer released,
                // present = released → actually on screen (composition+vsync).
                val rel = releaseNanos[i]
                if (rel > arrivalNanos[i]) {
                    decodeSumUs += (rel - arrivalNanos[i]) / 1000L
                    presentSumUs += (now - rel) / 1000L
                    splitCount++
                    if (now - lastSplitLogNanos > 5_000_000_000L && splitCount > 0) {
                        Log.i(
                            TAG,
                            "on-device split: decode ${decodeSumUs / splitCount / 1000.0}ms " +
                                "present ${presentSumUs / splitCount / 1000.0}ms " +
                                "($splitCount frames)"
                        )
                        lastSplitLogNanos = now
                        decodeSumUs = 0; presentSumUs = 0; splitCount = 0
                    }
                }
                return total
            }
        }
        return -1
    }

    /** Initial decoder format hint; the decoder adapts to the SPS anyway. */
    @Volatile var formatWidth = 1920
    @Volatile var formatHeight = 1080

    /** Frame rate the host is configured to send, used to size decoder hints. */
    @Volatile var streamFps = Prefs.DEFAULT_FPS

    // Stats
    private val frameCounter = AtomicInteger(0)
    private val byteCounter = AtomicLong(0)
    @Volatile var currentFps = 0f; private set
    @Volatile var currentMbps = 0f; private set

    private val pendingSurface = MutableStateFlow<Surface?>(null)

    /**
     * Recreated on every [start].
     *
     * These must NOT be `val`s initialised once: [stop] cancels the job, and a
     * cancelled [SupervisorJob] stays cancelled forever, so every later
     * `scope.launch {}` returns an already-dead coroutine whose body never
     * runs. That is what left the tablet on a black screen after the app had
     * been backgrounded once — the only cure was force-stopping it.
     */
    private var job: Job? = null
    private var scope: CoroutineScope? = null

    @Synchronized
    fun setSurface(surfaceView: SurfaceView) {
        val surface = surfaceView.holder.surface
        if (surface == null || !surface.isValid) {
            Log.w(TAG, "Surface not ready yet")
            return
        }
        pendingSurface.value = surface
        Log.i(TAG, "Surface stored, ready for codec setup")
    }

    @Synchronized
    fun onSurfaceDestroyed() {
        pendingSurface.value = null
        codecAlive = false
        retryImmediately = false
        socket?.close()
    }

    private fun setupCodec(surface: Surface): Boolean {
        var created: MediaCodec? = null
        try {
            val format = MediaFormat.createVideoFormat(mimeType, formatWidth, formatHeight)
            // Follow the stream's real frame rate rather than a hardcoded
            // guess: telling the decoder 90 when the host sends 60 skews its
            // internal pacing and power/clock decisions.
            format.setInteger(MediaFormat.KEY_FRAME_RATE, streamFps)
            format.setInteger(MediaFormat.KEY_I_FRAME_INTERVAL, 1)

            // State the colour space explicitly rather than relying on the SPS
            // alone. A/B measured: no latency cost either way, and being
            // explicit means the decoder cannot guess wrong.
            try {
                format.setInteger(MediaFormat.KEY_COLOR_RANGE, MediaFormat.COLOR_RANGE_LIMITED)
                format.setInteger(MediaFormat.KEY_COLOR_STANDARD, MediaFormat.COLOR_STANDARD_BT709)
                format.setInteger(MediaFormat.KEY_COLOR_TRANSFER, MediaFormat.COLOR_TRANSFER_SDR_VIDEO)
            } catch (_: Exception) {}

            queuedSinceOutput.set(0)
            firstQueuedNanos = 0L
            outputsSinceStall = 0

            val codec = try {
                if (decoderTier >= 2) MediaCodec.createByCodecName(softwareDecoderName())
                else MediaCodec.createDecoderByType(mimeType)
            } catch (e: Exception) {
                Log.w(TAG, "Software decoder unavailable, using the device default", e)
                MediaCodec.createDecoderByType(mimeType)
            }
            created = codec

            if (decoderTier == 0) {
                // Some decoders reject configure() when asked for an unsupported mode.
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R &&
                    codec.codecInfo.getCapabilitiesForType(mimeType)
                        .isFeatureSupported(CodecCapabilities.FEATURE_LowLatency)
                ) {
                    format.setInteger(MediaFormat.KEY_LOW_LATENCY, 1)
                }
                try {
                    // Ask the decoder to run flat out rather than pace to the
                    // frame rate — headroom above the stream rate, so a late
                    // frame is caught up on instead of waiting for the next slot.
                    format.setInteger("operating-rate", streamFps * 2)
                } catch (_: Exception) {}
                try {
                    format.setInteger("vendor.qti-ext-dec-low-latency.enable", 1)
                } catch (_: Exception) {}
            } else {
                Log.w(TAG, "Configuring decoder without low-latency hints")
            }
            softwareAvc = codec.name == "c2.android.avc.decoder"
            softwareStartupWatchNanos = if (softwareAvc) 0L else null
            Log.i(TAG, "Decoder ${codec.name} for $mimeType, tier $decoderTier")
            codec.configure(format, surface, null, 0)
            codec.setVideoScalingMode(MediaCodec.VIDEO_SCALING_MODE_SCALE_TO_FIT)

            // Fires when a frame has actually reached the output surface —
            // the true "it is on screen" moment, rather than the earlier
            // moment we handed the buffer back. The host's sequence number
            // rides along as the presentation timestamp.
            val cbThread = HandlerThread("uscreen-frame-cb").apply { start() }
            frameCallbackThread = cbThread
            var firstPresentation = true
            codec.setOnFrameRenderedListener({ _, presentationTimeUs, renderNanos ->
                synchronized(this) {
                    if (!codecAlive || mediaCodec !== codec) return@setOnFrameRenderedListener
                    if (firstPresentation) {
                        firstPresentation = false
                        val stall = lastFailureNanos
                        lastFailureNanos = 0L
                        // Some codecs echo the synthetic PTS as renderNanos.
                        // Time the callback on the watchdog's monotonic clock.
                        val callbackNanos = System.nanoTime()
                        val recovery = if (stall > 0) " stall_to_callback_ms=${(callbackNanos - stall) / 1_000_000}" else ""
                        Log.i(TAG, "First presented seq=${seqFromPts(presentationTimeUs)} callback_ns=$callbackNanos codec_render_ns=$renderNanos$recovery")
                    }
                }
                if (renderedCount.incrementAndGet() % ACK_EVERY == 0L) {
                    val seq = seqFromPts(presentationTimeUs)
                    onFrameRendered?.invoke(seq, decodeMicrosFor(seq))
                }
            }, Handler(cbThread.looper))

            codec.start()
            mediaCodec = codec
            codecAlive = true
            startOutputThread(codec)
            Log.i(TAG, "Codec configured and started with surface")
            return true
        } catch (e: Exception) {
            Log.e(TAG, "Failed to setup codec", e)
            // CodecException's message is often empty; the code and the
            // vendor's diagnostic string are what say why (#10).
            if (e is MediaCodec.CodecException) {
                Log.e(TAG, "Codec error ${e.errorCode} (${e.diagnosticInfo}), " +
                    "transient=${e.isTransient} recoverable=${e.isRecoverable}")
            }
            // A decoder that was created but refused its configuration still
            // holds one of the chip's few hardware instances. Retrying every
            // half second without releasing it used the rest up, so a single
            // refusal became permanent.
            try { created?.release() } catch (_: Exception) {}
            frameCallbackThread?.quitSafely()
            frameCallbackThread = null
            // Step down the same ladder a stalling decoder does, instead of
            // asking for the refused configuration again forever — the video
            // socket is only opened once a decoder exists, so that loop kept
            // the app on "Waiting for the host" with nothing in the host log
            // (#10: a Tab S10 FE+ at 2880x1800, 90 fps, where the low-latency
            // hints ask for an operating rate of 180).
            if (decoderTier < 2) {
                decoderTier++
                Log.w(TAG, "Decoder refused its configuration — retrying at tier $decoderTier")
            }
            return false
        }
    }

    /**
     * Dedicated render thread: drains decoded frames and releases them to the
     * surface as soon as they're ready, independent of network reads. This is
     * what keeps the display latency at "one frame", not "one network stall".
     */
    private fun startOutputThread(codec: MediaCodec) {
        outputThread = Thread({
            val info = MediaCodec.BufferInfo()
            var rendered = 0L
            while (codecAlive && mediaCodec === codec) {
                try {
                    val index = codec.dequeueOutputBuffer(info, 10_000) // 10ms
                    if (index >= 0) {
                        val seq = seqFromPts(info.presentationTimeUs)
                        if (!renderOutput(codec, index)) break
                        noteReleased(seq)
                        frameCounter.incrementAndGet()
                        rendered++
                        if (rendered <= 2) Log.i(TAG, "Rendered output frame #$rendered")
                    } else if (index == MediaCodec.INFO_OUTPUT_FORMAT_CHANGED) {
                        Log.i(TAG, "Decoder output format: ${codec.outputFormat}")
                    }
                } catch (e: Exception) {
                    failCodec(codec, "codec error", e)
                    break
                }
            }
        }, "uscreen-render").apply {
            priority = Thread.MAX_PRIORITY
            start()
        }
    }

    @Synchronized
    private fun renderOutput(codec: MediaCodec, index: Int): Boolean {
        // surfaceDestroyed() must have exclusive access before it returns.
        if (!codecAlive || mediaCodec !== codec || pendingSurface.value == null) return false
        codec.releaseOutputBuffer(index, true)
        softwareStartupWatchNanos = null
        queuedSinceOutput.set(0)
        if (++outputsSinceStall >= STABLE_OUTPUT_FRAMES) outputStalls = 0
        return true
    }

    /** Record a failure once. The receive coroutine owns both resources. */
    @Synchronized
    private fun failCodec(codec: MediaCodec, reason: String, fatal: Exception? = null) {
        if (!isRunning || pendingSurface.value == null || !codecAlive || mediaCodec !== codec) return
        codecAlive = false
        lastFailureNanos = System.nanoTime()
        // A decoder that was already producing video can retry without
        // the startup backoff. Each replacement has to earn this again.
        retryImmediately = outputsSinceStall >= STABLE_OUTPUT_FRAMES
        outputsSinceStall = 0
        if (fatal != null || ++outputStalls >= 2) {
            decoderTier = (decoderTier + 1).coerceAtMost(2)
            outputStalls = 0
        }
        Log.w(TAG, "Decoder failure: $reason stall_ns=$lastFailureNanos next_tier=$decoderTier", fatal)
        socket?.close()
    }

    fun start() {
        synchronized(this) {
            if (isRunning) return
            isRunning = true
            // Fresh job/scope per start — see the field docs.
            val newJob = SupervisorJob()
            val newScope = CoroutineScope(Dispatchers.IO + newJob)
            job = newJob
            scope = newScope

            newScope.launch {
                receiverOwner.withLock { connectAndReceive() }
            }

            newScope.launch {
                while (isRunning) {
                    delay(1000)
                    currentFps = frameCounter.getAndSet(0).toFloat()
                    currentMbps = byteCounter.getAndSet(0) * 8f / 1_000_000f
                }
            }
        }
    }

    private suspend fun connectAndReceive() {
        val owner = currentCoroutineContext()
        while (owner.isActive && isRunning) {
            if (pendingSurface.value == null) pendingSurface.filterNotNull().first()
            val connection = Socket()
            val tierBeforeSetup = decoderTier
            val retryWithoutDelay: Boolean
            try {
                val codec = synchronized(this) {
                    if (!isRunning || !owner.isActive) return
                    val surface = pendingSurface.value
                    socket = connection
                    if (surface != null && surface.isValid && setupCodec(surface)) mediaCodec else null
                }
                if (codec == null) {
                    // A rejected configuration can advance the decoder tier.
                    // Trying that different tier is bounded by the fallback ladder.
                    if (pendingSurface.value != null && decoderTier == tierBeforeSetup) {
                        delay(RETRY_DELAY_MS)
                    }
                    continue
                }

                connection.tcpNoDelay = true
                // With another viewer, VAAPI keeps running. Each idle frame
                // takes 200 ms and an IDR can be two GOPs apart (12 s at 30).
                val idleIdrMs = 2 * streamFps.coerceIn(1, 90) * 200
                val startupTimeoutMs = STREAM_TIMEOUT_MS + if (mimeType == MIME_TYPE) idleIdrMs else 0
                connection.receiveBufferSize = 128 * 1024
                connection.connect(InetSocketAddress(HOST, PORT))
                val inputStream = connection.getInputStream()
                token?.let {
                    connection.getOutputStream().apply {
                        write(it.toByteArray(Charsets.US_ASCII))
                        flush()
                    }
                }
                val connectedNanos = System.nanoTime()
                val startupDeadline = connectedNanos + startupTimeoutMs * 1_000_000L
                Log.i(TAG, "Connected to video stream")

                val sizeHeader = ByteArray(4)
                // Reused across frames to avoid 60 allocations/s of multi-MB arrays
                var packetBuf = ByteArray(512 * 1024)
                var firstFrame = true
                var parameters = 0

                receiveLoop@ while (owner.isActive && isRunning && codecAlive) {
                    val deadline = if (firstFrame) startupDeadline else null
                    readExact(connection, inputStream, sizeHeader, 4, deadline)

                    val frameSize = ((sizeHeader[0].toInt() and 0xFF) shl 24) or
                            ((sizeHeader[1].toInt() and 0xFF) shl 16) or
                            ((sizeHeader[2].toInt() and 0xFF) shl 8) or
                            (sizeHeader[3].toInt() and 0xFF)

                    if (frameSize <= 1 || frameSize > MAX_FRAME_SIZE + 1) {
                        Log.w(TAG, "Invalid packet size: $frameSize, reconnecting")
                        break // Reconnect
                    }

                    if (packetBuf.size < frameSize) {
                        packetBuf = ByteArray(frameSize + frameSize / 2)
                    }
                    readExact(connection, inputStream, packetBuf, frameSize, deadline)
                    byteCounter.addAndGet(frameSize.toLong())

                    val packetType = packetBuf[0].toInt() and 0xFF
                    when (packetType) {
                        PACKET_TYPE_CONFIG -> {
                            val payloadSize = frameSize - 1
                            Log.i(TAG, "Received codec config: ${payloadSize}B")
                            if (firstFrame && mimeType == MIME_TYPE) {
                                parameters = parameters or (avcStartNals(packetBuf, 1, frameSize) and AVC_PARAMETERS)
                            }
                            if (!feedDecoder(codec, packetBuf, 1, payloadSize, true, 0L)) break@receiveLoop
                        }
                        PACKET_TYPE_FRAME -> {
                            if (frameSize <= FRAME_HEADER_SIZE) {
                                Log.w(TAG, "Truncated frame packet: $frameSize, reconnecting")
                                break@receiveLoop
                            }
                            // 4-byte big-endian sequence number after the type
                            // byte, carried through the decoder as the
                            // presentation timestamp and echoed to the host.
                            val seq = ((packetBuf[1].toInt() and 0xFF) shl 24) or
                                    ((packetBuf[2].toInt() and 0xFF) shl 16) or
                                    ((packetBuf[3].toInt() and 0xFF) shl 8) or
                                    (packetBuf[4].toInt() and 0xFF)
                            if (firstFrame) {
                                if (mimeType == MIME_TYPE) {
                                    val nals = avcStartNals(packetBuf, FRAME_HEADER_SIZE, frameSize)
                                    if ((parameters or nals) and AVC_PARAMETERS != AVC_PARAMETERS || nals and AVC_IDR == 0) {
                                        continue@receiveLoop
                                    }
                                }
                                val waitMs = (System.nanoTime() - connectedNanos) / 1_000_000
                                Log.i(TAG, "First stream frame seq=$seq wait_ms=$waitMs bytes=${frameSize - FRAME_HEADER_SIZE}")
                            }
                            noteArrival(seq)
                            val queued = feedDecoder(
                                codec, packetBuf, FRAME_HEADER_SIZE,
                                frameSize - FRAME_HEADER_SIZE, false,
                                ptsFor(seq)
                            )
                            if (!queued) break@receiveLoop
                            if (firstFrame) {
                                connection.soTimeout = STREAM_TIMEOUT_MS
                                firstFrame = false
                                onConnected?.invoke()
                            }
                        }
                        else -> {
                            Log.w(TAG, "Unknown packet type: $packetType, reconnecting")
                            break@receiveLoop
                        }
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (owner.isActive && isRunning) Log.i(TAG, "Video connection ended: ${e.message}")
            } finally {
                retryWithoutDelay = finishAttempt()
                connection.close()
                releaseCodec()
            }
            if (owner.isActive && isRunning) {
                onDisconnected?.invoke()
                if (!retryWithoutDelay) delay(RETRY_DELAY_MS)
            }
        }
    }

    @Synchronized
    private fun finishAttempt(): Boolean {
        codecAlive = false
        socket = null
        val immediate = retryImmediately
        retryImmediately = false
        return immediate
    }

    /**
     * Queue one access unit into the decoder. Never silently drops frames:
     * a dropped P-frame corrupts the picture until the next keyframe. If no
     * input buffer remains unavailable past its deadline, reconnect at a keyframe.
     */
    private fun feedDecoder(
        codec: MediaCodec, data: ByteArray, offset: Int, size: Int,
        isConfig: Boolean, presentationTimeUs: Long
    ): Boolean {
        try {
            val waitStarted = if (softwareAvc) System.nanoTime() else 0L
            var attempts = 0
            while (true) {
                if (!codecAlive || mediaCodec !== codec) return false
                val inputIndex = codec.dequeueInputBuffer(20_000) // 20ms
                if (inputIndex >= 0) {
                    val inputBuffer = checkNotNull(codec.getInputBuffer(inputIndex)) {
                        "Decoder returned no buffer for input index $inputIndex"
                    }
                    inputBuffer.clear()
                    inputBuffer.put(data, offset, size)

                    val flags = if (isConfig) MediaCodec.BUFFER_FLAG_CODEC_CONFIG else 0
                    // The host's sequence number rides in the presentation
                    // timestamp so the render callback can identify the frame.
                    codec.queueInputBuffer(
                        inputIndex,
                        0,
                        size,
                        presentationTimeUs,
                        flags
                    )
                    if (!isConfig) {
                        frameQueued(codec)
                    }
                    return true
                }
                attempts++
                // The Lenovo software decoder resumed by itself after 29
                // timed-out dequeues on large pictures during normal playback.
                val expired = if (softwareAvc) {
                    System.nanoTime() - waitStarted >= DECODER_STALL_NANOS
                } else {
                    attempts >= 10
                }
                if (expired) {
                    failCodec(codec, "input stall after $attempts buffer waits")
                    return false
                }
            }
        } catch (e: IllegalStateException) {
            // CodecException is an IllegalStateException too. Some vendors
            // report a fatal native error as a plain released-state exception.
            failCodec(codec, "codec error", e)
        } catch (e: Exception) {
            failCodec(codec, "decoder feed error", e)
        }
        return false
    }

    @Synchronized
    private fun frameQueued(codec: MediaCodec) {
        if (!codecAlive || mediaCodec !== codec) return
        val queued = queuedSinceOutput.incrementAndGet()
        val now = System.nanoTime()
        if (queued == 1) firstQueuedNanos = now
        if (queued < 4) return
        if (queued == 4 && softwareStartupWatchNanos != null) softwareStartupWatchNanos = now
        val silence = now - (softwareStartupWatchNanos ?: firstQueuedNanos)
        if (silence > DECODER_STALL_NANOS) {
            val sinceFirstMs = (now - firstQueuedNanos) / 1_000_000
            failCodec(codec, "output stall after $queued queued frames in ${sinceFirstMs}ms, watchdog_ms=${silence / 1_000_000}")
        }
    }

    /** Tear the decoder down without touching the surface or the socket. */
    private fun releaseCodec() {
        // Only the receive owner can create or release a decoder. Do not
        // join the output thread while holding the monitor it uses to fail.
        outputThread?.join(500)
        outputThread = null
        mediaCodec?.let {
            try { it.stop() } catch (_: Exception) {}
            try { it.release() } catch (_: Exception) {}
        }
        mediaCodec = null
        frameCallbackThread?.quitSafely()
        frameCallbackThread = null
    }

    private fun readExact(
        connection: Socket, stream: InputStream, buffer: ByteArray, length: Int, deadlineNanos: Long?
    ) {
        var offset = 0
        while (offset < length) {
            if (deadlineNanos != null) {
                // SO_TIMEOUT applies to one read. Recompute it even after a
                // partial read so incoming bytes cannot extend the AVC sync budget.
                val remaining = deadlineNanos - System.nanoTime()
                if (remaining <= 0) throw SocketTimeoutException("Video stream startup timed out")
                connection.soTimeout = ((remaining + 999_999L) / 1_000_000L).toInt()
            }
            val read = stream.read(buffer, offset, length - offset)
            if (read < 0) throw java.io.EOFException("Stream closed")
            offset += read
        }
    }

    fun getFps(): Float = currentFps
    fun getMbps(): Float = currentMbps

    @Synchronized
    fun stop() {
        isRunning = false
        codecAlive = false
        retryImmediately = false
        // Close socket first to unblock any pending reads
        try {
            socket?.close()
        } catch (_: Exception) {}
        lastFailureNanos = 0L

        // Then cancel coroutines. The job is dropped rather than reused: a new
        // one is created by the next start().
        job?.cancel()
        job = null
        scope = null

        // The surface is deliberately left alone. It belongs to the
        // SurfaceView, which outlives any single streaming session — it stays
        // in the view tree while the tablet is a graphics tablet, so no
        // surfaceCreated callback ever comes to hand it back. Clearing it here
        // left the next start() waiting on a surface that would never arrive,
        // showing the last decoded frame frozen on screen.
    }
}
