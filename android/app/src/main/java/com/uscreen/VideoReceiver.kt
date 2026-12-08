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
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.io.EOFException
import java.io.IOException
import java.io.InputStream
import java.net.InetSocketAddress
import java.net.Socket
import java.net.SocketException
import java.net.SocketTimeoutException
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

internal fun interface FrameSequenceListener {
    fun onFrame(seq: Int)
}

internal fun interface FramePresentationListener {
    /** Timing belongs to the callback thread and must be consumed before returning. */
    fun onFrame(seq: Int, timing: FrameTimings.Sample?)
}

class VideoReceiver(private val confirmedMirror: () -> Boolean = { false }) {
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
        private const val OUTPUT_STALL_MIN_FRAMES = 4
        private const val DECODER_STALL_NANOS = 1_500_000_000L
        private const val OUTPUT_CODEC2_EMPTY_QUEUE_WAIT_US = 40_000L
        private const val OUTPUT_LONG_IDLE_WAIT_US = 80_000L
        private const val OUTPUT_LONG_IDLE_NANOS = 1_000_000_000L
        private const val OUTPUT_IDLE_WAIT_US = 20_000L
        private const val OUTPUT_ACTIVE_WAIT_US = 10_000L
        const val PACKET_TYPE_CONFIG = 0
        const val PACKET_TYPE_FRAME = 1
        // Only one video endpoint in the process, including Activity replacement.
        private val receiverOwner = Mutex()
        private val mirrorPause = MirrorVideoPauseGate()

        private fun stockTb3(model: String, sdk: Int): Boolean =
            model == "Lenovo TB3-730X" && sdk == 23

        internal fun legacyAvcDecoder(model: String, sdk: Int, tier: Int, role: HostDisplayRole): String? {
            val galaxyS3 = model == "GT-I9300" && sdk <= 28
            // On the stock TB3 the MediaTek decoder holds eight or more VAAPI pictures.
            // Start the native desktop on Google's decoder and retain hardware at tier 1.
            val tb3Extended = stockTb3(model, sdk) && tier == 0 && role == HostDisplayRole.EXTENDED
            return "OMX.google.h264.decoder".takeIf { galaxyS3 || tb3Extended }
        }

        internal fun decoderOutputWaitUs(
            queued: Int, firstQueuedNanos: Long, now: Long, codec2Avc: Boolean = false,
            eligibleEmptySinceNanos: Long = 0L,
        ): Long {
            if (queued == 0) {
                if (eligibleEmptySinceNanos != 0L && now - eligibleEmptySinceNanos >= OUTPUT_LONG_IDLE_NANOS) {
                    return OUTPUT_LONG_IDLE_WAIT_US
                }
                return if (codec2Avc) OUTPUT_CODEC2_EMPTY_QUEUE_WAIT_US else OUTPUT_IDLE_WAIT_US
            }
            if (firstQueuedNanos == 0L) return OUTPUT_ACTIVE_WAIT_US
            // The first queued frame is the earliest possible watchdog start.
            // Some software decoders get extra time from the fourth frame.
            val elapsed = now - firstQueuedNanos
            if (elapsed <= DECODER_STALL_NANOS - OUTPUT_IDLE_WAIT_US * 1_000) return OUTPUT_IDLE_WAIT_US
            // Once the first deadline has passed, a sparse stream cannot
            // trip the watchdog until queueing the fourth frame. That input
            // already checks for a stall, or starts the software grace period.
            if (queued < OUTPUT_STALL_MIN_FRAMES && elapsed > DECODER_STALL_NANOS) return OUTPUT_IDLE_WAIT_US
            return OUTPUT_ACTIVE_WAIT_US
        }

        internal fun supportsLegacyAvcLongIdleWait(mimeType: String, codecName: String): Boolean =
            mimeType == MIME_TYPE && codecName == "OMX.qcom.video.decoder.avc"

        internal suspend fun awaitLegacyDisplayRole(
            model: String, sdk: Int, mimeType: String, tier: Int, role: StateFlow<HostDisplayRole>,
        ) {
            if (mimeType == MIME_TYPE && tier == 0 && role.value == HostDisplayRole.UNKNOWN && stockTb3(model, sdk)) {
                // Allow one control reconnect plus the usual handshake grace.
                // The old role can be invalid even when the host token is unchanged.
                withTimeoutOrNull(TouchCapture.RECONNECT_DELAY_MS + RETRY_DELAY_MS) {
                    role.first { it != HostDisplayRole.UNKNOWN }
                }
            }
        }

        internal suspend fun <T> waitForSurfaceRetry(surfaces: Flow<T>, attempted: T) {
            withTimeoutOrNull(RETRY_DELAY_MS) { surfaces.first { it !== attempted } }
        }

        /** type byte + 4-byte big-endian sequence number */
        const val FRAME_HEADER_SIZE = 5

        /** Presentation timestamp step per frame, see ptsFor(). */
        const val PTS_STEP_US = 10_000L

    }

    private var socket: Socket? = null
    private var streamingSocket: Socket? = null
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
    internal var onFrameRendered: FramePresentationListener? = null
    /** A decoded picture whose output buffer was released without presentation. */
    internal var onFrameHeld: FrameSequenceListener? = null
    internal var onFrameReleased: FrameSequenceListener? = null
    var onOledFilterUnavailable: (() -> Unit)? = null

    /** First presented frame of a decoder, tagged with the owning start() run. */
    var onFirstFrameRendered: ((run: Long) -> Unit)? = null
    private var runEpoch = 0L

    /// Which bitstream the host is sending. Set from the host's greeting
    /// before the stream starts; the frames carry nothing that says which
    /// codec they are, so guessing wrong means a decoder that never outputs.
    @Volatile var mimeType: String = MIME_TYPE

    /// Session token; written as the first 64 bytes on the socket. The host
    /// sends nothing until it has seen it.
    @Volatile var token: String? = null

    private var frameCallbackThread: HandlerThread? = null

    // Only the coroutine holding receiverOwner uses these arrays, including
    // across stop/start during a mirror switch. Oversized packets use an
    // attempt-local array so they cannot grow the retained scratch space.
    private val sizeHeader = ByteArray(4)
    private val receivePacketBuffer by lazy(LazyThreadSafetyMode.NONE) { ByteArray(512 * 1024) }
    private val readAheadBuffer by lazy(LazyThreadSafetyMode.NONE) { ByteArray(4 * 1024) }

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
     * 0 = the preferred decoder with low-latency hints, 1 = the device default
     * without the hints (they are exactly the kind of thing a decoder can
     * accept and then misbehave on), 2 = Android's software decoder, which is
     * slow at tablet resolutions but decodes anything. Two stalls at a tier
     * move to the next; a picture that is late beats no picture, and which
     * tier finally works says where the fault is.
     */
    @Volatile private var decoderTier = 0
    private val hostDisplayRole = MutableStateFlow(HostDisplayRole.UNKNOWN)

    internal fun updateHostDisplayRole(role: HostDisplayRole) {
        hostDisplayRole.value = role
    }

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

    // SurfaceHolder may reuse its Surface object after destruction. A new
    // publication must stay distinct even if the native handle and size match.
    private class VideoSurface(val surface: Surface, val size: VideoSurfaceSize)

    private val pendingSurface = MutableStateFlow<VideoSurface?>(null)
    private var oledBlack = false
    private var oledFilterUnavailable = false
    private val needsOledFilter get() = oledBlack && !oledFilterUnavailable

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
        val holder = surfaceView.holder
        val surface = holder.surface
        if (surface == null || !surface.isValid) {
            Log.w(TAG, "Surface not ready yet")
            return
        }
        // Read the holder's mutable frame on the SurfaceView's callback thread.
        val frame = holder.surfaceFrame
        val size = VideoSurfaceSize(frame.width(), frame.height())
        val previous = pendingSurface.value
        if (previous != null && previous.surface === surface && previous.size == size) return
        pendingSurface.value = VideoSurface(surface, size)
        Log.i(TAG, "Surface stored, ready for codec setup")
    }

    @Synchronized
    fun onSurfaceDestroyed() {
        pendingSurface.value = null
        codecAlive = false
        retryImmediately = false
        socket?.close()
    }

    @Synchronized
    fun setOledBlack(enabled: Boolean) {
        if (oledBlack == enabled) return
        oledBlack = enabled
        oledFilterUnavailable = false
        if (isRunning) {
            codecAlive = false
            retryImmediately = true
            socket?.close()
        }
    }

    @Synchronized
    private fun failOledFilter(connection: Socket, error: Exception) {
        if (socket !== connection || connection.isClosed || !isRunning || !needsOledFilter) return
        oledFilterUnavailable = true
        codecAlive = false
        retryImmediately = true
        connection.close()
        Log.w(TAG, "OLED video filter unavailable, using direct video", error)
        onOledFilterUnavailable?.invoke()
    }

    private fun setupCodec(surface: Surface, timings: FrameTimings, oled: OledVideoRenderer?): Boolean {
        val setupStartedNanos = System.nanoTime()
        var created: MediaCodec? = null
        try {
            val width = formatWidth
            val height = formatHeight
            val fps = streamFps
            val format = MediaFormat.createVideoFormat(mimeType, width, height)
            // Follow the stream's real frame rate rather than a hardcoded
            // guess: telling the decoder 90 when the host sends 60 skews its
            // internal pacing and power/clock decisions.
            format.setInteger(MediaFormat.KEY_FRAME_RATE, fps)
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

            val legacyDecoder = if (mimeType == MIME_TYPE) {
                legacyAvcDecoder(Build.MODEL, Build.VERSION.SDK_INT, decoderTier, hostDisplayRole.value)
            } else null
            val createStartedNanos = System.nanoTime()
            val codec = try {
                when {
                    legacyDecoder != null -> MediaCodec.createByCodecName(legacyDecoder)
                    decoderTier >= 2 -> MediaCodec.createByCodecName(softwareDecoderName())
                    else -> MediaCodec.createDecoderByType(mimeType)
                }
            } catch (e: Exception) {
                Log.w(TAG, "Software decoder unavailable, using the device default", e)
                MediaCodec.createDecoderByType(mimeType)
            }
            val createdNanos = System.nanoTime()
            created = codec

            if (decoderTier == 0) {
                val capabilities = codec.codecInfo.getCapabilitiesForType(mimeType)
                // Some decoders reject configure() when asked for an unsupported mode.
                if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R &&
                    capabilities.isFeatureSupported(CodecCapabilities.FEATURE_LowLatency)
                ) {
                    format.setInteger(MediaFormat.KEY_LOW_LATENCY, 1)
                }
                // Keep catch-up headroom where the decoder supports it at this
                // size. A legacy Qualcomm decoder may accept configure() and
                // then fail on its first buffer if the operating rate is too high.
                // Fast HEVC panels can still benefit from a nominal hint
                // when the decoder reports no full-resolution 2x headroom.
                val rates = if (mimeType == MIME_TYPE_HEVC && fps >= 120) {
                    intArrayOf(fps * 2, fps)
                } else intArrayOf(fps * 2)
                val operatingRate = rates.firstOrNull {
                    capabilities.videoCapabilities?.areSizeAndRateSupported(width, height, it.toDouble()) == true
                }
                if (operatingRate != null) {
                    format.setInteger(MediaFormat.KEY_OPERATING_RATE, operatingRate)
                }
                try {
                    format.setInteger("vendor.qti-ext-dec-low-latency.enable", 1)
                } catch (_: Exception) {}
            } else {
                Log.w(TAG, "Configuring decoder without low-latency hints")
            }
            softwareAvc = codec.name == "c2.android.avc.decoder"
            softwareStartupWatchNanos = if (softwareAvc) 0L else null
            val rateHint = if (format.containsKey(MediaFormat.KEY_OPERATING_RATE)) {
                ", operating rate ${format.getInteger(MediaFormat.KEY_OPERATING_RATE)}"
            } else ""
            Log.i(TAG, "Decoder ${codec.name} for $mimeType, tier $decoderTier$rateHint")
            val configureStartedNanos = System.nanoTime()
            codec.configure(format, surface, null, 0)
            val configuredNanos = System.nanoTime()
            codec.setVideoScalingMode(MediaCodec.VIDEO_SCALING_MODE_SCALE_TO_FIT)

            // Android can deliver this notification after the surface render.
            // The host's sequence number rides along as the media timestamp.
            var firstPresentation = true
            val callbackRun = runEpoch
            val presentationSample = FrameTimings.Sample(0)
            fun present(presentationTimeUs: Long, renderNanos: Long) {
                val callbackNanos = System.nanoTime()
                val seq = seqFromPts(presentationTimeUs)
                synchronized(this) {
                    if (!codecAlive || mediaCodec !== codec || runEpoch != callbackRun)
                        return
                    if (firstPresentation) {
                        firstPresentation = false
                        val stall = lastFailureNanos
                        lastFailureNanos = 0L
                        // Some codecs echo the synthetic PTS as renderNanos.
                        // Time the callback on the watchdog's monotonic clock.
                        val recovery = if (stall > 0) " stall_to_callback_ms=${(callbackNanos - stall) / 1_000_000}" else ""
                        val path = if (oled == null) "codec_render_ns=$renderNanos" else "path=oled_gl"
                        Log.i(TAG, "First presented seq=$seq callback_ns=$callbackNanos $path$recovery")
                        onFirstFrameRendered?.invoke(callbackRun)
                    }
                }
                // Sample every presented frame, including idle streams that
                // produce too few frames for subsampling to be reliable.
                val sample = timings.observed(seq, presentationTimeUs, renderNanos, callbackNanos, presentationSample)
                if (sample != null) timings.report(sample, callbackNanos)?.let { Log.i(TAG, it) }
                onFrameRendered?.onFrame(seq, sample)
            }
            if (oled == null) {
                val cbThread = HandlerThread("uscreen-frame-cb").apply { start() }
                frameCallbackThread = cbThread
                codec.setOnFrameRenderedListener({ _, pts, renderNanos -> present(pts, renderNanos) },
                    Handler(cbThread.looper))
            } else {
                // An EGL swap queues a frame for composition. It supplies no
                // hardware display timestamp, so only send the acknowledgement.
                oled.onPresented = OledVideoRenderer.PresentationListener { timestamp -> present(timestamp / 1000L, 0L) }
            }

            val startCallNanos = System.nanoTime()
            codec.start()
            val startedNanos = System.nanoTime()
            mediaCodec = codec
            codecAlive = true
            startOutputThread(codec, timings, oled != null)
            Log.i(TAG, "Codec configured and started with surface" +
                " create_us=${(createdNanos - createStartedNanos) / 1000}" +
                " configure_us=${(configuredNanos - configureStartedNanos) / 1000}" +
                " start_us=${(startedNanos - startCallNanos) / 1000}" +
                " setup_us=${(startedNanos - setupStartedNanos) / 1000}")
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
            // asking for the refused configuration again forever. Without
            // this fallback the app stayed on "Waiting for the host"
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
    private fun startOutputThread(codec: MediaCodec, timings: FrameTimings, oled: Boolean) {
        val codecName = codec.name
        val codec2Avc = mimeType == MIME_TYPE && codecName.startsWith("c2.")
        val canWaitLongIdle = codec2Avc || supportsLegacyAvcLongIdleWait(mimeType, codecName)
        outputThread = Thread({
            val info = MediaCodec.BufferInfo()
            var emptySinceNanos = 0L
            while (codecAlive && mediaCodec === codec) {
                try {
                    // A ready buffer ends the wait immediately. Keep the
                    // shorter wait only when the watchdog could become due.
                    // Sample time before the count so a later input that
                    // arms the watchdog checks at least as recent a time.
                    val now = System.nanoTime()
                    val queued = queuedSinceOutput.get()
                    if (canWaitLongIdle && queued == 0) {
                        if (emptySinceNanos == 0L) emptySinceNanos = now
                    } else {
                        emptySinceNanos = 0L
                    }
                    val timeoutUs = decoderOutputWaitUs(queued, firstQueuedNanos, now, codec2Avc, emptySinceNanos)
                    val index = codec.dequeueOutputBuffer(info, timeoutUs)
                    if (index >= 0) {
                        emptySinceNanos = 0L
                        val seq = seqFromPts(info.presentationTimeUs)
                        if (!renderOutput(codec, index, seq, info.flags, timings, oled)) break
                    } else if (index == MediaCodec.INFO_OUTPUT_FORMAT_CHANGED) {
                        emptySinceNanos = 0L
                        Log.i(TAG, "Decoder output format: ${codec.outputFormat}")
                    } else if (index == MediaCodec.INFO_TRY_AGAIN_LATER &&
                        queuedSinceOutput.get() >= OUTPUT_STALL_MIN_FRAMES
                    ) {
                        // The receive coroutine may be blocked on the socket.
                        checkOutputStall(codec, System.nanoTime())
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
    private fun renderOutput(
        codec: MediaCodec, index: Int, seq: Int, flags: Int, timings: FrameTimings, oled: Boolean,
    ): Boolean {
        // surfaceDestroyed() must have exclusive access before it returns.
        if (!codecAlive || mediaCodec !== codec || pendingSurface.value == null) return false
        if (flags and MediaCodec.BUFFER_FLAG_CODEC_CONFIG != 0) {
            // Return setup data to the codec without signalling picture progress.
            codec.releaseOutputBuffer(index, false)
            return true
        }
        // The codec PTS still identifies the frame. Give SurfaceView the
        // current time so it can select the newest output when several
        // decoded frames arrive within one refresh interval.
        val displayTime = System.nanoTime()
        val held = !timings.releasing(seq, displayTime)
        if (held) {
            codec.releaseOutputBuffer(index, false)
        } else {
            // SurfaceTexture echoes the timestamp, so the GPU can identify the
            // frame it actually submitted even when it skipped an older buffer.
            codec.releaseOutputBuffer(index, if (oled) ptsFor(seq) * 1000L else displayTime)
        }
        softwareStartupWatchNanos = null
        queuedSinceOutput.set(0)
        if (++outputsSinceStall >= STABLE_OUTPUT_FRAMES) outputStalls = 0
        if (held) {
            onFrameHeld?.onFrame(seq)
        } else {
            onFrameReleased?.onFrame(seq)
            frameCounter.incrementAndGet()
            if (outputsSinceStall <= 2) Log.i(TAG, "Rendered output frame #$outputsSinceStall")
        }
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
            if (isRunning || mirrorPause.isPaused) return
            isRunning = true
            runEpoch++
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

    /** Replace only the video owner; the Activity's surface and control channel survive. */
    @Synchronized
    fun restartForMirror(): Long? {
        if (mirrorPause.isPaused || !isRunning || pendingSurface.value?.surface?.isValid != true) return null
        stop()
        start()
        return runEpoch
    }

    @Synchronized
    fun pauseForMirror(ticket: Long): Boolean {
        // An open attempt without a decoded packet may still be waiting
        // in adbd's listener backlog. Such a switch needs the cold path.
        val current = socket ?: return false
        if (!isRunning || current !== streamingSocket || current.isClosed ||
            !mirrorPause.pause(ticket)) return false
        stop()
        // The host can replace the forward while this receiver releases its
        // decoder and renderer. Resume still takes receiverOwner before it
        // opens a socket, and the pause ticket also blocks Activity restarts.
        return current.isClosed && mirrorPause.owns(ticket)
    }

    @Synchronized
    fun resumeForMirror(ticket: Long, startVideo: Boolean): Long? {
        if (startVideo && pendingSurface.value?.surface?.isValid != true) return null
        if (!mirrorPause.resume(ticket)) return null
        if (startVideo) start()
        return runEpoch
    }

    private suspend fun connectAndReceive() {
        val owner = currentCoroutineContext()
        var openMirrorAhead = true
        while (owner.isActive && isRunning && !mirrorPause.isPaused) {
            awaitLegacyDisplayRole(Build.MODEL, Build.VERSION.SDK_INT, mimeType, decoderTier, hostDisplayRole)
            val attemptedSurface = pendingSurface.filterNotNull().first()
            val window = attemptedSurface.surface
            // Prompt ACKs help the direct ADB reads used before Android 9.
            val connection = if (Build.VERSION.SDK_INT < Build.VERSION_CODES.P) {
                LoopbackQuickAckSocket()
            } else {
                Socket()
            }
            val tierBeforeSetup = decoderTier
            val retryWithoutDelay: Boolean
            var retrySetup = false
            var oled: OledVideoRenderer? = null
            try {
                val timings = FrameTimings()
                val filtered = synchronized(this) {
                    if (!isRunning || !owner.isActive || mirrorPause.isPaused) return
                    socket = connection
                    needsOledFilter
                }
                val output = if (filtered) {
                    val renderer = OledVideoRenderer(
                        window,
                        windowSize = { pendingSurface.value?.takeIf { it.surface === window }?.size },
                    ) { error -> failOledFilter(connection, error) }
                    oled = renderer
                    try {
                        withTimeoutOrNull(2500) { renderer.start() }
                            ?: error("Timed out opening the OLED display surface")
                    } catch (cancelled: CancellationException) {
                        throw cancelled
                    } catch (error: Exception) {
                        failOledFilter(connection, error)
                        continue
                    }
                } else window
                fun outputIsCurrent() = socket === connection && pendingSurface.value?.surface === window &&
                    window.isValid && filtered == needsOledFilter && output.isValid

                // A mirror can ask the host for its first keyframe while the
                // decoder configures. A normal viewer can cause a VAAPI
                // restart, so it and decoder fallback tiers wait for setup.
                val mirrorToken = token?.takeIf { it.length == 64 && openMirrorAhead &&
                    tierBeforeSetup == 0 && confirmedMirror() }
                val openedAhead = if (mirrorToken != null && synchronized(this) {
                        owner.isActive && isRunning && !mirrorPause.isPaused &&
                            !connection.isClosed && outputIsCurrent()
                    }) {
                    try {
                        openVideoConnection(connection, mirrorToken)
                    } catch (error: IOException) {
                        // Keep decoder-first for this run after a real connection
                        // error. Let a replacement surface try the overlap again.
                        if (synchronized(this) { owner.isActive && isRunning && outputIsCurrent() }) {
                            openMirrorAhead = false
                            Log.i(TAG, "Early mirror connection ended: ${error.message}")
                        }
                        continue
                    }
                } else null
                val codec = synchronized(this) {
                    if (!isRunning || !owner.isActive) return
                    if (!mirrorPause.isPaused && !connection.isClosed && outputIsCurrent() && setupCodec(output, timings, oled)
                    ) mediaCodec else null
                }
                if (codec == null) {
                    // A rejected configuration can advance the decoder tier.
                    // Trying that different tier is bounded by the fallback ladder.
                    val sameWindow = synchronized(this) {
                        pendingSurface.value?.surface === window && filtered == needsOledFilter && !connection.isClosed
                    }
                    if (filtered && sameWindow && window.isValid && decoderTier == tierBeforeSetup) {
                        failOledFilter(connection, IllegalStateException("Decoder refused the OLED display surface"))
                    } else {
                        retrySetup = decoderTier == tierBeforeSetup && !connection.isClosed
                    }
                    continue
                }

                // With another viewer, VAAPI keeps running. Each idle frame
                // takes 200 ms and an IDR can be two GOPs apart (12 s at 30).
                val idleIdrMs = 2 * streamFps.coerceIn(1, Prefs.MAX_FPS) * 200
                val startupTimeoutMs = STREAM_TIMEOUT_MS + if (mimeType == MIME_TYPE) idleIdrMs else 0
                val connectedNanos = openedAhead ?: openVideoConnection(connection, token)
                (connection as? LoopbackQuickAckSocket)?.enableQuickAck()
                val socketInput = connection.getInputStream()
                // Older measured runtimes lost more time copying than they
                // gained by combining the header and payload reads.
                val readAhead = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
                    VideoReadAhead(socketInput, readAheadBuffer)
                } else null
                val inputStream = readAhead ?: socketInput
                val startupDeadline = System.nanoTime() + startupTimeoutMs * 1_000_000L

                var packetScratch: ByteArray? = null
                var firstFrame = true
                val startupSync = VideoStartupSync(hevc = mimeType == MIME_TYPE_HEVC)

                receiveLoop@ while (owner.isActive && isRunning && codecAlive) {
                    val deadline = if (firstFrame) startupDeadline else null
                    readExact(connection, inputStream, sizeHeader, sizeHeader.size, deadline)

                    val frameSize = ((sizeHeader[0].toInt() and 0xFF) shl 24) or
                            ((sizeHeader[1].toInt() and 0xFF) shl 16) or
                            ((sizeHeader[2].toInt() and 0xFF) shl 8) or
                            (sizeHeader[3].toInt() and 0xFF)

                    if (frameSize <= 1 || frameSize > MAX_FRAME_SIZE + 1) {
                        Log.w(TAG, "Invalid packet size: $frameSize, reconnecting")
                        break // Reconnect
                    }
                    readAhead?.packetSizeKnown(frameSize)

                    val bufferedOffset = readAhead?.takeBufferedPacket(frameSize) ?: -1
                    val packetStart = bufferedOffset.coerceAtLeast(0)
                    val packetEnd = packetStart + frameSize
                    val packetBuf = if (bufferedOffset >= 0) {
                        // The receive owner copies these bytes into the codec
                        // before the next socket read can reuse the buffer.
                        if (deadline != null && deadline - System.nanoTime() <= 0) {
                            throw SocketTimeoutException("Video stream startup timed out")
                        }
                        readAheadBuffer
                    } else {
                        val scratch = packetScratch ?: receivePacketBuffer
                        val buffer = if (scratch.size < frameSize) ByteArray(frameSize + frameSize / 2) else scratch
                        packetScratch = buffer
                        readExact(connection, inputStream, buffer, frameSize, deadline)
                        buffer
                    }
                    val arrivalNanos = System.nanoTime()
                    byteCounter.addAndGet(frameSize.toLong())

                    val packetType = packetBuf[packetStart].toInt() and 0xFF
                    when (packetType) {
                        PACKET_TYPE_CONFIG -> {
                            val payloadStart = packetStart + 1
                            val payloadSize = frameSize - 1
                            val startupTiming = if (firstFrame) {
                                " open_to_config_us=${(arrivalNanos - connectedNanos) / 1000}"
                            } else ""
                            Log.i(TAG, "Received codec config: ${payloadSize}B$startupTiming")
                            if (firstFrame) {
                                startupSync.observeConfiguration(packetBuf, payloadStart, packetEnd)
                            }
                            if (!feedDecoder(codec, packetBuf, payloadStart, payloadSize, true, 0L)) break@receiveLoop
                        }
                        PACKET_TYPE_FRAME -> {
                            if (frameSize <= FRAME_HEADER_SIZE) {
                                Log.w(TAG, "Truncated frame packet: $frameSize, reconnecting")
                                break@receiveLoop
                            }
                            // 4-byte big-endian sequence number after the type
                            // byte, carried through the decoder as the
                            // presentation timestamp and echoed to the host.
                            val seq = ((packetBuf[packetStart + 1].toInt() and 0xFF) shl 24) or
                                    ((packetBuf[packetStart + 2].toInt() and 0xFF) shl 16) or
                                    ((packetBuf[packetStart + 3].toInt() and 0xFF) shl 8) or
                                    (packetBuf[packetStart + 4].toInt() and 0xFF)
                            val codedStart = packetStart + FRAME_HEADER_SIZE
                            val payloadStart = if (mimeType == MIME_TYPE) {
                                AvcStillFrame.strip(packetBuf, codedStart, packetEnd)
                            } else codedStart
                            if (firstFrame) {
                                if (!startupSync.acceptsFirstPicture(packetBuf, payloadStart, packetEnd)) {
                                    continue@receiveLoop
                                }
                                val waitMs = (System.nanoTime() - connectedNanos) / 1_000_000
                                Log.i(TAG, "First stream frame seq=$seq wait_ms=$waitMs bytes=${packetEnd - payloadStart}")
                            }
                            timings.arrived(seq, arrivalNanos, holdPresentation = payloadStart != codedStart)
                            val queued = feedDecoder(
                                codec, packetBuf, payloadStart,
                                packetEnd - payloadStart, false,
                                ptsFor(seq)
                            )
                            if (!queued) break@receiveLoop
                            if (firstFrame) {
                                synchronized(this) {
                                    if (socket === connection && isRunning) streamingSocket = connection
                                }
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
                oled?.close()
                if (retrySetup && !retryWithoutDelay && owner.isActive) {
                    waitForSurfaceRetry(pendingSurface, attemptedSurface)
                }
            }
            if (owner.isActive && isRunning) {
                onDisconnected?.invoke()
                if (!retryWithoutDelay) waitForSurfaceRetry(pendingSurface, attemptedSurface)
            }
        }
    }

    private fun openVideoConnection(connection: Socket, credential: String?): Long {
        connection.tcpNoDelay = true
        connection.receiveBufferSize = 128 * 1024
        val connectStartedNanos = System.nanoTime()
        connection.connect(InetSocketAddress(HOST, PORT))
        val socketConnectedNanos = System.nanoTime()
        credential?.let {
            connection.getOutputStream().apply {
                write(it.toByteArray(Charsets.US_ASCII))
                flush()
            }
        }
        val connectedNanos = System.nanoTime()
        Log.i(TAG, "Connected to video stream" +
            " tcp_connect_us=${(socketConnectedNanos - connectStartedNanos) / 1000}" +
            " token_submit_us=${(connectedNanos - socketConnectedNanos) / 1000}")
        return connectedNanos
    }

    @Synchronized
    private fun finishAttempt(): Boolean {
        codecAlive = false
        socket = null
        streamingSocket = null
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
        if (queued < OUTPUT_STALL_MIN_FRAMES) return
        if (queued == OUTPUT_STALL_MIN_FRAMES && softwareStartupWatchNanos != null) {
            softwareStartupWatchNanos = now
        }
        checkOutputStall(codec, now)
    }

    @Synchronized
    private fun checkOutputStall(codec: MediaCodec, now: Long) {
        if (!codecAlive || mediaCodec !== codec) return
        val queued = queuedSinceOutput.get()
        if (queued < OUTPUT_STALL_MIN_FRAMES) return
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
        try {
            while (offset < length) {
                if (deadlineNanos != null) {
                    // SO_TIMEOUT applies to one read. Recompute it even after a
                    // partial read so incoming bytes cannot extend the AVC sync budget.
                    val remaining = deadlineNanos - System.nanoTime()
                    if (remaining <= 0) throw SocketTimeoutException("Video stream startup timed out")
                    connection.soTimeout = ((remaining + 999_999L) / 1_000_000L).toInt()
                }
                val read = stream.read(buffer, offset, length - offset)
                if (read < 0) throw EOFException("Stream closed")
                offset += read
            }
        } catch (error: IOException) {
            if (error is EOFException || error is SocketException) retryAfterTransportLoss(connection)
            throw error
        }
    }

    @Synchronized
    private fun retryAfterTransportLoss(connection: Socket) {
        // A replacement earns a fast retry only after it has decoded a
        // stable stream itself. A listener that closes during startup backs off.
        if (isRunning && codecAlive && socket === connection && streamingSocket === connection &&
            outputsSinceStall >= STABLE_OUTPUT_FRAMES
        ) {
            retryImmediately = true
        }
    }

    fun getFps(): Float = currentFps
    fun getMbps(): Float = currentMbps

    @Synchronized
    fun stop() {
        isRunning = false
        codecAlive = false
        streamingSocket = null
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
