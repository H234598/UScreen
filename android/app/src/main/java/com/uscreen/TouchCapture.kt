package com.uscreen

import android.util.Log
import android.view.InputDevice
import android.view.MotionEvent
import android.view.SurfaceView
import kotlin.math.atan2
import kotlin.math.cos
import kotlin.math.sin
import kotlinx.coroutines.*
import okhttp3.*
import org.json.JSONObject
import java.net.InetAddress
import java.net.Socket
import java.net.SocketException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import javax.net.SocketFactory

internal enum class ExternalInputState { DISCONNECTED, UNSUPPORTED, IDLE, STARTING, READY, FAILED }
internal enum class HostDisplayRole {
    UNKNOWN, MIRROR, EXTENDED, GRAPHICS;

    fun managedRole(): DisplayRoleRequest.Role? = when (this) {
        UNKNOWN -> null
        MIRROR -> DisplayRoleRequest.Role.MIRROR
        EXTENDED, GRAPHICS -> DisplayRoleRequest.Role.EXTENDED
    }

    companion object {
        fun fromHost(mirror: Boolean, penOnly: Boolean?) = when {
            mirror -> MIRROR
            penOnly == true -> GRAPHICS
            penOnly == false -> EXTENDED
            else -> UNKNOWN
        }
    }
}

internal data class HostControls(
    val mirror: Boolean = false,
    val switchMirror: Boolean = false,
    val text: Boolean = false,
    val mirrorPicker: Boolean = false,
    val textMonitorPicker: Boolean = false,
    val displayStandby: Boolean = false,
    val previewDecoderOutput: Boolean = false,
    val displayRole: HostDisplayRole = HostDisplayRole.UNKNOWN,
)

internal data class MirrorMonitors(val available: List<Int>, val selected: Int?)
internal data class TextMonitors(val available: List<String>, val selected: String?)

internal fun renderedAcknowledgement(seq: Int, timing: FrameTimings.Sample?, presented: Boolean): String =
    buildString(128) {
        append("{\"type\":\"rendered\",\"seq\":")
        // The host sequence is a wrapping u32 even though the tablet uses Int.
        append(seq.toLong() and 0xFFFFFFFFL)
        if (!presented) {
            append(",\"presented\":false,\"decode_us\":-1")
        } else if (timing != null) {
            // Older hosts understand decode_us without the optional timing fields.
            append(",\"decode_us\":").append(timing.acknowledgementUs)
            if (timing.decodeUs != NO_FRAME_TIMING_US)
                append(",\"release_us\":").append(timing.decodeUs)
            if (timing.arrivalToCodecTimestampUs != NO_FRAME_TIMING_US)
                append(",\"surface_us\":").append(timing.arrivalToCodecTimestampUs)
        }
        append('}')
    }

class TouchCapture internal constructor(
    private val roleEpoch: DisplayRoleEpoch? = null,
    private val roleOwner: Any = Any(),
) {
    companion object {
        const val TAG = "UScreenTouch"
        const val WS_URL = "ws://127.0.0.1:8891"
        // MotionEvent.TOOL_TYPE_PALM is @hide, so it has to be spelled out;
        // it is 5 in AOSP (0 unknown, 1 finger, 2 stylus, 3 mouse, 4 eraser,
        // 5 palm). It was 6 here until 1.2.5, so no palm was ever filtered.
        private const val TOOL_TYPE_PALM = 5
        const val RECONNECT_DELAY_MS = 2000L
        private val nextMirrorVideoTicket = AtomicLong()
    }

    @Volatile private var webSocket: WebSocket? = null
    @Volatile private var wantConnection = false
    @Volatile private var isConnected = false
    @Volatile var mediaAvailable = false
        private set
    @Volatile var mediaSpeakerAvailable = false
        private set
    var onMediaConnectionChanged: (() -> Unit)? = null
    @Volatile internal var externalInputState = ExternalInputState.DISCONNECTED
        private set
    internal var onExternalInputStateChanged: ((ExternalInputState) -> Unit)? = null
    private var externalInputSupported = false
    private var externalInputWanted = false
    private var externalInputRequest = 0
    @Volatile internal var hostControls = HostControls()
        private set
    internal var onHostControlsChanged: ((HostControls) -> Unit)? = null
    internal var onMirrorMonitors: ((MirrorMonitors) -> Unit)? = null
    internal var onMirrorMonitorUnavailable: (() -> Unit)? = null
    internal var onTextMonitors: ((TextMonitors) -> Unit)? = null
    internal var onTextInputResult: ((Boolean) -> Unit)? = null
    @Volatile private var mirrorInput = false
    private val acceptsPointer get() = isConnected &&
        (!hostControls.mirror || (hostControls.switchMirror && mirrorInput))
    private var reconnectJob: Job? = null
    private var surfaceView: SurfaceView? = null
    private val hoverSurfaceLocation = IntArray(2)
    private enum class MirrorVideoPhase { PAUSING, PAUSED, STARTING }
    private data class MirrorVideoRequest(
        val socket: WebSocket, val request: Long, val ticket: Long, val phase: MirrorVideoPhase
    )
    private var pendingMirrorVideo: MirrorVideoRequest? = null
    /** Dispatched to the Activity; the ticket also binds its eventual reply to this socket. */
    internal var onMirrorVideoPause: ((Long) -> Unit)? = null
    internal var onMirrorVideoRestart: ((Long, Boolean) -> Unit)? = null

    /** Set from the host's greeting: it is using us as a graphics tablet for
     *  its own screen, so no video will arrive and none should be waited for. */
    @Volatile var isPenOnly = false
        private set
    var onModeKnown: ((penOnly: Boolean) -> Unit)? = null
    var onCodecKnown: ((codec: String) -> Unit)? = null
    /** The computer's fps and bitrate, on connect and whenever they change there. */
    var onSettingsKnown: ((fps: Int, bitrateKbps: Int, fpsChoice: Int?, globalAuto: Boolean) -> Unit)? = null

    /// Session token from the host, delivered as an intent extra when the
    /// daemon launches us over adb. Must be the first thing sent on the
    /// socket; without it the host closes the connection unanswered.
    @Volatile var token: String? = null

    /** Only unsent changes; guarded by this instance's monitor. */
    private var pendingConfig: JSONObject? = null
    private var pendingMode: JSONObject? = null

    /** Tablet's native landscape resolution, reported to the host on connect
     *  so the virtual display can match it automatically. */
    @Volatile private var nativeWidth = 0
    @Volatile private var nativeHeight = 0

    /** Physical panel size in millimetres, so the host can build an EDID that
     *  reports the true DPI and the desktop comes up at a sane scale. */
    @Volatile private var nativeWidthMm = 0
    @Volatile private var nativeHeightMm = 0
    @Volatile private var nativePanelFps = 0

    @JvmOverloads
    fun setNativeResolution(width: Int, height: Int, widthMm: Int = 0, heightMm: Int = 0, panelFps: Int = 0) {
        nativeWidth = width
        nativeHeight = height
        nativeWidthMm = widthMm
        nativeHeightMm = heightMm
        nativePanelFps = panelFps
    }

    private object ControlSocketFactory : SocketFactory() {
        override fun createSocket() = Socket().withoutSendDelay()
        override fun createSocket(host: String, port: Int) = Socket(host, port).withoutSendDelay()
        override fun createSocket(host: InetAddress, port: Int) = Socket(host, port).withoutSendDelay()
        override fun createSocket(host: String, port: Int, local: InetAddress?, localPort: Int) =
            Socket(host, port, local, localPort).withoutSendDelay()
        override fun createSocket(host: InetAddress, port: Int, local: InetAddress?, localPort: Int) =
            Socket(host, port, local, localPort).withoutSendDelay()

        private fun Socket.withoutSendDelay(): Socket = apply {
            try {
                tcpNoDelay = true
            } catch (e: SocketException) {
                Log.w(TAG, "Could not enable TCP_NODELAY on the control connection", e)
            }
        }
    }

    private val client = OkHttpClient.Builder()
        .socketFactory(ControlSocketFactory)
        .readTimeout(0, TimeUnit.SECONDS)
        .connectTimeout(5, TimeUnit.SECONDS)
        .build()

    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())

    private val wsListener = object : WebSocketListener() {
        override fun onOpen(webSocket: WebSocket, response: Response) {
            synchronized(this@TouchCapture) {
                if (!wantConnection || this@TouchCapture.webSocket !== webSocket) {
                    webSocket.cancel()
                    return
                }
                // Pipeline the native resolution so the host can prepare
                // capture early. Pending user changes wait for its greeting.
                token?.let { t ->
                    val auth = JSONObject().apply {
                        put("type", "auth")
                        put("token", t)
                        put("mirror_video_restart", true)
                        put("mirror_video_pause", true)
                        roleEpoch?.offer(roleOwner, webSocket)?.let { put("role_epoch", it) }
                    }
                    if (!sendControlMessage(webSocket, auth)) return
                } ?: Log.w(TAG, "No session token yet — the host will send one")
                if (nativeWidth > 0 && nativeHeight > 0) {
                    val res = JSONObject().apply {
                        put("type", "resolution")
                        put("width", nativeWidth)
                        put("height", nativeHeight)
                        if (nativeWidthMm > 0 && nativeHeightMm > 0) {
                            put("width_mm", nativeWidthMm)
                            put("height_mm", nativeHeightMm)
                        }
                        if (nativePanelFps > 0) put("panel_fps", nativePanelFps)
                    }
                    if (!sendControlMessage(webSocket, res)) return
                    Log.i(TAG, "Reported native resolution: ${nativeWidth}x${nativeHeight} " +
                            "(${nativeWidthMm}x${nativeHeightMm} mm)")
                }
            }
        }

        override fun onMessage(webSocket: WebSocket, text: String) {
            if (!wantConnection || this@TouchCapture.webSocket !== webSocket) return
            // The greeting establishes mirror mode before any video-restart
            // request can be accepted on this authenticated socket.
            try {
                val o = JSONObject(text)
                var mirrorTicket: Long? = null
                var mirrorAllowed = false
                var mirrorStatus = ""
                synchronized(this@TouchCapture) {
                    if (!wantConnection || this@TouchCapture.webSocket !== webSocket) return
                    val status = o.optString("status")
                    if (status == "connected") {
                        if (!isConnected) {
                            sendPendingConfig(webSocket)
                            if (this@TouchCapture.webSocket !== webSocket) return
                            sendPendingMode(webSocket)
                            if (this@TouchCapture.webSocket !== webSocket) return
                            isConnected = true
                            val mirror = o.optBoolean("mirror") || (o.optBoolean("media_speaker") && !o.optBoolean("media"))
                            hostControls = HostControls(
                                mirror = mirror,
                                switchMirror = o.optBoolean("mirror_control"),
                                text = o.optBoolean("text_input"),
                                mirrorPicker = o.optBoolean("mirror_monitor_picker"),
                                textMonitorPicker = o.optBoolean("text_monitor_picker"),
                                displayStandby = o.optBoolean("display_standby"),
                                previewDecoderOutput = o.optBoolean("preview_decoder_output"),
                                displayRole = HostDisplayRole.fromHost(mirror, o.opt("pen_only") as? Boolean),
                            )
                            if (hostControls.switchMirror) sendMirrorInput(webSocket)
                            if (this@TouchCapture.webSocket !== webSocket) return
                            roleEpoch?.accept(roleOwner, webSocket, hostControls.displayRole.managedRole())
                            onHostControlsChanged?.invoke(hostControls)
                            externalInputSupported = o.optBoolean("external_input")
                            updateExternalInput(webSocket)
                            if (this@TouchCapture.webSocket !== webSocket) return
                            Log.i(TAG, "Connected")
                        }
                        setMediaAvailable(o.optBoolean("media"), o.optBoolean("media_speaker"))
                    } else if (!isConnected) {
                        return
                    } else if (status == "external_input") {
                        if (externalInputWanted && externalInputState == ExternalInputState.STARTING &&
                            o.optInt("request") == externalInputRequest) {
                            setExternalInputState(if (o.optBoolean("ready")) ExternalInputState.READY else ExternalInputState.FAILED)
                        }
                        return
                    } else if (status == "text_input") {
                        onTextInputResult?.invoke(o.optBoolean("ready"))
                        return
                    } else if (status == "mirror_monitors") {
                        val monitors = o.optJSONArray("monitors") ?: return
                        val available = List(monitors.length()) { monitors.optInt(it) }.filter { it > 0 }
                        val selected = o.optInt("selected").takeIf { it in available }
                        onMirrorMonitors?.invoke(MirrorMonitors(available, selected))
                        return
                    } else if (status == "mirror_monitor_unavailable" || status == "text_monitor_unavailable") {
                        onMirrorMonitorUnavailable?.invoke()
                        return
                    } else if (status == "text_monitors") {
                        val monitors = o.optJSONArray("monitors") ?: return
                        val available = List(monitors.length()) { monitors.optString(it) }.filter { it.isNotBlank() }
                        val selected = if (o.isNull("selected")) null else o.optString("selected").ifBlank { null }
                        onTextMonitors?.invoke(TextMonitors(available, selected))
                        return
                    } else if (status == "mirror_video_pause" || status == "mirror_video_resume" ||
                        status == "mirror_video_restart") {
                        val request = o.opt("request")
                        if (request !is Int && request !is Long) return
                        val number = (request as Number).toLong()
                        if (number < 0) return
                        val pending = pendingMirrorVideo
                        val next = if (status == "mirror_video_resume") {
                            if (pending?.phase != MirrorVideoPhase.PAUSED || pending.socket !== webSocket ||
                                pending.request != number) return
                            pending.copy(phase = MirrorVideoPhase.STARTING)
                        } else {
                            if (pending != null) return
                            val phase = if (status == "mirror_video_pause") MirrorVideoPhase.PAUSING
                                        else MirrorVideoPhase.STARTING
                            MirrorVideoRequest(webSocket, number, nextMirrorVideoTicket.incrementAndGet(), phase)
                        }
                        pendingMirrorVideo = next
                        mirrorTicket = next.ticket
                        mirrorStatus = status
                        mirrorAllowed = hostControls.mirror && hostControls.switchMirror
                    }
                }
                mirrorTicket?.let { ticket ->
                    val pause = mirrorStatus == "mirror_video_pause"
                    try {
                        val dispatched = if (!mirrorAllowed) false else if (pause) {
                            onMirrorVideoPause?.invoke(ticket) != null
                        } else {
                            onMirrorVideoRestart?.invoke(ticket, mirrorStatus == "mirror_video_resume") != null
                        }
                        if (!dispatched) {
                            if (pause) sendMirrorVideoPaused(ticket, false)
                            else sendMirrorVideoReady(ticket, false)
                        }
                    } catch (error: Exception) {
                        Log.w(TAG, "Mirror video request could not be dispatched", error)
                        if (pause) sendMirrorVideoPaused(ticket, false)
                        else sendMirrorVideoReady(ticket, false)
                    }
                    return
                }
                if (o.has("codec")) {
                    onCodecKnown?.invoke(o.getString("codec"))
                }
                if (o.has("fps") && o.has("bitrate_kbps")) {
                    onSettingsKnown?.invoke(
                        o.getInt("fps"), o.getInt("bitrate_kbps"),
                        o.optInt("fps_choice", -1).takeIf { it >= 0 },
                        o.optBoolean("fps_global_auto", false),
                    )
                }
                if (o.has("pen_only")) {
                    val pen = o.getBoolean("pen_only")
                    synchronized(this@TouchCapture) {
                        if (!isConnected || this@TouchCapture.webSocket !== webSocket) return
                        if (pen != isPenOnly) {
                            isPenOnly = pen
                            Log.i(TAG, "Host mode: ${if (pen) "pen-only" else "display"}")
                        }
                        val displayRole = HostDisplayRole.fromHost(hostControls.mirror, pen)
                        roleEpoch?.accept(roleOwner, webSocket, displayRole.managedRole())
                        updateDisplayRole(displayRole)
                        onModeKnown?.invoke(pen)
                    }
                }
            } catch (_: Exception) {}
        }

        override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
            roleEpoch?.disconnect(roleOwner, webSocket)
            webSocket.close(1000, null)
        }

        override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
            connectionLost(webSocket)
        }

        override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
            Log.w(TAG, "Connection failed: ${t.message}")
            connectionLost(webSocket)
        }
    }

    // The video surface handles touch and arms relative mouse capture separately.
    @android.annotation.SuppressLint("ClickableViewAccessibility")
    fun setSurfaceView(sv: SurfaceView, onMouseClick: (MotionEvent) -> Boolean = { false }) {
        surfaceView = sv

        sv.setOnTouchListener { view, event ->
            if (event.isFromSource(InputDevice.SOURCE_MOUSE) &&
                (event.pointerCount == 0 || event.getToolType(0) == MotionEvent.TOOL_TYPE_MOUSE)) {
                onMouseClick(event)
            } else {
                handleMotionEvent(event, view.width, view.height)
                true
            }
        }

        // S-Pen hover: pen near screen moves cursor without clicking.
        // Without this, the first touch always snaps the cursor to the pen
        // position and fires a click simultaneously (jarring).
        sv.setOnHoverListener { view, event ->
            if (!acceptsPointer) return@setOnHoverListener false
            val vw = view.width.coerceAtLeast(1).toFloat()
            val vh = view.height.coerceAtLeast(1).toFloat()
            when (event.actionMasked) {
                MotionEvent.ACTION_HOVER_ENTER,
                MotionEvent.ACTION_HOVER_MOVE -> {
                    if (isPenLike(event, 0)) {
                        notePenActivity(vw, vh)
                        sendPenEvent(event, 0, 3, vw, vh)
                    }
                }
                MotionEvent.ACTION_HOVER_EXIT -> {
                    if (isPenLike(event, 0)) sendPenProximityExit()
                }
            }
            true
        }
    }

    @Synchronized
    fun connect() {
        wantConnection = true
        penButtonDown = false
        // Idempotent: a second connect() must not leave the first socket
        // alive with its listener still flipping isConnected. onStart and a
        // token delivered through onNewIntent can both call this.
        if (isConnected) return
        // A reconnect already scheduled by onClosed would open a second
        // socket next to this one; this call supersedes it.
        reconnectJob?.cancel()
        invalidateRoleEpoch()
        webSocket?.cancel()
        webSocket = null
        connectWebSocket()
    }

    @Synchronized
    private fun connectWebSocket() {
        if (!wantConnection || isConnected) return
        pendingMirrorVideo = null
        invalidateRoleEpoch()
        webSocket?.cancel()
        val request = Request.Builder()
            .url(WS_URL)
            .build()
        webSocket = client.newWebSocket(request, wsListener)
    }

    private fun scheduleReconnect() {
        reconnectJob?.cancel()
        reconnectJob = scope.launch {
            delay(RECONNECT_DELAY_MS)
            if (wantConnection && !isConnected) {
                connectWebSocket()
            }
        }
    }

    @Synchronized
    private fun connectionLost(socket: WebSocket) {
        if (webSocket !== socket) return
        invalidateRoleEpoch()
        pendingMirrorVideo = null
        webSocket = null
        isConnected = false
        updateDisplayRole(HostDisplayRole.UNKNOWN)
        setExternalInputState(ExternalInputState.DISCONNECTED)
        setMediaAvailable(false)
        if (wantConnection) scheduleReconnect()
    }

    private fun updateDisplayRole(role: HostDisplayRole) {
        if (hostControls.displayRole == role) return
        hostControls = hostControls.copy(displayRole = role)
        onHostControlsChanged?.invoke(hostControls)
    }

    private fun sendControlMessage(socket: WebSocket, message: JSONObject): Boolean {
        if (!socket.send(message.toString())) {
            connectionLost(socket)
            socket.cancel()
        }
        return webSocket === socket
    }

    /** One reply at most, on the authenticated socket that delivered the request. */
    @Synchronized
    internal fun sendMirrorVideoReady(ticket: Long, ready: Boolean): Boolean {
        val pending = pendingMirrorVideo ?: return false
        if (pending.phase != MirrorVideoPhase.STARTING || !isMirrorVideoRequestCurrent(ticket)) return false
        pendingMirrorVideo = null
        return sendControlMessage(pending.socket, JSONObject().apply {
            put("type", "mirror_video_ready")
            put("request", pending.request)
            put("ready", ready)
        })
    }

    @Synchronized
    internal fun sendMirrorVideoPaused(ticket: Long, ready: Boolean): Boolean {
        val pending = pendingMirrorVideo ?: return false
        if (pending.phase != MirrorVideoPhase.PAUSING || !isMirrorVideoRequestCurrent(ticket)) return false
        pendingMirrorVideo = if (ready) pending.copy(phase = MirrorVideoPhase.PAUSED) else null
        return sendControlMessage(pending.socket, JSONObject().apply {
            put("type", "mirror_video_paused")
            put("request", pending.request)
            put("ready", ready)
        })
    }

    @Synchronized
    internal fun isMirrorVideoRequestCurrent(ticket: Long): Boolean {
        val pending = pendingMirrorVideo ?: return false
        return pending.ticket == ticket && webSocket === pending.socket && wantConnection && isConnected
    }

    @Synchronized
    internal fun cancelMirrorVideoRestart() {
        pendingMirrorVideo = null
    }

    @Synchronized
    internal fun failPendingMirrorVideoRestart() {
        val pending = pendingMirrorVideo ?: return
        when (pending.phase) {
            MirrorVideoPhase.PAUSING -> sendMirrorVideoPaused(pending.ticket, false)
            MirrorVideoPhase.PAUSED -> Unit
            MirrorVideoPhase.STARTING -> sendMirrorVideoReady(pending.ticket, false)
        }
    }

    @Synchronized
    internal fun setMirrorInput(enabled: Boolean) {
        if (mirrorInput == enabled) return
        mirrorInput = enabled
        if (isConnected && hostControls.switchMirror) webSocket?.let(::sendMirrorInput)
    }

    private fun sendMirrorInput(socket: WebSocket) = sendControlMessage(
        socket, JSONObject().put("type", "mirror_input").put("enabled", mirrorInput)
    )

    @Synchronized
    internal fun setFollowHostStandby(enabled: Boolean) {
        if (isConnected && hostControls.displayStandby) {
            webSocket?.let { socket ->
                sendControlMessage(socket, JSONObject().put("type", "display_standby").put("enabled", enabled))
            }
        }
    }

    @Synchronized
    internal fun advanceMirror(): Boolean {
        val socket = webSocket ?: return false
        return isConnected && hostControls.switchMirror &&
            sendControlMessage(socket, JSONObject().put("type", "mirror_next"))
    }

    @Synchronized
    internal fun requestMirrorMonitors(): Boolean {
        val socket = webSocket ?: return false
        return isConnected && hostControls.mirrorPicker &&
            sendControlMessage(socket, JSONObject().put("type", "mirror_monitors"))
    }

    @Synchronized
    internal fun selectMirrorMonitor(monitor: Int): Boolean {
        val socket = webSocket ?: return false
        return isConnected && hostControls.mirrorPicker && monitor > 0 &&
            sendControlMessage(socket, JSONObject().put("type", "mirror_select").put("monitor", monitor))
    }

    @Synchronized
    internal fun requestTextMonitors(): Boolean {
        val socket = webSocket ?: return false
        return isConnected && hostControls.textMonitorPicker &&
            sendControlMessage(socket, JSONObject().put("type", "text_monitors"))
    }

    @Synchronized
    internal fun selectTextMonitor(monitor: String?): Boolean {
        val socket = webSocket ?: return false
        return isConnected && hostControls.textMonitorPicker &&
            sendControlMessage(socket, JSONObject().put("type", "text_monitor_select")
                .put("monitor", monitor ?: JSONObject.NULL))
    }

    @Synchronized
    internal fun sendText(text: String): Boolean {
        val socket = webSocket ?: return false
        return acceptsPointer && hostControls.text && text.isNotBlank() &&
            sendControlMessage(socket, JSONObject().put("type", "text_input").put("text", text))
    }

    @Synchronized
    internal fun requestExternalInput(wanted: Boolean) {
        if (externalInputWanted == wanted) return
        externalInputWanted = wanted
        if (isConnected) webSocket?.let(::updateExternalInput)
    }

    private fun updateExternalInput(socket: WebSocket) {
        if (!externalInputSupported) {
            setExternalInputState(ExternalInputState.UNSUPPORTED)
            return
        }
        val hadRequest = externalInputState == ExternalInputState.STARTING ||
            externalInputState == ExternalInputState.READY || externalInputState == ExternalInputState.FAILED
        setExternalInputState(if (externalInputWanted) ExternalInputState.STARTING else ExternalInputState.IDLE)
        if (externalInputWanted || hadRequest) {
            val request = JSONObject().put("type", "external_control")
                .put("request", ++externalInputRequest).put("enabled", externalInputWanted)
            sendControlMessage(socket, request)
        }
    }

    @Synchronized
    internal fun sendExternalEvent(event: JSONObject): Boolean {
        val socket = webSocket ?: return false
        if (externalInputState != ExternalInputState.READY) return false
        return sendControlMessage(socket, JSONObject().put("type", "external_event").put("event", event))
    }

    private fun setExternalInputState(state: ExternalInputState) {
        if (externalInputState == state) return
        externalInputState = state
        onExternalInputStateChanged?.invoke(state)
    }

    private fun setMediaAvailable(available: Boolean, speakerAvailable: Boolean = false) {
        if (mediaAvailable == available && mediaSpeakerAvailable == speakerAvailable) return
        mediaAvailable = available
        mediaSpeakerAvailable = speakerAvailable
        onMediaConnectionChanged?.invoke()
    }

    /**
     * Forward stylus hover so the host's cursor follows the pen before it
     * touches down. Returns true only for pen hover, so nothing else the
     * activity might want to do with generic motion events is disturbed.
     */
    fun handleHoverEvent(event: MotionEvent, width: Int, height: Int, shiftedVideo: Boolean): Boolean {
        if (!acceptsPointer) return false
        val vw = width.coerceAtLeast(1).toFloat()
        val vh = height.coerceAtLeast(1).toFloat()
        return when (event.actionMasked) {
            MotionEvent.ACTION_HOVER_ENTER,
            MotionEvent.ACTION_HOVER_MOVE -> {
                if (!isPenLike(event, 0)) return false
                val surface = surfaceView?.takeIf {
                    shiftedVideo && it.isShown && it.width > 0 && it.height > 0
                }
                if (surface == null) {
                    sendPenEvent(event, 0, 3, vw, vh)
                } else {
                    // This event reached the Activity, outside the view's
                    // dispatch path. Use the same coordinates as pen contact.
                    surface.getLocationOnScreen(hoverSurfaceLocation)
                    sendPenEvent(event, 0, 3, surface.width.toFloat(), surface.height.toFloat(),
                        x = (event.rawX - hoverSurfaceLocation[0]) / surface.width,
                        y = (event.rawY - hoverSurfaceLocation[1]) / surface.height)
                }
                true
            }
            MotionEvent.ACTION_HOVER_EXIT -> {
                if (!isPenLike(event, 0)) return false
                sendPenProximityExit()
                true
            }
            MotionEvent.ACTION_BUTTON_PRESS,
            MotionEvent.ACTION_BUTTON_RELEASE -> {
                if (!isPenLike(event, 0)) return false
                syncPenButton(event)
                true
            }
            else -> false
        }
    }

    fun handleMotionEvent(event: MotionEvent, width: Int, height: Int): Boolean {
        if (!acceptsPointer) return false

        val vw = width.coerceAtLeast(1).toFloat()
        val vh = height.coerceAtLeast(1).toFloat()

        val pointerCount = event.pointerCount
        val actionIndex = event.actionIndex
        val maskedAction = event.actionMasked

        when (maskedAction) {
            MotionEvent.ACTION_DOWN,
            MotionEvent.ACTION_POINTER_DOWN -> {
                // Drop palm contacts — Samsung sends TOOL_TYPE_PALM for
                // unintentional palm-rest touches; forwarding them causes
                // phantom scrolling on the Linux side.
                if (isPalm(event, actionIndex)) {
                    return true
                }
                if (isPenLike(event, actionIndex)) {
                    notePenActivity(vw, vh)
                    sendPenEvent(event, actionIndex, 0, vw, vh)
                } else {
                    if (penIsActive() || !touchEnabled) return true
                    if (touchpadMode) {
                        pad.down(event.getPointerId(actionIndex),
                            event.getX(actionIndex), event.getY(actionIndex), event.eventTime)
                        return true
                    }
                    val slot = slotOf(event, actionIndex)
                    downSlots.add(slot)
                    sendTouch(event.getX(actionIndex) / vw,
                        event.getY(actionIndex) / vh,
                        event.getPressure(actionIndex).toDouble(),
                        0, slot)
                }
            }

            MotionEvent.ACTION_MOVE -> {
                for (i in 0 until pointerCount) {
                    if (isPalm(event, i)) {
                        // A finger that Android reclassifies as a palm mid-
                        // gesture never gets an UP we would forward, so lift
                        // it now or the Linux side keeps that slot pressed.
                        val slot = slotOf(event, i)
                        if (downSlots.remove(slot)) {
                            sendTouch(event.getX(i) / vw, event.getY(i) / vh, 0.0, 1, slot)
                        }
                        continue
                    }
                    if (isPenLike(event, i)) {
                        notePenActivity(vw, vh)
                        // Android batches several samples between frames.
                        // Forward the historical points too, otherwise fast
                        // pen strokes look jagged in GIMP.
                        val hist = event.historySize
                        for (h in 0 until hist) {
                            val hx = event.getHistoricalX(i, h) / vw
                            val hy = event.getHistoricalY(i, h) / vh
                            val hp = event.getHistoricalPressure(i, h).toDouble()
                            val (htx, hty) = decomposeTilt(
                                getHistoricalAxis(event, MotionEvent.AXIS_TILT, i, h),
                                getHistoricalAxis(event, MotionEvent.AXIS_ORIENTATION, i, h))
                            emitPen(hx.toDouble(), hy.toDouble(), hp, htx, hty,
                                isEraser(event, i), 2)
                        }
                        sendPenEvent(event, i, 2, vw, vh)
                    } else {
                        if (penIsActive() || !touchEnabled) continue
                        if (touchpadMode) {
                            pad.move(event.getPointerId(i), event.getX(i), event.getY(i))
                            continue
                        }
                        sendTouch(event.getX(i) / vw,
                            event.getY(i) / vh,
                            event.getPressure(i).toDouble(),
                            2, slotOf(event, i))
                    }
                }
                if (touchpadMode) {
                    // A stylus in the same sample can take over after a
                    // finger was already visited. Never warp after the pen.
                    pad.finishMotionSample(allowScroll = touchEnabled && !penIsActive())
                }
            }

            // S-Pen side button. Fired as a discrete event while hovering or
            // drawing; forwarded as the stylus button (right-click in GIMP).
            MotionEvent.ACTION_BUTTON_PRESS -> {
                if (isPenLike(event, event.actionIndex)) syncPenButton(event)
            }
            MotionEvent.ACTION_BUTTON_RELEASE -> {
                if (isPenLike(event, event.actionIndex)) syncPenButton(event)
            }

            MotionEvent.ACTION_UP,
            MotionEvent.ACTION_POINTER_UP -> {
                if (isPenLike(event, actionIndex)) {
                    notePenActivity(vw, vh)
                    sendPenEvent(event, actionIndex, 1, vw, vh)
                } else {
                    if (touchpadMode) {
                        pad.up(event.getPointerId(actionIndex), event.eventTime)
                        return true
                    }
                    // Not filtered on palm: whatever the contact is called
                    // now, if we sent its DOWN we owe the host its UP.
                    val slot = slotOf(event, actionIndex)
                    if (downSlots.remove(slot)) {
                        sendTouch(event.getX(actionIndex) / vw,
                            event.getY(actionIndex) / vh,
                            0.0, 1, slot)
                    }
                }
            }

            MotionEvent.ACTION_CANCEL -> {
                if (touchpadMode) {
                    pad.cancel()
                    return true
                }
                for (i in 0 until pointerCount) {
                    if (isPalm(event, i)) continue
                    sendTouch(event.getX(i) / vw,
                        event.getY(i) / vh,
                        0.0, 1, slotOf(event, i))
                }
            }
        }
        return true
    }

    /**
     * Multitouch slot for a pointer, derived from its stable pointer *id*.
     *
     * The pointer *index* must not be used here: Android repacks indices
     * whenever a finger lifts, so with two fingers down, lifting the first
     * renumbers the second from index 1 to index 0. The host would then see
     * slot 1 released while slot 0 keeps moving under a different finger, and
     * pinch and two-finger scroll come apart. The pointer id stays with the
     * finger for the whole gesture.
     *
     * Clamped to the 10 slots the uinput touchscreen declares.
     */
    private fun slotOf(event: MotionEvent, index: Int): Int {
        return try {
            event.getPointerId(index).coerceIn(0, 9)
        } catch (_: Exception) {
            index.coerceIn(0, 9)
        }
    }

    /** Stylus or its eraser end — both drive the pen/tablet device. */
    private fun isPenLike(event: MotionEvent, index: Int): Boolean {
        return try {
            val t = event.getToolType(index)
            t == MotionEvent.TOOL_TYPE_STYLUS || t == MotionEvent.TOOL_TYPE_ERASER
        } catch (_: Exception) {
            false
        }
    }

    private fun isEraser(event: MotionEvent, index: Int): Boolean {
        return try {
            event.getToolType(index) == MotionEvent.TOOL_TYPE_ERASER
        } catch (_: Exception) {
            false
        }
    }

    private fun getAxis(event: MotionEvent, axis: Int, index: Int): Double {
        return try {
            event.getAxisValue(axis, index).toDouble()
        } catch (_: Exception) {
            0.0
        }
    }

    private fun getHistoricalAxis(event: MotionEvent, axis: Int, index: Int, hist: Int): Double {
        return try {
            event.getHistoricalAxisValue(axis, index, hist).toDouble()
        } catch (_: Exception) {
            0.0
        }
    }

    /**
     * Decompose Android's stylus tilt into X/Y tilt angles, **in degrees**.
     *
     * Android exposes AXIS_TILT as the angle from the screen normal (0 =
     * perpendicular, π/2 = flat) and AXIS_ORIENTATION as the azimuth of the
     * tilt around that normal (0..2π). A Wacom-style ABS_TILT_X/Y device wants
     * the signed X and Y tilt *angles*, which are the arctangents of the tilt
     * vector's components projected onto the surface — not the components
     * themselves.
     *
     * The previous version returned the raw projections `sin(tilt)·cos(orient)`
     * (a dimensionless value in [-1,1]) and the host multiplied them by
     * 180/π as if they were radians. A pen laid flat at 90° came out as 57°,
     * and everything in between was wrong non-linearly.
     */
    private fun decomposeTilt(tiltRad: Double, orientationRad: Double): Pair<Double, Double> {
        val sinTilt = sin(tiltRad)
        val cosTilt = cos(tiltRad)
        // Android's AXIS_ORIENTATION is measured clockwise from the top of the
        // screen: 0 points up, +pi/2 points right. So the direction the pen
        // leans, in screen coordinates with y downwards, is
        // (sin(orientation), -cos(orientation)).
        //
        // libinput wants tilt_x positive towards the right edge and tilt_y
        // positive towards the user, which is the bottom edge — hence the
        // minus on the y component. These two were the other way round until
        // 1.2.2, so a pen leaning right reported as leaning down; reported by
        // a Lenovo Tab Pen Plus user in issue #11.
        val tx = atan2(sinTilt * sin(orientationRad), cosTilt)
        val ty = atan2(-sinTilt * cos(orientationRad), cosTilt)
        return Math.toDegrees(tx) to Math.toDegrees(ty)
    }

    private fun sendPenEvent(
        event: MotionEvent, index: Int, action: Int, vw: Float, vh: Float,
        x: Float = event.getX(index) / vw, y: Float = event.getY(index) / vh,
    ) {
        val pressure = event.getPressure(index).toDouble()
        val (tiltX, tiltY) = decomposeTilt(
            getAxis(event, MotionEvent.AXIS_TILT, index),
            getAxis(event, MotionEvent.AXIS_ORIENTATION, index))
        emitPen(x.toDouble(), y.toDouble(), pressure, tiltX, tiltY,
            isEraser(event, index), action)
        syncPenButton(event)
    }

    /** The S Pen side button as the host last heard it. */
    private var penButtonDown = false

    /**
     * Send the side button whenever its state differs from what the host
     * knows, read from the event's own button state. Android reports a press
     * as a separate ACTION_BUTTON_PRESS only some of the time, and never
     * through the touch listener while the pen hovers — which is when the
     * button is used to pan or right-click — so waiting for that action left
     * the button dead for anyone who presses it before touching down
     * (#23, #25).
     */
    private fun syncPenButton(event: MotionEvent) {
        // Some Samsung builds report the S Pen button as a secondary mouse
        // button instead of the stylus one.
        val down = (event.buttonState and
            (MotionEvent.BUTTON_STYLUS_PRIMARY or MotionEvent.BUTTON_SECONDARY)) != 0
        if (down != penButtonDown) {
            penButtonDown = down
            sendPenButton(down)
        }
    }

    private fun emitPen(x: Double, y: Double, pressure: Double,
                        tiltX: Double, tiltY: Double, eraser: Boolean, action: Int) {
        val msg = JSONObject().apply {
            put("type", "pen")
            put("x", x)
            put("y", y)
            put("pressure", pressure.coerceIn(0.0, 1.0))
            put("tilt_x", tiltX)
            put("tilt_y", tiltY)
            put("eraser", eraser)
            put("action", action)
        }
        webSocket?.send(msg.toString())
    }

    private fun sendPenButton(down: Boolean) {
        val msg = JSONObject().apply {
            put("type", "pen")
            put("x", 0.0)
            put("y", 0.0)
            put("pressure", 0.0)
            put("tilt_x", 0.0)
            put("tilt_y", 0.0)
            put("eraser", false)
            // 5 = stylus button down, 6 = stylus button up
            put("action", if (down) 5 else 6)
        }
        webSocket?.send(msg.toString())
    }

    private fun sendPenProximityExit() {
        // A button still held when the pen leaves would stay pressed on the
        // host until the next press.
        if (penButtonDown) {
            penButtonDown = false
            sendPenButton(false)
        }
        val msg = JSONObject().apply {
            put("type", "pen")
            put("x", 0.0)
            put("y", 0.0)
            put("pressure", 0.0)
            put("tilt_x", 0.0)
            put("tilt_y", 0.0)
            put("eraser", false)
            put("action", 4) // HOVER_EXIT / pen left proximity
        }
        webSocket?.send(msg.toString())
    }

    private fun sendTouch(x: Float, y: Float, pressure: Double,
                          action: Int, slot: Int) {
        val msg = JSONObject().apply {
            put("type", "touch")
            put("x", x.toDouble())
            put("y", y.toDouble())
            put("pressure", pressure.coerceIn(0.0, 1.0))
            put("action", action)
            put("slot", slot)
        }
        webSocket?.send(msg.toString())
    }

    /**
     * Push encoder settings to the host. The host live-restarts ffmpeg with
     * the new parameters and persists them in its config file. Offline or
     * rejected changes wait for a connection; accepted sends are not replayed.
     */
    @Synchronized
    fun sendConfig(bitrateKbps: Int, fps: Int) {
        val msg = JSONObject().apply {
            put("type", "config")
            put("bitrate", bitrateKbps)
            if (fps == Prefs.AUTO_FPS) put("fps_choice", fps)
            else put("fps", fps)
        }
        pendingConfig = msg
        if (isConnected) {
            webSocket?.let { sendPendingConfig(it) }
        }
    }

    @Synchronized
    private fun sendPendingConfig(socket: WebSocket) {
        val msg = pendingConfig ?: return
        if (socket.send(msg.toString()) && webSocket === socket && pendingConfig === msg) {
            pendingConfig = null
            Log.i(TAG, "Sent config: $msg")
        }
    }

    /**
     * Acknowledge frame [seq] after presentation or after a deliberate hold.
     */
    internal fun sendRendered(seq: Int, timing: FrameTimings.Sample?, presented: Boolean = true) {
        if (!isConnected) return
        val msg = renderedAcknowledgement(seq, timing, presented)
        webSocket?.send(msg)
    }

    internal fun sendPreviewDecoderOutput(seq: Int) {
        if (!isConnected || !hostControls.previewDecoderOutput) return
        val wireSequence = seq.toLong() and 0xFFFFFFFFL
        webSocket?.send("{\"type\":\"preview_decoder_output\",\"seq\":$wireSequence}")
    }

    /**
     * Ask the host to switch between being a second screen and being a
     * graphics tablet. The host applies it and answers with its new mode, so
     * the UI follows [onModeKnown] rather than assuming this succeeded.
     */
    @Synchronized
    fun sendMode(penOnly: Boolean) {
        pendingMode = JSONObject().apply {
            put("type", "mode")
            put("pen_only", penOnly)
        }
        if (isConnected) {
            webSocket?.let { sendPendingMode(it) }
        }
    }

    private fun sendPendingMode(socket: WebSocket) {
        val msg = pendingMode ?: return
        if (socket.send(msg.toString()) && webSocket === socket && pendingMode === msg) {
            pendingMode = null
            val penOnly = msg.getBoolean("pen_only")
            Log.i(TAG, "Requested mode: ${if (penOnly) "pen-only" else "display"}")
        }
    }

    /**
     * MotionEvent.TOOL_TYPE_PALM exists from API 29. The value is stable
     * (6) and older devices simply never report it, so comparing against the
     * number is correct everywhere; the annotation only tells lint that the
     * comparison is deliberate.
     */
    @android.annotation.SuppressLint("WrongConstant")
    /** Slots whose DOWN went to the host and whose UP therefore must too. */
    private val downSlots = HashSet<Int>()

    /**
     * When the pen was last seen, hovering or drawing.
     *
     * Filtering on TOOL_TYPE_PALM alone is not enough: a hand resting on the
     * glass while drawing arrives as an ordinary finger on this tablet, and
     * the desktop happily scrolled and clicked with it. While the pen is in
     * play the fingers are the hand holding it, so they are dropped — which
     * is what every drawing tablet does.
     */
    @Volatile private var lastPenNanos = 0L
    private val PEN_OWNS_SCREEN_NS = 500_000_000L

    private fun penIsActive(): Boolean =
        lastPenNanos != 0L && System.nanoTime() - lastPenNanos < PEN_OWNS_SCREEN_NS

    /** The pen took over: anything a finger left pressed has to be lifted. */
    private fun notePenActivity(vw: Float, vh: Float) {
        lastPenNanos = System.nanoTime()
        liftTouches()
        if (touchpadMode) pad.cancel()
    }

    /**
     * Touchpad mode: fingers move the computer's pointer like a laptop
     * touchpad instead of touching the screen where they land. The pen is
     * not affected.
     */
    @Volatile var touchpadMode = false
        private set

    private val pad = TouchpadGestures(object : TouchpadGestures.Output {
        override fun move(dx: Float, dy: Float) = sendRel("rel", dx, dy)
        override fun scroll(dx: Float, dy: Float, anchor: TouchpadGestures.ScrollAnchor?) {
            webSocket?.send(JSONObject().apply {
                put("type", "scroll")
                put("dx", dx.toDouble())
                put("dy", dy.toDouble())
                if (anchor != null) {
                    put("start", true)
                    val view = surfaceView
                    if (!isPenOnly && view != null && view.width > 0 && view.height > 0) {
                        put("anchor", JSONObject().apply {
                            put("x", (anchor.x / view.width).toDouble())
                            put("y", (anchor.y / view.height).toDouble())
                        })
                    }
                }
            }.toString())
        }
        override fun button(button: Int, down: Boolean) {
            webSocket?.send(JSONObject().apply {
                put("type", "button")
                put("button", button)
                put("down", down)
            }.toString())
        }
    })

    /** Pointer speed in percent of the default; 100 keeps the original feel. */
    fun setTouchpadSpeed(percent: Int) {
        pad.gain = TouchpadGestures.DEFAULT_GAIN * percent.coerceIn(25, 300) / 100f
    }

    fun setTouchpadMode(on: Boolean) {
        if (touchpadMode == on) return
        touchpadMode = on
        // Whatever the old mode left pressed has to be let go of.
        liftTouches()
        pad.cancel()
    }

    private fun sendRel(type: String, dx: Float, dy: Float) {
        webSocket?.send(JSONObject().apply {
            put("type", type)
            put("dx", dx.toDouble())
            put("dy", dy.toDouble())
        }.toString())
    }

    /** Release every finger the host still thinks is pressed. */
    private fun liftTouches() {
        if (downSlots.isNotEmpty()) {
            for (slot in downSlots.toList()) sendTouch(0f, 0f, 0.0, 1, slot)
            downSlots.clear()
        }
    }

    /**
     * Fingers are only sent while this is on; the pen always is. Turning it
     * off lifts whatever was pressed so nothing stays stuck on the host.
     */
    @Volatile var touchEnabled = true
        private set

    fun setTouchEnabled(on: Boolean) {
        touchEnabled = on
        if (!on) liftTouches()
    }

    // Lint only knows the public tool types; PALM is hidden but real.
    @Suppress("WrongConstant")
    private fun isPalm(event: MotionEvent, index: Int): Boolean =
        event.getToolType(index) == TOOL_TYPE_PALM

    fun isControlConnected(): Boolean = isConnected

    @Synchronized
    internal fun isConfirmedMirror(): Boolean = isConnected && hostControls.mirror && hostControls.switchMirror

    fun wantsControlConnection(): Boolean = wantConnection

    @Synchronized
    internal fun invalidateRoleEpoch() {
        roleEpoch?.disconnect(roleOwner, webSocket)
    }

    @Synchronized
    fun disconnect() {
        wantConnection = false
        invalidateRoleEpoch()
        pendingMirrorVideo = null
        reconnectJob?.cancel()
        webSocket?.close(1000, "Client closing")
        webSocket = null
        isConnected = false
        updateDisplayRole(HostDisplayRole.UNKNOWN)
        setExternalInputState(ExternalInputState.DISCONNECTED)
        setMediaAvailable(false)
    }
}
