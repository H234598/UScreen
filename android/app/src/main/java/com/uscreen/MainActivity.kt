package com.uscreen

import android.content.Intent
import android.content.ActivityNotFoundException
import android.content.SharedPreferences
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import android.provider.Settings
import android.speech.RecognizerIntent
import android.util.Log
import android.view.KeyEvent
import android.view.SurfaceView
import android.view.View
import android.view.ViewGroup.LayoutParams.MATCH_PARENT
import android.view.WindowInsetsController
import android.view.WindowManager
import android.widget.FrameLayout
import android.widget.Toast
import androidx.activity.ComponentActivity
import androidx.activity.compose.BackHandler
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.animation.*
import androidx.compose.foundation.ExperimentalFoundationApi
import androidx.compose.foundation.background
import androidx.compose.foundation.clickable
import androidx.compose.foundation.combinedClickable
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.selection.selectable
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.alpha
import androidx.compose.ui.draw.clip
import androidx.compose.ui.focus.FocusRequester
import androidx.compose.ui.focus.focusRequester
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.ComposeView
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.platform.LocalSoftwareKeyboardController
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.compose.ui.viewinterop.AndroidView
import kotlinx.coroutines.delay
import kotlin.math.roundToInt

class MainActivity : ComponentActivity() {
    /// Mirrors the host's mode so the UI can say what is going on.
    private var penOnlyMode by mutableStateOf(false)
    private var updateAvailable by mutableStateOf<String?>(null)
    private var updateChecked = false
    private var showThanks by mutableStateOf(false)
    private var videoReceiver: VideoReceiver? = null
    private var touchCapture: TouchCapture? = null
    private val mirrorVideoSwitch = MirrorVideoSwitchGate()
    private var activityStarted = false
    private lateinit var externalInput: ExternalInputCapture
    private var externalInputState by mutableStateOf(ExternalInputState.DISCONNECTED)
    private lateinit var prefs: Prefs
    private var hostControls by mutableStateOf(HostControls())
    private var mirrorScreen by mutableStateOf(true)
    private var mirrorInput by mutableStateOf(false)
    private var mirrorMonitors by mutableStateOf<MirrorMonitors?>(null)
    private var textMonitors by mutableStateOf<TextMonitors?>(null)
    private var oledCare by mutableStateOf(false)
    private var oledStandby by mutableStateOf(false)
    private var textDraft by mutableStateOf<String?>(null)
    private val voiceInput = registerForActivityResult(ActivityResultContracts.StartActivityForResult()) { result ->
        if (result.resultCode == RESULT_OK) {
            textDraft = result.data?.getStringArrayListExtra(RecognizerIntent.EXTRA_RESULTS)?.firstOrNull()
        }
    }
    private val mediaUploads = mutableMapOf<TabletMediaKind, TabletMediaUpload>()
    private val mediaStatus = mutableStateMapOf<TabletMediaKind, MediaShareStatus>()
    private var frontMediaCamera by mutableStateOf(true)
    private var mediaForeground = false
    private var mediaSecret: String? = null
    private val mediaSecretListener = SharedPreferences.OnSharedPreferenceChangeListener { _, key ->
        if (key == Prefs.MEDIA_SECRET_KEY && mediaSecret != prefs.mediaSecret) {
            mediaSecret = prefs.mediaSecret
            stopMedia()
            refreshMedia()
        }
    }
    private val microphonePermission = registerForActivityResult(ActivityResultContracts.RequestPermission()) {
        onMediaPermission(TabletMediaKind.MICROPHONE, it)
    }
    private val cameraPermission = registerForActivityResult(ActivityResultContracts.RequestPermission()) {
        onMediaPermission(TabletMediaKind.CAMERA, it)
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)

        // Keep screen on while streaming
        window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)

        requestHighestRefreshRate()

        prefs = Prefs(this)
        mirrorScreen = prefs.mirrorScreen
        mirrorInput = prefs.mirrorInput
        oledCare = prefs.oledCare
        applyOledCare()
        frontMediaCamera = prefs.frontMediaCamera
        applyOrientation()
        videoReceiver = VideoReceiver()
        touchCapture = TouchCapture().also {
            externalInput = ExternalInputCapture(this, it).apply { allow(prefs.shareExternalInput) }
            it.onExternalInputStateChanged = { state ->
                runOnUiThread {
                    externalInput.connectionChanged(state)
                    externalInputState = state
                }
            }
            it.onMediaConnectionChanged = { runOnUiThread { refreshMedia() } }
            it.onHostControlsChanged = { controls ->
                runOnUiThread {
                    hostControls = controls
                    updateMirrorInput()
                }
            }
            it.onMirrorMonitors = { monitors -> runOnUiThread { mirrorMonitors = monitors } }
            it.onTextMonitors = { monitors -> runOnUiThread { textMonitors = monitors } }
            it.onMirrorMonitorUnavailable = {
                runOnUiThread { Toast.makeText(this, "Monitor is no longer available", Toast.LENGTH_SHORT).show() }
            }
            it.onTextInputResult = { accepted ->
                runOnUiThread {
                    if (accepted) textDraft = null
                    else Toast.makeText(this, "The computer could not paste the text", Toast.LENGTH_SHORT).show()
                }
            }
            it.onMirrorVideoRestart = { ticket ->
                runOnUiThread { restartMirrorVideo(ticket) }
            }
            it.setMirrorInput(mirrorScreen && mirrorInput)
            it.setTouchEnabled(prefs.touchEnabled)
            it.setTouchpadMode(prefs.touchpadMode)
            it.setTouchpadSpeed(prefs.touchpadSpeed)
        }
        applyToken(intent, restart = false)

        // Close the host's latency measurement loop: every acknowledged frame
        // lets the host time encoder output→render acknowledgement on its own clock.
        videoReceiver?.onFrameRendered = { seq, tabletAckUs, surfaceUs ->
            touchCapture?.sendRendered(seq, tabletAckUs, surfaceUs)
            // First frame ever on screen: say thanks once, then never again.
            if (!prefs.thankedOnce) {
                prefs.thankedOnce = true
                runOnUiThread { showThanks = true }
            }
        }
        videoReceiver?.onFirstFrameRendered = { run ->
            runOnUiThread {
                mirrorVideoSwitch.firstPresented(run)?.let { ticket ->
                    touchCapture?.sendMirrorVideoReady(ticket, true)
                }
            }
        }
        videoReceiver?.streamFps = prefs.fps
        // The computer's own fps and bitrate, sent on connect and whenever they
        // change there. The settings sheet shows these, and nothing is sent
        // back until the user presses Apply: the tablet used to re-send its
        // remembered copy on every connect and overwrite config.toml (#37).
        touchCapture?.onSettingsKnown = { fps, kbps ->
            prefs.fps = fps
            prefs.bitrateKbps = kbps
            videoReceiver?.streamFps = fps
        }
        touchCapture?.onCodecKnown = { codec ->
            val mime = if (codec == "hevc") VideoReceiver.MIME_TYPE_HEVC
                       else VideoReceiver.MIME_TYPE
            val vr = videoReceiver
            if (vr != null && vr.mimeType != mime) {
                runOnUiThread {
                    // The decoder is built once per streaming session, so a
                    // codec change has to restart it. This normally fires
                    // before the first frame and costs nothing; it only
                    // restarts anything if the host switched codec while
                    // connected.
                    Log.i("UScreen", "Host is sending $codec — rebuilding the decoder")
                    val wasRunning = wantsVideo()
                    if (wasRunning) vr.stop()
                    vr.mimeType = mime
                    if (wasRunning) vr.start()
                }
            }
        }
        touchCapture?.onModeKnown = { penOnly ->
            runOnUiThread {
                penOnlyMode = penOnly
                updateVideo()
            }
        }

        // Report the real screen size (landscape-oriented) so the host can
        // size the virtual display to match this tablet exactly.
        @Suppress("DEPRECATION")
        val size = android.graphics.Point().also {
            windowManager.defaultDisplay.getRealSize(it)
        }
        if (size.x > 0 && size.y > 0) {
            val w = maxOf(size.x, size.y)
            val h = minOf(size.x, size.y)
            // Physical size too: the host puts it in the EDID, and the desktop
            // derives its DPI — and therefore its default scale — from that.
            // Paired long-edge-to-long-edge so it matches the w/h above
            // regardless of the panel's natural orientation.
            val dm = resources.displayMetrics
            val mmA = if (dm.xdpi > 1f) size.x / dm.xdpi * 25.4f else 0f
            val mmB = if (dm.ydpi > 1f) size.y / dm.ydpi * 25.4f else 0f
            val wMm = maxOf(mmA, mmB).roundToInt()
            val hMm = minOf(mmA, mmB).roundToInt()
            touchCapture?.setNativeResolution(w, h, wMm, hMm)
            videoReceiver?.formatWidth = w
            videoReceiver?.formatHeight = h
        }

        val content = ComposeView(this)
        content.setContent {
            UScreenTheme {
                UScreenMain(
                    penOnly = penOnlyMode,
                    updateAvailable = updateAvailable,
                    showThanks = showThanks,
                    onDismissThanks = { showThanks = false },
                    videoReceiver = videoReceiver,
                    touchCapture = touchCapture,
                    prefs = prefs,
                    mediaStatus = mediaStatus,
                    frontMediaCamera = frontMediaCamera,
                    onMediaCameraFacing = {
                        frontMediaCamera = it
                        prefs.frontMediaCamera = it
                    },
                    onMediaToggle = ::toggleMedia,
                    externalInput = externalInput,
                    externalInputState = externalInputState,
                    hostControls = hostControls,
                    mirrorScreen = mirrorScreen,
                    mirrorInput = mirrorInput,
                    mirrorMonitors = mirrorMonitors,
                    textMonitors = textMonitors,
                    oledCare = oledCare,
                    oledStandby = oledStandby,
                    textDraft = textDraft,
                    onMirrorScreen = { enabled ->
                        mirrorScreen = enabled
                        prefs.mirrorScreen = enabled
                        if (!enabled) textDraft = null
                        updateMirrorInput()
                        updateVideo()
                    },
                    onMirrorInput = { enabled ->
                        mirrorInput = enabled
                        prefs.mirrorInput = enabled
                        updateMirrorInput()
                    },
                    onLoadMirrorMonitors = {
                        mirrorMonitors = null
                        touchCapture?.requestMirrorMonitors() == true
                    },
                    onLoadTextMonitors = {
                        textMonitors = null
                        touchCapture?.requestTextMonitors() == true
                    },
                    onOledCare = { enabled ->
                        oledCare = enabled
                        prefs.oledCare = enabled
                        applyOledCare()
                    },
                    onOledStandby = { standby ->
                        oledStandby = standby
                        updateVideo()
                    },
                    onInputButton = ::openTextInput,
                    onTextDraft = { textDraft = it },
                    onSubmitText = { text ->
                        if (touchCapture?.sendText(text) != true) {
                            Toast.makeText(this, "Text input is disconnected", Toast.LENGTH_SHORT).show()
                        }
                    },
                    onSurfaceReady = { surfaceView ->
                        videoReceiver?.setSurface(surfaceView)
                        externalInput.attach(surfaceView)
                        touchCapture?.setSurfaceView(surfaceView, externalInput::mouseClick)
                    },
                    onSurfaceDestroyed = {
                        mirrorVideoSwitch.cancel()
                        touchCapture?.failPendingMirrorVideoRestart()
                        externalInput.attach(null)
                        videoReceiver?.onSurfaceDestroyed()
                    },
                    onOrientationChange = { choice ->
                        prefs.orientation = choice
                        applyOrientation()
                    }
                )
            }
        }
        val inputRoot = object : FrameLayout(this) {
            override fun dispatchKeyEventPreIme(event: KeyEvent): Boolean =
                externalInput.key(event) || super.dispatchKeyEventPreIme(event)
        }.apply {
            isFocusableInTouchMode = true
            addView(content, FrameLayout.LayoutParams(MATCH_PARENT, MATCH_PARENT))
        }
        setContentView(inputRoot)
        inputRoot.requestFocus()

        // Start foreground service to prevent Samsung from killing us
        val serviceIntent = Intent(this, StreamingService::class.java)
        startForegroundService(serviceIntent)

        // Enable fullscreen AFTER setContent so DecorView exists
        window.decorView.post {
            enableImmersiveMode()
        }
    }

    /**
     * Ask for the panel's fastest mode.
     *
     * Refresh rate is a direct latency cost, not just a smoothness one: a
     * decoded frame waits for the next vsync before it is visible, so 60Hz adds
     * up to 16.7ms (~8ms on average) versus 8.3ms (~4ms) at 120Hz. Measured
     * decode+render was ~14.8ms with the panel at 60Hz.
     *
     * This can only ask. Samsung's "Motion smoothness: Standard" setting
     * (`secure refresh_rate_mode = 0`) caps the panel at 60Hz system-wide and
     * overrides any app request — switching it to Adaptive is the user's call,
     * and is worth more latency than any change on the host side.
     */
    private fun requestHighestRefreshRate() {
        try {
            @Suppress("DEPRECATION")
            val disp = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) display
                else windowManager.defaultDisplay
            val best = disp?.supportedModes?.maxByOrNull { it.refreshRate } ?: return

            // Reassigning the same LayoutParams instance can be ignored, so
            // apply the change through an explicit set.
            val lp = window.attributes
            lp.preferredDisplayModeId = best.modeId
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                lp.preferredRefreshRate = best.refreshRate
            }
            window.attributes = lp

            android.util.Log.i(
                "UScreen",
                "Requested display mode ${best.modeId} @ ${best.refreshRate}Hz " +
                    "(current ${disp.refreshRate}Hz)"
            )
        } catch (e: Exception) {
            android.util.Log.w("UScreen", "Could not request a refresh rate: ${e.message}")
        }
    }

    /**
     * Which way round the tablet is held.
     *
     * The manifest's sensorLandscape ought to flip between the two landscape
     * directions on its own, but on the reference tablet (Tab S9 Ultra, One
     * UI, auto-rotate on) it never left "camera up". So the automatic mode
     * reads the tilt sensor itself and pins the direction explicitly, which
     * the system does honour; the manual modes pin it and ignore the sensor.
     */
    private var tiltListener: android.view.OrientationEventListener? = null

    private fun applyOrientation() {
        when (prefs.orientation) {
            Prefs.ORIENTATION_CAMERA_UP -> {
                stopTiltListener()
                requestedOrientation = android.content.pm.ActivityInfo.SCREEN_ORIENTATION_LANDSCAPE
            }
            Prefs.ORIENTATION_CAMERA_DOWN -> {
                stopTiltListener()
                requestedOrientation = android.content.pm.ActivityInfo.SCREEN_ORIENTATION_REVERSE_LANDSCAPE
            }
            else -> {
                requestedOrientation = android.content.pm.ActivityInfo.SCREEN_ORIENTATION_SENSOR_LANDSCAPE
                startTiltListener()
            }
        }
    }

    @Suppress("DEPRECATION")
    private fun startTiltListener() {
        if (tiltListener != null) return
        // Whether the panel is naturally landscape decides how the sensor's
        // angles read; see OrientationPolicy.
        val display = windowManager.defaultDisplay
        val size = android.graphics.Point().also { display.getRealSize(it) }
        val naturalLandscape = OrientationPolicy.naturallyLandscape(size.x, size.y, display.rotation)
        tiltListener = object : android.view.OrientationEventListener(this) {
            override fun onOrientationChanged(orientation: Int) {
                val want = OrientationPolicy.landscapeForSensor(orientation, naturalLandscape) ?: return
                if (requestedOrientation != want) requestedOrientation = want
            }
        }.also { if (it.canDetectOrientation()) it.enable() else tiltListener = null }
    }

    private fun stopTiltListener() {
        tiltListener?.disable()
        tiltListener = null
    }

    private fun enableImmersiveMode() {
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                window.setDecorFitsSystemWindows(false)
                window.insetsController?.let { controller ->
                    controller.hide(
                        android.view.WindowInsets.Type.statusBars() or
                        android.view.WindowInsets.Type.navigationBars()
                    )
                    controller.systemBarsBehavior =
                        WindowInsetsController.BEHAVIOR_SHOW_TRANSIENT_BARS_BY_SWIPE
                }
            } else {
                @Suppress("DEPRECATION")
                window.decorView.systemUiVisibility = (
                    View.SYSTEM_UI_FLAG_IMMERSIVE_STICKY or
                    View.SYSTEM_UI_FLAG_FULLSCREEN or
                    View.SYSTEM_UI_FLAG_HIDE_NAVIGATION or
                    View.SYSTEM_UI_FLAG_LAYOUT_STABLE or
                    View.SYSTEM_UI_FLAG_LAYOUT_HIDE_NAVIGATION or
                    View.SYSTEM_UI_FLAG_LAYOUT_FULLSCREEN
                )
            }
        } catch (e: Exception) {
            // Fallback: some Samsung firmwares have issues with insetsController
            android.util.Log.w("UScreen", "Immersive mode failed: ${e.message}")
        }
    }

    /**
     * Stylus hover, caught at the activity rather than on the SurfaceView.
     *
     * A hover listener on the SurfaceView does not reliably receive stylus
     * hover once Compose is in the picture — anything drawn over the surface
     * sits between the pointer and that listener. Hover is what moves the
     * cursor on the host, so without it there is no way to see where the pen
     * is pointing before it touches down, which matters most in graphics
     * tablet mode where the host's screen is all you are looking at.
     *
     * Safe to take at this level precisely because hover is not a click: it
     * cannot steal taps from the settings button the way intercepting touch
     * would.
     */
    /**
     * The daemon launches us with `am start --es token <hex>`; because the
     * activity is singleTask, a running app receives that here rather than
     * being recreated. A changed token means a new daemon run, so both
     * connections are torn down and rebuilt with it.
     */
    override fun onNewIntent(intent: android.content.Intent?) {
        super.onNewIntent(intent)
        intent?.let { applyToken(it, restart = true) }
    }

    private fun applyToken(intent: android.content.Intent, restart: Boolean) {
        val fromIntent = intent.getStringExtra("token")
        if (fromIntent != null) {
            prefs.hostToken = fromIntent
            prefs.controlToken = intent.getStringExtra("control_token")
        }
        val token = prefs.hostToken ?: return
        val controlToken = prefs.controlToken ?: token
        val control = touchCapture
        val changed = control?.token != controlToken || videoReceiver?.token != token
        if (changed) {
            mirrorVideoSwitch.cancel()
            control?.failPendingMirrorVideoRestart()
            control?.cancelMirrorVideoRestart()
        }
        control?.token = controlToken
        videoReceiver?.token = token
        if (changed) stopMedia()
        // A corrected token can arrive while the old control socket still
        // awaits its greeting. onStart owns connecting when backgrounded.
        if (restart && changed && control?.wantsControlConnection() == true) {
            val controlWasReady = control.isControlConnected()
            Log.i("UScreen", "New session token — reconnecting")
            control.disconnect()
            control.connect()
            if (wantsVideo()) {
                videoReceiver?.stop()
                if (controlWasReady) videoReceiver?.start()
            }
        }
    }

    private fun wantsVideo() = !oledStandby && !penOnlyMode && (!hostControls.mirror || mirrorScreen)

    /** Called on the UI thread; audio, SurfaceView, input and WS keep their owners. */
    private fun restartMirrorVideo(ticket: Long) {
        val control = touchCapture ?: return
        if (!control.isMirrorVideoRequestCurrent(ticket)) return
        mirrorVideoSwitch.cancel()
        val receiver = videoReceiver
        if (!activityStarted || !hostControls.mirror || receiver == null || penOnlyMode) {
            control.sendMirrorVideoReady(ticket, false)
            return
        }
        if (!mirrorScreen || oledStandby) {
            // Compose may not have removed the SurfaceView yet. A hidden
            // mirror is ready immediately only after its surface is gone.
            receiver.stop()
            control.sendMirrorVideoReady(ticket, !receiver.hasSurface())
            return
        }
        val run = receiver.restartForMirror()
        if (run == null) control.sendMirrorVideoReady(ticket, false)
        else mirrorVideoSwitch.arm(ticket, run)
    }

    private fun updateVideo() {
        if (wantsVideo()) videoReceiver?.start() else {
            videoReceiver?.stop()
            mirrorVideoSwitch.cancel()?.let { ticket ->
                touchCapture?.sendMirrorVideoReady(ticket, false)
            }
        }
    }

    private fun updateMirrorInput() {
        val enabled = mirrorScreen && mirrorInput
        touchCapture?.setMirrorInput(enabled)
        externalInput.allow(prefs.shareExternalInput && (!hostControls.mirror || (hostControls.switchMirror && enabled)))
    }

    private fun applyOledCare() {
        val brightness = if (oledCare) {
            val system = Settings.System.getInt(contentResolver, Settings.System.SCREEN_BRIGHTNESS, 128)
            (system.coerceIn(1, 255) / 255f * 0.7f).coerceAtMost(0.45f)
        } else {
            WindowManager.LayoutParams.BRIGHTNESS_OVERRIDE_NONE
        }
        window.attributes = window.attributes.apply { screenBrightness = brightness }
    }

    private fun openTextInput(mode: Int) {
        if (mode == Prefs.OSD_INPUT_VOICE) {
            val intent = Intent(RecognizerIntent.ACTION_RECOGNIZE_SPEECH)
                .putExtra(RecognizerIntent.EXTRA_LANGUAGE_MODEL, RecognizerIntent.LANGUAGE_MODEL_FREE_FORM)
                .putExtra(RecognizerIntent.EXTRA_PREFER_OFFLINE, true)
            try {
                voiceInput.launch(intent)
                return
            } catch (_: ActivityNotFoundException) {
                Toast.makeText(this, "Android voice input is unavailable", Toast.LENGTH_SHORT).show()
            }
        }
        textDraft = ""
    }

    private fun toggleMedia(kind: TabletMediaKind, enabled: Boolean) {
        if (!enabled) {
            prefs.setMediaAllowed(kind, false)
            mediaUploads.remove(kind)?.stop()
            mediaStatus.remove(kind)
            return
        }
        val permission = kind.permission
        if (permission == null || checkSelfPermission(permission) == PackageManager.PERMISSION_GRANTED) {
            onMediaPermission(kind, true)
        } else {
            when (kind) {
                TabletMediaKind.MICROPHONE -> microphonePermission.launch(permission)
                TabletMediaKind.CAMERA -> cameraPermission.launch(permission)
                TabletMediaKind.SPEAKER -> Unit
            }
        }
    }

    private fun onMediaPermission(kind: TabletMediaKind, granted: Boolean) {
        prefs.setMediaAllowed(kind, granted)
        if (granted) refreshMedia()
        else mediaStatus[kind] = MediaShareStatus(message = "${kind.title} permission denied")
    }

    private fun refreshMedia() {
        val secret = mediaSecret
        val control = touchCapture
        if (!mediaForeground || secret == null || control == null ||
            (!control.mediaAvailable && !control.mediaSpeakerAvailable)
        ) {
            stopMedia()
            return
        }
        for (kind in TabletMediaKind.values()) {
            if (!prefs.mediaAllowed(kind)) continue
            val speaker = kind == TabletMediaKind.SPEAKER
            if (!(if (speaker) control.mediaSpeakerAvailable else control.mediaAvailable)) {
                mediaUploads.remove(kind)?.stop()
                val message = if (speaker) "Update the UScreen host to share the speaker"
                              else "${kind.title} sharing is unavailable in mirror mode"
                mediaStatus[kind] = MediaShareStatus(true, message)
                continue
            }
            if (mediaUploads.containsKey(kind)) continue
            val permission = kind.permission
            if (permission != null && checkSelfPermission(permission) != PackageManager.PERMISSION_GRANTED) {
                prefs.setMediaAllowed(kind, false)
                mediaStatus[kind] = MediaShareStatus(message = "Android permission is required")
            } else {
                startMedia(kind, secret)
            }
        }
    }

    private fun startMedia(kind: TabletMediaKind, secret: String) {
        val upload = TabletMediaUpload(this, kind, secret, frontMediaCamera)
        mediaUploads[kind] = upload
        mediaStatus[kind] = MediaShareStatus(true, "Connecting…")
        upload.start(
            onActive = { device ->
                runOnUiThread {
                    if (mediaUploads[kind] === upload) mediaStatus[kind] = MediaShareStatus(true, device, active = true)
                }
            },
            onError = { error ->
                runOnUiThread {
                    if (mediaUploads[kind] === upload) {
                        mediaUploads.remove(kind)
                        mediaStatus[kind] = MediaShareStatus(true, error)
                    }
                }
            },
        )
    }

    private fun stopMedia() {
        mediaUploads.values.forEach { it.stop() }
        mediaUploads.clear()
        for (kind in TabletMediaKind.values()) {
            if (prefs.mediaAllowed(kind)) mediaStatus[kind] = MediaShareStatus(true, "Waiting for UScreen")
        }
    }

    override fun onGenericMotionEvent(event: android.view.MotionEvent): Boolean {
        val w = window.decorView.width
        val h = window.decorView.height
        if (w > 0 && h > 0 && touchCapture?.handleHoverEvent(event, w, h) == true) {
            return true
        }
        return super.onGenericMotionEvent(event)
    }

    override fun dispatchKeyEvent(event: KeyEvent): Boolean =
        (::externalInput.isInitialized && externalInput.key(event)) || super.dispatchKeyEvent(event)

    override fun onWindowFocusChanged(hasFocus: Boolean) {
        super.onWindowFocusChanged(hasFocus)
        if (::externalInput.isInitialized) externalInput.focus(hasFocus && mediaForeground)
        if (hasFocus) {
            enableImmersiveMode()
            // Re-assert once the window is actually attached: a request made in
            // onCreate can be dropped before the window exists.
            requestHighestRefreshRate()
        }
    }

    override fun onStart() {
        super.onStart()
        activityStarted = true
        externalInput.start()
        mediaSecret = prefs.mediaSecret
        prefs.addMediaSecretListener(mediaSecretListener)
        // One check per process, when the app comes to the front. It is a
        // single small request and the answer changes about once a month.
        if (!updateChecked) {
            updateChecked = true
            val cur = try { packageManager.getPackageInfo(packageName, 0).versionName ?: "0" } catch (_: Exception) { "0" }
            Thread {
                val found = UpdateCheck.newerThan(cur)
                if (found != null) runOnUiThread { updateAvailable = found }
            }.start()
        }
        // The video receiver is started only once the host says it is actually
        // sending a display. In pen-only mode there is nothing to receive and
        // spinning up a decoder would waste power for no picture.
        touchCapture?.connect()
    }

    override fun onResume() {
        super.onResume()
        mediaForeground = true
        externalInput.focus(hasWindowFocus())
        refreshMedia()
    }

    override fun onPause() {
        mediaForeground = false
        externalInput.focus(false)
        stopMedia()
        super.onPause()
    }

    override fun onStop() {
        super.onStop()
        activityStarted = false
        mirrorVideoSwitch.cancel()
        touchCapture?.failPendingMirrorVideoRestart()
        touchCapture?.cancelMirrorVideoRestart()
        externalInput.stop()
        prefs.removeMediaSecretListener(mediaSecretListener)
        stopMedia()
        videoReceiver?.stop()
        touchCapture?.disconnect()
    }

    override fun onDestroy() {
        super.onDestroy()
        stopTiltListener()
        stopService(Intent(this, StreamingService::class.java))
    }
}

private val Accent = Color(0xFF6C63FF)
private val AccentSoft = Color(0xFF8B85FF)
private val Ok = Color(0xFF4CAF50)
private val Warn = Color(0xFFFF9800)

private enum class MonitorPicker { Mirror, Text }
private data class MonitorOption(val id: String?, val label: String)

@Composable
fun UScreenTheme(content: @Composable () -> Unit) {
    MaterialTheme(
        colorScheme = darkColorScheme(
            primary = Accent,
            secondary = Color(0xFF03DAC6),
            background = Color(0xFF0A0A0A),
            surface = Color(0xFF16161F),
            surfaceVariant = Color(0xFF20202C),
        )
    ) {
        content()
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
internal fun UScreenMain(
    onSurfaceReady: (SurfaceView) -> Unit,
    penOnly: Boolean = false,
    updateAvailable: String? = null,
    showThanks: Boolean = false,
    onDismissThanks: () -> Unit = {},
    onSurfaceDestroyed: () -> Unit = {},
    videoReceiver: VideoReceiver? = null,
    touchCapture: TouchCapture? = null,
    onOrientationChange: (Int) -> Unit = {},
    prefs: Prefs? = null,
    mediaStatus: Map<TabletMediaKind, MediaShareStatus> = emptyMap(),
    frontMediaCamera: Boolean = true,
    onMediaCameraFacing: (Boolean) -> Unit = {},
    onMediaToggle: (TabletMediaKind, Boolean) -> Unit = { _, _ -> },
    externalInput: ExternalInputCapture? = null,
    externalInputState: ExternalInputState = ExternalInputState.DISCONNECTED,
    hostControls: HostControls = HostControls(),
    mirrorScreen: Boolean = true,
    mirrorInput: Boolean = false,
    mirrorMonitors: MirrorMonitors? = null,
    textMonitors: TextMonitors? = null,
    oledCare: Boolean = false,
    oledStandby: Boolean = false,
    textDraft: String? = null,
    onMirrorScreen: (Boolean) -> Unit = {},
    onMirrorInput: (Boolean) -> Unit = {},
    onLoadMirrorMonitors: () -> Boolean = { false },
    onLoadTextMonitors: () -> Boolean = { false },
    onOledCare: (Boolean) -> Unit = {},
    onOledStandby: (Boolean) -> Unit = {},
    onInputButton: (Int) -> Unit = {},
    onTextDraft: (String?) -> Unit = {},
    onSubmitText: (String) -> Unit = {},
) {
    var isConnected by remember { mutableStateOf(false) }
    var fps by remember { mutableStateOf(0f) }
    var mbps by remember { mutableStateOf(0f) }
    var showOverlay by remember { mutableStateOf(true) }
    var showSettings by remember { mutableStateOf(false) }
    var monitorPicker by remember { mutableStateOf<MonitorPicker?>(null) }
    var monitorListTimedOut by remember { mutableStateOf(false) }
    var showStats by remember { mutableStateOf(prefs?.showStats ?: false) }
    var showMediaIndicator by remember { mutableStateOf(prefs?.showMediaIndicator ?: true) }
    var shareExternalInput by remember { mutableStateOf(prefs?.shareExternalInput ?: false) }
    var touchOn by remember { mutableStateOf(prefs?.touchEnabled ?: true) }
    var touchpadOn by remember { mutableStateOf(prefs?.touchpadMode ?: false) }
    var touchpadSpeedPct by remember { mutableStateOf(prefs?.touchpadSpeed ?: 100) }
    var blankInPenMode by remember { mutableStateOf(prefs?.blankPenOnly ?: true) }
    var orientationChoice by remember { mutableStateOf(prefs?.orientation ?: Prefs.ORIENTATION_AUTO) }
    var osdInput by remember { mutableIntStateOf(prefs?.osdInput ?: Prefs.OSD_INPUT_KEYBOARD) }
    var osdOffset by remember { mutableStateOf(0.dp) }
    val showMirror = !hostControls.mirror || mirrorScreen
    val mirrorCanInput = !hostControls.mirror || (hostControls.switchMirror && mirrorScreen && mirrorInput)
    val canChooseMirror = hostControls.mirrorPicker && hostControls.switchMirror && mirrorScreen
    val canChooseText = hostControls.textMonitorPicker && hostControls.text && mirrorCanInput

    val context = LocalContext.current
    fun openMonitorPicker(picker: MonitorPicker, load: () -> Boolean) {
        if (load()) {
            monitorListTimedOut = false
            monitorPicker = picker
        } else {
            Toast.makeText(context, "Monitor selection is disconnected", Toast.LENGTH_SHORT).show()
        }
    }
    val openMirrorPicker: (() -> Unit)? = if (canChooseMirror) ({ openMonitorPicker(MonitorPicker.Mirror, onLoadMirrorMonitors) }) else null
    val openTextPicker: (() -> Unit)? = if (canChooseText) ({ openMonitorPicker(MonitorPicker.Text, onLoadTextMonitors) }) else null
    SideEffect { externalInput?.cover(oledStandby || showSettings || monitorPicker != null || showThanks || textDraft != null) }
    if (oledStandby) {
        BackHandler { onOledStandby(false) }
        Box(Modifier.fillMaxSize().background(Color.Black)
            .clickable(onClickLabel = "Resume display") { onOledStandby(false) })
        return
    }
    LaunchedEffect(canChooseMirror, canChooseText) {
        if ((!canChooseMirror && monitorPicker == MonitorPicker.Mirror) ||
            (!canChooseText && monitorPicker == MonitorPicker.Text)) monitorPicker = null
    }
    LaunchedEffect(monitorPicker, mirrorMonitors, textMonitors) {
        if ((monitorPicker == MonitorPicker.Mirror && mirrorMonitors == null) ||
            (monitorPicker == MonitorPicker.Text && textMonitors == null)) {
            delay(4000)
            monitorListTimedOut = true
        }
    }
    LaunchedEffect(oledCare) {
        osdOffset = 0.dp
        if (oledCare) while (true) {
            delay(60_000)
            osdOffset = if (osdOffset == 0.dp) 8.dp else 0.dp
        }
    }

    LaunchedEffect(videoReceiver) {
        videoReceiver?.onConnected = {
            (context as? ComponentActivity)?.runOnUiThread { isConnected = true }
        }
        videoReceiver?.onDisconnected = {
            (context as? ComponentActivity)?.runOnUiThread { isConnected = false }
        }
    }

    // Auto-hide overlay shortly after connection
    LaunchedEffect(isConnected) {
        if (isConnected) {
            delay(3000)
            showOverlay = false
        } else {
            showOverlay = true
        }
    }

    LaunchedEffect(isConnected, showStats) {
        while (isConnected) {
            delay(1000)
            fps = videoReceiver?.getFps() ?: 0f
            mbps = videoReceiver?.getMbps() ?: 0f
        }
    }

    Box(
        modifier = Modifier
            .fillMaxSize()
            .background(Color.Black)
    ) {
        // Video surface — fills entire screen
        if (showMirror) AndroidView(
            factory = { ctx ->
                object : SurfaceView(ctx) {
                    override fun onPointerCaptureChange(hasCapture: Boolean) {
                        super.onPointerCaptureChange(hasCapture)
                        externalInput?.pointerCaptureChanged(hasCapture)
                    }
                }.apply {
                    holder.setFormat(android.graphics.PixelFormat.OPAQUE)
                    holder.addCallback(
                        object : android.view.SurfaceHolder.Callback {
                            override fun surfaceCreated(holder: android.view.SurfaceHolder) {
                                onSurfaceReady(this@apply)
                            }
                            override fun surfaceChanged(
                                holder: android.view.SurfaceHolder,
                                format: Int, width: Int, height: Int
                            ) {
                                onSurfaceReady(this@apply)
                            }
                            override fun surfaceDestroyed(holder: android.view.SurfaceHolder) {
                                onSurfaceDestroyed()
                            }
                        }
                    )
                }
            },
            modifier = Modifier.fillMaxSize()
        )

        // Pen-only: there is no picture coming, so say so instead of leaving
        // the user staring at a "waiting for the host" spinner forever.
        AnimatedVisibility(
            visible = penOnly,
            enter = fadeIn(),
            exit = fadeOut(),
            modifier = Modifier.fillMaxSize()
        ) {
            PenOnlyScreen(blankAfterSeconds = if (blankInPenMode) 8 else 0)
        }

        // Connection screen
        AnimatedVisibility(
            visible = showMirror && !isConnected && !penOnly,
            enter = fadeIn(),
            exit = fadeOut(),
            modifier = Modifier.fillMaxSize()
        ) {
            ConnectionScreen()
        }

        // Stats chip (top-left, only while streaming)
        if (showMirror && isConnected && showStats) {
            Surface(
                color = Color(0x99000000),
                shape = RoundedCornerShape(8.dp),
                modifier = Modifier
                    .align(Alignment.TopStart)
                    .padding(12.dp + osdOffset)
            ) {
                Text(
                    text = "%.0f fps   %.1f Mbps".format(fps, mbps),
                    fontSize = 12.sp,
                    color = Color(0xFFB0B0C0),
                    modifier = Modifier.padding(horizontal = 10.dp, vertical = 5.dp)
                )
            }
        }

        val sharedDevices = if (showMediaIndicator) buildList {
            for (kind in TabletMediaKind.values()) {
                if (mediaStatus[kind]?.active == true) add(kind.title.lowercase())
            }
            if (externalInputState == ExternalInputState.READY) add("keyboard and mouse")
        } else {
            emptyList()
        }
        if (sharedDevices.isNotEmpty()) {
            Surface(
                color = Color(0xE620202C),
                shape = RoundedCornerShape(8.dp),
                modifier = Modifier.align(Alignment.TopCenter).padding(12.dp + osdOffset).clickable { showSettings = true },
            ) {
                Text(
                    text = "Sharing ${sharedDevices.joinToString(" and ")}",
                    color = Color.White,
                    modifier = Modifier.padding(horizontal = 10.dp, vertical = 5.dp),
                )
            }
        }

        // Subtle settings handle (top-right). Sits above the video surface, so
        // taps here are NOT forwarded to the Linux host.
        val osdAlpha = if (penOnly && blankInPenMode) 0.18f else if (isConnected) 0.65f else 0.9f
        Row(
            modifier = Modifier
                .align(Alignment.TopEnd)
                .padding(10.dp + osdOffset)
                // Dimmer still while the screen is blanked: it is the one thing
                // left lit on an OLED panel.
                .alpha(if (oledCare) 1f else osdAlpha),
            horizontalArrangement = Arrangement.spacedBy(6.dp)
        ) {
            if (hostControls.switchMirror && mirrorScreen) {
                OsdButton("⇄", "Next monitor", oledCare, osdAlpha, openMirrorPicker, "Select mirror monitor") {
                    if (touchCapture?.advanceMirror() != true) {
                        Toast.makeText(context, "Mirror controls are disconnected", Toast.LENGTH_SHORT).show()
                    }
                }
            }
            if (hostControls.text && mirrorCanInput && osdInput != Prefs.OSD_INPUT_OFF) {
                val voice = osdInput == Prefs.OSD_INPUT_VOICE
                OsdButton(if (voice) "🎙" else "⌨", if (voice) "Voice input" else "Keyboard",
                    oledCare, osdAlpha, openTextPicker, "Select input monitor") {
                    onInputButton(osdInput)
                }
            }
            OsdButton("⚙", "Settings", oledCare, osdAlpha) { showSettings = true }
        }

        if (textDraft != null) {
            TextInputDialog(textDraft, onTextDraft, onSubmitText)
        }
        val picker = monitorPicker
        if (picker != null) {
            val mirror = picker == MonitorPicker.Mirror
            val options = if (mirror) {
                mirrorMonitors?.available?.map { MonitorOption(it.toString(), "Monitor $it") }
            } else {
                textMonitors?.available?.mapIndexed { index, name -> MonitorOption(name, "Monitor ${index + 1} · $name") }
                    ?.let { listOf(MonitorOption(null, "Follow displayed monitor")) + it }
            }
            val selected = if (mirror) mirrorMonitors?.selected?.toString() else textMonitors?.selected
            MonitorPickerDialog(if (mirror) "Select mirror monitor" else "Select input monitor", options, selected,
                monitorListTimedOut, onClose = { monitorPicker = null }) { monitor ->
                val sent = if (mirror) {
                    monitor == selected || monitor?.toIntOrNull()?.let { touchCapture?.selectMirrorMonitor(it) } == true
                } else {
                    touchCapture?.selectTextMonitor(monitor) == true
                }
                if (!sent) Toast.makeText(context, "Monitor selection is disconnected", Toast.LENGTH_SHORT).show()
                monitorPicker = null
            }
        }

        // One-time note after the first successful picture. Dismissable, never
        // repeated: the point is one honest ask, not a nag.
        if (showThanks) {
            Box(
                modifier = Modifier
                    .align(Alignment.BottomCenter)
                    .padding(24.dp)
                    .clip(RoundedCornerShape(14.dp))
                    .background(Color(0xE620202C))
                    .padding(16.dp)
            ) {
                Column {
                    Text("UScreen is working.", fontSize = 15.sp, color = Color.White, fontWeight = FontWeight.Bold)
                    Text(
                        "If it replaced a second monitor for you, a star on GitHub or a compatibility " +
                            "report helps other Linux users find it. This note appears only once.",
                        fontSize = 12.sp, color = Color(0xFFB0B0C0)
                    )
                    Row(modifier = Modifier.padding(top = 10.dp)) {
                        Text("Open GitHub", fontSize = 13.sp, color = Accent,
                            modifier = Modifier.clickable {
                                context.startActivity(android.content.Intent(android.content.Intent.ACTION_VIEW,
                                    android.net.Uri.parse("https://github.com/majmichu1/UScreen")))
                                onDismissThanks()
                            }.padding(end = 20.dp))
                        Text("Dismiss", fontSize = 13.sp, color = Color(0xFF9A9AB0),
                            modifier = Modifier.clickable { onDismissThanks() })
                    }
                }
            }
        }

        // "Update available" pill under the settings handle. Small, and gone
        // the moment there is nothing to say.
        if (updateAvailable != null) {
            Box(
                modifier = Modifier
                    .align(Alignment.TopEnd)
                    .padding(top = 56.dp + osdOffset, end = 10.dp + osdOffset)
                    .clip(RoundedCornerShape(14.dp))
                    .background(Color(0xCC20202C))
                    .clickable {
                        context.startActivity(
                            android.content.Intent(
                                android.content.Intent.ACTION_VIEW,
                                android.net.Uri.parse(UpdateCheck.RELEASES_PAGE)
                            )
                        )
                    }
                    .padding(horizontal = 10.dp, vertical = 6.dp)
            ) {
                Text("Update $updateAvailable available", fontSize = 12.sp, color = Color.White)
            }
        }

        if (showSettings) {
            SettingsSheet(
                prefs = prefs,
                mirror = hostControls.mirror,
                containerColor = if (oledCare) Color.Black else Color(0xFF16161F),
                localControls = {
                    LocalSwitch("Mirror-Screen",
                        "Show the selected UScreen display on this tablet.",
                        mirrorScreen && hostControls.mirror, hostControls.mirror, onMirrorScreen)
                    if (hostControls.mirror) {
                        LocalSwitch("Allow input from this mirror",
                            "Send touch, pen and enabled keyboard/mouse sharing as this tablet’s own devices.",
                            mirrorInput, hostControls.switchMirror && mirrorScreen, onMirrorInput)
                    }
                    LocalSwitch("OLED protection",
                        "Dim the tablet and periodically move the on-screen controls.",
                        oledCare, true, onOledCare)
                    if (oledCare) {
                        TextButton(onClick = {
                            showSettings = false
                            onOledStandby(true)
                        }) { Text("Black standby") }
                    }
                    Text("Input button", fontSize = 14.sp, color = Color.White)
                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        listOf("Off", "Keyboard", "Voice").forEachIndexed { mode, label ->
                            FilterChip(selected = osdInput == mode, onClick = {
                                osdInput = mode
                                prefs?.osdInput = mode
                            }, label = { Text(label) })
                        }
                    }
                    Spacer(Modifier.height(16.dp))
                },
                updateAvailable = updateAvailable,
                onOpenUpdate = {
                    context.startActivity(
                        android.content.Intent(
                            android.content.Intent.ACTION_VIEW,
                            android.net.Uri.parse(UpdateCheck.RELEASES_PAGE)
                        )
                    )
                },
                penOnly = penOnly,
                onPenOnlyChange = { wantPenOnly ->
                    // Fire and forget: the host answers with the mode it
                    // actually switched to, and that answer is what moves the
                    // UI. Flipping it here as well would show the new mode
                    // even when the host never got the message.
                    touchCapture?.sendMode(wantPenOnly)
                    showSettings = false
                },
                showStats = showStats,
                onShowStatsChange = {
                    showStats = it
                    prefs?.showStats = it
                },
                blankPenOnly = blankInPenMode,
                onBlankPenOnlyChange = {
                    blankInPenMode = it
                    prefs?.blankPenOnly = it
                },
                touchEnabled = touchOn,
                touchpadMode = touchpadOn,
                touchpadSpeed = touchpadSpeedPct,
                onTouchpadSpeedChange = {
                    touchpadSpeedPct = it
                    prefs?.touchpadSpeed = it
                    touchCapture?.setTouchpadSpeed(it)
                },
                onTouchpadModeChange = {
                    touchpadOn = it
                    prefs?.touchpadMode = it
                    touchCapture?.setTouchpadMode(it)
                },
                onTouchEnabledChange = {
                    touchOn = it
                    prefs?.touchEnabled = it
                    touchCapture?.setTouchEnabled(it)
                },
                orientation = orientationChoice,
                onOrientationChange = {
                    orientationChoice = it
                    onOrientationChange(it)
                },
                onApply = { bitrateKbps, newFps ->
                    prefs?.bitrateKbps = bitrateKbps
                    prefs?.fps = newFps
                    // The one moment the tablet speaks: the user chose these.
                    touchCapture?.sendConfig(bitrateKbps, newFps)
                },
                mediaControls = {
                    TabletMediaControls(
                        status = mediaStatus,
                        frontCamera = frontMediaCamera,
                        onCameraFacing = onMediaCameraFacing,
                        onToggle = onMediaToggle,
                        showIndicator = showMediaIndicator,
                        onShowIndicator = {
                            showMediaIndicator = it
                            prefs?.showMediaIndicator = it
                        },
                    )
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.spacedBy(12.dp),
                    ) {
                        Column(Modifier.weight(1f)) {
                            Text("Share keyboard and mouse")
                            if (shareExternalInput) {
                                val hint = when (externalInputState) {
                                    ExternalInputState.UNSUPPORTED -> "Update the UScreen host to share input."
                                    ExternalInputState.DISCONNECTED -> "Waiting for UScreen."
                                    else -> "Click the display to capture the mouse. Tap Settings on the tablet or press Ctrl+Alt+Esc to release it."
                                }
                                Text(hint, style = MaterialTheme.typography.bodySmall)
                            }
                        }
                        Switch(
                            checked = shareExternalInput,
                            onCheckedChange = {
                                shareExternalInput = it
                                prefs?.shareExternalInput = it
                                externalInput?.allow(it && mirrorCanInput)
                            },
                            modifier = Modifier.semantics { contentDescription = "Share keyboard and mouse" },
                        )
                    }
                    Spacer(Modifier.height(16.dp))
                },
                onDismiss = { showSettings = false }
            )
        }
    }
}

@Composable
@OptIn(ExperimentalFoundationApi::class)
private fun OsdButton(
    symbol: String,
    description: String,
    oledCare: Boolean,
    osdAlpha: Float,
    onLongClick: (() -> Unit)? = null,
    longClickLabel: String? = null,
    action: () -> Unit,
) {
    Box(
        Modifier.size(38.dp).clip(CircleShape).background(if (oledCare) Color.Black else Color(0xAA20202C))
            .semantics { contentDescription = description }
            .combinedClickable(onClick = action, onLongClick = onLongClick, onLongClickLabel = longClickLabel),
        contentAlignment = Alignment.Center
    ) {
        Text(symbol, fontSize = 18.sp, color = Color.White.copy(alpha = if (oledCare) osdAlpha else 1f))
    }
}

@Composable
private fun MonitorPickerDialog(
    title: String,
    monitors: List<MonitorOption>?,
    selectedId: String?,
    timedOut: Boolean,
    onClose: () -> Unit,
    onSelect: (String?) -> Unit,
) {
    AlertDialog(
        onDismissRequest = onClose,
        title = { Text(title) },
        text = {
            when {
                monitors == null -> Text(if (timedOut) "Could not load monitors" else "Loading monitors…")
                monitors.isEmpty() -> Text("No active UScreen monitors")
                else -> Column(Modifier.heightIn(max = 280.dp).verticalScroll(rememberScrollState())) {
                    for (monitor in monitors) {
                        val selected = selectedId == monitor.id
                        Row(
                            Modifier.fillMaxWidth()
                                .selectable(selected, role = Role.RadioButton, onClick = { onSelect(monitor.id) })
                                .heightIn(min = 48.dp),
                            verticalAlignment = Alignment.CenterVertically,
                        ) {
                            RadioButton(selected, onClick = null)
                            Spacer(Modifier.width(12.dp))
                            Text(monitor.label)
                        }
                    }
                }
            }
        },
        confirmButton = { TextButton(onClick = onClose) { Text("Close") } },
    )
}

@Composable
private fun LocalSwitch(title: String, detail: String, checked: Boolean, enabled: Boolean, change: (Boolean) -> Unit) {
    Row(Modifier.fillMaxWidth().padding(bottom = 12.dp), verticalAlignment = Alignment.CenterVertically) {
        Column(Modifier.weight(1f)) {
            Text(title, fontSize = 14.sp, color = Color.White)
            Text(detail, fontSize = 11.sp, color = Color(0xFFB0B0C0))
        }
        Spacer(Modifier.width(12.dp))
        Switch(checked, change, enabled = enabled, modifier = Modifier.semantics { contentDescription = title })
    }
}

@Composable
private fun TextInputDialog(text: String, onChange: (String?) -> Unit, onSubmit: (String) -> Unit) {
    val focus = remember { FocusRequester() }
    val keyboard = LocalSoftwareKeyboardController.current
    AlertDialog(
        onDismissRequest = { onChange(null) },
        title = { Text("Paste text on the computer") },
        text = {
            OutlinedTextField(
                text, { if (it.toByteArray().size <= 4096) onChange(it) },
                Modifier.focusRequester(focus), singleLine = true,
                label = { Text("Text") }
            )
            LaunchedEffect(Unit) {
                focus.requestFocus()
                keyboard?.show()
            }
        },
        confirmButton = {
            TextButton(onClick = { onSubmit(text) }, enabled = text.isNotBlank()) { Text("Paste") }
        },
        dismissButton = { TextButton(onClick = { onChange(null) }) { Text("Cancel") } }
    )
}

@Composable
private fun PenOnlyScreen(blankAfterSeconds: Int) {
    // After the explanation has been read the screen goes fully black: on an
    // OLED panel black pixels are off, and the explanation would otherwise sit
    // on screen for as long as the pen is in use.
    var blank by remember { mutableStateOf(false) }
    LaunchedEffect(blankAfterSeconds) {
        blank = false
        if (blankAfterSeconds > 0) {
            kotlinx.coroutines.delay(blankAfterSeconds * 1000L)
            blank = true
        }
    }
    if (blank) {
        Box(modifier = Modifier.fillMaxSize().background(Color.Black))
        return
    }
    Box(
        modifier = Modifier
            .fillMaxSize()
            .background(
                Brush.verticalGradient(
                    listOf(Color(0xFF0D0D14), Color(0xFF141B2A), Color(0xFF0D0D14))
                )
            ),
        contentAlignment = Alignment.Center
    ) {
        Column(horizontalAlignment = Alignment.CenterHorizontally) {
            Text("Graphics tablet", fontSize = 34.sp, fontWeight = FontWeight.Bold,
                color = Color.White)
            Spacer(Modifier.height(10.dp))
            Text(
                "Draw here — it goes to the screen on your computer.",
                fontSize = 15.sp, color = AccentSoft, textAlign = TextAlign.Center
            )
            Spacer(Modifier.height(28.dp))
            Text(
                "Nothing is streamed to this screen in this mode, so there is no\n" +
                    "display latency at all. Pressure, tilt and the eraser all work.",
                fontSize = 13.sp, lineHeight = 22.sp, color = Color(0xFF9A9AAE),
                textAlign = TextAlign.Center
            )
            if (blankAfterSeconds > 0) {
                Spacer(Modifier.height(18.dp))
                Text(
                    "The screen goes black in a few seconds to spare OLED panels. " +
                        "Settings are behind the faint ⚙ in the corner.",
                    fontSize = 12.sp, color = Color(0xFF6A6A7E), textAlign = TextAlign.Center
                )
            }
        }
    }
}

@Composable
private fun ConnectionScreen() {
    Box(
        modifier = Modifier
            .fillMaxSize()
            .background(
                Brush.verticalGradient(
                    listOf(Color(0xFF0D0D14), Color(0xFF14142A), Color(0xFF0D0D14))
                )
            ),
        contentAlignment = Alignment.Center
    ) {
        Column(horizontalAlignment = Alignment.CenterHorizontally) {
            Text(
                text = "UScreen",
                fontSize = 42.sp,
                fontWeight = FontWeight.Bold,
                color = Color.White
            )
            Text(
                text = "USB second display",
                fontSize = 15.sp,
                color = AccentSoft
            )
            Spacer(modifier = Modifier.height(36.dp))
            CircularProgressIndicator(
                color = Accent,
                strokeWidth = 3.dp,
                modifier = Modifier.size(40.dp)
            )
            Spacer(modifier = Modifier.height(36.dp))
            Card(
                shape = RoundedCornerShape(16.dp),
                colors = CardDefaults.cardColors(containerColor = Color(0x8C1A1A2A))
            ) {
                Column(
                    modifier = Modifier.padding(horizontal = 28.dp, vertical = 20.dp),
                    horizontalAlignment = Alignment.CenterHorizontally
                ) {
                    Text(
                        text = "Waiting for the host…",
                        fontSize = 16.sp,
                        color = Warn,
                        fontWeight = FontWeight.Medium
                    )
                    Spacer(modifier = Modifier.height(10.dp))
                    Text(
                        text = "1. Connect the USB cable\n" +
                            "2. Allow USB debugging if asked\n" +
                            "3. Make sure uscreen is running on your PC",
                        fontSize = 13.sp,
                        lineHeight = 22.sp,
                        color = Color(0xFF9A9AAE),
                        textAlign = TextAlign.Start
                    )
                }
            }
        }
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
private fun SettingsSheet(
    prefs: Prefs?,
    mirror: Boolean,
    containerColor: Color,
    localControls: @Composable () -> Unit,
    updateAvailable: String?,
    onOpenUpdate: () -> Unit,
    penOnly: Boolean,
    onPenOnlyChange: (Boolean) -> Unit,
    showStats: Boolean,
    onShowStatsChange: (Boolean) -> Unit,
    blankPenOnly: Boolean,
    onBlankPenOnlyChange: (Boolean) -> Unit,
    touchEnabled: Boolean,
    touchpadMode: Boolean,
    touchpadSpeed: Int,
    onTouchpadSpeedChange: (Int) -> Unit,
    onTouchpadModeChange: (Boolean) -> Unit,
    onTouchEnabledChange: (Boolean) -> Unit,
    orientation: Int,
    onOrientationChange: (Int) -> Unit,
    onApply: (bitrateKbps: Int, fps: Int) -> Unit,
    mediaControls: @Composable () -> Unit,
    onDismiss: () -> Unit,
) {
    var bitrateMbps by remember {
        mutableStateOf((prefs?.bitrateKbps ?: Prefs.DEFAULT_BITRATE_KBPS) / 1000f)
    }
    var fpsChoice by remember { mutableStateOf(prefs?.fps ?: Prefs.DEFAULT_FPS) }

    ModalBottomSheet(
        onDismissRequest = onDismiss,
        containerColor = containerColor
    ) {
        // Scrolls: on a landscape phone or a 600 px tablet the sheet is taller
        // than the screen, and everything below the first few settings was
        // unreachable (#27).
        Column(
            modifier = Modifier
                .verticalScroll(androidx.compose.foundation.rememberScrollState())
                .padding(horizontal = 24.dp, vertical = 8.dp)
        ) {
            Text(
                "Settings",
                fontSize = 20.sp,
                fontWeight = FontWeight.Bold,
                color = Color.White
            )
            Spacer(Modifier.height(20.dp))
            localControls()

            if (updateAvailable != null) {
                Row(
                    verticalAlignment = Alignment.CenterVertically,
                    modifier = Modifier
                        .fillMaxWidth()
                        .clip(RoundedCornerShape(10.dp))
                        .background(Color(0x3350507A))
                        .clickable { onOpenUpdate() }
                        .padding(12.dp)
                ) {
                    Column(modifier = Modifier.weight(1f)) {
                        Text("Update available: $updateAvailable", fontSize = 14.sp, color = Color.White)
                        Text(
                            "Tap to open the release page. Update the desktop side too — they ship together.",
                            fontSize = 11.sp,
                            color = Color(0xFF9A9AB0)
                        )
                    }
                }
                Spacer(Modifier.height(16.dp))
            }

            mediaControls()

            if (!mirror) Row(
                verticalAlignment = Alignment.CenterVertically,
                modifier = Modifier.fillMaxWidth()
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text("Graphics tablet", fontSize = 14.sp, color = Color(0xFFB0B0C0))
                    Text(
                        "Draw on the computer's own screen with the pen, " +
                            "instead of showing a second screen here",
                        fontSize = 11.sp,
                        color = Color(0xFF6A6A7E)
                    )
                }
                Spacer(Modifier.width(12.dp))
                Switch(
                    checked = penOnly,
                    onCheckedChange = onPenOnlyChange,
                    colors = SwitchDefaults.colors(checkedTrackColor = Accent)
                )
            }
            Spacer(Modifier.height(20.dp))

            // Which way round the tablet is held. Applies at once, in both
            // modes, and needs no Apply: it is the tablet's own business, the
            // host never sees it. Automatic uses the tilt sensor directly;
            // with it off, the two pinned directions appear.
            Row(
                verticalAlignment = Alignment.CenterVertically,
                modifier = Modifier.fillMaxWidth()
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text("Rotate automatically", fontSize = 14.sp, color = Color(0xFFB0B0C0))
                    Text(
                        "Follow the tilt sensor between the two landscape directions",
                        fontSize = 11.sp,
                        color = Color(0xFF6A6A7E)
                    )
                }
                Spacer(Modifier.width(12.dp))
                Switch(
                    checked = orientation == Prefs.ORIENTATION_AUTO,
                    onCheckedChange = { auto ->
                        onOrientationChange(
                            if (auto) Prefs.ORIENTATION_AUTO else Prefs.ORIENTATION_CAMERA_DOWN
                        )
                    },
                    colors = SwitchDefaults.colors(checkedTrackColor = Accent)
                )
            }
            if (orientation != Prefs.ORIENTATION_AUTO) {
                Spacer(Modifier.height(8.dp))
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    listOf(
                        Prefs.ORIENTATION_CAMERA_UP to "Camera up",
                        Prefs.ORIENTATION_CAMERA_DOWN to "Camera down",
                    ).forEach { (value, label) ->
                        FilterChip(
                            selected = orientation == value,
                            onClick = { onOrientationChange(value) },
                            label = { Text(label) },
                            colors = FilterChipDefaults.filterChipColors(
                                selectedContainerColor = Accent,
                                selectedLabelColor = Color.White
                            )
                        )
                    }
                }
                Text(
                    "Camera down is the usual way to hold it for drawing.",
                    fontSize = 11.sp,
                    color = Color(0xFF6A6A7E)
                )
            }
            Spacer(Modifier.height(20.dp))

            if (!mirror && !penOnly) {
            Text(
                "Bitrate: ${bitrateMbps.roundToInt()} Mbps",
                fontSize = 14.sp,
                color = Color(0xFFB0B0C0)
            )
            Slider(
                value = bitrateMbps,
                onValueChange = { bitrateMbps = it },
                valueRange = (Prefs.MIN_BITRATE_KBPS / 1000).toFloat()..
                        (Prefs.MAX_BITRATE_KBPS / 1000).toFloat(),
                steps = 10,
                colors = SliderDefaults.colors(thumbColor = Accent, activeTrackColor = Accent)
            )
            Text(
                "20 Mbps is plenty for text and UI. Going higher does not look sharper once " +
                    "the USB link is saturated — it only adds delay.",
                fontSize = 11.sp,
                color = Color(0xFF6A6A7E)
            )
            Spacer(Modifier.height(20.dp))

            Text("Frame rate", fontSize = 14.sp, color = Color(0xFFB0B0C0))
            Spacer(Modifier.height(8.dp))
            Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                // 120 is not offered: the generated EDID caps the virtual mode
                // at 90 Hz, so anything above would be duplicate frames.
                listOf(30, 60, 90).forEach { f ->
                    FilterChip(
                        selected = fpsChoice == f,
                        onClick = { fpsChoice = f },
                        label = { Text("$f fps") },
                        colors = FilterChipDefaults.filterChipColors(
                            selectedContainerColor = Accent,
                            selectedLabelColor = Color.White
                        )
                    )
                }
            }
            Spacer(Modifier.height(20.dp))
            }

            Row(
                verticalAlignment = Alignment.CenterVertically,
                modifier = Modifier.fillMaxWidth()
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text("Show stats overlay", fontSize = 14.sp, color = Color(0xFFB0B0C0))
                    Text(
                        "FPS and bandwidth in the corner",
                        fontSize = 11.sp,
                        color = Color(0xFF6A6A7E)
                    )
                }
                Switch(
                    checked = showStats,
                    onCheckedChange = onShowStatsChange,
                    colors = SwitchDefaults.colors(checkedTrackColor = Accent)
                )
            }
            Spacer(Modifier.height(20.dp))

            // OLED care for graphics-tablet mode. Applies at once.
            Row(
                verticalAlignment = Alignment.CenterVertically,
                modifier = Modifier.fillMaxWidth()
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text("Black screen in graphics tablet mode", fontSize = 14.sp, color = Color(0xFFB0B0C0))
                    Text(
                        "Nothing is streamed there, so the screen goes black a few seconds after " +
                            "it starts instead of showing the same text for hours",
                        fontSize = 11.sp,
                        color = Color(0xFF6A6A7E)
                    )
                }
                Spacer(Modifier.width(12.dp))
                Switch(
                    checked = blankPenOnly,
                    onCheckedChange = onBlankPenOnlyChange,
                    colors = SwitchDefaults.colors(checkedTrackColor = Accent)
                )
            }
            Spacer(Modifier.height(20.dp))

            // Fingers or pen only. Applies at once; the host never sees it.
            Row(
                verticalAlignment = Alignment.CenterVertically,
                modifier = Modifier.fillMaxWidth()
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text("Touch input", fontSize = 14.sp, color = Color(0xFFB0B0C0))
                    Text(
                        "Off sends only the pen, which keeps a resting hand from doing anything",
                        fontSize = 11.sp,
                        color = Color(0xFF6A6A7E)
                    )
                }
                Spacer(Modifier.width(12.dp))
                Switch(
                    checked = touchEnabled,
                    onCheckedChange = onTouchEnabledChange,
                    colors = SwitchDefaults.colors(checkedTrackColor = Accent)
                )
            }
            Spacer(Modifier.height(20.dp))

            // Fingers as a laptop touchpad. Applies at once, like touch input.
            Row(
                verticalAlignment = Alignment.CenterVertically,
                modifier = Modifier.fillMaxWidth()
            ) {
                Column(modifier = Modifier.weight(1f)) {
                    Text("Touchpad mode", fontSize = 14.sp, color = Color(0xFFB0B0C0))
                    Text(
                        "Fingers move the pointer like a laptop touchpad: tap to click, two fingers to scroll or right-click. The pen is unchanged. Turn on Graphics tablet as well to use the whole tablet as a touchpad with a dark screen",
                        fontSize = 11.sp,
                        color = Color(0xFF6A6A7E)
                    )
                }
                Spacer(Modifier.width(12.dp))
                Switch(
                    checked = touchpadMode,
                    onCheckedChange = onTouchpadModeChange,
                    enabled = touchEnabled,
                    colors = SwitchDefaults.colors(checkedTrackColor = Accent)
                )
            }
            if (touchpadMode) {
                Spacer(Modifier.height(8.dp))
                Text(
                    "Touchpad speed: $touchpadSpeed%",
                    fontSize = 14.sp,
                    color = Color(0xFFB0B0C0)
                )
                Slider(
                    value = touchpadSpeed.toFloat(),
                    onValueChange = { onTouchpadSpeedChange((it / 5f).roundToInt() * 5) },
                    valueRange = 25f..300f,
                    colors = SliderDefaults.colors(thumbColor = Accent, activeTrackColor = Accent)
                )
            }
            Spacer(Modifier.height(24.dp))

            if (!mirror && !penOnly) {
                Button(
                    onClick = {
                        onApply((bitrateMbps * 1000).roundToInt(), fpsChoice)
                        onDismiss()
                    },
                    modifier = Modifier.fillMaxWidth(),
                    colors = ButtonDefaults.buttonColors(containerColor = Accent)
                ) {
                    Text("Apply", fontSize = 16.sp, modifier = Modifier.padding(vertical = 4.dp))
                }
                Spacer(Modifier.height(8.dp))
                Text(
                    "Applying restarts the stream for a moment.",
                    fontSize = 11.sp,
                    color = Color(0xFF6A6A7E),
                    textAlign = TextAlign.Center,
                    modifier = Modifier.fillMaxWidth()
                )
            }
            Spacer(Modifier.height(24.dp))
        }
    }
}
