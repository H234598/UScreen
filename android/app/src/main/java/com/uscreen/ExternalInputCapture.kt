package com.uscreen

import android.content.Context
import android.hardware.input.InputManager
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.util.SparseBooleanArray
import android.util.SparseIntArray
import android.view.InputDevice
import android.view.KeyEvent
import android.view.MotionEvent
import android.view.SurfaceView
import org.json.JSONObject

/** Owns foreground keyboard input and the pointer capture of the video surface. */
internal class ExternalInputCapture(context: Context, private val control: TouchCapture) :
    InputManager.InputDeviceListener {
    private val inputs = context.getSystemService(InputManager::class.java)
    private var surface: SurfaceView? = null
    private var allowed = false
    private var focused = false
    private var covered = false
    private val heldKeys = mutableSetOf<Pair<Int, Int>>()
    private val mouseButtons = SparseIntArray()
    private val activationPresses = SparseBooleanArray()
    private var escapeReleaseDevice: Int? = null

    fun start() {
        inputs?.registerInputDeviceListener(this, Handler(Looper.getMainLooper()))
    }

    fun stop() {
        inputs?.unregisterInputDeviceListener(this)
    }

    fun attach(view: SurfaceView?) {
        if (surface === view) return
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            surface?.releasePointerCapture()
            surface?.setOnCapturedPointerListener(null)
            view?.setOnCapturedPointerListener { _, event -> capturedMouse(event) }
        }
        surface = view
        updateScope()
    }

    private fun releasePointerCapture() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) surface?.releasePointerCapture()
    }

    fun allow(value: Boolean) {
        allowed = value
        updateScope()
    }

    fun focus(value: Boolean) {
        focused = value
        updateScope()
    }

    fun cover(value: Boolean) {
        if (covered == value) return
        covered = value
        updateScope()
    }

    private fun updateScope() {
        val active = allowed && focused && !covered && surface != null
        control.requestExternalInput(active)
        if (!active) clearLocalState()
    }

    fun connectionChanged(state: ExternalInputState) {
        if (state != ExternalInputState.READY) clearLocalState()
    }

    private fun clearLocalState() {
        heldKeys.clear()
        escapeReleaseDevice = null
        mouseButtons.clear()
        activationPresses.clear()
        releasePointerCapture()
    }

    fun key(event: KeyEvent): Boolean {
        if (event.keyCode == KeyEvent.KEYCODE_ESCAPE && event.deviceId == escapeReleaseDevice) {
            if (event.action == KeyEvent.ACTION_UP) escapeReleaseDevice = null
            return true
        }
        if (control.externalInputState != ExternalInputState.READY ||
            !event.isFromSource(InputDevice.SOURCE_KEYBOARD) ||
            event.device?.keyboardType != InputDevice.KEYBOARD_TYPE_ALPHABETIC ||
            !isExternal(event.device)) return false

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O &&
            event.action == KeyEvent.ACTION_DOWN && event.keyCode == KeyEvent.KEYCODE_ESCAPE &&
            event.isCtrlPressed && event.isAltPressed && surface?.hasPointerCapture() == true) {
            escapeReleaseDevice = event.deviceId
            releasePointerCapture()
            return true
        }

        // Android exposes the Linux scan code for physical HID keys. Preserve
        // the key position so the Linux desktop applies its own layout.
        val code = event.scanCode
        if (!keyboardKey(code)) return false
        val key = event.deviceId to code
        when (event.action) {
            KeyEvent.ACTION_DOWN -> {
                if (key in heldKeys) return true
                if (heldKeys.none { it.second == code } && !sendKey(code, true)) return false
                heldKeys.add(key)
            }
            KeyEvent.ACTION_UP -> {
                if (!heldKeys.remove(key)) return false
                if (heldKeys.none { it.second == code }) sendKey(code, false)
            }
            else -> return false
        }
        return true
    }

    private fun sendKey(code: Int, down: Boolean) =
        control.sendExternalEvent(JSONObject().put("kind", "key").put("code", code).put("down", down))

    fun mouseClick(event: MotionEvent): Boolean {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O ||
            control.externalInputState != ExternalInputState.READY ||
            !event.isFromSource(InputDevice.SOURCE_MOUSE) || !isExternal(event.device)) return false
        val view = surface ?: return false
        if (event.actionMasked == MotionEvent.ACTION_DOWN && !view.hasPointerCapture()) {
            view.isFocusableInTouchMode = true
            if (view.requestFocus()) {
                mouseButtons.put(event.deviceId, 0)
                activationPresses.put(event.deviceId, true)
                view.requestPointerCapture()
            }
        }
        return true
    }

    fun pointerCaptureChanged(captured: Boolean) {
        if (captured) {
            if (control.externalInputState != ExternalInputState.READY) releasePointerCapture()
            return
        }
        if (mouseButtons.size() == 0) return
        mouseButtons.clear()
        activationPresses.clear()
        sendMouse()
    }

    private fun capturedMouse(event: MotionEvent): Boolean {
        if (control.externalInputState != ExternalInputState.READY || !isExternal(event.device) ||
            (!event.isFromSource(InputDevice.SOURCE_MOUSE_RELATIVE) &&
                event.device?.supportsSource(InputDevice.SOURCE_MOUSE) != true)) return false
        if (event.actionMasked == MotionEvent.ACTION_CANCEL) {
            releasePointerCapture()
            pointerCaptureChanged(false)
            return true
        }
        val deviceId = event.deviceId
        var deviceButtons = event.buttonState and 31
        if (activationPresses.get(deviceId)) {
            if (deviceButtons and MotionEvent.BUTTON_PRIMARY == 0) activationPresses.delete(deviceId)
            deviceButtons = deviceButtons and MotionEvent.BUTTON_PRIMARY.inv()
        }
        // Each Android event reports one mouse. Linux receives one combined pointer.
        mouseButtons.put(deviceId, deviceButtons)
        val buttons = combinedMouseButtons()
        when (event.actionMasked) {
            MotionEvent.ACTION_MOVE, MotionEvent.ACTION_HOVER_MOVE -> {
                var dx = event.x
                var dy = event.y
                for (i in 0 until event.historySize) {
                    dx += event.getHistoricalX(i)
                    dy += event.getHistoricalY(i)
                }
                sendMouse(dx = dx, dy = dy, buttons = buttons)
            }
            MotionEvent.ACTION_SCROLL -> sendMouse(
                horizontal = event.getAxisValue(MotionEvent.AXIS_HSCROLL),
                vertical = event.getAxisValue(MotionEvent.AXIS_VSCROLL),
                buttons = buttons,
            )
            MotionEvent.ACTION_DOWN, MotionEvent.ACTION_UP,
            MotionEvent.ACTION_BUTTON_PRESS, MotionEvent.ACTION_BUTTON_RELEASE ->
                sendMouse(buttons = buttons)
        }
        return true
    }

    private fun combinedMouseButtons(): Int {
        var buttons = 0
        for (i in 0 until mouseButtons.size()) buttons = buttons or mouseButtons.valueAt(i)
        return buttons
    }

    private fun sendMouse(
        dx: Float = 0f,
        dy: Float = 0f,
        horizontal: Float = 0f,
        vertical: Float = 0f,
        buttons: Int = 0,
    ) {
        control.sendExternalEvent(JSONObject().put("kind", "mouse")
            .put("dx", dx.toDouble()).put("dy", dy.toDouble())
            .put("horizontal", horizontal.toDouble()).put("vertical", vertical.toDouble())
            .put("buttons", buttons))
    }

    override fun onInputDeviceAdded(deviceId: Int) = Unit

    override fun onInputDeviceChanged(deviceId: Int) {
        val device = inputs?.getInputDevice(deviceId)
        if (device == null || !isExternal(device)) {
            onInputDeviceRemoved(deviceId)
            return
        }
        if (device.keyboardType != InputDevice.KEYBOARD_TYPE_ALPHABETIC ||
            !device.supportsSource(InputDevice.SOURCE_KEYBOARD)) releaseKeys(deviceId)
        // Android changes the mouse source when pointer capture starts or ends.
        if (!device.supportsSource(InputDevice.SOURCE_MOUSE) &&
            !device.supportsSource(InputDevice.SOURCE_MOUSE_RELATIVE)) releaseMouse(deviceId)
    }

    override fun onInputDeviceRemoved(deviceId: Int) {
        releaseKeys(deviceId)
        releaseMouse(deviceId)
    }

    private fun releaseKeys(deviceId: Int) {
        if (escapeReleaseDevice == deviceId) escapeReleaseDevice = null
        for (key in heldKeys.filter { it.first == deviceId }) {
            heldKeys.remove(key)
            val code = key.second
            if (heldKeys.none { it.second == code }) sendKey(code, false)
        }
    }

    private fun releaseMouse(deviceId: Int) {
        val index = mouseButtons.indexOfKey(deviceId)
        if (index < 0) return
        mouseButtons.removeAt(index)
        activationPresses.delete(deviceId)
        sendMouse(buttons = combinedMouseButtons())
        if (mouseButtons.size() == 0) releasePointerCapture()
    }

    private fun isExternal(device: InputDevice?): Boolean =
        device != null && !device.isVirtual &&
            (Build.VERSION.SDK_INT < Build.VERSION_CODES.Q || device.isExternal)

    // Keep in sync with the allowlist that the Linux device advertises.
    private fun keyboardKey(code: Int): Boolean = when (code) {
        in 1..83, in 85..98, in 100..111, in 117..119, in 121..127, 139, in 183..194 -> true
        else -> false
    }
}
