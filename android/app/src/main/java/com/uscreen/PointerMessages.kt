package com.uscreen

private fun StringBuilder.appendPointerNumber(value: Double): StringBuilder {
    require(value.isFinite()) { "Invalid pointer coordinate or pressure: $value" }
    val integer = value.toLong()
    // Match the Android JSON number spelling without allocating an object for every field.
    return when {
        value.toRawBits() == Long.MIN_VALUE -> append("-0")
        integer.toDouble() == value -> append(integer)
        else -> append(value)
    }
}

internal fun touchMessage(x: Float, y: Float, pressure: Double, action: Int, slot: Int): String =
    buildString(128) {
        append("{\"type\":\"touch\",\"x\":").appendPointerNumber(x.toDouble())
        append(",\"y\":").appendPointerNumber(y.toDouble())
        append(",\"pressure\":").appendPointerNumber(pressure.coerceIn(0.0, 1.0))
        append(",\"action\":").append(action)
        append(",\"slot\":").append(slot)
        append('}')
    }

internal fun penMessage(
    x: Double, y: Double, pressure: Double, tiltX: Double, tiltY: Double, eraser: Boolean, action: Int,
): String = buildString(192) {
    append("{\"type\":\"pen\",\"x\":").appendPointerNumber(x)
    append(",\"y\":").appendPointerNumber(y)
    append(",\"pressure\":").appendPointerNumber(pressure.coerceIn(0.0, 1.0))
    append(",\"tilt_x\":").appendPointerNumber(tiltX)
    append(",\"tilt_y\":").appendPointerNumber(tiltY)
    append(",\"eraser\":").append(eraser)
    append(",\"action\":").append(action)
    append('}')
}

internal fun relativePointerMessage(dx: Float, dy: Float): String = buildString(80) {
    append("{\"type\":\"rel\",\"dx\":").appendPointerNumber(dx.toDouble())
    append(",\"dy\":").appendPointerNumber(dy.toDouble())
    append('}')
}

internal fun externalKeyMessage(code: Int, down: Boolean): String =
    "{\"type\":\"external_event\",\"event\":{\"kind\":\"key\",\"code\":$code,\"down\":$down}}"

internal fun externalMouseMessage(dx: Float, dy: Float, horizontal: Float, vertical: Float, buttons: Int): String =
    buildString(160) {
        append("{\"type\":\"external_event\",\"event\":{\"kind\":\"mouse\",\"dx\":").appendPointerNumber(dx.toDouble())
        append(",\"dy\":").appendPointerNumber(dy.toDouble())
        append(",\"horizontal\":").appendPointerNumber(horizontal.toDouble())
        append(",\"vertical\":").appendPointerNumber(vertical.toDouble())
        append(",\"buttons\":").append(buttons).append("}}")
    }

internal fun scrollMessage(
    dx: Float, dy: Float, anchor: TouchpadGestures.ScrollAnchor?, width: Int, height: Int,
): String = buildString(if (anchor == null) 80 else 160) {
    append("{\"type\":\"scroll\",\"dx\":").appendPointerNumber(dx.toDouble())
    append(",\"dy\":").appendPointerNumber(dy.toDouble())
    if (anchor != null) {
        append(",\"start\":true")
        if (width > 0 && height > 0) {
            append(",\"anchor\":{\"x\":").appendPointerNumber((anchor.x / width).toDouble())
            append(",\"y\":").appendPointerNumber((anchor.y / height).toDouble())
            append('}')
        }
    }
    append('}')
}
