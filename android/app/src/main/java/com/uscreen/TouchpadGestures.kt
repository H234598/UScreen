package com.uscreen

import kotlin.math.hypot

/**
 * Turns finger contacts into what a laptop touchpad does: move, click, drag,
 * right-click and scroll. It knows nothing about Android; the caller feeds
 * it contacts (an id, a position in pixels, a time in milliseconds) and gets
 * plain mouse actions back through [Output].
 *
 *  - one finger moving: pointer movement
 *  - quick tap: left click
 *  - tap, then touch again and move: drag with the left button held; touch and
 *    lift without moving is a second click (double click)
 *  - two fingers moving: scroll
 *  - quick two-finger tap: right click; three fingers: middle click
 *
 * A finger left over after a two-finger gesture does nothing until every
 * finger is up, otherwise lifting one finger would make the pointer jump.
 */
internal class TouchpadGestures(
    private val out: Output,
    /** Pointer speed: pixels of finger travel to pixels sent to the computer. */
    var gain: Float = DEFAULT_GAIN,
) {
    interface Output {
        fun move(dx: Float, dy: Float)
        /** 0 = left, 1 = right, 2 = middle. */
        fun button(button: Int, down: Boolean)
        fun scroll(dx: Float, dy: Float, anchor: ScrollAnchor?)
    }

    data class ScrollAnchor(val x: Float, val y: Float)

    private enum class Mode { IDLE, TAP_OR_MOVE, MOVING, DRAGGING, SCROLLING, ABSORBING }

    private class Contact(var x: Float, var y: Float, val downX: Float, val downY: Float)

    private val contacts = LinkedHashMap<Int, Contact>()
    private var mode = Mode.IDLE
    private var startTime = 0L
    private var maxFingers = 0
    private var travelled = false
    private var lastTapUp = -1L
    private var dragCandidate = false
    private var scrollSlopPassed = false
    private var scrollStarted = false
    private var scrollAnchor = ScrollAnchor(0f, 0f)
    private var sampleScrollX = 0f
    private var sampleScrollY = 0f

    /** A new Android gesture also closes one whose final event never arrived. */
    fun beginGesture() {
        if (contacts.isNotEmpty()) cancel()
    }

    fun down(id: Int, x: Float, y: Float, time: Long) {
        if (contacts.isEmpty()) {
            startTime = time
            maxFingers = 0
            travelled = false
            scrollSlopPassed = false
            scrollStarted = false
            dragCandidate = lastTapUp >= 0 && time - lastTapUp <= DOUBLE_TAP_MS
            mode = Mode.TAP_OR_MOVE
        }
        contacts[id] = Contact(x, y, x, y)
        maxFingers = maxOf(maxFingers, contacts.size)
        if (contacts.size >= 2) {
            // A second finger: this is a scroll or a multi-finger tap, never a
            // drag, and a pointer already in motion stops where it is.
            dragCandidate = false
            if (mode == Mode.DRAGGING) {
                out.button(0, false)
                mode = Mode.ABSORBING
            } else if (mode != Mode.ABSORBING) {
                if (contacts.size == 2) {
                    val first = contacts.values.first()
                    scrollAnchor = ScrollAnchor((first.x + x) / 2f, (first.y + y) / 2f)
                }
                mode = Mode.SCROLLING
            }
        }
    }

    fun move(id: Int, x: Float, y: Float) {
        val c = contacts[id] ?: return
        val dx = x - c.x
        val dy = y - c.y
        c.x = x
        c.y = y
        when (mode) {
            Mode.TAP_OR_MOVE -> {
                if (hypot(x - c.downX, y - c.downY) > SLOP_PX) {
                    travelled = true
                    // Everything since the finger landed, so nothing is lost
                    // to the dead zone.
                    val ox = x - c.downX
                    val oy = y - c.downY
                    if (dragCandidate) {
                        out.button(0, true)
                        mode = Mode.DRAGGING
                    } else {
                        mode = Mode.MOVING
                    }
                    out.move(ox * gain, oy * gain)
                }
            }
            Mode.MOVING, Mode.DRAGGING -> out.move(dx * gain, dy * gain)
            Mode.SCROLLING -> {
                sampleScrollX += dx
                sampleScrollY += dy
            }
            else -> {}
        }
    }

    /** Finish a motion sample after all its pointer positions have been updated. */
    fun finishMotionSample(allowScroll: Boolean = true) {
        val dx = sampleScrollX
        val dy = sampleScrollY
        sampleScrollX = 0f
        sampleScrollY = 0f
        if (mode != Mode.SCROLLING || contacts.size < 2) return

        if (!scrollSlopPassed) {
            scrollSlopPassed = contacts.values.any { hypot(it.x - it.downX, it.y - it.downY) > SLOP_PX }
            if (!scrollSlopPassed) return
            // A pinch can exceed the tap slop without moving its centre.
            travelled = true
        }
        if (!allowScroll || dx == 0f && dy == 0f) return

        // Send one average per sample. Individual fingers can move in
        // opposite directions while their centre moves in just one.
        val anchor = if (scrollStarted) null else scrollAnchor
        scrollStarted = true
        out.scroll(-dx / contacts.size, -dy / contacts.size, anchor)
    }

    fun up(id: Int, time: Long, cancelled: Boolean = false) {
        if (contacts.remove(id) == null) return
        if (cancelled) travelled = true
        if (contacts.isNotEmpty()) {
            if (mode == Mode.SCROLLING || mode == Mode.MOVING) mode = Mode.ABSORBING
            return
        }

        val quick = time - startTime <= TAP_MS
        when (mode) {
            Mode.TAP_OR_MOVE, Mode.SCROLLING, Mode.ABSORBING -> {
                if (!travelled && quick) {
                    when (maxFingers) {
                        1 -> {
                            click(0)
                            lastTapUp = time
                        }
                        2 -> click(1)
                        3 -> click(2)
                    }
                    if (maxFingers != 1) lastTapUp = -1
                } else {
                    lastTapUp = -1
                }
            }
            Mode.DRAGGING -> {
                out.button(0, false)
                lastTapUp = -1
            }
            else -> lastTapUp = -1
        }
        mode = Mode.IDLE
    }

    /** The system took the touch away (a gesture, a dialog, the pen). */
    fun cancel() {
        if (mode == Mode.DRAGGING) out.button(0, false)
        contacts.clear()
        mode = Mode.IDLE
        lastTapUp = -1
        sampleScrollX = 0f
        sampleScrollY = 0f
    }

    private fun click(button: Int) {
        out.button(button, true)
        out.button(button, false)
    }

    companion object {
        /** Travel before a touch counts as movement and not a tap. */
        const val DEFAULT_GAIN = 1.6f
        const val SLOP_PX = 12f
        const val TAP_MS = 250L
        const val DOUBLE_TAP_MS = 300L
    }
}
