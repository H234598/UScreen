package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test

class PointerMessagesTest {
    @Test fun touchKeepsTheWidenedCoordinateAndClampsPressure() {
        assertEquals(
            """{"type":"touch","x":0.10000000149011612,"y":-0,"pressure":1,"action":2,"slot":15}""",
            touchMessage(0.1f, -0.0f, 1.25, 2, 15),
        )
        assertEquals(
            """{"type":"touch","x":0,"y":0.5,"pressure":0,"action":1,"slot":0}""",
            touchMessage(0f, 0.5f, -0.25, 1, 0),
        )
    }

    @Test fun penKeepsTiltAndEraserStateAndRelativeMotionKeepsItsSign() {
        assertEquals(
            """{"type":"pen","x":0.25,"y":0.5,"pressure":0.125,"tilt_x":-12.5,"tilt_y":2,"eraser":true,"action":0}""",
            penMessage(0.25, 0.5, 0.125, -12.5, 2.0, true, 0),
        )
        assertEquals("""{"type":"rel","dx":-1.25,"dy":2}""", relativePointerMessage(-1.25f, 2f))
    }

    @Test fun scrollCanStartWithoutAnAnchorAndSubsequentSamplesOmitStart() {
        val anchor = TouchpadGestures.ScrollAnchor(50f, 75f)
        assertEquals(
            """{"type":"scroll","dx":0,"dy":-3,"start":true,"anchor":{"x":0.25,"y":0.75}}""",
            scrollMessage(0f, -3f, anchor, 200, 100),
        )
        assertEquals(
            """{"type":"scroll","dx":0,"dy":-3,"start":true}""",
            scrollMessage(0f, -3f, anchor, 200, 0),
        )
        assertEquals("""{"type":"scroll","dx":0,"dy":-3}""", scrollMessage(0f, -3f, null, 200, 100))
    }

    @Test fun externalInputKeepsTheEnvelopeAndAllMouseAndKeyboardFields() {
        assertEquals(
            """{"type":"external_event","event":{"kind":"mouse","dx":-1.25,"dy":0.10000000149011612,"horizontal":-0,"vertical":-2,"buttons":17}}""",
            externalMouseMessage(-1.25f, 0.1f, -0.0f, -2f, 17),
        )
        assertEquals(
            """{"type":"external_event","event":{"kind":"mouse","dx":0,"dy":0,"horizontal":0,"vertical":0,"buttons":0}}""",
            externalMouseMessage(0f, 0f, 0f, 0f, 0),
        )
        for (down in listOf(true, false)) {
            assertEquals(
                """{"type":"external_event","event":{"kind":"key","code":29,"down":$down}}""",
                externalKeyMessage(29, down),
            )
        }
    }

    @Test fun rejectsNonFiniteNumbersThatCannotGoOnTheWire() {
        assertThrows(IllegalArgumentException::class.java) {
            relativePointerMessage(Float.NaN, 0f)
        }
    }
}
