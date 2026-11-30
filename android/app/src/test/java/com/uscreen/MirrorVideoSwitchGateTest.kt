package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class MirrorVideoSwitchGateTest {
    @Test fun aVideoPauseSurvivesAStaleResumeAndCannotBeReplaced() {
        val paused = MirrorVideoPauseGate()
        assertTrue(paused.pause(21))
        assertTrue(paused.isPaused)
        assertFalse(paused.pause(22))
        assertFalse(paused.resume(22))
        assertTrue(paused.owns(21))
        assertTrue(paused.resume(21))
        assertFalse(paused.isPaused)
        assertFalse(paused.resume(21))
    }

    @Test fun onlyTheRequestedVideoRunCanCompleteOnce() {
        val gate = MirrorVideoSwitchGate()
        gate.arm(ticket = 12, run = 8)
        assertNull(gate.firstPresented(7)) // old MediaCodec callback
        assertEquals(12L, gate.firstPresented(8))
        assertNull(gate.firstPresented(8)) // duplicate callback
    }

    @Test fun aReplacementOrCancellationInvalidatesEarlierCallbacks() {
        val gate = MirrorVideoSwitchGate()
        gate.arm(ticket = 12, run = 8)
        gate.arm(ticket = 13, run = 9)
        assertNull(gate.firstPresented(8))
        assertEquals(13L, gate.cancel()) // Surface lost or Activity stopped
        assertNull(gate.firstPresented(9))
    }
}
