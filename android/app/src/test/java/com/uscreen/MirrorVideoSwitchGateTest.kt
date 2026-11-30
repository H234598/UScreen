package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class MirrorVideoSwitchGateTest {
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
