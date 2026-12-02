package com.uscreen

import com.uscreen.SpeakerOpusMode.LEGACY
import com.uscreen.SpeakerOpusMode.PAN_72
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Test

class SpeakerOpusModeTest {
    @Test fun oldAndNewHostsUseDisjointAuthenticatedPacketFormats() {
        val oldPeer = SpeakerOpusMode.fromChallenge(PAN_72, legacy = true, pan72 = false, chunks = false)
        assertEquals(LEGACY, oldPeer)
        assertEquals(120, oldPeer?.packetBytes)
        assertEquals(":speaker-opus-10ms", oldPeer?.challengeSuffix)

        val newPeer = SpeakerOpusMode.fromChallenge(PAN_72, legacy = false, pan72 = true, chunks = false)
        assertEquals(PAN_72, newPeer)
        assertEquals(90, newPeer?.packetBytes)
        assertEquals(":speaker-opus-10ms-72kbps", newPeer?.challengeSuffix)
        assertNull(SpeakerOpusMode.fromChallenge(PAN_72, legacy = false, pan72 = false, chunks = true))
        assertNull(SpeakerOpusMode.fromChallenge(PAN_72, legacy = false, pan72 = false, chunks = false))
    }

    @Test fun anUnofferedOrAmbiguousFormatIsRejected() {
        assertThrows(IllegalArgumentException::class.java) {
            SpeakerOpusMode.fromChallenge(LEGACY, legacy = false, pan72 = true, chunks = false)
        }
        assertThrows(IllegalArgumentException::class.java) {
            SpeakerOpusMode.fromChallenge(null, legacy = true, pan72 = false, chunks = false)
        }
        assertThrows(IllegalArgumentException::class.java) {
            SpeakerOpusMode.fromChallenge(PAN_72, legacy = true, pan72 = true, chunks = false)
        }
        assertThrows(IllegalArgumentException::class.java) {
            SpeakerOpusMode.fromChallenge(PAN_72, legacy = false, pan72 = true, chunks = true)
        }
    }

    @Test fun codecErrorsFallBackThroughLegacyBeforePcm() {
        assertEquals(LEGACY, PAN_72.fallback())
        assertNull(LEGACY.fallback())
    }
}
