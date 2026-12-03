package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class LegacyAvcDecoderTest {
    @Test fun prefersTheFasterDecoderOnTheStockTb3ExtendedDisplay() {
        assertEquals(
            "OMX.google.h264.decoder",
            VideoReceiver.legacyAvcDecoder("Lenovo TB3-730X", 23, 0, HostDisplayRole.EXTENDED),
        )
    }

    @Test fun leavesTheTb3HardwareAvailableForFallbackAndMirror() {
        assertNull(VideoReceiver.legacyAvcDecoder("Lenovo TB3-730X", 23, 1, HostDisplayRole.EXTENDED))
        assertNull(VideoReceiver.legacyAvcDecoder("Lenovo TB3-730X", 23, 0, HostDisplayRole.MIRROR))
        assertNull(VideoReceiver.legacyAvcDecoder("Lenovo TB3-730X", 23, 0, HostDisplayRole.UNKNOWN))
        assertNull(VideoReceiver.legacyAvcDecoder("Lenovo TB3-730X", 23, 0, HostDisplayRole.GRAPHICS))
        assertNull(VideoReceiver.legacyAvcDecoder("Lenovo TB3-730X", 24, 0, HostDisplayRole.EXTENDED))
        assertNull(VideoReceiver.legacyAvcDecoder("Lenovo TB-8704F", 23, 0, HostDisplayRole.EXTENDED))
    }

    @Test fun keepsTheGalaxyS3DecoderAcrossTiers() {
        assertEquals(
            "OMX.google.h264.decoder",
            VideoReceiver.legacyAvcDecoder("GT-I9300", 28, 1, HostDisplayRole.MIRROR),
        )
    }
}
