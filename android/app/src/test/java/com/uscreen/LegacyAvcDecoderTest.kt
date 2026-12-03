package com.uscreen

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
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

    @Test fun waitsForTheFreshExtendedRoleOnControlReconnect() = runBlocking {
        val role = MutableStateFlow(HostDisplayRole.UNKNOWN)
        launch {
            delay(TouchCapture.RECONNECT_DELAY_MS)
            role.value = HostDisplayRole.EXTENDED
        }
        VideoReceiver.awaitLegacyDisplayRole("Lenovo TB3-730X", 23, "video/avc", 0, role)
        assertEquals(
            "OMX.google.h264.decoder",
            VideoReceiver.legacyAvcDecoder("Lenovo TB3-730X", 23, 0, role.value),
        )
    }

    @Test fun missingControlGreetingStillAllowsTheDefaultDecoder() = runBlocking {
        val role = MutableStateFlow(HostDisplayRole.UNKNOWN)
        withTimeout(TouchCapture.RECONNECT_DELAY_MS + 2_000L) {
            VideoReceiver.awaitLegacyDisplayRole("Lenovo TB3-730X", 23, "video/avc", 0, role)
        }
        assertNull(VideoReceiver.legacyAvcDecoder("Lenovo TB3-730X", 23, 0, role.value))
    }

    @Test fun knownRolesAndOtherDecoderPathsDoNotSuspend() = runBlocking {
        val unknownRole = MutableStateFlow(HostDisplayRole.UNKNOWN)
        val early = async(start = CoroutineStart.UNDISPATCHED) {
            for (knownRole in listOf(HostDisplayRole.EXTENDED, HostDisplayRole.MIRROR, HostDisplayRole.GRAPHICS)) {
                VideoReceiver.awaitLegacyDisplayRole(
                    "Lenovo TB3-730X", 23, "video/avc", 0, MutableStateFlow(knownRole),
                )
            }
            VideoReceiver.awaitLegacyDisplayRole("Lenovo TB3-730X", 23, "video/avc", 1, unknownRole)
            VideoReceiver.awaitLegacyDisplayRole("Lenovo TB3-730X", 23, "video/hevc", 0, unknownRole)
            VideoReceiver.awaitLegacyDisplayRole("Lenovo TB3-730X", 24, "video/avc", 0, unknownRole)
            VideoReceiver.awaitLegacyDisplayRole("Lenovo TB-8704F", 23, "video/avc", 0, unknownRole)
        }
        assertTrue(early.isCompleted)
    }

    @Test fun keepsTheGalaxyS3DecoderAcrossTiers() {
        assertEquals(
            "OMX.google.h264.decoder",
            VideoReceiver.legacyAvcDecoder("GT-I9300", 28, 1, HostDisplayRole.MIRROR),
        )
    }
}
