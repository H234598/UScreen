package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class FrameTimingsTest {
    @Test fun separatesSurfaceRenderingFromDelayedCallbackDelivery() {
        val timings = FrameTimings()
        timings.arrived(7, 100_000_000)
        timings.releasing(7, 120_000_000)
        val sample = requireNotNull(timings.observed(7, 70_000, 126_000_000, 820_000_000))

        assertEquals(720_000, sample.acknowledgementUs)
        assertEquals(20_000L, sample.decodeUs)
        assertEquals(700_000L, sample.releaseToCallbackUs)
        assertEquals(6_000L, sample.releaseToSurfaceUs)
        assertEquals(694_000L, sample.callbackDeliveryUs)
        assertEquals(26_000L, sample.arrivalToSurfaceUs)
        assertTrue(timings.report(sample, 820_000_000)!!.contains("callback delivery 694.0ms"))
    }

    @Test fun rejectsEchoedAndOutOfOrderTimestampsWithoutDroppingTheAck() {
        val timings = FrameTimings()
        timings.arrived(5, 30_000_000)
        timings.releasing(5, 40_000_000)
        for (renderNanos in listOf(50_000_000L, 39_999_999L, 40_000_000L, 81_000_000L)) {
            val sample = requireNotNull(timings.observed(5, 50_000, renderNanos, 80_000_000))
            assertEquals(50_000, sample.acknowledgementUs)
            assertEquals(40_000L, sample.releaseToCallbackUs)
            assertNull(sample.releaseToSurfaceUs)
            assertNull(sample.callbackDeliveryUs)
            assertNull(sample.arrivalToSurfaceUs)
        }
    }

    @Test fun discardsOverwrittenFramesAndKeepsDecoderHistoriesSeparate() {
        val previous = FrameTimings()
        previous.arrived(1, 10_000)
        previous.releasing(1, 20_000)

        val current = FrameTimings()
        current.arrived(1, 19_000)
        val sample = requireNotNull(current.observed(1, 10_000, 25_000, 30_000))
        assertEquals(11, sample.acknowledgementUs)
        assertNull(sample.decodeUs)

        for (seq in 2..65) current.arrived(seq, 22_000)
        assertNull(current.observed(1, 10_000, 25_000, 30_000))
        assertNull(current.observed(65, 650_000, 21_000, 21_000))
        assertEquals(8, current.observed(65, 650_000, 29_000, 30_000)?.acknowledgementUs)
    }
}
