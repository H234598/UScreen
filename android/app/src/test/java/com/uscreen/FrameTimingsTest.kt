package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test

class FrameTimingsTest {
    @Test fun reusableSampleClearsTimestampsMissingFromTheNextCallback() {
        val timings = FrameTimings()
        val sample = FrameTimings.Sample(0)
        timings.arrived(7, 100_000)
        timings.releasing(7, 120_000)
        assertSame(sample, timings.observed(7, 70_000, 126_000, 150_000, sample))
        assertEquals(FrameTimings.Sample(50, 20, 30, 6, 24, 26), sample)

        assertSame(sample, timings.observed(7, 70_000, 120_000, 155_000, sample))
        assertEquals(FrameTimings.Sample(55, 20, 35), sample)

        timings.arrived(8, 160_000)
        assertSame(sample, timings.observed(8, 80_000, 170_000, 180_000, sample))
        assertEquals(FrameTimings.Sample(20), sample)
        assertNull(timings.observed(9, 90_000, 190_000, 200_000, sample))
    }

    @Test fun separatesSurfaceRenderingFromDelayedCallbackDelivery() {
        val timings = FrameTimings()
        timings.arrived(7, 100_000_000)
        timings.releasing(7, 120_000_000)
        val sample = requireNotNull(timings.observed(7, 70_000, 126_000_000, 820_000_000))

        assertEquals(720_000, sample.acknowledgementUs)
        assertEquals(20_000L, sample.decodeUs)
        assertEquals(700_000L, sample.releaseToCallbackUs)
        assertEquals(6_000L, sample.releaseToCodecTimestampUs)
        assertEquals(694_000L, sample.callbackDeliveryUs)
        assertEquals(26_000L, sample.arrivalToCodecTimestampUs)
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
            assertEquals(NO_FRAME_TIMING_US, sample.releaseToCodecTimestampUs)
            assertEquals(NO_FRAME_TIMING_US, sample.callbackDeliveryUs)
            assertEquals(NO_FRAME_TIMING_US, sample.arrivalToCodecTimestampUs)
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
        assertEquals(NO_FRAME_TIMING_US, sample.decodeUs)

        for (seq in 2..65) current.arrived(seq, 22_000)
        assertNull(current.observed(1, 10_000, 25_000, 30_000))
        assertNull(current.observed(65, 650_000, 21_000, 21_000))
        assertEquals(8, current.observed(65, 650_000, 29_000, 30_000)?.acknowledgementUs)
    }

    @Test fun aMarkedFirstPictureIsPresentedAndLaterMarkedPicturesAreHeld() {
        val timings = FrameTimings()
        timings.arrived(1, 100_000, holdPresentation = true)
        timings.arrived(2, 110_000, holdPresentation = true)
        timings.arrived(3, 120_000)

        assertTrue(timings.releasing(1, 200_000))
        assertEquals(100L, timings.observed(1, 10_000, 220_000, 250_000)?.decodeUs)
        assertFalse(timings.releasing(2, 300_000))
        assertTrue(timings.releasing(3, 400_000))

        val replacement = FrameTimings()
        replacement.arrived(2, 500_000, holdPresentation = true)
        assertTrue(replacement.releasing(2, 550_000))
    }

    @Test fun delayedOutputCannotInheritAnotherSequencesHoldFlag() {
        val timings = FrameTimings()
        timings.arrived(0, 100_000)
        assertTrue(timings.releasing(0, 150_000))
        timings.arrived(1, 200_000, holdPresentation = true)
        for (seq in 2..65) timings.arrived(seq, 250_000)

        assertTrue(timings.releasing(1, 300_000))
        assertTrue(timings.releasing(65, 310_000))
    }

    @Test fun collidingSequencesKeepTheirOwnArrivalAndRepeatedIdsUseNewestArrival() {
        val timings = FrameTimings()
        timings.arrived(-1, 100_000)
        timings.arrived(63, 200_000)

        assertTrue(timings.releasing(-1, 300_000))
        assertEquals(200L, timings.observed(-1, 10_000, 310_000, 320_000)?.decodeUs)
        assertTrue(timings.releasing(63, 330_000))
        assertEquals(130L, timings.observed(63, 20_000, 340_000, 350_000)?.decodeUs)

        timings.arrived(-1, 400_000, holdPresentation = true)
        assertFalse(timings.releasing(-1, 420_000))
        assertEquals(FrameTimings.Sample(30), timings.observed(-1, 10_000, 425_000, 430_000))
    }

    @Test fun aFullCollisionBucketKeepsNewestDuplicateAcrossRingWrapAndEviction() {
        val timings = FrameTimings()
        for (i in 0..63) timings.arrived(i * 4096, i * 1_000L)
        assertTrue(timings.releasing(0, 100_000))
        assertEquals(100L, timings.observed(0, 1, 110_000, 120_000)?.decodeUs)

        timings.arrived(4096, 200_000, holdPresentation = true)
        assertNull(timings.observed(0, 1, 210_000, 220_000))
        assertFalse(timings.releasing(4096, 220_000))

        // Reuse the older duplicate's slot for a different bucket.
        timings.arrived(1, 240_000)
        assertFalse(timings.releasing(4096, 250_000))
        assertEquals(50, timings.observed(4096, 1, 245_000, 250_000)?.acknowledgementUs)
        assertTrue(timings.releasing(1, 260_000))
        assertEquals(20L, timings.observed(1, 1, 270_000, 280_000)?.decodeUs)
    }
}
