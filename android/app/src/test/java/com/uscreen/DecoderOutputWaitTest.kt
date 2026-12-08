package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class DecoderOutputWaitTest {
    @Test fun pollsLessOftenWithAnEmptyCodec2AvcQueue() {
        val first = 5_000_000_000L
        assertEquals(20_000L, VideoReceiver.decoderOutputWaitUs(0, 0, first))
        assertEquals(40_000L, VideoReceiver.decoderOutputWaitUs(0, 0, first, codec2Avc = true))
        assertEquals(20_000L, VideoReceiver.decoderOutputWaitUs(1, first, first, codec2Avc = true))
        assertEquals(10_000L, VideoReceiver.decoderOutputWaitUs(4, first, first + 1_500_000_000, codec2Avc = true))
    }

    @Test fun waitsLongerOnlyAfterASecondOfEligibleEmptyPolls() {
        val emptySince = 5_000_000_000L
        val quiet = emptySince + 1_000_000_000L
        assertEquals(40_000L, VideoReceiver.decoderOutputWaitUs(0, 0, quiet - 1, true, emptySince))
        assertEquals(80_000L, VideoReceiver.decoderOutputWaitUs(0, 0, quiet, true, emptySince))
        assertEquals(40_000L, VideoReceiver.decoderOutputWaitUs(0, 0, quiet, true, 0L))
        assertEquals(20_000L, VideoReceiver.decoderOutputWaitUs(0, 0, quiet - 1, false, emptySince))
        assertEquals(80_000L, VideoReceiver.decoderOutputWaitUs(0, 0, quiet, false, emptySince))
        assertEquals(20_000L, VideoReceiver.decoderOutputWaitUs(0, 0, quiet))
        assertEquals(20_000L, VideoReceiver.decoderOutputWaitUs(1, quiet, quiet, false, emptySince))
        assertEquals(20_000L, VideoReceiver.decoderOutputWaitUs(1, quiet, quiet, true, emptySince))
        assertEquals(10_000L, VideoReceiver.decoderOutputWaitUs(4, emptySince, quiet + 500_000_000L, true, emptySince))
    }

    @Test fun onlyUsesLongIdleForQualifiedDecoderFamilies() {
        val mime = VideoReceiver.MIME_TYPE
        assertTrue(VideoReceiver.supportsLegacyAvcLongIdleWait(mime, "OMX.qcom.video.decoder.avc"))
        assertFalse(VideoReceiver.supportsLegacyAvcLongIdleWait(mime, "OMX.google.h264.decoder"))
        assertFalse(VideoReceiver.supportsLegacyAvcLongIdleWait(mime, "OMX.Exynos.avc.dec"))
        assertFalse(VideoReceiver.supportsLegacyAvcLongIdleWait(VideoReceiver.MIME_TYPE_HEVC, "OMX.qcom.video.decoder.avc"))
    }

    @Test fun doublesTheWaitWhenTheWatchdogCannotFireYet() {
        val first = 5_000_000_000L
        assertEquals(20_000L, VideoReceiver.decoderOutputWaitUs(0, 0, first))
        for (queued in 1..5) {
            assertEquals(20_000L, VideoReceiver.decoderOutputWaitUs(queued, first, first + 12_000_000))
        }
    }

    @Test fun keepsTheShortWaitWhenTheWatchdogIsNearOrTheFirstStampIsNotPublished() {
        val first = 5_000_000_000L
        assertEquals(10_000L, VideoReceiver.decoderOutputWaitUs(1, 0, first))
        for (queued in 1..5) {
            assertEquals(10_000L, VideoReceiver.decoderOutputWaitUs(queued, first, first + 1_480_000_001))
            assertEquals(10_000L, VideoReceiver.decoderOutputWaitUs(queued, first, first + 1_500_000_000))
        }
    }

    @Test fun silentDecoderUsesFewerPollsWithoutExceedingTheExistingWatchdogWindow() {
        val first = 5_000_000_000L
        val deadline = first + 1_500_000_000
        for (phase in 0L..19_999_000L step 137_000L) {
            var now = first + phase
            var calls = 0
            while (now <= deadline) {
                now += VideoReceiver.decoderOutputWaitUs(4, first, now) * 1_000L
                calls++
            }
            assertTrue("watchdog lag at phase ${phase}ns", now - deadline <= 10_000_000)
            assertTrue("unnecessary codec polls at phase ${phase}ns: $calls", calls <= 77)
        }
    }

    @Test fun sparseDecoderUsesTheIdleWaitAfterTheFirstDeadline() {
        val first = 5_000_000_000L
        val expired = first + 1_500_000_001L
        for (elapsedAfterDeadline in listOf(0L, 500_000_000L, 30_000_000_000L)) {
            val now = expired + elapsedAfterDeadline
            for (queued in 1..3) {
                assertEquals(20_000L, VideoReceiver.decoderOutputWaitUs(queued, first, now))
            }
            assertEquals(10_000L, VideoReceiver.decoderOutputWaitUs(4, first, now))
        }
    }
}
