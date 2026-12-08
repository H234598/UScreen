package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class RenderedAcknowledgementTest {
    private val encoder = RenderedAcknowledgementEncoder()

    @Test fun preservesUnsignedSequencesAndOptionalTimingFields() {
        assertEquals("""{"type":"rendered","seq":4294967295}""", encoder.encode(-1, null, true))
        assertEquals(
            """{"type":"rendered","seq":2147483648,"decode_us":2147483647,"release_us":9223372036854775807,"surface_us":314}""",
            encoder.encode(
                Int.MIN_VALUE,
                FrameTimings.Sample(Int.MAX_VALUE, decodeUs = Long.MAX_VALUE, arrivalToCodecTimestampUs = 314),
                true,
            ),
        )
        assertEquals(
            """{"type":"rendered","seq":0,"decode_us":12,"release_us":4}""",
            encoder.encode(0, FrameTimings.Sample(12, decodeUs = 4), true),
        )
        assertEquals(
            """{"type":"rendered","seq":3,"decode_us":12}""",
            encoder.encode(3, FrameTimings.Sample(12), true),
        )
    }

    @Test fun heldFramesKeepTheDecodeSentinelAndOmitPresentationTiming() {
        val expected = """{"type":"rendered","seq":1,"presented":false,"decode_us":-1}"""
        assertEquals(expected, encoder.encode(1, null, false))
        assertEquals(expected, encoder.encode(1, FrameTimings.Sample(12, decodeUs = 4), false))
    }

    @Test fun subMicrosecondDurationsAreStillSerializedAsMeasurements() {
        val timings = FrameTimings()
        timings.arrived(1, 50_000)
        timings.releasing(1, 50_001)
        val sample = timings.observed(1, 10_000, 50_002, 50_003)
        assertEquals(
            """{"type":"rendered","seq":1,"decode_us":0,"release_us":0,"surface_us":0}""",
            encoder.encode(1, sample, true),
        )
    }

    @Test fun concurrentHeldAndPresentedFramesKeepIndependentAcknowledgements() {
        val start = CountDownLatch(1)
        val executor = Executors.newFixedThreadPool(2)
        try {
            val presented = executor.submit {
                start.await()
                repeat(256) { seq ->
                    val timing = FrameTimings.Sample(seq + 1, decodeUs = seq.toLong())
                    val expected = """{"type":"rendered","seq":$seq,"decode_us":${seq + 1},"release_us":$seq}"""
                    assertEquals(expected, encoder.encode(seq, timing, true))
                }
            }
            val held = executor.submit {
                start.await()
                repeat(256) { seq ->
                    val expected = """{"type":"rendered","seq":$seq,"presented":false,"decode_us":-1}"""
                    assertEquals(expected, encoder.encode(seq, null, false))
                }
            }
            start.countDown()
            presented.get(5, TimeUnit.SECONDS)
            held.get(5, TimeUnit.SECONDS)
        } finally {
            executor.shutdownNow()
        }
    }
}
