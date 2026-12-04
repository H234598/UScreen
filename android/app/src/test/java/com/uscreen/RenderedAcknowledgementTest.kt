package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Test

class RenderedAcknowledgementTest {
    @Test fun preservesUnsignedSequencesAndOptionalTimingFields() {
        assertEquals("""{"type":"rendered","seq":4294967295}""", renderedAcknowledgement(-1, null, true))
        assertEquals(
            """{"type":"rendered","seq":2147483648,"decode_us":2147483647,"release_us":9223372036854775807,"surface_us":314}""",
            renderedAcknowledgement(
                Int.MIN_VALUE,
                FrameTimings.Sample(Int.MAX_VALUE, decodeUs = Long.MAX_VALUE, arrivalToCodecTimestampUs = 314),
                true,
            ),
        )
        assertEquals(
            """{"type":"rendered","seq":0,"decode_us":12,"release_us":4}""",
            renderedAcknowledgement(0, FrameTimings.Sample(12, decodeUs = 4), true),
        )
        assertEquals(
            """{"type":"rendered","seq":3,"decode_us":12}""",
            renderedAcknowledgement(3, FrameTimings.Sample(12), true),
        )
    }

    @Test fun heldFramesKeepTheDecodeSentinelAndOmitPresentationTiming() {
        val expected = """{"type":"rendered","seq":1,"presented":false,"decode_us":-1}"""
        assertEquals(expected, renderedAcknowledgement(1, null, false))
        assertEquals(expected, renderedAcknowledgement(1, FrameTimings.Sample(12, decodeUs = 4), false))
    }

    @Test fun subMicrosecondDurationsAreStillSerializedAsMeasurements() {
        val timings = FrameTimings()
        timings.arrived(1, 50_000)
        timings.releasing(1, 50_001)
        val sample = timings.observed(1, 10_000, 50_002, 50_003)
        assertEquals(
            """{"type":"rendered","seq":1,"decode_us":0,"release_us":0,"surface_us":0}""",
            renderedAcknowledgement(1, sample, true),
        )
    }
}
