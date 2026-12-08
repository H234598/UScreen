package com.uscreen

import android.media.MediaCodec
import org.junit.Assert.assertEquals
import org.junit.Test

class SpeakerOpusOutputTest {
    @Test fun readyOutputReturnsImmediately() {
        var calls = 0
        assertEquals(7, dequeueSpeakerOpusOutput(next = {
            calls++
            7
        }) {
            error("The format did not change")
        })
        assertEquals(1, calls)
    }

    @Test fun firstTimeoutKeepsWaitingForTheSamePacket() {
        val outputs = ArrayDeque(listOf(
            MediaCodec.INFO_TRY_AGAIN_LATER,
            MediaCodec.INFO_OUTPUT_FORMAT_CHANGED,
            MediaCodec.INFO_OUTPUT_BUFFERS_CHANGED,
            7,
        ))
        var formatChanges = 0
        assertEquals(7, dequeueSpeakerOpusOutput(outputs::removeFirst) { formatChanges++ })
        assertEquals(1, formatChanges)
        assertEquals(0, outputs.size)
    }

    @Test fun repeatedTimeoutReturnsControlForTheUsualFallback() {
        val outputs = ArrayDeque(listOf(
            MediaCodec.INFO_TRY_AGAIN_LATER,
            MediaCodec.INFO_OUTPUT_BUFFERS_CHANGED,
            MediaCodec.INFO_TRY_AGAIN_LATER,
            7,
        ))
        assertEquals(MediaCodec.INFO_TRY_AGAIN_LATER, dequeueSpeakerOpusOutput(outputs::removeFirst) {
            error("The format did not change")
        })
        assertEquals(listOf(7), outputs.toList())
    }
}
