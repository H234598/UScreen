package com.uscreen

import java.io.ByteArrayInputStream
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertSame
import org.junit.Test

class VideoReadAheadTest {
    @Test fun headerAndSmallPayloadShareAReadEvenWhenAnotherFrameIsAlreadyWaiting() {
        val source = CountingInput(byteArrayOf(0, 0, 0, 2, 3, 5, 0, 0, 0, 1, 7))
        val input = VideoReadAhead(source, ByteArray(8))
        val header = ByteArray(4)
        val payload = ByteArray(2)

        assertEquals(4, input.read(header))
        assertArrayEquals(byteArrayOf(0, 0, 0, 2), header)
        assertEquals(2, input.read(payload))
        assertArrayEquals(byteArrayOf(3, 5), payload)
        assertEquals(1, source.reads.size)
        assertEquals(2, input.read(header))
        assertEquals(1, source.reads.size)
        assertEquals(2, input.read(header, 2, 2))
        assertArrayEquals(byteArrayOf(0, 0, 0, 1), header)
        assertEquals(7, input.read())
        assertEquals(-1, input.read())
    }

    @Test fun theRemainderOfALargePayloadCanReadDirectlyIntoItsDestination() {
        val bytes = ByteArray(40) { it.toByte() }
        val source = CountingInput(bytes)
        val input = VideoReadAhead(source, ByteArray(8))
        val header = ByteArray(4)
        val payload = ByteArray(20)

        assertEquals(4, input.read(header))
        input.packetSizeKnown(payload.size)
        assertEquals(4, input.read(payload))
        assertEquals(1, source.reads.size)
        assertEquals(16, input.read(payload, 4, 16))
        assertSame(payload, source.reads.last())
        assertArrayEquals(bytes.copyOfRange(4, 24), payload)

        assertEquals(4, input.read(header))
        assertSame(header, source.reads.last())
        input.packetSizeKnown(2)
        val smallPayload = ByteArray(2)
        assertEquals(2, input.read(smallPayload))
        assertArrayEquals(bytes.copyOfRange(28, 30), smallPayload)
        assertEquals(4, source.reads.size)
        assertEquals(4, input.read(header))
        assertEquals(4, source.reads.size)
    }

    @Test fun aCompletePacketCanBeConsumedInPlaceBetweenTwoHeaders() {
        val source = CountingInput(byteArrayOf(0, 0, 0, 2, 3, 5, 0, 0, 0, 1, 7))
        val buffer = ByteArray(16)
        val input = VideoReadAhead(source, buffer)
        val header = ByteArray(4)

        assertEquals(4, input.read(header))
        assertEquals(4, input.takeBufferedPacket(2))
        assertArrayEquals(byteArrayOf(3, 5), buffer.copyOfRange(4, 6))
        assertEquals(4, input.read(header))
        assertArrayEquals(byteArrayOf(0, 0, 0, 1), header)
        assertEquals(10, input.takeBufferedPacket(1))
        assertEquals(7, buffer[10].toInt())
        assertEquals(1, source.reads.size)
    }

    @Test fun aPartialPacketRemainsAvailableForOrdinaryReads() {
        val source = CountingInput(byteArrayOf(0, 0, 0, 4, 1, 2, 3, 4))
        val input = VideoReadAhead(source, ByteArray(6))
        val payload = ByteArray(4)

        assertEquals(4, input.read(ByteArray(4)))
        assertEquals(-1, input.takeBufferedPacket(4))
        assertEquals(2, input.read(payload))
        assertEquals(2, input.read(payload, 2, 2))
        assertArrayEquals(byteArrayOf(1, 2, 3, 4), payload)
    }

    private class CountingInput(bytes: ByteArray) : ByteArrayInputStream(bytes) {
        val reads = mutableListOf<ByteArray>()

        override fun read(out: ByteArray, offset: Int, length: Int): Int {
            reads += out
            return super.read(out, offset, length)
        }

        override fun available(): Int = error("Reading a packet must not probe socket availability")
    }
}
