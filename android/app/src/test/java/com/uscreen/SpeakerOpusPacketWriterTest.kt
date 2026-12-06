package com.uscreen

import okio.Buffer
import okio.ByteString
import okio.ByteString.Companion.toByteString
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertThrows
import org.junit.Test
import java.nio.BufferOverflowException
import java.nio.ByteBuffer

class SpeakerOpusPacketWriterTest {
    @Test
    fun copiesBothPacketSizesAcrossBufferBoundaries() {
        val writer = SpeakerOpusPacketWriter()
        val longPacket = ByteArray(SpeakerOpusMode.LEGACY.packetBytes) { (it * 17).toByte() }
        val shortPacket = ByteArray(SpeakerOpusMode.PAN_72.packetBytes) { (it * 31).toByte() }
        val target = ByteBuffer.allocateDirect(256)
        target.put(255, 7)
        target.position(10)
        target.limit(24)

        writer.copy(segmentedPacket(longPacket), target)
        assertEquals(longPacket.size, target.position())
        assertEquals(target.capacity(), target.limit())
        assertArrayEquals(longPacket, ByteArray(longPacket.size) { target.get(it) })

        writer.copy(shortPacket.toByteString(), target)
        assertEquals(shortPacket.size, target.position())
        assertArrayEquals(shortPacket, ByteArray(shortPacket.size) { target.get(it) })
        assertEquals(longPacket[shortPacket.size], target.get(shortPacket.size))
        assertEquals(7.toByte(), target.get(255))
    }

    @Test
    fun overflowingSegmentedPacketDoesNotLeavePartialInput() {
        val writer = SpeakerOpusPacketWriter()
        val target = ByteBuffer.allocateDirect(64)
        target.put(0, 7)
        val packet = segmentedPacket(ByteArray(SpeakerOpusMode.LEGACY.packetBytes))

        assertThrows(BufferOverflowException::class.java) { writer.copy(packet, target) }
        assertEquals(0, target.position())
        assertEquals(7.toByte(), target.get(0))

        writer.copy(packet, ByteBuffer.allocateDirect(packet.size))
    }

    private fun segmentedPacket(bytes: ByteArray): ByteString {
        val prefix = 8192 - 40
        val buffer = Buffer().write(ByteArray(prefix)).write(bytes)
        buffer.skip(prefix.toLong())
        return buffer.snapshot()
    }
}
