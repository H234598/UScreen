package com.uscreen

import kotlinx.coroutines.runBlocking
import okio.ByteString.Companion.toByteString
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class SpeakerPcmQueueTest {
    private val byteLimit = 4 * 3840

    @Test fun shortPacketsKeepTheSameAudioBudget() = runBlocking {
        val queue = SpeakerPcmQueue(byteLimit)
        val chunks = (0..15).map { id -> ByteArray(1024) { id.toByte() }.toByteString() }

        chunks.forEach(queue::offer)

        for (packet in chunks.drop(1)) assertEquals(packet, queue.receiveWithin(50))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun legacyPacketsKeepTheLatestFour() = runBlocking {
        val queue = SpeakerPcmQueue(byteLimit)
        val chunks = (0..4).map { id -> ByteArray(3840) { id.toByte() }.toByteString() }

        chunks.forEach(queue::offer)

        for (packet in chunks.drop(1)) assertEquals(packet, queue.receiveWithin(50))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun connectionErrorArrivesAfterBufferedAudio() = runBlocking {
        val queue = SpeakerPcmQueue(byteLimit)
        val packet = ByteArray(1024).toByteString()
        val failure = IllegalStateException("connection lost")

        assertNull(queue.receiveWithin(0))
        queue.offer(packet)
        queue.close(failure)
        queue.offer(packet)

        assertEquals(packet, queue.receive())
        val received = runCatching { queue.receive() }.exceptionOrNull()
        assertEquals(failure::class.java, received?.javaClass)
        assertEquals(failure.message, received?.message)
    }

    @Test fun compressedPacketsStillKeepOnlyEightyMilliseconds() = runBlocking {
        val queue = SpeakerPcmQueue(byteLimit)
        queue.setFixedDecodedSize(SpeakerOpusDecoder.PCM_BYTES)
        val packets = (0..8).map { id -> ByteArray(SpeakerOpusDecoder.PACKET_BYTES) { id.toByte() }.toByteString() }

        packets.forEach(queue::offer)

        for (packet in packets.drop(1)) assertEquals(packet, queue.receiveWithin(50))
        assertNull(queue.receiveWithin(0))
    }
}
