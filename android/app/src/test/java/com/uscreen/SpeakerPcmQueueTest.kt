package com.uscreen

import kotlinx.coroutines.runBlocking
import okio.ByteString.Companion.toByteString
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test
import java.io.ByteArrayOutputStream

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
        val firstWindow = queue.takeArrivalStats()
        assertEquals(packets.size, firstWindow.packets)
        assertEquals(packets.size.toLong() * SpeakerOpusDecoder.PCM_BYTES, firstWindow.pcmBytes)
        assertEquals(SpeakerOpusDecoder.PCM_BYTES.toLong(), firstWindow.discardedPcmBytes)
        assertEquals(
            SpeakerPcmQueue.ArrivalStats(0, 0, 0, firstWindow.discardedPcmBytes),
            queue.takeArrivalStats(),
        )
    }

    @Test fun fragmentedPcmCanUseTheFullJitterBudget() = runBlocking {
        val queue = SpeakerPcmQueue(320 * 192)
        val chunks = (0 until 120).map { id -> ByteArray(512) { id.toByte() }.toByteString() }

        chunks.forEach(queue::offer)

        assertEquals(0L, queue.takeArrivalStats().discardedPcmBytes)
        for (packet in chunks) assertEquals(packet, queue.receiveWithin(50))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun playbackStartsWithTheConfiguredReservoirAndPreservesTheSplitPacket() = runBlocking {
        val queue = SpeakerPcmQueue(3840)
        val first = ByteArray(512) { 1 }
        val second = ByteArray(1032) { 2 }
        queue.offer(first.toByteString())
        queue.offer(second.toByteString())
        val pcm = ByteArrayOutputStream()
        var playedAt = -1

        val written = primeSpeakerBuffer(
            queue, 1000, { it.toByteArray() }, { bytes, offset, size -> pcm.write(bytes, offset, size) },
            { playedAt = pcm.size() },
        )

        assertEquals(1000, playedAt)
        assertEquals(first.size + second.size, written)
        assertEquals((first + second).toList(), pcm.toByteArray().toList())
    }

    @Test fun shortSoundStartsAfterPaddingOnlyItsTail() = runBlocking {
        val queue = SpeakerPcmQueue(3840)
        val short = ByteArray(320) { 7 }
        queue.offer(short.toByteString())
        val pcm = ByteArrayOutputStream()
        var playedAt = -1

        val written = primeSpeakerBuffer(
            queue, 1200, { it.toByteArray() }, { bytes, offset, size -> pcm.write(bytes, offset, size) },
            { playedAt = pcm.size() },
        )

        assertEquals(1200, playedAt)
        assertEquals(1200, written)
        assertEquals(short.copyOf(1200).toList(), pcm.toByteArray().toList())
    }
}
