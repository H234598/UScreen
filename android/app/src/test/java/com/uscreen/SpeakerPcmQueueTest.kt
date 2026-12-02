package com.uscreen

import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okio.ByteString.Companion.toByteString
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayOutputStream

class SpeakerPcmQueueTest {
    @Test fun onlyTheExplicitNumericHighJitterProfileIsAccepted() {
        val standard = SpeakerBufferProfile.STANDARD
        val highJitter = SpeakerBufferProfile.HIGH_JITTER
        for (request in listOf(null, "680", 680.0, 680.5, 679, 681, -680, true)) {
            assertEquals(standard, SpeakerBufferProfile.fromReady(request))
        }
        assertEquals(highJitter, SpeakerBufferProfile.fromReady(680))
        assertEquals(highJitter, SpeakerBufferProfile.fromReady(680L))
        assertEquals(7680, standard.trackFrames)
        assertEquals(61_440, standard.receiveBytes)
        assertEquals(32_640, highJitter.trackFrames)
        assertEquals(172_800, highJitter.receiveBytes)
    }

    @Test fun queueRequiresItsProfileBeforeTheFirstPacket() = runBlocking {
        val queue = SpeakerPcmQueue()
        val packet = ByteArray(1024).toByteString()

        assertThrows(IllegalStateException::class.java) { queue.offer(packet) }
        queue.configure(SpeakerBufferProfile.HIGH_JITTER)
        queue.offer(packet)
        assertThrows(IllegalStateException::class.java) { queue.configure(SpeakerBufferProfile.STANDARD) }

        assertEquals(packet, queue.receiveWithin(50))
    }

    @Test fun shortPacketsKeepTheSameAudioBudget() = runBlocking {
        val queue = standardQueue()
        val chunks = (0..60).map { id -> ByteArray(1024) { id.toByte() }.toByteString() }

        chunks.forEach(queue::offer)

        for (packet in chunks.drop(1)) assertEquals(packet, queue.receiveWithin(50))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun legacyPacketsKeepTheLatestSixteen() = runBlocking {
        val queue = standardQueue()
        val chunks = (0..16).map { id -> ByteArray(SPEAKER_PACKET_BYTES) { id.toByte() }.toByteString() }

        chunks.forEach(queue::offer)

        for (packet in chunks.drop(1)) assertEquals(packet, queue.receiveWithin(50))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun connectionErrorArrivesAfterBufferedAudio() = runBlocking {
        val queue = standardQueue()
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

    @Test fun compressedPacketsAreLimitedByDecodedDuration() = runBlocking {
        val queue = standardQueue(SpeakerOpusDecoder.PCM_BYTES)
        val packets = (0..32).map { id -> ByteArray(SpeakerOpusDecoder.PACKET_BYTES) { id.toByte() }.toByteString() }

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
        val queue = standardQueue()
        val chunks = (0 until 120).map { id -> ByteArray(512) { id.toByte() }.toByteString() }

        chunks.forEach(queue::offer)

        assertEquals(0L, queue.takeArrivalStats().discardedPcmBytes)
        for (packet in chunks) assertEquals(packet, queue.receiveWithin(50))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun negotiatedHighJitterProfileKeepsFullBudgetEvenWithShortChunks() = runBlocking {
        val queue = SpeakerPcmQueue().apply { configure(SpeakerBufferProfile.fromReady(680)) }
        val chunks = (0 until 337).map { id -> ByteArray(512) { id.toByte() }.toByteString() } +
            ByteArray(256).toByteString()

        chunks.forEach(queue::offer)

        assertEquals(0L, queue.takeArrivalStats().discardedPcmBytes)
        for (packet in chunks) assertEquals(packet, queue.receiveWithin(50))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun playbackStartsWithTheConfiguredReservoirAndPreservesTheSplitPacket() = runBlocking {
        val queue = standardQueue()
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
        val queue = standardQueue()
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

    @Test fun shortSoundWithAnAcceptedThresholdStartsWithOnlyItsOwnPcm() = runBlocking {
        val queue = standardQueue()
        val short = ByteArray(320) { 7 }
        queue.offer(short.toByteString())
        val pcm = ByteArrayOutputStream()
        var playedAt = -1
        val thresholds = mutableListOf<Int>()

        val written = primeSpeakerBuffer(
            queue, 1200, { it.toByteArray() }, { bytes, offset, size -> pcm.write(bytes, offset, size) },
            { playedAt = pcm.size() },
            { frames -> thresholds.add(frames); true },
        )

        assertEquals(short.toList(), pcm.toByteArray().toList())
        assertEquals(short.size, written)
        assertEquals(short.size, playedAt)
        assertEquals(listOf(80), thresholds)
    }

    @Test fun temporaryThresholdStaysUntilTheHeadAdvances() = runBlocking {
        val queue = standardQueue()
        var head = Int.MAX_VALUE
        var threshold = 300
        val clip = SpeakerShortClipThreshold({ head }, { threshold }, { threshold = it; it }, { 0L })
        val pcm = ByteArray(320) { 7 }.toByteString()

        assertTrue(clip.lower(80, head))
        queue.offer(pcm)
        assertEquals(pcm, clip.receive(queue) { error("Do not pad while PCM is arriving") })
        assertEquals(80, threshold)

        head = Int.MIN_VALUE
        queue.offer(pcm)
        assertEquals(pcm, clip.receive(queue) { error("Do not pad after playback advances") })
        assertEquals(300, threshold)
    }

    @Test fun queuedRealPcmWinsWhenTheThresholdDeadlineHasExpired() = runBlocking {
        val queue = standardQueue()
        var now = 0L
        var threshold = 300
        val clip = SpeakerShortClipThreshold({ 64 }, { threshold }, { threshold = it; it }, { now })
        val pcm = ByteArray(320) { 7 }.toByteString()

        assertTrue(clip.lower(80, 64))
        queue.offer(pcm)
        now = SPEAKER_SHORT_CLIP_WAIT_MS * 1_000_000L

        assertEquals(pcm, clip.receive(queue) { error("Do not pad ahead of queued PCM") })
        assertEquals(80, threshold)
    }

    @Test fun realPcmThatArrivesAfterTheTimeoutPollStillWinsOverPadding() = runBlocking {
        val queue = standardQueue()
        val pcm = ByteArray(320) { 7 }.toByteString()
        var now = 0L
        var reads = 0
        var threshold = 300
        val clip = SpeakerShortClipThreshold(
            playbackHead = {
                // This head check runs after the first ready poll returned empty.
                if (++reads == 3) queue.offer(pcm)
                64
            },
            startThreshold = { threshold },
            setStartThreshold = { updated -> updated.also { threshold = it } },
            nowNanos = { now },
        )
        assertTrue(clip.lower(80, 64))
        now = SPEAKER_SHORT_CLIP_WAIT_MS * 1_000_000L

        assertEquals(pcm, clip.receive(queue) { error("Do not pad ahead of newly queued PCM") })
        assertEquals(80, threshold)
    }

    @Test fun paddingCountsOnlyItsOwnUnplayedFramesAcrossHeadWrap() {
        val firstPaddedFrame = Int.MAX_VALUE - 239
        val padding = SpeakerPaddingEvent(1000L, firstPaddedFrame, 480)

        assertEquals(480, padding.remainingAt(firstPaddedFrame - 1000))
        assertEquals(480, padding.remainingAt(firstPaddedFrame))
        assertEquals(240, padding.remainingAt(Int.MIN_VALUE))
        assertEquals(0, padding.remainingAt(Int.MIN_VALUE + 240))
        assertEquals(0, padding.remainingAt(Int.MIN_VALUE + 241))
    }

    @Test fun temporaryThresholdUsesThePaddingFallbackWhenPlaybackDoesNotStart() = runBlocking {
        val queue = standardQueue()
        var now = 0L
        var threshold = 300
        val clip = SpeakerShortClipThreshold({ 64 }, { threshold }, { threshold = it; it }, { now })
        val following = ByteArray(320) { 7 }.toByteString()
        val pcm = ByteArrayOutputStream().apply { write(following.toByteArray()) }
        assertTrue(clip.lower(80, 64))
        now = SPEAKER_SHORT_CLIP_WAIT_MS * 1_000_000L

        val received = withTimeout(1000) {
            clip.receive(queue) { head ->
                assertEquals(64, head)
                assertEquals(300, threshold)
                pcm.write(ByteArray((threshold - 80) * SPEAKER_FRAME_BYTES))
                queue.offer(following)
            }
        }

        assertEquals(following, received)
        assertEquals(following.toByteArray().copyOf(1200).toList(), pcm.toByteArray().toList())
    }

    private fun standardQueue(decodedPacketBytes: Int? = null) =
        SpeakerPcmQueue().apply { configure(SpeakerBufferProfile.STANDARD, decodedPacketBytes) }
}
