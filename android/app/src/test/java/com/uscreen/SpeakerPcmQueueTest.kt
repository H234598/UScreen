package com.uscreen

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import okio.Buffer
import okio.ByteString.Companion.toByteString
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotSame
import org.junit.Assert.assertNull
import org.junit.Assert.assertSame
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer

class SpeakerPcmQueueTest {
    @Test fun directTrackBufferStagesOnlyTheRequestedSliceAndReusesStorage() {
        val scratch = ByteBuffer.allocateDirect(SPEAKER_PACKET_BYTES)
        val pcm = ByteArray(SPEAKER_PACKET_BYTES + 32) { (it * 17 + 3).toByte() }

        assertSame(scratch, prepareSpeakerTrackPcm(scratch, pcm, 12, 1920))
        assertEquals(1920, scratch.remaining())
        val slice = ByteArray(1920)
        scratch.get(slice)
        assertArrayEquals(pcm.copyOfRange(12, 1932), slice)
        assertSame(scratch, prepareSpeakerTrackPcm(scratch, pcm, 24, 4))
        assertEquals(4, scratch.remaining())
        assertEquals(pcm[24], scratch.get(0))
        assertNull(prepareSpeakerTrackPcm(scratch, pcm, 0, pcm.size))
        assertNull(prepareSpeakerTrackPcm(null, pcm, 0, 4))
    }

    @Test fun panRecoveryBurstKeepsTheNativeThresholdAcrossShortQueueGaps() {
        val observed = 2_000_000_000L
        val recovery = SpeakerRebuffer(
            head = 397_440,
            profile = SpeakerBufferProfile.BLUETOOTH_PAN,
            previousWriteNs = observed - 404_200_000L,
            writtenAtNs = observed,
            receiveQueuedBytes = 13_440 * SPEAKER_FRAME_BYTES,
        )
        assertEquals(397_440, recovery.head)
        assertEquals(680L, recovery.packetWaitMillis(observed))
        assertEquals(640L, recovery.packetWaitMillis(observed + 40_000_000L))
        assertEquals(276L, recovery.packetWaitMillis(observed + 404_000_000L))
        assertEquals(1L, recovery.packetWaitMillis(observed + 679_999_999L))
        assertEquals(0L, recovery.packetWaitMillis(observed + 680_000_000L))
        assertEquals(0L, recovery.packetWaitMillis(observed + 894_000_000L))
    }

    @Test fun isolatedClipsAndTheStandardProfileKeepTheShortRecoveryWait() {
        val observed = 120_000_000_000L
        val pendingBytes = 13_440 * SPEAKER_FRAME_BYTES
        val cases = listOf(
            SpeakerRebuffer(0, SpeakerBufferProfile.STANDARD, observed - 10_000_000L, observed, pendingBytes),
            SpeakerRebuffer(0, SpeakerBufferProfile.HIGH_JITTER, observed - 1_000_000_000L, observed, pendingBytes),
            SpeakerRebuffer(0, SpeakerBufferProfile.HIGH_JITTER, observed - 10_000_000L, observed, 512 * SPEAKER_FRAME_BYTES),
            SpeakerRebuffer(0, SpeakerBufferProfile.BLUETOOTH_PAN, observed - 110_000_000_000L, observed, pendingBytes),
            SpeakerRebuffer(0, SpeakerBufferProfile.BLUETOOTH_PAN, observed - 10_000_000L, observed, 480 * SPEAKER_FRAME_BYTES),
            SpeakerRebuffer(0, SpeakerBufferProfile.BLUETOOTH_PAN, 0, observed, pendingBytes),
        )
        for (recovery in cases) {
            assertEquals(SPEAKER_SHORT_CLIP_WAIT_MS, recovery.packetWaitMillis(observed))
            assertEquals(SPEAKER_SHORT_CLIP_WAIT_MS, recovery.packetWaitMillis(observed + 680_000_000L))
        }
    }

    @Test fun panRecoveryRecognizesABurstAfterASparsePrefixWithoutRenewingTheDeadline() = runBlocking {
        val observed = 2_000_000_000L
        val profile = SpeakerBufferProfile.BLUETOOTH_PAN
        val frames = SpeakerPcmQueue().apply { configure(profile, 480 * SPEAKER_FRAME_BYTES) }
        val recovery = SpeakerRebuffer(0, profile, observed - 605_000_000L, observed, 0)
        val finished = observed + 680_000_000L
        val packets = (1..4).map { marker -> ByteArray(90) { marker.toByte() }.toByteString() }

        assertEquals(40L, recovery.packetWaitMillis(observed, frames))
        packets.take(3).forEach(frames::offer)
        assertEquals(40L, recovery.packetWaitMillis(observed + 20_000_000L, frames))
        frames.offer(packets.last())
        assertEquals(655L, recovery.packetWaitMillis(observed + 25_000_000L, frames))
        for (packet in packets) assertEquals(packet, frames.receiveWithin(0))
        assertNull(frames.receiveWithin(0))
        assertEquals(600L, recovery.packetWaitMillis(observed + 80_000_000L, frames))
        assertEquals(0L, recovery.packetWaitMillis(finished, frames))

        packets.forEach(frames::offer)
        val isolated = SpeakerRebuffer(0, profile, observed - 110_000_000_000L, observed, 0)
        assertEquals(40L, isolated.packetWaitMillis(observed + 25_000_000L, frames))
        val pastWindow = SpeakerRebuffer(0, profile, observed - 605_000_000L, observed, 0)
        assertEquals(40L, pastWindow.packetWaitMillis(finished, frames))
    }

    @Test fun panRecoveryCountsAudioAlreadyWrittenToTheStoppedTrack() = runBlocking {
        val observed = 2_000_000_000L
        val profile = SpeakerBufferProfile.BLUETOOTH_PAN
        val framesPerPacket = SPEAKER_RATE / 100
        val frames = SpeakerPcmQueue().apply { configure(profile, framesPerPacket * SPEAKER_FRAME_BYTES) }
        val packets = (1..4).map { marker ->
            ByteArray(SpeakerOpusMode.PAN_72.packetBytes) { marker.toByte() }.toByteString()
        }

        for (inReceiveQueue in 0..1) {
            val recovery = SpeakerRebuffer(0, profile, observed - 605_000_000L, observed, 0)
            var written = 0
            for (packet in packets.take(3)) {
                frames.offer(packet)
                assertEquals(packet, frames.receiveWithin(0))
                written += framesPerPacket
                assertEquals(40L, recovery.packetWaitMillis(observed, frames, written))
            }
            frames.offer(packets.last())
            if (inReceiveQueue == 0) {
                assertEquals(packets.last(), frames.receiveWithin(0))
                written += framesPerPacket
            }

            assertEquals(655L, recovery.packetWaitMillis(observed + 25_000_000L, frames, written))
            if (inReceiveQueue == 1) assertEquals(packets.last(), frames.receiveWithin(0))
            assertEquals(375L, recovery.packetWaitMillis(observed + 305_000_000L, frames, 4 * framesPerPacket))
            assertEquals(0L, recovery.packetWaitMillis(observed + 680_000_000L, frames, 4 * framesPerPacket))
        }
    }

    @Test fun networkRecoveryWaitsForAWlanBurstAcrossAnObservedReceiveGap() {
        val observed = 2_000_000_000L
        val receiveGapNs = 543_903_000L
        val profile = SpeakerBufferProfile.HIGH_JITTER
        val frames = SpeakerPcmQueue().apply { configure(profile) }
        val recovery = SpeakerRebuffer(0, profile, observed - receiveGapNs, observed, 0)
        val packet = ByteArray(512 * SPEAKER_FRAME_BYTES).toByteString()

        repeat(2) { frames.offer(packet) }
        assertEquals(40L, recovery.packetWaitMillis(observed, frames, 512))
        frames.offer(packet)
        assertEquals(655L, recovery.packetWaitMillis(observed + 25_000_000L, frames, 512))
        assertEquals(137L, recovery.packetWaitMillis(observed + receiveGapNs, frames, 512))
        assertEquals(0L, recovery.packetWaitMillis(observed + 680_000_000L, frames, 512))
    }

    @Test fun networkPcmRefillCombinesTheBurstReadyAfterAnUnderrun() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val packetFrames = 512
        val packetBytes = packetFrames * SPEAKER_FRAME_BYTES
        val track = SpeakerTrackSnapshot(25_600, 25_088, 32_640)
        val output = ByteArray(track.capacityFrames * SPEAKER_FRAME_BYTES)
        val packets = (1..23).map { marker -> ByteArray(packetBytes) { marker.toByte() }.toByteString() }
        packets.forEach(queue::offer)
        val first = queue.receive()
        assertEquals(packets.first(), first)

        val available = track.pcmRefillCapacity(afterUnderrun = true)
        assertEquals(packets.size * packetBytes, queue.copyPcmRefill(first, output, available))
        val expected = ByteArray(packets.size * packetBytes) { offset -> (offset / packetBytes + 1).toByte() }
        assertArrayEquals(expected, output.copyOf(expected.size))
        assertNull(queue.receiveWithin(0))
        queue.offer(packets.last())
        assertEquals(packets.last(), queue.receiveWithin(0))
    }

    @Test fun networkPcmRefillLeavesTheNextPacketReadyWhenItWouldExceedNativeCapacity() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val fragments = listOf(512, 480, 960, 512).mapIndexed { index, frames ->
            ByteArray(frames * SPEAKER_FRAME_BYTES) { (index + 1).toByte() }.toByteString()
        }
        fragments.forEach(queue::offer)
        val output = ByteArray(2_000 * SPEAKER_FRAME_BYTES)
        val first = queue.receive()
        val written = queue.copyPcmRefill(first, output, 2_000)

        assertEquals((512 + 480 + 960) * SPEAKER_FRAME_BYTES, written)
        val expected = fragments[0].toByteArray() + fragments[1].toByteArray() + fragments[2].toByteArray()
        assertArrayEquals(expected, output.copyOf(written))
        assertEquals(fragments.last(), queue.receiveWithin(0))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun networkPcmRefillsKeepTheTrimmedSuffixAndReportCloseAfterTheLastBurst() = runBlocking {
        val profile = SpeakerBufferProfile.HIGH_JITTER
        val queue = highJitterQueue(opus = false)
        val first = ByteArray(SPEAKER_PACKET_BYTES) { 77 }.toByteString()
        queue.offer(first)
        assertEquals(first, queue.receiveWithin(0))

        val audio = ByteArray(profile.receiveBytes + SPEAKER_FRAME_BYTES) { (it * 17 + 3).toByte() }
        for (start in audio.indices step SPEAKER_PACKET_BYTES) {
            val end = minOf(start + SPEAKER_PACKET_BYTES, audio.size)
            queue.offer(Buffer().write(audio, start, end - start).snapshot())
        }
        val failure = IllegalStateException("connection lost")
        queue.close(failure)
        assertEquals(SPEAKER_FRAME_BYTES.toLong(), queue.takeArrivalStats().discardedPcmBytes)

        val refill = ByteArray(profile.trackFrames * SPEAKER_FRAME_BYTES)
        val before = queue.copyPcmRefill(first, refill, profile.trackFrames)
        val recovered = ByteArrayOutputStream().apply { write(refill, 0, before) }
        val next = checkNotNull(queue.receiveWithin(0))
        val after = queue.copyPcmRefill(next, refill, profile.trackFrames)
        assertEquals(refill.size - SPEAKER_FRAME_BYTES, before)
        assertEquals(first.size + profile.receiveBytes - before, after)
        recovered.write(refill, 0, after)
        assertArrayEquals(
            first.toByteArray() + audio.copyOfRange(SPEAKER_FRAME_BYTES, audio.size), recovered.toByteArray(),
        )
        assertSame(failure, runCatching { queue.receiveWithin(0) }.exceptionOrNull())
    }

    @Test fun networkPcmRefillLeavesSparseSamplesOnTheNormalPlaybackPath() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val first = ByteArray(2_048) { 1 }.toByteString()
        val second = ByteArray(2_048) { 2 }.toByteString()
        val output = ByteArray(8_192) { 3 }
        queue.offer(first)
        queue.offer(second)

        val next = queue.receive()
        assertFalse(queue.hasPcmRefill(next))
        assertEquals(0, queue.copyPcmRefill(next, output, 2_048))
        assertArrayEquals(ByteArray(8_192) { 3 }, output)
        assertEquals(second, queue.receiveWithin(0))
    }

    @Test fun networkPcmRefillCountsTheFirstPacketBeforeItsTrackWrite() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val packet = ByteArray(512 * SPEAKER_FRAME_BYTES).toByteString()
        repeat(3) { queue.offer(packet) }
        val first = queue.receive()
        assertFalse(queue.hasPcmRefill(first))

        queue.offer(ByteArray(384 * SPEAKER_FRAME_BYTES).toByteString())
        assertTrue(queue.hasPcmRefill(first))
        val output = ByteArray(1_920 * SPEAKER_FRAME_BYTES)
        assertEquals(output.size, queue.copyPcmRefill(first, output, 1_920))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun networkGapRefillWaitsForTheReservoirAndPreservesPacketOrder() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val packetFrames = 512
        val track = SpeakerTrackSnapshot(32_640, 32_640, 32_640)
        val target = track.networkRecoveryFrames(275_000_000L, 32_640)
        val packets = (1..38).map { marker ->
            ByteArray(packetFrames * SPEAKER_FRAME_BYTES) { marker.toByte() }.toByteString()
        }
        queue.offer(packets.first())
        val first = queue.receive()
        val waiting = async(start = CoroutineStart.UNDISPATCHED) { queue.awaitNetworkPcmRefill(first, target) }
        packets.subList(1, 37).forEach(queue::offer)
        yield()
        assertFalse(waiting.isCompleted)
        queue.offer(packets.last())
        withTimeout(1_000) { waiting.await() }

        val packetBytes = packetFrames * SPEAKER_FRAME_BYTES
        val expected = ByteArray(packets.size * packetBytes) { offset -> (offset / packetBytes + 1).toByte() }
        val output = ByteArray(expected.size)
        assertEquals(expected.size, queue.copyPcmRefill(first, output, track.capacityFrames))
        assertArrayEquals(expected, output)
        assertNull(queue.receiveWithin(0))
    }

    @Test fun networkGapRefillLeavesAnIsolatedSoundOnTheExistingShortPath() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val first = ByteArray(512 * SPEAKER_FRAME_BYTES) { 1 }.toByteString()
        queue.offer(first)
        assertEquals(first, queue.receive())
        val target = SpeakerTrackSnapshot(0, 0, 32_640).networkRecoveryFrames(275_000_000L, 32_640)
        withTimeout(1_000) { queue.awaitNetworkPcmRefill(first, target) }
        assertFalse(queue.hasPcmRefill(first))
        val next = ByteArray(512 * SPEAKER_FRAME_BYTES) { 2 }.toByteString()
        queue.offer(next)
        assertEquals(next, queue.receiveWithin(0))
    }

    @Test fun sustainedNetworkRefillKeepsASparsePrefixAcrossASecondDeliveryPause() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val gapNs = 402_781_000L
        val capacity = 40_320
        val target = SpeakerTrackSnapshot(0, 0, capacity).networkRecoveryFrames(gapNs, capacity)
        val packetFrames = 512
        val packets = List((target + packetFrames - 1) / packetFrames) { marker ->
            ByteArray(packetFrames * SPEAKER_FRAME_BYTES) { marker.toByte() }.toByteString()
        }
        queue.offer(packets.first())
        val first = queue.receive()
        val waiting = async(start = CoroutineStart.UNDISPATCHED) {
            queue.awaitNetworkPcmRefill(first, target, sustainedGapNs = gapNs)
        }
        delay(255)
        assertFalse(waiting.isCompleted)
        packets.drop(1).forEach(queue::offer)
        withTimeout(1_000) { waiting.await() }

        val packetBytes = packets.first().size
        val output = ByteArray(packets.size * packetBytes)
        assertEquals(output.size, queue.copyPcmRefill(first, output, capacity))
        assertArrayEquals(ByteArray(output.size) { offset -> (offset / packetBytes).toByte() }, output)
        assertNull(queue.receiveWithin(0))
    }

    @Test fun sustainedNetworkRefillHasABoundedWaitWhenNoBurstFollows() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val first = ByteArray(512 * SPEAKER_FRAME_BYTES) { 1 }.toByteString()
        withTimeout(750) { queue.awaitNetworkPcmRefill(first, 19_200, sustainedGapNs = 800_000_000L) }
        assertFalse(queue.hasPcmRefill(first))
        val next = ByteArray(512 * SPEAKER_FRAME_BYTES) { 2 }.toByteString()
        queue.offer(next)
        assertEquals(next, queue.receiveWithin(0))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun idleResumeBuildsAReservoirAcrossPacedPcmArrivals() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val packetFrames = 512
        val packets = List(38) { marker ->
            ByteArray(packetFrames * SPEAKER_FRAME_BYTES) { marker.toByte() }.toByteString()
        }
        val target = SpeakerTrackSnapshot(0, 0, 32_640).networkRecoveryFrames(0L, 32_640)
        val waiting = async(start = CoroutineStart.UNDISPATCHED) {
            queue.awaitNetworkIdleRefill(packets.first(), target)
        }
        packets.drop(1).take(18).forEach(queue::offer)
        delay(20)
        assertFalse(waiting.isCompleted)
        packets.drop(19).forEach(queue::offer)
        withTimeout(1_000) { waiting.await() }

        assertEquals(19_200, target)
        val expected = ByteArray(packets.size * packets.first().size) { offset ->
            (offset / packets.first().size).toByte()
        }
        val output = ByteArray(expected.size)
        assertEquals(output.size, queue.copyPcmRefill(packets.first(), output, 32_640))
        assertArrayEquals(expected, output)
        assertNull(queue.receiveWithin(0))
    }

    @Test fun idleResumeReleasesASingleCueBeforeTheReservoirDeadline() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val first = ByteArray(512 * SPEAKER_FRAME_BYTES).toByteString()
        withTimeout(200) { queue.awaitNetworkIdleRefill(first, 19_200) }
        assertFalse(queue.hasPcmRefill(first))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun idleResumeDecodesReadyOpusInOrderWithoutAnotherWait() = runBlocking {
        val queue = highJitterQueue(opus = true)
        val packets = recoveryBurst(opus = true).take(5)
        val frameBytes = SpeakerOpusDecoder.PCM_BYTES
        packets.drop(1).forEach(queue::offer)
        withTimeout(200) { queue.awaitNetworkIdleRefill(packets.first(), 19_200) }
        val output = ByteArray(19_200 * SPEAKER_FRAME_BYTES)
        val recovery = async(start = CoroutineStart.UNDISPATCHED) {
            queue.decodeOpusRecovery(packets.first(), output, 19_200, decodeInto = { packet, target, offset ->
                target.fill(packet[0], offset, offset + frameBytes)
                frameBytes
            }, nowNanos = { 0L }, readyOnly = true)
        }
        assertTrue(recovery.isCompleted)
        val written = recovery.await()
        assertEquals(frameBytes * packets.size, written)
        assertArrayEquals(ByteArray(written) { offset -> (offset / frameBytes).toByte() }, output.copyOf(written))
        assertNull(queue.receiveWithin(0))
        queue.offer(packets.last())
        assertEquals(packets.last(), queue.receiveWithin(0))
    }

    @Test fun closingTheSpeakerEndsTheReservoirWaitWithoutDroppingQueuedPcm() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val first = ByteArray(512 * SPEAKER_FRAME_BYTES) { 1 }.toByteString()
        val next = ByteArray(512 * SPEAKER_FRAME_BYTES) { 2 }.toByteString()
        queue.offer(first)
        assertEquals(first, queue.receive())
        val target = SpeakerTrackSnapshot(0, 0, 32_640).networkRecoveryFrames(275_000_000L, 32_640)
        val waiting = async(start = CoroutineStart.UNDISPATCHED) { queue.awaitNetworkPcmRefill(first, target) }
        queue.offer(next)
        queue.close(IllegalStateException("End of audio"))
        withTimeout(1_000) { waiting.await() }
        assertEquals(next, queue.receiveWithin(0))
    }

    @Test fun networkGapRecoveryRequiresAnEmptyTrackWithRoomForTheReservoir() {
        assertEquals(19_200, SpeakerTrackSnapshot(Int.MIN_VALUE, Int.MIN_VALUE, 32_640).networkRecoveryFrames(275_000_000L, 32_640))
        assertEquals(0, SpeakerTrackSnapshot(512, 0, 32_640).networkRecoveryFrames(275_000_000L, 32_640))
        assertEquals(0, SpeakerTrackSnapshot(0, 0, 19_199).networkRecoveryFrames(275_000_000L, 32_640))
        assertEquals(0, SpeakerTrackSnapshot(0, 512, 32_640).networkRecoveryFrames(275_000_000L, 32_640))
    }

    @Test fun recoveryReservoirGrowsForLongerGapsWithinBothBufferLimits() {
        val track = SpeakerTrackSnapshot(38_400, 38_400, 38_400)
        val gapNs = 585_938_000L
        assertEquals(19_200, track.networkRecoveryFrames(275_000_000L, 32_640))
        assertEquals(30_000, track.networkRecoveryFrames(gapNs, 32_640))
        assertEquals(28_800, track.networkRecoveryFrames(gapNs, 28_800))
        assertEquals(32_640, track.networkRecoveryFrames(680_000_000L, 32_640))
        assertEquals(28_800, SpeakerTrackSnapshot(28_800, 28_800, 28_800).networkRecoveryFrames(gapNs, 32_640))
    }

    @Test fun separateStartThresholdAllowsReserveForTheObservedLongNetworkGap() {
        val gapNs = 731_774_000L
        val standard = SpeakerBufferProfile.STANDARD
        assertEquals(standard.trackFrames, standard.trackCapacityFrames(separateStartThreshold = true))
        for (profile in listOf(SpeakerBufferProfile.HIGH_JITTER, SpeakerBufferProfile.BLUETOOTH_PAN)) {
            assertEquals(32_640, profile.trackFrames)
            assertEquals(32_640, profile.trackCapacityFrames(separateStartThreshold = false))
            val capacity = profile.trackCapacityFrames(separateStartThreshold = true)
            assertEquals(40_320, capacity)
            assertEquals(37_008, SpeakerTrackSnapshot(0, 0, capacity).networkRecoveryFrames(gapNs, capacity))
        }
    }

    @Test fun idleReceiverCanBorrowTheMeasuredExpandedTrackSpace() = runBlocking {
        val queue = SpeakerPcmQueue(separateStartThreshold = true).apply {
            configure(SpeakerBufferProfile.HIGH_JITTER, decodedPacketBytes = 1920)
        }
        val first = async(start = CoroutineStart.UNDISPATCHED) {
            queue.receiveWithIdleTrackSpace(0) { SpeakerTrackSnapshot(0, 0, 40_320) }
        }
        val packets = recoveryBurst(opus = true).take(174)
        assertEquals(174, packets.size)
        packets.forEach(queue::offer)
        assertEquals(packets.first(), first.await())
        assertEquals(0L, queue.takeArrivalStats().discardedPcmBytes)
    }

    @Test fun opusGapRefillDecodesBeforeTheNextArrivalAndKeepsWholePackets() = runBlocking {
        val queue = SpeakerPcmQueue().apply {
            configure(SpeakerBufferProfile.BLUETOOTH_PAN, SpeakerOpusDecoder.PCM_BYTES)
        }
        val packets = (1..7).map { marker -> ByteArray(90) { marker.toByte() }.toByteString() }
        packets.take(3).forEach(queue::offer)
        val first = queue.receive()
        val decoded = mutableListOf<Int>()
        val frameBytes = SpeakerOpusDecoder.PCM_BYTES
        val output = ByteArray(6 * frameBytes + 2 * SPEAKER_FRAME_BYTES) { 99 }
        val recovery = async(start = CoroutineStart.UNDISPATCHED) {
            queue.decodeOpusRecovery(first, output, 6 * 480 + 2, decodeInto = { packet, target, offset ->
                assertFalse(Thread.holdsLock(queue))
                decoded += packet[0].toInt()
                assertSame(output, target)
                target.fill(packet[0], offset, offset + frameBytes)
                frameBytes
            }, nowNanos = { 0L })
        }
        assertEquals(listOf(1, 2, 3), decoded)
        assertFalse(recovery.isCompleted)
        packets.drop(3).forEach(queue::offer)
        val written = withTimeout(1_000) { recovery.await() }
        assertEquals(6 * frameBytes, written)
        val expected = ByteArray(written) { offset -> (offset / frameBytes + 1).toByte() }
        assertArrayEquals(expected, output.copyOf(written))
        assertArrayEquals(ByteArray(2 * SPEAKER_FRAME_BYTES) { 99 }, output.copyOfRange(written, output.size))
        assertEquals(packets.last(), queue.receiveWithin(0))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun slowOpusDecodeCountsAgainstTheRecoveryDeadline() = runBlocking {
        val queue = highJitterQueue(opus = true)
        val packets = (1..6).map { marker -> ByteArray(90) { marker.toByte() }.toByteString() }
        packets.forEach(queue::offer)
        val first = queue.receive()
        val frame = ByteArray(SpeakerOpusDecoder.PCM_BYTES)
        val output = ByteArray(6 * frame.size)
        var now = 0L
        val written = queue.decodeOpusRecovery(first, output, 6 * 480, decodeInto = { _, target, offset ->
            now += 45_000_000L
            frame.copyInto(target, offset)
            frame.size
        }, nowNanos = { now })
        assertEquals(4 * frame.size, written)
        assertEquals(packets[4], queue.receiveWithin(0))
    }

    @Test fun opusGapRefillKeepsAlreadyDecodedPcmWhenTheConnectionCloses() = runBlocking {
        val queue = highJitterQueue(opus = true)
        val first = ByteArray(90) { 1 }.toByteString()
        queue.offer(first)
        assertEquals(first, queue.receive())
        val frame = ByteArray(SpeakerOpusDecoder.PCM_BYTES) { 5 }
        val output = ByteArray(2 * frame.size)
        assertEquals(0, queue.decodeOpusRecovery(first, output, 479, decodeInto = { _, _, _ ->
            error("No whole packet fits")
        }))
        val recovery = async(start = CoroutineStart.UNDISPATCHED) {
            queue.decodeOpusRecovery(first, output, 960, decodeInto = { _, target, offset ->
                frame.copyInto(target, offset)
                frame.size
            }, nowNanos = { 0L })
        }
        assertFalse(recovery.isCompleted)
        queue.close(IllegalStateException("End of audio"))
        assertEquals(frame.size, withTimeout(1_000) { recovery.await() })
        assertArrayEquals(frame, output.copyOf(frame.size))
    }

    @Test fun opusGapRefillDeliversQueuedPacketsBeforeReportingClose() = runBlocking {
        val queue = highJitterQueue(opus = true)
        val packets = recoveryBurst(opus = true).take(4)
        packets.forEach(queue::offer)
        val first = queue.receive()
        val failure = IllegalStateException("End of audio")
        queue.close(failure)

        val frameBytes = SpeakerOpusDecoder.PCM_BYTES
        val output = ByteArray(packets.size * frameBytes)
        val written = queue.decodeOpusRecovery(first, output, 4 * 480, decodeInto = { packet, target, offset ->
            target.fill(packet[0], offset, offset + frameBytes)
            frameBytes
        }, nowNanos = { 0L }, readyOnly = true)
        assertEquals(output.size, written)
        assertArrayEquals(ByteArray(written) { packets[it / frameBytes][0] }, output)
        assertSame(failure, runCatching { queue.receiveWithin(0) }.exceptionOrNull())
    }

    @Test fun pcmRefillCanUseAlmostEmptyTrackSpaceWithoutAnUnderrunCounter() {
        val capacity = 32_640
        val lastPacket = SPEAKER_PACKET_BYTES / SPEAKER_FRAME_BYTES
        for (queued in listOf(0, 512, lastPacket)) {
            val track = SpeakerTrackSnapshot(4_000 + queued, 4_000, capacity)
            assertEquals(capacity - queued, track.pcmRefillCapacity(afterUnderrun = false))
        }
    }

    @Test fun pcmRefillWaitsForLowWaterOrAnUnderrunAndRequiresValidTrackCounters() {
        val capacity = 32_640
        val queued = SPEAKER_PACKET_BYTES / SPEAKER_FRAME_BYTES + 1
        val healthy = SpeakerTrackSnapshot(4_000 + queued, 4_000, capacity)
        assertEquals(0, healthy.pcmRefillCapacity(afterUnderrun = false))
        assertEquals(capacity - queued, healthy.pcmRefillCapacity(afterUnderrun = true))
        assertEquals(0, SpeakerTrackSnapshot(2_000, 4_000, capacity).pcmRefillCapacity(afterUnderrun = true))
        assertEquals(0, SpeakerTrackSnapshot(4_000 + capacity, 4_000, capacity).pcmRefillCapacity(afterUnderrun = true))
    }

    @Test fun pcmWriteStallBacksOffAndEndsAfterTwoSecondsWithoutProgress() = runBlocking {
        var now = 0L
        var writes = 0
        val delays = mutableListOf<Long>()
        val result = writeSpeakerPcmFully(
            offset = 4, count = 8, nowNanos = { now }, waitForSpace = {
                delays.add(it)
                now += it * 1_000_000L
            },
        ) { offset, count ->
            assertEquals(4, offset)
            assertEquals(8, count)
            writes++
            0
        }
        assertNull(result)
        assertEquals(2_000_000_000L, now)
        assertEquals(List(20) { 5L } + List(190) { 10L }, delays)
        assertEquals(211, writes)
    }

    @Test fun pcmWriteBackoffRestartsAfterPartialProgress() = runBlocking {
        var now = 0L
        val replies = listOf(0, 0, 4, 0, 4).iterator()
        val delays = mutableListOf<Long>()
        val result = writeSpeakerPcmFully(4, 8, nowNanos = { now }, waitForSpace = { delay ->
            delays.add(delay)
            now += 101_000_000L
        }) { _, _ -> replies.next() }
        assertEquals(0, result)
        assertEquals(listOf(5L, 10L, 5L), delays)
    }

    @Test fun pcmWriteBackoffWaitStopsAtTheStallDeadline() = runBlocking {
        var now = 0L
        val delays = mutableListOf<Long>()
        val result = writeSpeakerPcmFully(4, 8, nowNanos = { now }, waitForSpace = { delay ->
            delays.add(delay)
            now = if (now == 0L) 1_991_000_000L else now + delay * 1_000_000L
        }) { _, _ -> 0 }
        assertNull(result)
        assertEquals(2_000_000_000L, now)
        assertEquals(listOf(5L, 9L), delays)
    }

    @Test fun pcmWriteProbesTheTrackAfterAnOverdueWakeup() = runBlocking {
        for (outcome in listOf(8, -6)) {
            var now = 0L
            val replies = listOf(0, outcome).iterator()
            val result = writeSpeakerPcmFully(
                offset = 4, count = 8, nowNanos = { now },
                waitForSpace = { now += 2_200_000_000L },
            ) { offset, count ->
                assertEquals(4, offset)
                assertEquals(8, count)
                replies.next()
            }
            assertEquals(if (outcome > 0) 0 else outcome, result)
            assertEquals(2_200_000_000L, now)
            assertTrue(!replies.hasNext())
        }
    }

    @Test fun partialPcmWritesRenewTheStallLimitAndPreserveTheByteRange() = runBlocking {
        var now = 0L
        val results = listOf(0, 4, 0, 4).iterator()
        val attempts = mutableListOf<Pair<Int, Int>>()
        val result = writeSpeakerPcmFully(
            offset = 4, count = 8, nowNanos = { now }, waitForSpace = { now += 1_500_000_000L },
        ) { offset, count ->
            attempts.add(offset to count)
            results.next()
        }
        assertEquals(0, result)
        assertEquals(3_000_000_000L, now)
        assertEquals(listOf(4 to 8, 4 to 8, 8 to 4, 8 to 4), attempts)
    }

    @Test fun pcmWriteReturnsNativeErrorsAndPropagatesCancellation() = runBlocking {
        val dead = writeSpeakerPcmFully(
            offset = 0, count = 4, nowNanos = { error("write never stalled") },
            waitForSpace = { error("native errors must end the write immediately") },
        ) { _, _ -> -6 }
        assertEquals(-6, dead)

        val waiting = async(start = CoroutineStart.UNDISPATCHED) {
            writeSpeakerPcmFully(0, 4, waitForSpace = { awaitCancellation() }) { _, _ -> 0 }
        }
        waiting.cancel()
        assertTrue(runCatching { waiting.await() }.exceptionOrNull() is CancellationException)
    }

    @Test fun packetObservationSharesTheReceiveClockAndDoesNotConsumeAudioOrStats() = runBlocking {
        val frames = standardQueue()
        val packet = ByteArray(SPEAKER_PACKET_BYTES).toByteString()
        val beforeOffer = System.nanoTime()
        frames.offer(packet)
        val sample = frames.observePending()
        assertTrue(sample.lastReceiveNs in beforeOffer..sample.sampledNs)
        assertEquals(packet.size, sample.queuedPcmBytes)
        assertEquals(1, frames.takeArrivalStats().packets)
        assertEquals(packet, frames.receive())
    }

    @Test fun underrunReportsCountOnlyNewEventsEvenAfterNativeCounterResets() {
        val underruns = SpeakerUnderruns(4)

        assertTrue(underruns.observe(6))
        assertTrue(underruns.observe(7))
        assertEquals(7, underruns.count)
        assertEquals(3L, underruns.takeWindowCount())
        assertEquals(0L, underruns.takeWindowCount())

        assertTrue(underruns.observe(8))
        assertTrue(underruns.observe(1))
        assertTrue(underruns.observe(3))
        assertEquals(false, underruns.observe(3))
        assertEquals(3, underruns.count)
        assertEquals(4L, underruns.takeWindowCount())
    }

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

    @Test fun panOpusKeepsDelayedPcmWithoutRaisingTheStartThreshold() = runBlocking {
        val profile = SpeakerBufferProfile.fromReady(680, SpeakerOpusMode.PAN_72)
        assertEquals(SpeakerBufferProfile.HIGH_JITTER.trackFrames, profile.trackFrames)
        assertEquals(SpeakerBufferProfile.HIGH_JITTER, SpeakerBufferProfile.fromReady(680, SpeakerOpusMode.LEGACY))
        assertEquals(SpeakerBufferProfile.STANDARD, SpeakerBufferProfile.fromReady(null, SpeakerOpusMode.PAN_72))
        for ((track, limit) in listOf(null to 158, SpeakerTrackSnapshot(0, 0, 32_640) to 226)) {
            val queue = SpeakerPcmQueue().apply { configure(profile, SpeakerOpusDecoder.PCM_BYTES) }
            val first = async(start = CoroutineStart.UNDISPATCHED) { queue.receiveWithIdleTrackSpace(0) { track } }
            val packets = List(limit + 1) { id -> ByteArray(SpeakerOpusMode.PAN_72.packetBytes) { id.toByte() }.toByteString() }

            packets.forEach(queue::offer)

            assertEquals(limit * SpeakerOpusDecoder.PCM_BYTES, queue.takeArrivalStats().queuedPcmBytes)
            assertEquals(packets[1], first.await())
            for (packet in packets.drop(2)) assertEquals(packet, queue.receiveWithin(50))
            assertNull(queue.receiveWithin(0))
            assertEquals(SpeakerOpusDecoder.PCM_BYTES.toLong(), queue.takeArrivalStats().discardedPcmBytes)
            assertEquals(0, queue.takeArrivalStats().queuedPcmBytes)
        }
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

    @Test fun pcmOverflowRetainsTheCompleteSampleSuffix() = runBlocking {
        for (profile in listOf(SpeakerBufferProfile.STANDARD, SpeakerBufferProfile.HIGH_JITTER)) {
            val queue = SpeakerPcmQueue().apply { configure(profile) }
            val overflowBytes = 8 * SPEAKER_FRAME_BYTES
            val input = ByteBuffer.allocate(profile.receiveBytes + overflowBytes)
            for (frame in 0 until input.capacity() / SPEAKER_FRAME_BYTES) input.putInt(frame)
            val bytes = input.array()
            for (offset in 0 until profile.receiveBytes step SPEAKER_PACKET_BYTES) {
                queue.offer(bytes.toByteString(offset, minOf(SPEAKER_PACKET_BYTES, profile.receiveBytes - offset)))
            }
            for (offset in profile.receiveBytes until bytes.size step SPEAKER_FRAME_BYTES) {
                queue.offer(bytes.toByteString(offset, SPEAKER_FRAME_BYTES))
            }

            val stats = queue.takeArrivalStats()
            assertEquals(overflowBytes.toLong(), stats.discardedPcmBytes)
            assertEquals(profile.receiveBytes, stats.queuedPcmBytes)
            val recovered = ByteArrayOutputStream()
            while (true) {
                val packet = queue.receiveWithin(0) ?: break
                assertEquals(0, packet.size % SPEAKER_FRAME_BYTES)
                recovered.write(packet.toByteArray())
            }
            assertArrayEquals(bytes.copyOfRange(overflowBytes, bytes.size), recovered.toByteArray())
        }
    }

    @Test fun fragmentedPcmStillRespectsThePacketLimit() = runBlocking {
        val profile = SpeakerBufferProfile.STANDARD
        val queue = SpeakerPcmQueue().apply { configure(profile) }
        val input = (0..profile.packetLimit).map { frame ->
            ByteBuffer.allocate(SPEAKER_FRAME_BYTES).putInt(frame).array().toByteString()
        }
        input.forEach(queue::offer)
        val stats = queue.takeArrivalStats()
        assertEquals(SPEAKER_FRAME_BYTES.toLong(), stats.discardedPcmBytes)
        assertEquals(profile.packetLimit * SPEAKER_FRAME_BYTES, stats.queuedPcmBytes)
        for (packet in input.drop(1)) assertEquals(packet, queue.receiveWithin(0))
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

    @Test fun zeroWaitTakesBufferedAudioBeforeReportingTheCloseCause() = runBlocking {
        val queue = standardQueue()
        val first = ByteArray(1024) { 1 }.toByteString()
        val second = ByteArray(1024) { 2 }.toByteString()
        val failure = IllegalStateException("connection lost")

        assertNull(queue.receiveWithin(0))
        queue.offer(first)
        queue.offer(second)
        queue.close(failure)

        assertEquals(first, queue.receiveWithin(0))
        assertEquals(second, queue.receiveWithin(40))
        val received = runCatching { queue.receiveWithin(0) }.exceptionOrNull()
        assertEquals(failure::class.java, received?.javaClass)
        assertEquals(failure.message, received?.message)
    }

    @Test fun compressedPacketsAreLimitedByDecodedDuration() = runBlocking {
        for (mode in SpeakerOpusMode.entries) {
            val queue = standardQueue(SpeakerOpusDecoder.PCM_BYTES)
            val packets = (0..32).map { id -> ByteArray(mode.packetBytes) { id.toByte() }.toByteString() }

            packets.forEach(queue::offer)

            for (packet in packets.drop(1)) assertEquals(packet, queue.receiveWithin(50))
            assertNull(queue.receiveWithin(0))
            val firstWindow = queue.takeArrivalStats()
            assertEquals(packets.size, firstWindow.packets)
            assertEquals(packets.size.toLong() * SpeakerOpusDecoder.PCM_BYTES, firstWindow.pcmBytes)
            assertEquals(SpeakerOpusDecoder.PCM_BYTES.toLong(), firstWindow.discardedPcmBytes)
            assertEquals(
                SpeakerPcmQueue.ArrivalStats(0, 0, 0, firstWindow.discardedPcmBytes, 0),
                queue.takeArrivalStats(),
            )
        }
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

    @Test fun panPcmKeepsDelayedSamplesUsingTheNegotiatedBufferProfile() = runBlocking {
        val pan = SpeakerBufferProfile.fromReady(680, requestedProfile = "bluetooth_pan")
        val wireless = SpeakerBufferProfile.fromReady(680, requestedProfile = "unknown")
        assertEquals(SpeakerBufferProfile.BLUETOOTH_PAN, pan)
        assertEquals(SpeakerBufferProfile.HIGH_JITTER, wireless)
        assertEquals(SpeakerBufferProfile.STANDARD, SpeakerBufferProfile.fromReady(null, requestedProfile = "bluetooth_pan"))
        assertEquals(pan, SpeakerBufferProfile.fromReady(680, SpeakerOpusMode.LEGACY, "bluetooth_pan"))
        assertEquals(wireless.trackFrames, pan.trackFrames)

        // This 1.2 second burst fits the PAN receive queue but exceeds the WLAN budget.
        val packets = List(450) { id -> ByteArray(512) { id.toByte() }.toByteString() }
        val queue = SpeakerPcmQueue().apply { configure(pan) }
        val wlanQueue = SpeakerPcmQueue().apply { configure(wireless) }
        packets.forEach {
            queue.offer(it)
            wlanQueue.offer(it)
        }

        assertEquals(0L, queue.takeArrivalStats().discardedPcmBytes)
        assertEquals(57_600L, wlanQueue.takeArrivalStats().discardedPcmBytes)
        for (packet in packets) assertEquals(packet, queue.receiveWithin(0))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun emptyTrackKeepsMoreOfAPanRecoveryBurst() = runBlocking {
        for (opus in listOf(false, true)) {
            val queue = highJitterQueue(opus)
            val first = async(start = CoroutineStart.UNDISPATCHED) {
                queue.receiveWithIdleTrackSpace(0) { SpeakerTrackSnapshot(32_640, 32_640, 32_640) }
            }
            // Model the late arrival of 1.83 seconds of audio before playout resumes.
            val packets = recoveryBurst(opus)
            packets.forEach(queue::offer)

            assertEquals(25L * 1920, queue.takeArrivalStats().discardedPcmBytes)
            assertEquals(packets[25], first.await())
            queue.completeTrackWrite()
            for (packet in packets.drop(26)) {
                assertEquals(packet, queue.receiveWithin(0))
                queue.completeTrackWrite()
            }
            assertNull(queue.receiveWithin(0))
        }
    }

    @Test fun earlyRecoveryPacketDoesNotSpendTheRemainingFreeTrack() = runBlocking {
        for (packetBytes in listOf(90, 120, 1920)) {
            val queue = highJitterQueue(opus = packetBytes != 1920)
            val packets = (0..160).map { id -> ByteArray(packetBytes) { id.toByte() }.toByteString() }
            val first = async(start = CoroutineStart.UNDISPATCHED) {
                queue.receiveWithIdleTrackSpace(0) { SpeakerTrackSnapshot(0, 0, 32_640) }
            }
            queue.offer(packets[0])
            assertEquals(packets[0], first.await())
            queue.completeTrackWrite()

            val second = async(start = CoroutineStart.UNDISPATCHED) {
                queue.receiveWithIdleTrackSpace(60_000) { error("The split burst arrives before the next idle sample") }
            }
            packets.drop(1).forEach(queue::offer)
            // One packet already occupies the track. 157 of the next 160 fit
            // in the original combined 1,580 ms, including the pending write.
            assertEquals(3L * 1920, queue.takeArrivalStats().discardedPcmBytes)
            assertEquals(packets[4], second.await())
            queue.completeTrackWrite()
            for (packet in packets.drop(5)) {
                assertEquals(packet, queue.receiveWithin(0))
                queue.completeTrackWrite()
            }
            assertNull(queue.receiveWithin(0))
        }
    }

    @Test fun aNewIdleTrackSampleReplacesUnspentCredit() = runBlocking {
        val head = Int.MAX_VALUE - 100
        val writtenAcrossWrap = (head.toLong() + 28_800).toInt()
        for ((track, firstIndex) in listOf(
            SpeakerTrackSnapshot(writtenAcrossWrap, head, 32_640) to 3,
            SpeakerTrackSnapshot(32_640, 0, 32_640) to 11,
            SpeakerTrackSnapshot(0, 1, 32_640) to 11,
            SpeakerTrackSnapshot(0, 0, 32_641) to 11,
            null to 11,
        )) {
            val queue = highJitterQueue(opus = true)
            val packets = recoveryBurst(opus = true).take(101)
            val first = async(start = CoroutineStart.UNDISPATCHED) {
                queue.receiveWithIdleTrackSpace(0) { SpeakerTrackSnapshot(0, 0, 32_640) }
            }
            queue.offer(packets[0])
            assertEquals(packets[0], first.await())
            queue.completeTrackWrite()

            val second = async(start = CoroutineStart.UNDISPATCHED) {
                queue.receiveWithIdleTrackSpace(0) { track }
            }
            packets.drop(1).forEach(queue::offer)
            assertEquals((firstIndex - 1) * 1920L, queue.takeArrivalStats().discardedPcmBytes)
            assertEquals(packets[firstIndex], second.await())
        }
    }

    @Test fun borrowedSpaceDependsOnNativeOccupancyAcrossHeadWrap() = runBlocking {
        for ((pending, firstIndex) in listOf(9_600 to 45, 32_640 to 93, -1 to 93, 32_641 to 93)) {
            val queue = highJitterQueue(opus = true)
            val head = Int.MAX_VALUE - 100
            val first = async(start = CoroutineStart.UNDISPATCHED) {
                queue.receiveWithIdleTrackSpace(0) { SpeakerTrackSnapshot(head + pending, head, 32_640) }
            }
            val packets = recoveryBurst(opus = true)
            packets.forEach(queue::offer)
            assertEquals(firstIndex * 1920L, queue.takeArrivalStats().discardedPcmBytes)
            assertEquals(packets[firstIndex], first.await())
        }
    }

    @Test fun readyPacketsWinBeforeSilenceCanReserveTrackSpace() = runBlocking {
        val queue = highJitterQueue(opus = true)
        val first = async(start = CoroutineStart.UNDISPATCHED) {
            queue.receiveWithIdleTrackSpace(0) { SpeakerTrackSnapshot(0, 0, 32_640) }
        }
        val packets = recoveryBurst(opus = true)
        packets.take(158).forEach(queue::offer)
        assertEquals(packets[0], first.await())

        // The first packet has left software storage but is not written yet.
        queue.offer(packets[158])
        queue.completeTrackWrite()
        assertEquals(false, queue.reserveTrackPaddingIfEmpty(1920))
        assertEquals(1920L, queue.takeArrivalStats().discardedPcmBytes)
        assertEquals(packets[2], queue.receiveWithin(0))
    }

    @Test fun partialTrackCreditStillAccountsForTheFullPacketInFlight() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val first = async(start = CoroutineStart.UNDISPATCHED) {
            queue.receiveWithIdleTrackSpace(0) { SpeakerTrackSnapshot(32_400, 0, 32_640) }
        }
        val packets = (0..46).map { id -> ByteArray(SPEAKER_PACKET_BYTES) { id.toByte() }.toByteString() }
        packets.take(45).forEach(queue::offer)
        assertEquals(packets[0], first.await())
        // The track had 5 ms free and can still be writing this 20 ms packet.
        queue.offer(packets[45])
        assertEquals(2880L, queue.takeArrivalStats().discardedPcmBytes)
        queue.completeTrackWrite()
        queue.offer(packets[46])
        assertEquals(SPEAKER_PACKET_BYTES.toLong(), queue.takeArrivalStats().discardedPcmBytes)
        assertEquals(packets[2], queue.receiveWithin(0))
    }

    @Test fun packetsArrivingDuringReservedPaddingRespectTheRemainingTrackSpace() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val first = async(start = CoroutineStart.UNDISPATCHED) {
            queue.receiveWithIdleTrackSpace(0) { SpeakerTrackSnapshot(30_720, 0, 32_640) }
        }
        val normalPacket = ByteArray(SPEAKER_PACKET_BYTES) { 7 }.toByteString()
        queue.offer(normalPacket)
        assertEquals(normalPacket, first.await())
        queue.completeTrackWrite()

        // The initial packet used 20 ms of the 40 ms loan. Committing 40 ms
        // of padding now reserves the remaining 20 ms from the receive queue.
        assertTrue(queue.reserveTrackPaddingIfEmpty(2 * SPEAKER_PACKET_BYTES))
        val packets = (0 until 45).map { id ->
            ByteArray(SPEAKER_PACKET_BYTES) { id.toByte() }.toByteString()
        }
        packets.forEach(queue::offer)
        assertEquals(SPEAKER_PACKET_BYTES.toLong(), queue.takeArrivalStats().discardedPcmBytes)
        queue.completeTrackWrite()
        for (packet in packets.drop(1)) assertEquals(packet, queue.receiveWithin(0))
        assertNull(queue.receiveWithin(0))
    }

    @Test fun aClosedQueueDoesNotCommitSilencePadding() {
        val queue = standardQueue()
        val stopped = IllegalStateException("speaker connection closed")
        queue.close(stopped)
        assertSame(stopped, assertThrows(IllegalStateException::class.java) {
            queue.reserveTrackPaddingIfEmpty(SPEAKER_PACKET_BYTES)
        })
    }

    @Test fun readyAudioNeverWaitsForAnIdleTrackSnapshot() = runBlocking {
        val queue = highJitterQueue(opus = true)
        for (packet in recoveryBurst(opus = true)) {
            queue.offer(packet)
            val next = queue.receiveWithIdleTrackSpace(0) { error("Ready audio must win") }
            assertEquals(packet, next)
        }
        assertEquals(0L, queue.takeArrivalStats().discardedPcmBytes)

        val waiting = async(start = CoroutineStart.UNDISPATCHED) {
            queue.receiveWithIdleTrackSpace(60_000) { error("Ordinary audio must wake the writer") }
        }
        val packet = recoveryBurst(opus = true).first()
        queue.offer(packet)
        assertEquals(packet, withTimeout(1000) { waiting.await() })
    }

    @Test fun audioArrivingDuringTheIdleSnapshotKeepsNormalAdmission() = runBlocking {
        val queue = highJitterQueue(opus = true)
        val packets = recoveryBurst(opus = true)
        val first = queue.receiveWithIdleTrackSpace(0) {
            packets.take(90).forEach(queue::offer)
            SpeakerTrackSnapshot(0, 0, 32_640)
        }
        assertEquals(packets[0], first)
        packets.drop(90).forEach(queue::offer)
        assertEquals(92L * 1920, queue.takeArrivalStats().discardedPcmBytes)
        assertEquals(packets[93], queue.receiveWithin(0))
    }

    @Test fun cancellationDuringTheIdleSnapshotDoesNotGrantBudget() = runBlocking {
        val queue = highJitterQueue(opus = true)
        val result = runCatching {
            queue.receiveWithIdleTrackSpace(0) {
                queue.cancel()
                SpeakerTrackSnapshot(0, 0, 32_640)
            }
        }
        assertTrue(result.exceptionOrNull() is CancellationException)
        recoveryBurst(opus = true).forEach(queue::offer)
        assertEquals(0, queue.takeArrivalStats().packets)
    }

    @Test fun completedShortClipReturnsToIdleTrackWaiting() = runBlocking {
        for (played in listOf(false, true)) {
            val queue = highJitterQueue(opus = true)
            var head = 0
            var threshold = 32_640
            var now = 0L
            var padding = false
            val clip = SpeakerShortClipThreshold({ head }, { threshold }, { threshold = it; it }, { now })
            assertTrue(clip.lower(480, 0))
            if (played) head = 480 else now = 41_000_000L

            val first = async(start = CoroutineStart.UNDISPATCHED) {
                clip.receive(queue, receiveAfterRestore = {
                    assertEquals(32_640, threshold)
                    assertEquals(!played, padding)
                    queue.receiveWithIdleTrackSpace(0) { SpeakerTrackSnapshot(32_640, 32_640, 32_640) }
                }) { padding = true }
            }
            val packets = recoveryBurst(opus = true)
            packets.forEach(queue::offer)
            assertEquals(25L * 1920, queue.takeArrivalStats().discardedPcmBytes)
            assertEquals(packets[25], first.await())
        }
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

    @Test fun pcmScratchPreservesBytesAcrossPartialWritesAndPlaybackStart() = runBlocking {
        val frames = standardQueue()
        val before = ByteArray(16) { (it + 1).toByte() }
        val crossing = ByteArray(16) { (it + 32).toByte() }
        val short = ByteArray(12) { (it + 64).toByte() }
        for (packet in listOf(before, crossing, short)) frames.offer(packet.toByteString())

        val copyPcm = speakerPcmCopy(30)
        val buffers = mutableListOf<ByteArray>()
        val output = ByteArrayOutputStream()
        var playedAt = -1
        val written = primeSpeakerBuffer(
            frames, 24,
            decode = { copyPcm(it).also(buffers::add) },
            write = { pcm, offset, size ->
                // Model a writer that consumes only part of each request before suspending.
                var cursor = offset
                while (cursor < offset + size) {
                    val count = minOf(3, offset + size - cursor)
                    output.write(pcm, cursor, count)
                    cursor += count
                    yield()
                }
            },
            play = { playedAt = output.size() },
        )
        assertEquals(24, playedAt)
        assertEquals(32, written)
        assertArrayEquals(before + crossing, output.toByteArray())
        assertSame(buffers[0], buffers[1])
        assertArrayEquals(short, copyPcm(frames.receive()))
    }

    @Test fun legacyPcmCopyKeepsFreshArraysAndModernPcmCopyReusesThem() {
        val pcm = ByteArray(16) { it.toByte() }
        val packet = pcm.toByteString()
        for (api in listOf(23, 29, 30, 36)) {
            val copyPcm = speakerPcmCopy(api)
            val first = copyPcm(packet)
            val second = copyPcm(packet)
            assertArrayEquals(pcm, first)
            assertArrayEquals(pcm, second)
            if (api < 30) assertNotSame(first, second) else assertSame(first, second)
        }
    }

    @Test fun modernPcmCopyKeepsBothSizesOfAnAlternatingCaptureBlock() {
        val copyPcm = speakerPcmCopy(30)
        val full = ByteArray(SPEAKER_PACKET_BYTES) { 1 }
        val tail = ByteArray(64 * SPEAKER_FRAME_BYTES) { 2 }
        val firstFull = copyPcm(full.toByteString())
        val firstTail = copyPcm(tail.toByteString())
        repeat(8) { index ->
            full.fill((index + 3).toByte())
            tail.fill((index + 11).toByte())
            assertSame(firstFull, copyPcm(full.toByteString()))
            assertArrayEquals(full, firstFull)
            assertSame(firstTail, copyPcm(tail.toByteString()))
            assertArrayEquals(tail, firstTail)
        }

        val thirdSize = ByteArray(480 * SPEAKER_FRAME_BYTES) { 21 }
        assertArrayEquals(thirdSize, copyPcm(thirdSize.toByteString()))
        assertSame(firstTail, copyPcm(tail.toByteString()))
        assertNotSame(firstFull, copyPcm(full.toByteString()))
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

    @Test fun pcmReadyAfterARejectedStartThresholdIsWrittenBeforeAnyPadding() = runBlocking {
        val queue = highJitterQueue(opus = true)
        val pcm = ByteArrayOutputStream()
        val packetBytes = 1920
        val trackBytes = SpeakerBufferProfile.HIGH_JITTER.trackFrames * SPEAKER_FRAME_BYTES
        var paddingBytes = 0
        var playedAt = -1
        queue.offer(ByteArray(90) { 1 }.toByteString())

        val written = primeSpeakerBuffer(
            queue, trackBytes, { packet -> ByteArray(packetBytes) { packet[0] } },
            { bytes, offset, size -> pcm.write(bytes, offset, size) },
            { playedAt = pcm.size() },
            startShortClip = { writtenFrames ->
                assertEquals(480, writtenFrames)
                // The receive timeout already fired. The burst arrives while
                // the playback owner tries to set the smaller threshold.
                for (marker in 2..68) queue.offer(ByteArray(90) { marker.toByte() }.toByteString())
                false
            },
            writePadding = { paddingBytes += it; pcm.write(ByteArray(it)) },
        )

        assertEquals(0, paddingBytes)
        assertEquals(trackBytes, written)
        assertEquals(trackBytes, playedAt)
        val output = pcm.toByteArray()
        assertEquals((1..68).toList(), List(68) { output[it * packetBytes].toInt() })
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

    @Test fun networkStartupKeepsFillingThroughAnEarlyOrSustainedGap() = runBlocking {
        val scenarios = listOf(
            Triple(SpeakerBufferProfile.HIGH_JITTER, 2, 212L),
            Triple(SpeakerBufferProfile.HIGH_JITTER, 16, 85L),
            Triple(SpeakerBufferProfile.BLUETOOTH_PAN, 2, 212L),
            Triple(SpeakerBufferProfile.BLUETOOTH_PAN, 16, 85L),
        )
        for ((profile, initialPackets, deliveryGapMs) in scenarios) {
            val queue = SpeakerPcmQueue().apply { configure(profile) }
            val packetBytes = 512 * SPEAKER_FRAME_BYTES
            val packets = (1..64).map { marker -> ByteArray(packetBytes) { marker.toByte() } }
            val startBytes = profile.trackFrames * SPEAKER_FRAME_BYTES
            packets.take(initialPackets).forEach { queue.offer(it.toByteString()) }
            val output = ByteArrayOutputStream()
            var playedAt = -1
            val prime = async(start = CoroutineStart.UNDISPATCHED) {
                primeSpeakerBuffer(
                    queue, startBytes, { it.toByteArray() },
                    { bytes, offset, size -> output.write(bytes, offset, size) },
                    { playedAt = output.size() },
                    startShortClip = { error("A network burst paused before filling the negotiated track") },
                    profile = profile,
                )
            }

            delay(deliveryGapMs)
            assertEquals(-1, playedAt)
            packets.drop(initialPackets).forEach { queue.offer(it.toByteString()) }
            assertEquals(packets.size * packetBytes, withTimeout(2_000) { prime.await() })
            assertEquals(startBytes, playedAt)
            val expected = ByteArray(packets.size * packetBytes) { offset -> (offset / packetBytes + 1).toByte() }
            assertArrayEquals(expected, output.toByteArray())
        }
    }

    @Test fun networkShortClipKeepsItsFastStart() = runBlocking {
        val profile = SpeakerBufferProfile.HIGH_JITTER
        val queue = SpeakerPcmQueue().apply { configure(profile) }
        val clip = ByteArray(3_840) { 17 }
        queue.offer(clip.toByteString())
        val output = ByteArrayOutputStream()

        assertEquals(clip.size, withTimeout(175) {
            primeSpeakerBuffer(
                queue, profile.trackFrames * SPEAKER_FRAME_BYTES, { it.toByteArray() },
                { bytes, offset, size -> output.write(bytes, offset, size) }, {},
                startShortClip = { true },
                profile = profile,
            )
        })
        assertArrayEquals(clip, output.toByteArray())
    }

    @Test fun establishedNetworkRecoveryCoversGapsLongerThanTheTrack() {
        val observedGap = 711_556_000L
        val establishedAge = 4_680_000_000L
        val wlan = SpeakerBufferProfile.HIGH_JITTER
        val pan = SpeakerBufferProfile.BLUETOOTH_PAN

        assertTrue(wlan.canRecoverDrainedTrack(observedGap, establishedAge))
        assertTrue(pan.canRecoverDrainedTrack(observedGap, establishedAge))
        assertFalse(SpeakerBufferProfile.STANDARD.canRecoverDrainedTrack(observedGap, establishedAge))
        assertFalse(wlan.canRecoverDrainedTrack(observedGap, 100_000_000L))
        assertFalse(wlan.canRecoverDrainedTrack(179_000_000L, establishedAge))
        assertFalse(wlan.canRecoverDrainedTrack(901_000_000L, establishedAge))
        assertTrue(pan.canRecoverDrainedTrack(901_000_000L, establishedAge))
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

    @Test fun slowNativePlayLeavesTimeForTheMixerBeforeStartupPadding() = runBlocking {
        val queue = highJitterQueue(opus = false)
        val fullThreshold = SpeakerBufferProfile.HIGH_JITTER.trackFrames
        val firstPcm = ByteArray(8192 * SPEAKER_FRAME_BYTES) { 7 }.toByteString()
        val following = ByteArray(512 * SPEAKER_FRAME_BYTES) { 8 }.toByteString()
        var now = 0L
        var head = 0
        var threshold = fullThreshold
        val clip = SpeakerShortClipThreshold({ head }, { threshold }, { threshold = it; it }, { now })
        queue.offer(firstPcm)

        assertEquals(firstPcm.size, primeSpeakerBuffer(
            queue, fullThreshold * SPEAKER_FRAME_BYTES, { it.toByteArray() },
            { _, _, _ -> },
            {
                now += 60_000_000L
                clip.playbackStarted()
            },
            startShortClip = { clip.lower(it, head) },
            writePadding = { error("Initial PCM fits the lowered threshold") },
        ))

        val receive = async(start = CoroutineStart.UNDISPATCHED) {
            clip.receive(queue) { error("The mixer still has time to start") }
        }
        assertEquals(8192, threshold)
        head = 480
        queue.offer(following)
        assertEquals(following, receive.await())
        assertEquals(fullThreshold, threshold)
    }

    @Test fun pcmArrivingDuringThresholdRestorationWinsOverRebufferPadding() = runBlocking {
        val queue = highJitterQueue(opus = true)
        val packet = ByteArray(SpeakerOpusMode.PAN_72.packetBytes) { 7 }.toByteString()
        val fullThreshold = SpeakerBufferProfile.HIGH_JITTER.trackFrames
        var threshold = fullThreshold
        var now = 0L
        var padded = false
        val clip = SpeakerShortClipThreshold(
            playbackHead = { 64 },
            startThreshold = { threshold },
            setStartThreshold = { updated ->
                threshold = updated
                if (updated == fullThreshold) queue.offer(packet)
                updated
            },
            nowNanos = { now },
        )

        assertTrue(clip.lower(480, 64))
        now = SPEAKER_SHORT_CLIP_WAIT_MS * 1_000_000L

        assertEquals(packet, clip.receive(queue) { padded = true })
        assertTrue(!padded)
        assertEquals(fullThreshold, threshold)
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

    private fun highJitterQueue(opus: Boolean) = SpeakerPcmQueue().apply {
        configure(SpeakerBufferProfile.HIGH_JITTER, if (opus) SpeakerOpusDecoder.PCM_BYTES else null)
    }

    private fun recoveryBurst(opus: Boolean) = (0 until 183).map { id ->
        ByteArray(if (opus) 120 else 1920) { id.toByte() }.toByteString()
    }
}
