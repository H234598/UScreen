package com.uscreen

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.selects.onTimeout
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.withTimeoutOrNull
import okio.ByteString
import java.nio.ByteBuffer

internal const val SPEAKER_RATE = 48_000
internal const val SPEAKER_FRAME_BYTES = 2 * 2
internal const val SPEAKER_PACKET_BYTES = SPEAKER_RATE / 50 * SPEAKER_FRAME_BYTES
internal const val SPEAKER_DRAINED_GAP_NS = 200_000_000L

internal enum class SpeakerBufferProfile(
    val trackMs: Int,
    val receiveMs: Int,
    val packetLimit: Int,
) {
    STANDARD(160, 320, 256),
    HIGH_JITTER(680, 900, 512),
    // Keep delayed PAN bursts without increasing the native start threshold.
    BLUETOOTH_PAN(680, 1580, 512);

    val trackFrames = trackMs * SPEAKER_RATE / 1000
    val receiveBytes = receiveMs * SPEAKER_RATE / 1000 * SPEAKER_FRAME_BYTES
    val sharesTrackSpace: Boolean get() = this != STANDARD

    fun trackCapacityFrames(separateStartThreshold: Boolean): Int =
        if (sharesTrackSpace && separateStartThreshold) trackFrames + STANDARD.trackFrames else trackFrames

    fun canRecoverDrainedTrack(gapNs: Long, trackAgeNs: Long): Boolean =
        sharesTrackSpace && gapNs in SPEAKER_DRAINED_GAP_NS..receiveMs * 1_000_000L &&
            trackAgeNs >= trackMs * 1_000_000L

    companion object {
        fun fromReady(
            requestedTrackMs: Any?,
            opusMode: SpeakerOpusMode? = null,
            requestedProfile: Any? = null,
        ): SpeakerBufferProfile = when (requestedTrackMs) {
            HIGH_JITTER.trackMs, HIGH_JITTER.trackMs.toLong() ->
                if (requestedProfile == "bluetooth_pan" || opusMode == SpeakerOpusMode.PAN_72) {
                    BLUETOOTH_PAN
                } else HIGH_JITTER
            else -> STANDARD
        }
    }
}

internal data class SpeakerTrackSnapshot(val writtenFrames: Int, val playbackHead: Int, val capacityFrames: Int) {
    // Both positions wrap at 32 bits. The queued span must fit the current track.
    val queuedFrames: Int? get() = (writtenFrames - playbackHead).takeIf { it in 0..capacityFrames }

    fun pcmRefillCapacity(afterUnderrun: Boolean): Int {
        val queued = queuedFrames ?: return 0
        // A ready burst can refill the mixer before the next nominal PCM
        // packet ends, including on Android versions without underrun counts.
        if (!afterUnderrun && queued > SPEAKER_PACKET_BYTES / SPEAKER_FRAME_BYTES) return 0
        return capacityFrames - queued
    }

    fun networkRecoveryFrames(gapNs: Long, bufferFrames: Int): Int {
        if (queuedFrames != 0) return 0
        val framesPerMs = SPEAKER_RATE / 1000
        val capacity = minOf(capacityFrames, bufferFrames)
        if (capacity < SPEAKER_NETWORK_RECOVERY_MIN_MS * framesPerMs) return 0
        // Cover the observed gap plus one short-clip interval for jitter on the next burst.
        val targetMs = maxOf(SPEAKER_NETWORK_RECOVERY_MIN_MS, gapNs / 1_000_000L + SPEAKER_SHORT_CLIP_WAIT_MS)
        return minOf(capacity.toLong(), targetMs * framesPerMs).toInt()
    }
}

/** Count newly observed underruns even when Android resets its native counter. */
internal class SpeakerUnderruns(initial: Int) {
    var count = initial
        private set
    private var windowCount = 0L

    fun observe(current: Int): Boolean {
        if (current == count) return false
        windowCount += if (current < count) current else current - count
        count = current
        return true
    }

    fun takeWindowCount(): Long {
        val result = windowCount
        windowCount = 0
        return result
    }
}

/** Buffers one WebSocket's speaker packets by their decoded PCM size. */
internal class SpeakerPcmQueue(private val separateStartThreshold: Boolean = false) {
    data class ArrivalStats(
        val packets: Int,
        val pcmBytes: Long,
        val maxGapNs: Long,
        val discardedPcmBytes: Long,
        val queuedPcmBytes: Int,
    )

    data class PendingObservation(
        val sampledNs: Long,
        val lastReceiveNs: Long,
        val queuedPcmBytes: Int,
        val windowMaxReceiveGapNs: Long,
    )

    private data class Configuration(val profile: SpeakerBufferProfile, val decodedPacketBytes: Int?) {
        fun decodedSize(packet: ByteString) = decodedPacketBytes ?: packet.size
    }

    private data class PcmRefillWait(val bytes: Int, val ready: CompletableDeferred<Unit>)

    private val packets = ArrayDeque<ByteString>()
    private val ready = Channel<Unit>(Channel.CONFLATED)
    private var firstPacketOffset = 0
    private var bufferedBytes = 0
    // A negative balance reserves the portion of a current write beyond measured spare capacity.
    private var borrowedBytes: Int? = null
    private var discardedBytes = 0L
    private var lastArrivalNs = 0L
    private var receivedPackets = 0
    private var receivedBytes = 0L
    private var maxArrivalGapNs = 0L
    private var configuration: Configuration? = null
    private var failure: Throwable? = null
    private var pcmRefillWait: PcmRefillWait? = null

    @Synchronized
    fun configure(profile: SpeakerBufferProfile, decodedPacketBytes: Int? = null) {
        check(configuration == null)
        require(decodedPacketBytes == null || decodedPacketBytes in 1..profile.receiveBytes)
        configuration = Configuration(profile, decodedPacketBytes)
    }

    @Synchronized
    fun offer(packet: ByteString) {
        if (failure != null) return
        val config = checkNotNull(configuration)
        val profile = config.profile
        require(packet.size in 1..profile.receiveBytes)
        val wasEmpty = packets.isEmpty()
        // Bound both the playback backlog and entries for highly fragmented PCM.
        val decodedBytes = config.decodedSize(packet)
        val now = System.nanoTime()
        if (lastArrivalNs != 0L) maxArrivalGapNs = maxOf(maxArrivalGapNs, now - lastArrivalNs)
        lastArrivalNs = now
        receivedPackets++
        receivedBytes += decodedBytes
        val receiveLimit = profile.receiveBytes + (borrowedBytes ?: 0)
        if (decodedBytes > receiveLimit) {
            discardedBytes += decodedBytes
            return
        }
        while (packets.size >= profile.packetLimit)
            discardOldest(config)
        while (bufferedBytes + decodedBytes > receiveLimit)
            discardOldest(config, bufferedBytes + decodedBytes - receiveLimit)
        packets.addLast(packet)
        bufferedBytes += decodedBytes
        if (wasEmpty) ready.trySend(Unit)
        pcmRefillWait?.let { if (bufferedBytes >= it.bytes) it.ready.complete(Unit) }
    }

    suspend fun receive(): ByteString {
        ready.receive()
        return dequeue()
    }

    /** Sample the running track once after an idle wait, on its playback coroutine. */
    suspend fun receiveWithIdleTrackSpace(idleMillis: Long, snapshotTrack: () -> SpeakerTrackSnapshot?): ByteString {
        receiveWithin(idleMillis)?.let { return it }
        if (ready.tryReceive().isSuccess) return dequeue()
        currentCoroutineContext().ensureActive()
        val track = snapshotTrack()
        currentCoroutineContext().ensureActive()
        updateIdleTrackSpace(track)
        return receive()
    }

    @Synchronized
    private fun updateIdleTrackSpace(track: SpeakerTrackSnapshot?) {
        if (failure != null || packets.isNotEmpty()) return
        borrowedBytes = null
        if (track == null) return
        val profile = checkNotNull(configuration).profile
        if (!profile.sharesTrackSpace || track.capacityFrames !in 1..profile.trackCapacityFrames(separateStartThreshold)) return
        val pending = track.queuedFrames ?: return
        if (pending < track.capacityFrames) {
            borrowedBytes = (track.capacityFrames - pending) * SPEAKER_FRAME_BYTES
        }
    }

    @Synchronized
    fun reserveTrackPaddingIfEmpty(bytes: Int): Boolean {
        // The socket may have queued real audio after a receive timeout.
        // Give it priority before committing space to silence.
        if (packets.isNotEmpty()) return false
        failure?.let { throw it }
        val balance = borrowedBytes?.minus(bytes) ?: return true
        val profile = checkNotNull(configuration).profile
        // A larger native buffer after rerouting can require larger padding. Its old loan is invalid.
        val capacityBytes = profile.trackCapacityFrames(separateStartThreshold) * SPEAKER_FRAME_BYTES
        borrowedBytes = balance.takeIf { it >= -capacityBytes }
        return true
    }

    @Synchronized
    fun completeTrackWrite() {
        val balance = borrowedBytes ?: return
        // A sparse prefix can empty the receive queue before the rest of a burst arrives.
        // Preserve the measured space left after this write until it is spent or resampled.
        borrowedBytes = if (packets.isEmpty()) balance.takeIf { it > 0 } else balance.coerceAtLeast(0)
    }

    fun hasPcmRefill(first: ByteString): Boolean =
        hasBufferedAudio(SPEAKER_REFILL_BURST_BYTES - first.size)

    /** Give a real burst time to rebuild a reservoir after a network gap drained the native track. */
    suspend fun awaitNetworkPcmRefill(first: ByteString, targetFrames: Int, sustainedGapNs: Long = 0L) {
        val targetBytes = targetFrames * SPEAKER_FRAME_BYTES - first.size
        if (sustainedGapNs >= SPEAKER_DRAINED_GAP_NS) {
            // After a stall in confirmed continuous playback, the first packet
            // can precede the rest of the refill by another transport pause.
            val waitMs = minOf(sustainedGapNs / 1_000_000L, SPEAKER_NETWORK_RECOVERY_MIN_MS)
            withTimeoutOrNull(waitMs) { awaitBufferedPcm(targetBytes) }
            return
        }
        withTimeoutOrNull(SpeakerBufferProfile.STANDARD.trackMs.toLong()) {
            // A short isolated sound still gets the existing short-clip wait.
            withTimeoutOrNull(SPEAKER_SHORT_CLIP_WAIT_MS) {
                awaitBufferedPcm(SPEAKER_REFILL_BURST_BYTES - first.size)
            }
            if (hasPcmRefill(first)) awaitBufferedPcm(targetBytes)
        }
    }

    suspend fun awaitNetworkIdleRefill(first: ByteString, targetFrames: Int) {
        val firstBytes = synchronized(this) { checkNotNull(configuration).decodedSize(first) }
        val target = targetFrames * SPEAKER_FRAME_BYTES - firstBytes
        // Establish that another packet is arriving before holding audio.
        // A single short cue waits at most one packet interval plus scheduling slack.
        val minimum = maxOf(SPEAKER_FRAME_BYTES, SPEAKER_PACKET_BYTES - firstBytes)
        withTimeoutOrNull(SPEAKER_NETWORK_RECOVERY_MIN_MS + SPEAKER_IDLE_PROBE_MS) {
            withTimeoutOrNull(SPEAKER_IDLE_PROBE_MS) { awaitBufferedPcm(minimum) }
            if (!hasBufferedAudio(minimum)) return@withTimeoutOrNull
            while (true) {
                val queued = synchronized(this@SpeakerPcmQueue) {
                    bufferedBytes.takeIf { failure == null }
                } ?: break
                if (queued >= target) break
                // A short sequence of packets can still be the entire clip.
                // Only continue filling while real audio keeps arriving.
                val progressed = withTimeoutOrNull(SPEAKER_SHORT_CLIP_WAIT_MS) {
                    awaitBufferedPcm(minOf(target, queued + SPEAKER_FRAME_BYTES))
                    true
                }
                if (progressed != true) break
            }
        }
    }

    private suspend fun awaitBufferedPcm(bytes: Int) {
        val wait = synchronized(this) {
            if (bufferedBytes >= bytes || failure != null) return
            check(pcmRefillWait == null)
            PcmRefillWait(bytes, CompletableDeferred()).also { pcmRefillWait = it }
        }
        try {
            wait.ready.await()
        } finally {
            synchronized(this) { pcmRefillWait = null }
        }
    }

    /** Combine a ready PCM burst without taking a packet that cannot fit in the track. */
    @Synchronized
    fun copyPcmRefill(first: ByteString, output: ByteArray, availableFrames: Int): Int {
        val capacity = minOf(availableFrames, output.size / SPEAKER_FRAME_BYTES) * SPEAKER_FRAME_BYTES
        if (capacity < SPEAKER_REFILL_BURST_BYTES ||
            bufferedBytes < SPEAKER_REFILL_BURST_BYTES - first.size) return 0
        check(checkNotNull(configuration).decodedPacketBytes == null)

        var written = first.size
        while (true) {
            val packet = packets.firstOrNull() ?: break
            val offset = firstPacketOffset
            val size = packet.size - offset
            if (size > capacity - written) break
            if (written == first.size) {
                // One playback coroutine owns the whole batch under the queue lock.
                check(ready.tryReceive().isSuccess)
                first.copyInto(target = output, byteCount = first.size)
            }
            packet.copyInto(target = output, offset = offset, targetOffset = written, byteCount = size)
            packets.removeFirst()
            firstPacketOffset = 0
            written += size
        }
        if (written == first.size) return 0
        finishDequeue(written - first.size)
        return written
    }

    /**
     * Refill the native track while decoding arriving Opus packets in playback order.
     * The receive side stays unlocked while the decoder writes each frame directly
     * into the refill buffer. Decoder work and packet waits share a single budget.
     * After idle refill the packets have already had time to arrive.
     */
    suspend fun decodeOpusRecovery(
        first: ByteString,
        output: ByteArray,
        availableFrames: Int,
        decodeInto: (ByteString, ByteArray, Int) -> Int,
        nowNanos: () -> Long = System::nanoTime,
        readyOnly: Boolean = false,
    ): Int {
        val packetPcmBytes = synchronized(this) { checkNotNull(configuration?.decodedPacketBytes) }
        val packetLimit = minOf(availableFrames, output.size / SPEAKER_FRAME_BYTES) *
            SPEAKER_FRAME_BYTES / packetPcmBytes
        if (packetLimit == 0) return 0
        val started = nowNanos()
        check(decodeInto(first, output, 0) == packetPcmBytes)
        var written = packetPcmBytes
        var sustained = false
        while (written < packetLimit * packetPcmBytes) {
            if (!sustained) sustained = hasBufferedAudio(SPEAKER_REFILL_BURST_BYTES - written)
            val budgetMs = if (sustained) SpeakerBufferProfile.STANDARD.trackMs.toLong() else SPEAKER_SHORT_CLIP_WAIT_MS
            val deadline = started + budgetMs * 1_000_000L
            val remaining = deadline - nowNanos()
            if (remaining <= 0L) break
            var next = receiveReadyOpus()
            if (next == null) {
                if (readyOnly) break
                withTimeoutOrNull((remaining + 999_999L) / 1_000_000L) { awaitBufferedPcm(packetPcmBytes) }
                // Dequeue outside the timeout so cancellation cannot discard a selected packet.
                if (nowNanos() >= deadline) break
                next = receiveReadyOpus() ?: break
            }
            check(decodeInto(next, output, written) == packetPcmBytes)
            written += packetPcmBytes
        }
        return written
    }

    @Synchronized
    private fun receiveReadyOpus(): ByteString? {
        if (packets.isEmpty()) return null
        // The playback coroutine can leave the signal ready for queued packets.
        // Consume it only when taking the last one.
        val consumeReady = packets.size == 1
        if (consumeReady) check(ready.tryReceive().isSuccess)
        return dequeue(readyConsumed = consumeReady)
    }

    private fun discardOldest(config: Configuration, excessBytes: Int = Int.MAX_VALUE) {
        val remaining = config.decodedSize(packets.first()) - firstPacketOffset
        val removed = if (
            config.decodedPacketBytes == null && remaining % SPEAKER_FRAME_BYTES == 0 &&
            excessBytes < remaining
        ) {
            ((excessBytes + SPEAKER_FRAME_BYTES - 1) / SPEAKER_FRAME_BYTES) * SPEAKER_FRAME_BYTES
        } else remaining

        if (removed == remaining) {
            packets.removeFirst()
            firstPacketOffset = 0
        } else {
            // Repeated short arrivals can trim the same PCM packet. Copy
            // its remaining samples only when the playback owner dequeues it.
            firstPacketOffset += removed
        }
        bufferedBytes -= removed
        discardedBytes += removed
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    suspend fun receiveWithin(waitMillis: Long): ByteString? {
        currentCoroutineContext().ensureActive()
        val immediate = ready.tryReceive()
        if (immediate.isSuccess) return dequeue()
        // Closing this queue always records a failure or cancellation.
        immediate.exceptionOrNull()?.let { throw it }
        if (waitMillis <= 0L) return null
        return select {
            ready.onReceive { dequeue() }
            onTimeout(waitMillis) { null }
        }
    }

    @Synchronized
    fun hasBufferedAudio(bytes: Int): Boolean = bufferedBytes >= bytes

    @Synchronized
    fun observePending(): PendingObservation =
        PendingObservation(System.nanoTime(), lastArrivalNs, bufferedBytes, maxArrivalGapNs)

    @Synchronized
    fun takeArrivalStats(): ArrivalStats {
        val stats = ArrivalStats(receivedPackets, receivedBytes, maxArrivalGapNs, discardedBytes, bufferedBytes)
        receivedPackets = 0
        receivedBytes = 0
        maxArrivalGapNs = 0
        // Keep the last arrival so we also count gaps that straddle two reports.
        return stats
    }

    @Synchronized
    private fun dequeue(readyConsumed: Boolean = true): ByteString {
        val packet = packets.removeFirstOrNull() ?: throw checkNotNull(failure)
        val offset = firstPacketOffset
        firstPacketOffset = 0
        val decodedBytes = checkNotNull(configuration).decodedSize(packet) - offset
        finishDequeue(decodedBytes, readyConsumed)
        return if (offset == 0) packet else packet.substring(offset)
    }

    // Both dequeue paths hold the queue lock.
    private fun finishDequeue(decodedBytes: Int, readyConsumed: Boolean = true) {
        bufferedBytes -= decodedBytes
        // Reserve the entire packet before releasing the lock for decode or a partial track write.
        borrowedBytes = borrowedBytes?.minus(decodedBytes)
        if (!readyConsumed) return
        if (packets.isNotEmpty()) ready.trySend(Unit)
        else failure?.let { ready.close(it) }
    }

    @Synchronized
    fun close(error: Throwable) {
        if (failure != null) return
        failure = error
        if (packets.isEmpty()) ready.close(error)
        pcmRefillWait?.ready?.complete(Unit)
    }

    @Synchronized
    fun cancel() {
        failure = failure ?: CancellationException()
        packets.clear()
        firstPacketOffset = 0
        bufferedBytes = 0
        borrowedBytes = null
        ready.cancel()
        pcmRefillWait?.ready?.complete(Unit)
    }
}

internal const val SPEAKER_SHORT_CLIP_WAIT_MS = 40L
private const val SPEAKER_IDLE_PROBE_MS = 25L
private const val SPEAKER_NETWORK_RECOVERY_MIN_MS = 400L
private const val SPEAKER_NETWORK_STARTUP_GRACE_MS = 240L
private const val SPEAKER_REFILL_BURST_FRAMES =
    (SPEAKER_SHORT_CLIP_WAIT_MS * SPEAKER_RATE / 1000).toInt()
private const val SPEAKER_REFILL_BURST_BYTES = SPEAKER_REFILL_BURST_FRAMES * SPEAKER_FRAME_BYTES

/** A bounded refill window after an underrun during bursty network playback. */
internal class SpeakerRebuffer(
    val head: Int,
    profile: SpeakerBufferProfile,
    previousWriteNs: Long,
    writtenAtNs: Long,
    receiveQueuedBytes: Int,
) {
    private val refillDeadlineNs: Long? = if (
        profile != SpeakerBufferProfile.STANDARD &&
        previousWriteNs != 0L &&
        writtenAtNs - previousWriteNs in 0..profile.receiveMs * 1_000_000L
    ) {
        writtenAtNs + profile.trackMs * 1_000_000L
    } else null
    private var collectingBurst = receiveQueuedBytes >= SPEAKER_REFILL_BURST_FRAMES * SPEAKER_FRAME_BYTES

    fun packetWaitMillis(
        nowNanos: Long,
        frames: SpeakerPcmQueue? = null,
        trackQueuedFrames: Int = 0,
    ): Long {
        val deadline = refillDeadlineNs ?: return SPEAKER_SHORT_CLIP_WAIT_MS
        // Audio already written to the stopped track still belongs to this
        // burst. Count it before falling back to the short-clip wait.
        if (!collectingBurst && nowNanos < deadline) {
            val missingFrames = SPEAKER_REFILL_BURST_FRAMES - trackQueuedFrames.coerceAtLeast(0)
            collectingBurst = missingFrames <= 0 ||
                frames?.hasBufferedAudio(missingFrames * SPEAKER_FRAME_BYTES) == true
        }
        if (!collectingBurst) return SPEAKER_SHORT_CLIP_WAIT_MS
        return ((deadline - nowNanos).coerceAtLeast(0L) + 999_999L) / 1_000_000L
    }
}

internal data class SpeakerPaddingEvent(val startedNs: Long, val startFrame: Int, val frames: Int) {
    // AudioTrack's playback head and our written position wrap at 32 bits.
    fun remainingAt(playbackHead: Int): Int = (startFrame + frames - playbackHead).coerceIn(0, frames)
}

/** Temporarily lower a streaming track's threshold for one short clip. */
internal class SpeakerShortClipThreshold(
    private val playbackHead: () -> Int,
    private val startThreshold: () -> Int,
    private val setStartThreshold: (Int) -> Int,
    private val nowNanos: () -> Long = System::nanoTime,
) {
    private data class TemporaryThreshold(val head: Int, val original: Int, val deadlineNs: Long)

    private var temporary: TemporaryThreshold? = null
    val isPending: Boolean get() = temporary != null

    fun lower(queuedFrames: Int, expectedHead: Int): Boolean {
        if (temporary != null || queuedFrames <= 0 || playbackHead() != expectedHead) return false
        val original = startThreshold()
        if (queuedFrames >= original) return false
        if (setStartThreshold(queuedFrames) != queuedFrames) {
            setStartThreshold(original)
            return false
        }
        temporary = TemporaryThreshold(
            expectedHead, original, nowNanos() + SPEAKER_SHORT_CLIP_WAIT_MS * 1_000_000L,
        )
        return true
    }

    fun playbackStarted() {
        // AudioTrack.play() can block before the mixer can consume any PCM.
        temporary = temporary?.copy(deadlineNs = nowNanos() + SPEAKER_SHORT_CLIP_WAIT_MS * 1_000_000L)
    }

    suspend fun receive(
        frames: SpeakerPcmQueue,
        receiveAfterRestore: (suspend () -> ByteString)? = null,
        padIfUnplayed: suspend (head: Int) -> Unit,
    ): ByteString {
        suspend fun receiveNormal() = receiveAfterRestore?.invoke() ?: frames.receive()
        val pending = temporary ?: return receiveNormal()
        // A signed difference works across the playback head's 32-bit wrap.
        if (playbackHead() - pending.head > 0) {
            restore(pending)
            return receiveNormal()
        }

        // The mixer can still require a whole block. Keep accepting real
        // packets during this bounded wait, then use the padding fallback.
        val remainingNs = (pending.deadlineNs - nowNanos()).coerceAtLeast(0L)
        // A zero wait still takes ready PCM before choosing the fallback.
        val packet = frames.receiveWithin((remainingNs + 999_999L) / 1_000_000L)
        val headAfterWait = playbackHead()
        // A packet may arrive while the writer resumes after the timeout.
        // Check for it before restoring the larger threshold for padding.
        var next = if (packet == null && headAfterWait == pending.head) frames.receiveWithin(0L) else packet
        if (headAfterWait - pending.head > 0 || next == null) {
            restore(pending)
            if (next == null && playbackHead() == pending.head) {
                // Real PCM can arrive while restoring the native threshold.
                next = frames.receiveWithin(0L)
                if (next == null) padIfUnplayed(pending.head)
            }
        }
        return next ?: receiveNormal()
    }

    private fun restore(pending: TemporaryThreshold) {
        setStartThreshold(pending.original)
        temporary = null
    }
}

/** Playback owns the returned bytes until it copies the next packet. */
internal class SpeakerPcmScratch {
    private var pcm: ByteArray? = null
    // A PipeWire block can arrive as a full packet followed by a short tail.
    private var spare: ByteArray? = null

    fun copy(packet: ByteString): ByteArray {
        var target = pcm
        if (target == null || target.size != packet.size) {
            val cached = spare
            spare = target
            if (cached == null || cached.size != packet.size) {
                return packet.toByteArray().also { pcm = it }
            }
            pcm = cached
            target = cached
        }
        packet.copyInto(target = target, byteCount = target.size)
        return target
    }
}

// Cloning PCM was faster on the measured legacy ART devices. Use the
// scratch buffer from Android 11, where the copy gained CPU and allocations.
internal fun speakerPcmCopy(androidApi: Int): (ByteString) -> ByteArray =
    if (androidApi >= 30) SpeakerPcmScratch()::copy else ByteString::toByteArray

internal fun prepareSpeakerTrackPcm(
    scratch: ByteBuffer?,
    pcm: ByteArray,
    offset: Int,
    count: Int,
): ByteBuffer? {
    if (scratch == null || count !in 1..scratch.capacity()) return null
    scratch.clear()
    scratch.put(pcm, offset, count)
    scratch.flip()
    return scratch
}

private const val SPEAKER_WRITE_STALL_NS = 2_000_000_000L
private const val SPEAKER_WRITE_BACKOFF_NS = 100_000_000L
private const val SPEAKER_WRITE_RETRY_MS = 5L
private const val SPEAKER_WRITE_BACKOFF_MS = 10L

/** Return zero on completion, the native error code on failure, or null after a stall. */
internal suspend inline fun writeSpeakerPcmFully(
    offset: Int,
    count: Int,
    nowNanos: () -> Long = System::nanoTime,
    waitForSpace: (delayMs: Long) -> Unit,
    write: (offset: Int, count: Int) -> Int,
): Int? {
    val context = currentCoroutineContext()
    var written = offset
    val end = offset + count
    var stalledAt: Long? = null
    while (written < end) {
        context.ensureActive()
        val size = write(written, end - written)
        if (size < 0) return size
        if (size == 0) {
            val now = nowNanos()
            val firstStall = stalledAt ?: now.also { stalledAt = it }
            // A late coroutine wake can outlast the timer while the native
            // track drains normally. Recover only if it still makes no progress.
            val elapsed = now - firstStall
            if (elapsed >= SPEAKER_WRITE_STALL_NS) return null
            val delayMs = if (elapsed < SPEAKER_WRITE_BACKOFF_NS) SPEAKER_WRITE_RETRY_MS else {
                val remainingMs = (SPEAKER_WRITE_STALL_NS - elapsed + 999_999L) / 1_000_000L
                minOf(SPEAKER_WRITE_BACKOFF_MS, remainingMs)
            }
            waitForSpace(delayMs)
        } else {
            written += size
            stalledAt = null
        }
    }
    return 0
}

/** Prime a stopped AudioTrack while leaving any excess PCM for the running track. */
internal suspend fun primeSpeakerBuffer(
    frames: SpeakerPcmQueue,
    startBytes: Int,
    decode: (ByteString) -> ByteArray,
    write: suspend (pcm: ByteArray, offset: Int, size: Int) -> Unit,
    play: () -> Unit,
    startShortClip: (writtenFrames: Int) -> Boolean = { false },
    writePadding: suspend (bytes: Int) -> Unit = { bytes -> write(ByteArray(bytes), 0, bytes) },
    profile: SpeakerBufferProfile = SpeakerBufferProfile.STANDARD,
): Int {
    require(startBytes > 0)
    val first = frames.receive()
    val firstNetworkPacketNs = if (profile.sharesTrackSpace) System.nanoTime() else null
    var pending = decode(first)
    var written = 0
    while (true) {
        val beforePlay = minOf(pending.size, startBytes - written)
        write(pending, 0, beforePlay)
        written += beforePlay
        if (written == startBytes) {
            play()
            val remaining = pending.size - beforePlay
            if (remaining > 0) write(pending, beforePlay, remaining)
            return written + remaining
        }
        var waitMillis = SPEAKER_SHORT_CLIP_WAIT_MS
        if (firstNetworkPacketNs != null) {
            val graceMs = when {
                written >= SpeakerBufferProfile.STANDARD.trackFrames * SPEAKER_FRAME_BYTES ->
                    profile.trackMs.toLong()
                // A network stream can stall after its first two short graph
                // blocks. Keep a single PCM packet on the short-clip path.
                written > SPEAKER_PACKET_BYTES -> SPEAKER_NETWORK_STARTUP_GRACE_MS
                else -> 0L
            }
            if (graceMs > 0) {
                val deadline = firstNetworkPacketNs + graceMs * 1_000_000L
                val remainingNs = (deadline - System.nanoTime()).coerceAtLeast(0L)
                waitMillis = maxOf(waitMillis, (remainingNs + 999_999L) / 1_000_000L)
            }
        }
        var next = frames.receiveWithin(waitMillis)
        if (next == null) {
            // A short sound may be the only input. Older tracks need the tail
            // padded; tracks with a lower threshold can play the real PCM now.
            if (startShortClip(written / SPEAKER_FRAME_BYTES)) {
                play()
                return written
            }
            if (frames.reserveTrackPaddingIfEmpty(startBytes - written)) {
                writePadding(startBytes - written)
                frames.completeTrackWrite()
                play()
                return startBytes
            }
            next = frames.receive()
        }
        pending = decode(next)
    }
}
