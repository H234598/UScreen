package com.uscreen

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.selects.onTimeout
import kotlinx.coroutines.selects.select
import okio.ByteString

/** Buffers one WebSocket's speaker packets by their decoded PCM size. */
internal class SpeakerPcmQueue(private val byteLimit: Int) {
    data class ArrivalStats(
        val packets: Int,
        val pcmBytes: Long,
        val maxGapNs: Long,
        val discardedPcmBytes: Long,
    )

    private val packets = ArrayDeque<ByteString>()
    private val ready = Channel<Unit>(Channel.CONFLATED)
    private var bufferedBytes = 0
    private var discardedBytes = 0L
    private var lastArrivalNs = 0L
    private var receivedPackets = 0
    private var receivedBytes = 0L
    private var maxArrivalGapNs = 0L
    private var bytesPerPacket: Int? = null
    private var failure: Throwable? = null

    @Synchronized
    fun setFixedDecodedSize(bytes: Int) {
        check(packets.isEmpty())
        require(bytes in 1..byteLimit)
        bytesPerPacket = bytes
    }

    @Synchronized
    fun offer(packet: ByteString) {
        if (failure != null) return
        require(packet.size in 1..byteLimit)
        val wasEmpty = packets.isEmpty()
        // Bound both the playback backlog and entries for highly fragmented PCM.
        val decodedBytes = decodedSize(packet)
        val now = System.nanoTime()
        if (lastArrivalNs != 0L) maxArrivalGapNs = maxOf(maxArrivalGapNs, now - lastArrivalNs)
        lastArrivalNs = now
        receivedPackets++
        receivedBytes += decodedBytes
        while (bufferedBytes + decodedBytes > byteLimit || packets.size >= MAX_PACKETS) {
            val removed = decodedSize(packets.removeFirst())
            bufferedBytes -= removed
            discardedBytes += removed
        }
        packets.addLast(packet)
        bufferedBytes += decodedBytes
        if (wasEmpty) ready.trySend(Unit)
    }

    suspend fun receive(): ByteString {
        ready.receive()
        return dequeue()
    }

    @OptIn(ExperimentalCoroutinesApi::class)
    suspend fun receiveWithin(waitMillis: Long): ByteString? = select {
        ready.onReceive { dequeue() }
        onTimeout(waitMillis) { null }
    }

    @Synchronized
    fun takeArrivalStats(): ArrivalStats {
        val stats = ArrivalStats(receivedPackets, receivedBytes, maxArrivalGapNs, discardedBytes)
        receivedPackets = 0
        receivedBytes = 0
        maxArrivalGapNs = 0
        // Keep the last arrival so we also count gaps that straddle two reports.
        return stats
    }

    @Synchronized
    private fun dequeue(): ByteString {
        val packet = packets.removeFirst()
        bufferedBytes -= decodedSize(packet)
        if (packets.isNotEmpty()) ready.trySend(Unit)
        else failure?.let { ready.close(it) }
        return packet
    }

    private fun decodedSize(packet: ByteString) = bytesPerPacket ?: packet.size

    @Synchronized
    fun close(error: Throwable) {
        if (failure != null) return
        failure = error
        if (packets.isEmpty()) ready.close(error)
    }

    @Synchronized
    fun cancel() {
        failure = failure ?: CancellationException()
        packets.clear()
        bufferedBytes = 0
        ready.cancel()
    }

    private companion object {
        const val MAX_PACKETS = 256
    }
}

internal const val SPEAKER_SHORT_CLIP_WAIT_MS = 40L

/** Prime a stopped AudioTrack while leaving any excess PCM for the running track. */
internal suspend fun primeSpeakerBuffer(
    frames: SpeakerPcmQueue,
    startBytes: Int,
    decode: (ByteString) -> ByteArray,
    write: suspend (pcm: ByteArray, offset: Int, size: Int) -> Unit,
    play: () -> Unit,
): Int {
    require(startBytes > 0)
    var pending = decode(frames.receive())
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
        // The source may stop after a short sound. Preserve its PCM and fill only the unwritten tail.
        pending = frames.receiveWithin(SPEAKER_SHORT_CLIP_WAIT_MS)?.let(decode)
            ?: ByteArray(startBytes - written)
    }
}
