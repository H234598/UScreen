package com.uscreen

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.selects.onTimeout
import kotlinx.coroutines.selects.select
import okio.ByteString

internal const val SPEAKER_RATE = 48_000
internal const val SPEAKER_FRAME_BYTES = 2 * 2
internal const val SPEAKER_PACKET_BYTES = SPEAKER_RATE / 50 * SPEAKER_FRAME_BYTES

internal enum class SpeakerBufferProfile(
    val trackMs: Int,
    val receiveMs: Int,
    val packetLimit: Int,
) {
    STANDARD(160, 320, 256),
    HIGH_JITTER(680, 900, 512);

    val trackFrames = trackMs * SPEAKER_RATE / 1000
    val receiveBytes = receiveMs * SPEAKER_RATE / 1000 * SPEAKER_FRAME_BYTES

    companion object {
        fun fromReady(requestedTrackMs: Any?): SpeakerBufferProfile = when (requestedTrackMs) {
            HIGH_JITTER.trackMs, HIGH_JITTER.trackMs.toLong() -> HIGH_JITTER
            else -> STANDARD
        }
    }
}

/** Buffers one WebSocket's speaker packets by their decoded PCM size. */
internal class SpeakerPcmQueue {
    data class ArrivalStats(
        val packets: Int,
        val pcmBytes: Long,
        val maxGapNs: Long,
        val discardedPcmBytes: Long,
    )

    private data class Configuration(val profile: SpeakerBufferProfile, val decodedPacketBytes: Int?) {
        fun decodedSize(packet: ByteString) = decodedPacketBytes ?: packet.size
    }

    private val packets = ArrayDeque<ByteString>()
    private val ready = Channel<Unit>(Channel.CONFLATED)
    private var bufferedBytes = 0
    private var discardedBytes = 0L
    private var lastArrivalNs = 0L
    private var receivedPackets = 0
    private var receivedBytes = 0L
    private var maxArrivalGapNs = 0L
    private var configuration: Configuration? = null
    private var failure: Throwable? = null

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
        while (bufferedBytes + decodedBytes > profile.receiveBytes || packets.size >= profile.packetLimit) {
            val removed = config.decodedSize(packets.removeFirst())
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
        bufferedBytes -= checkNotNull(configuration).decodedSize(packet)
        if (packets.isNotEmpty()) ready.trySend(Unit)
        else failure?.let { ready.close(it) }
        return packet
    }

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
