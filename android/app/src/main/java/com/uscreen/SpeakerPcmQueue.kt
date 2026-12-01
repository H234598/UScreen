package com.uscreen

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.selects.onTimeout
import kotlinx.coroutines.selects.select
import okio.ByteString

/** Buffers one WebSocket's speaker packets by their decoded PCM size. */
internal class SpeakerPcmQueue(private val byteLimit: Int) {
    private val packets = ArrayDeque<ByteString>()
    private val ready = Channel<Unit>(Channel.CONFLATED)
    private var bufferedBytes = 0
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
        while (bufferedBytes + decodedBytes > byteLimit || packets.size >= MAX_PACKETS) {
            bufferedBytes -= decodedSize(packets.removeFirst())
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
        const val MAX_PACKETS = 64
    }
}
