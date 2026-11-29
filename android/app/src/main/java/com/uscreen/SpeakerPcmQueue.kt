package com.uscreen

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.selects.onTimeout
import kotlinx.coroutines.selects.select
import okio.ByteString

/** Buffers PCM from one WebSocket for one playback coroutine. */
internal class SpeakerPcmQueue(private val byteLimit: Int) {
    private val packets = ArrayDeque<ByteString>()
    private val ready = Channel<Unit>(Channel.CONFLATED)
    private var bufferedBytes = 0
    private var failure: Throwable? = null

    @Synchronized
    fun offer(packet: ByteString) {
        if (failure != null) return
        require(packet.size in 1..byteLimit)
        val wasEmpty = packets.isEmpty()
        // Bound both the playback backlog and entries for highly fragmented PCM.
        while (bufferedBytes + packet.size > byteLimit || packets.size >= MAX_PACKETS) {
            bufferedBytes -= packets.removeFirst().size
        }
        packets.addLast(packet)
        bufferedBytes += packet.size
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
        bufferedBytes -= packet.size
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

    private companion object {
        const val MAX_PACKETS = 64
    }
}
