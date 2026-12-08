package com.uscreen

import java.io.FilterInputStream
import java.io.InputStream

/** Allows a single socket read to cover a frame prefix and its small payload. */
internal class VideoReadAhead(
    source: InputStream,
    private val buffered: ByteArray,
) : FilterInputStream(source) {
    private var next = 0
    private var end = 0
    private var readAhead = true

    fun packetSizeKnown(size: Int) {
        // Keep reading ahead across packets that span at most two buffer
        // loads. A large packet leaves future socket reads direct until a
        // small packet arrives. Already buffered bytes are still delivered.
        readAhead = size <= 2 * buffered.size
    }

    /** Returns the packet's offset in the supplied buffer, or leaves a partial packet untouched. */
    fun takeBufferedPacket(length: Int): Int {
        if (length > end - next) return -1
        val offset = next
        next += length
        return offset
    }

    override fun read(): Int {
        return if (next == end) super.read() else buffered[next++].toInt() and 0xff
    }

    override fun read(out: ByteArray, offset: Int, length: Int): Int {
        if (length == 0) return 0
        if (next == end) {
            if (!readAhead || length >= buffered.size) return super.read(out, offset, length)
            val count = super.read(buffered, 0, buffered.size)
            if (count <= 0) return count
            next = 0
            end = count
        }
        // Return buffered bytes without probing or waiting for the socket.
        // The caller can recompute its deadline before the next socket read.
        val count = minOf(length, end - next)
        System.arraycopy(buffered, next, out, offset, count)
        next += count
        return count
    }
}
