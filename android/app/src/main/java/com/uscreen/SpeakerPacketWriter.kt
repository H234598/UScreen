package com.uscreen

import okio.ByteString
import java.io.OutputStream
import java.nio.BufferOverflowException
import java.nio.ByteBuffer

/** Copies Okio segments into a speaker buffer without wrapping or joining them. */
internal class SpeakerPacketWriter : OutputStream() {
    private var target: ByteBuffer? = null

    fun copy(packet: ByteString, buffer: ByteBuffer) {
        buffer.clear()
        if (packet.size > buffer.remaining()) throw BufferOverflowException()
        target = buffer
        try {
            packet.write(this)
        } finally {
            // The caller can hand the buffer off to the codec or track.
            target = null
        }
    }

    fun prepareForPlayback(packet: ByteString, buffer: ByteBuffer): ByteBuffer {
        copy(packet, buffer)
        buffer.flip()
        return buffer
    }

    override fun write(value: Int) {
        checkNotNull(target).put(value.toByte())
    }

    override fun write(bytes: ByteArray) {
        checkNotNull(target).put(bytes)
    }

    override fun write(bytes: ByteArray, offset: Int, length: Int) {
        checkNotNull(target).put(bytes, offset, length)
    }
}
