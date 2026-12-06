package com.uscreen

import okio.ByteString
import java.io.OutputStream
import java.nio.BufferOverflowException
import java.nio.ByteBuffer

/** Copies Okio segments into the codec input without wrapping or joining them. */
internal class SpeakerOpusPacketWriter : OutputStream() {
    private var target: ByteBuffer? = null

    fun copy(packet: ByteString, buffer: ByteBuffer) {
        buffer.clear()
        if (packet.size > buffer.remaining()) throw BufferOverflowException()
        target = buffer
        try {
            packet.write(this)
        } finally {
            // MediaCodec owns the buffer again once it is queued.
            target = null
        }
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
