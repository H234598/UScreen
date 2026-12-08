package com.uscreen

import android.os.Build
import android.os.ParcelFileDescriptor
import android.system.ErrnoException
import android.system.Os
import android.system.OsConstants
import java.io.FilterInputStream
import java.io.IOException
import java.io.InputStream
import java.net.InetAddress
import java.net.Socket
import javax.net.SocketFactory

/** Owns the socket used by a single speaker sharing attempt. */
internal class SpeakerSocketFactory : SocketFactory() {
    @Volatile private var socket: SpeakerSocket? = null

    override fun createSocket(): Socket = SpeakerSocket().also { socket = it }

    // OkHttp's direct connection creates a socket before it connects.
    override fun createSocket(host: String, port: Int): Socket = Socket(host, port)
    override fun createSocket(host: InetAddress, port: Int): Socket = Socket(host, port)
    override fun createSocket(host: String, port: Int, local: InetAddress, localPort: Int): Socket =
        Socket(host, port, local, localPort)
    override fun createSocket(host: InetAddress, port: Int, local: InetAddress, localPort: Int): Socket =
        Socket(host, port, local, localPort)

    fun enableQuickAck() {
        socket?.enableQuickAck()
    }

    private class SpeakerSocket : Socket() {
        private val ackLock = Any()
        @Volatile private var ackDescriptor: ParcelFileDescriptor? = null

        fun enableQuickAck() = synchronized(ackLock) {
            if (ackDescriptor != null || isClosed || inetAddress?.isLoopbackAddress != true) return
            val descriptor = try {
                val local = ParcelFileDescriptor.fromSocket(this)
                // Before API 29 fromSocket borrows the socket's descriptor.
                if (Build.VERSION.SDK_INT < Build.VERSION_CODES.Q) local.dup() else local
            } catch (_: IOException) {
                return
            } catch (_: RuntimeException) {
                return
            }
            ackDescriptor = descriptor
            quickAck()
        }

        override fun getInputStream(): InputStream = object : FilterInputStream(super.getInputStream()) {
            override fun read(): Int = super.read().also { if (it >= 0) quickAck() }
            override fun read(bytes: ByteArray, offset: Int, count: Int): Int =
                super.read(bytes, offset, count).also { if (it > 0) quickAck() }
            override fun close() = this@SpeakerSocket.close()
        }

        private fun quickAck() {
            if (ackDescriptor == null) return
            synchronized(ackLock) {
                val descriptor = ackDescriptor ?: return
                try {
                    // This is a one-shot Linux hint. Renew it after a successful read.
                    Os.setsockoptInt(descriptor.fileDescriptor, OsConstants.IPPROTO_TCP, TCP_QUICKACK, 1)
                } catch (_: ErrnoException) {
                    closeAckDescriptor()
                }
            }
        }

        override fun close() {
            try {
                super.close()
            } finally {
                synchronized(ackLock) { closeAckDescriptor() }
            }
        }

        private fun closeAckDescriptor() {
            val descriptor = ackDescriptor
            ackDescriptor = null
            try {
                descriptor?.close()
            } catch (_: IOException) {
                // Closing an optional duplicate must not interrupt speaker playback.
            }
        }

        private companion object {
            // Linux's TCP socket option; Android's public OsConstants does not expose it.
            const val TCP_QUICKACK = 12
        }
    }
}
