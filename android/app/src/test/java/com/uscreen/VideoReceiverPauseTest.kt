package com.uscreen

import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.IOException
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket

class VideoReceiverPauseTest {
    @Test fun confirmsTheClosedStreamWhileThePreviousReceiverStillOwnsTeardown() = runBlocking {
        val loopback = InetAddress.getLoopbackAddress()
        val owner = receiverField("receiverOwner").get(null) as Mutex
        val receiver = VideoReceiver()
        val ticket = 21L

        ServerSocket(0, 1, loopback).use { server ->
            Socket(loopback, server.localPort).use { socket ->
                server.accept().use { peer ->
                    peer.soTimeout = 1_000
                    setVideoSocket(receiver, socket, streaming = true)
                    owner.lock()
                    try {
                        assertTrue(withTimeout(1_000) { receiver.pauseForMirror(ticket) })
                        assertTrue(socket.isClosed)
                        assertEquals(-1, peer.getInputStream().read())
                        assertNull(receiver.resumeForMirror(ticket + 1, startVideo = false))
                        assertNotNull(receiver.resumeForMirror(ticket, startVideo = false))
                    } finally {
                        receiver.resumeForMirror(ticket, startVideo = false)
                        owner.unlock()
                    }
                }
            }
        }
    }

    @Test fun doesNotConfirmAnUnacceptedOrUnclosedSocket() = runBlocking {
        val receiver = VideoReceiver()
        val ticket = 22L
        Socket().use { socket ->
            setVideoSocket(receiver, socket, streaming = false)
            assertFalse(receiver.pauseForMirror(ticket))
            assertFalse(socket.isClosed)
        }

        val socket = object : Socket() {
            override fun close() = throw IOException("close failed")
            fun closeForCleanup() = super.close()
        }
        setVideoSocket(receiver, socket, streaming = true)
        try {
            assertFalse(receiver.pauseForMirror(ticket))
        } finally {
            receiver.resumeForMirror(ticket, startVideo = false)
            socket.closeForCleanup()
        }
    }

    private fun setVideoSocket(receiver: VideoReceiver, socket: Socket, streaming: Boolean) {
        receiverField("socket").set(receiver, socket)
        receiverField("streamingSocket").set(receiver, socket.takeIf { streaming })
        receiverField("isRunning").setBoolean(receiver, true)
    }

    private fun receiverField(name: String) =
        VideoReceiver::class.java.getDeclaredField(name).apply { isAccessible = true }
}
