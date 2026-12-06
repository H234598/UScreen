package com.uscreen

import org.junit.Assert.assertFalse
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.EOFException
import java.io.IOException
import java.io.InputStream
import java.lang.reflect.InvocationTargetException
import java.net.Socket
import java.net.SocketException
import java.net.SocketTimeoutException

class VideoReceiverTransportRetryTest {
    @Test fun establishedVideoRetriesOnceAfterEofOrReset() {
        val receiver = VideoReceiver()
        for (error in listOf(null, SocketException("Connection reset"))) {
            Socket().use { socket ->
                setAttempt(receiver, socket, outputs = 30)
                endRead(receiver, socket, error)
                assertTrue("A healthy stream can retry immediately after a transport loss", finish(receiver))
                assertFalse("The immediate retry is consumed once", finish(receiver))

                setAttempt(receiver, socket, outputs = 0, streaming = false)
                endRead(receiver, socket, error)
                assertFalse("A failed replacement attempt must use the normal backoff", finish(receiver))
            }
        }
    }

    @Test fun startupAndTimeoutDoNotBypassTheRetryDelay() {
        val receiver = VideoReceiver()
        Socket().use { socket ->
            setAttempt(receiver, socket, outputs = 29)
            endRead(receiver, socket)
            assertFalse(finish(receiver))

            setAttempt(receiver, socket, outputs = 30, streaming = false)
            endRead(receiver, socket)
            assertFalse(finish(receiver))

            setAttempt(receiver, socket, outputs = 30)
            endRead(receiver, socket, SocketTimeoutException("Read timed out"))
            assertFalse(finish(receiver))
        }
    }

    @Test fun closingTheSurfaceOrUsingAnOldSocketDoesNotScheduleAQuickRetry() {
        val receiver = VideoReceiver()
        Socket().use { current ->
            Socket().use { old ->
                setAttempt(receiver, current, outputs = 30)
                endRead(receiver, old, SocketException("Socket closed"))
                assertFalse(finish(receiver))
            }
            setAttempt(receiver, current, outputs = 30)
            receiver.onSurfaceDestroyed()
            endRead(receiver, current, SocketException("Socket closed"))
            assertFalse(finish(receiver))
        }
    }

    private fun setAttempt(receiver: VideoReceiver, socket: Socket, outputs: Int, streaming: Boolean = true) {
        field("isRunning").setBoolean(receiver, true)
        field("codecAlive").setBoolean(receiver, true)
        field("socket").set(receiver, socket)
        field("streamingSocket").set(receiver, socket.takeIf { streaming })
        field("outputsSinceStall").setInt(receiver, outputs)
    }

    private fun endRead(receiver: VideoReceiver, socket: Socket, failure: IOException? = null) {
        val input = object : InputStream() {
            override fun read(): Int {
                if (failure != null) throw failure
                return -1
            }
        }
        try {
            method("readExact", Socket::class.java, InputStream::class.java,
                ByteArray::class.java, Int::class.javaPrimitiveType!!, Long::class.javaObjectType)
                .invoke(receiver, socket, input, ByteArray(4), 4, null)
            throw AssertionError("The failed video read must still abort the attempt")
        } catch (error: InvocationTargetException) {
            if (failure == null) assertTrue(error.cause is EOFException)
            else assertSame(failure, error.cause)
        }
    }

    private fun finish(receiver: VideoReceiver) = method("finishAttempt").invoke(receiver) as Boolean

    private fun method(name: String, vararg args: Class<*>) =
        VideoReceiver::class.java.getDeclaredMethod(name, *args).apply { isAccessible = true }

    private fun field(name: String) =
        VideoReceiver::class.java.getDeclaredField(name).apply { isAccessible = true }
}
