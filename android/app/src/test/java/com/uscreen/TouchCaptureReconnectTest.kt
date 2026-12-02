package com.uscreen

import okhttp3.WebSocket
import org.junit.Assert.assertFalse
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test
import java.lang.reflect.Proxy

class TouchCaptureReconnectTest {
    @Test fun delayedReconnectKeepsTheSocketThatJustReceivedItsGreeting() {
        val capture = TouchCapture()
        assertFalse(capture.isControlConnected())
        val state = TouchCapture::class.java
        val socketField = state.getDeclaredField("webSocket").apply { isAccessible = true }
        val socket = Proxy.newProxyInstance(javaClass.classLoader, arrayOf(WebSocket::class.java)) { _, method, _ ->
            when (method.name) {
                "close" -> true
                "cancel" -> throw AssertionError("A stale reconnect cancelled the confirmed socket")
                else -> error("Unexpected socket method ${method.name}")
            }
        } as WebSocket
        state.getDeclaredField("wantConnection").apply { isAccessible = true }.setBoolean(capture, true)
        socketField.set(capture, socket)
        // The greeting won the race after the timer's preliminary check.
        state.getDeclaredField("isConnected").apply { isAccessible = true }.setBoolean(capture, true)

        try {
            state.getDeclaredMethod("connectWebSocket").apply { isAccessible = true }.invoke(capture)
            assertSame(socket, socketField.get(capture))
            assertTrue(capture.isControlConnected())
        } finally {
            capture.disconnect()
        }
        assertFalse(capture.isControlConnected())
    }
}
