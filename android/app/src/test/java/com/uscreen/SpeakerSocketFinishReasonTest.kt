package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Test
import java.io.IOException
import java.net.ProtocolException
import java.net.SocketTimeoutException

class SpeakerSocketFinishReasonTest {
    @Test
    fun distinguishesOkHttpPongTimeoutFromOtherSocketFailures() {
        assertEquals(
            "client_pong_timeout",
            speakerSocketFinishReason(
                SocketTimeoutException("sent ping but didn't receive pong within 5000ms (after 2 successful ping/pongs)"),
                receivedResponse = false,
            ),
        )
        assertEquals("socket_io", speakerSocketFinishReason(SocketTimeoutException("connect timed out"), false))
        assertEquals(
            "socket_io",
            speakerSocketFinishReason(IOException("sent ping but didn't receive pong within 5000ms"), false),
        )
        assertEquals("websocket_protocol_error", speakerSocketFinishReason(ProtocolException("private detail"), false))
        assertEquals("upgrade_rejected", speakerSocketFinishReason(IOException("private detail"), true))
        assertEquals("websocket_error", speakerSocketFinishReason(IllegalStateException("private detail"), false))
    }
}
