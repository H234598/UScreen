package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Test
import java.io.IOException
import java.net.ProtocolException
import java.net.SocketTimeoutException

class SpeakerSocketFinishReasonTest {
    @Test
    fun extendsOnlyTheRetryAfterAnActiveAuthenticatedPanPongTimeout() {
        val pan = SpeakerBufferProfile.fromReady(680, SpeakerOpusMode.PAN_72)
        val reason = speakerSocketFinishReason(
            SocketTimeoutException("sent ping but didn't receive pong within 5000ms (after 2 successful ping/pongs)"),
            receivedResponse = false,
        )
        assertEquals(true, needsSpeakerPongRetryGrace(pan, reason, sessionActive = true))
        assertEquals(false, needsSpeakerPongRetryGrace(null, reason, sessionActive = true))
        val standard = SpeakerBufferProfile.fromReady(null, SpeakerOpusMode.PAN_72)
        val wirelessPcm = SpeakerBufferProfile.fromReady(680)
        val legacyOpus = SpeakerBufferProfile.fromReady(680, SpeakerOpusMode.LEGACY)
        assertEquals(false, needsSpeakerPongRetryGrace(standard, reason, sessionActive = true))
        assertEquals(false, needsSpeakerPongRetryGrace(wirelessPcm, reason, sessionActive = true))
        assertEquals(false, needsSpeakerPongRetryGrace(legacyOpus, reason, sessionActive = true))
        assertEquals(false, needsSpeakerPongRetryGrace(pan, "socket_io", sessionActive = true))
        assertEquals(false, needsSpeakerPongRetryGrace(pan, "local_stop", sessionActive = false))
        assertEquals(false, needsSpeakerPongRetryGrace(pan, reason, sessionActive = false))
    }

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
