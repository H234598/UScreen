package com.uscreen

import com.uscreen.SpeakerPongRetry.DEFAULT
import com.uscreen.SpeakerPongRetry.PAN_GRACE
import com.uscreen.SpeakerPongRetry.PAN_SETUP_CARRYOVER
import org.junit.Assert.assertEquals
import org.junit.Test
import java.io.IOException
import java.net.ProtocolException
import java.net.SocketTimeoutException

class SpeakerSocketFinishReasonTest {
    @Test
    fun qualifiedPongGraceSurvivesOnlyOneSetupTimeout() {
        val grace = DEFAULT.afterFailure(panPongTimeout = true)
        assertEquals(PAN_GRACE, grace)
        val carried = grace.afterFailure(setupTimedOut = true)
        assertEquals(PAN_SETUP_CARRYOVER, carried)
        assertEquals(DEFAULT, carried.afterFailure(setupTimedOut = true))
        assertEquals(DEFAULT, DEFAULT.afterFailure(setupTimedOut = true))
        assertEquals(DEFAULT, grace.afterFailure())
        assertEquals(DEFAULT, grace.afterFailure(setupTimedOut = true, active = false))
        assertEquals(DEFAULT, DEFAULT.afterFailure(panPongTimeout = true, active = false))
    }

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
