package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class DisplayRoleRequestTest {
    private val id = "ffeeddccbbaa99887766554433221100"
    private val challenge = "00112233445566778899aabbccddeeff"

    @Test fun noStoredChoiceReturnsNoneAndEachPollEchoesItsChallenge() {
        assertNull(DisplayRoleRequest.fromStoredValue(null))
        assertEquals("USCREEN_ROLE_V1:$challenge:none", DisplayRoleRequest.response(challenge, null))
        val request = DisplayRoleRequest(id, DisplayRoleRequest.Role.EXTENDED)
        assertEquals("USCREEN_ROLE_V1:$challenge:$id:extended", DisplayRoleRequest.response(challenge, request))
        val nextChallenge = "1".repeat(32)
        assertEquals("USCREEN_ROLE_V1:$nextChallenge:$id:extended", DisplayRoleRequest.response(nextChallenge, request))
    }

    @Test fun malformedChallengeHasNoResponse() {
        for (invalid in listOf(null, "", challenge.uppercase(), "$challenge\n", ":$challenge", "0".repeat(33))) {
            assertNull(DisplayRoleRequest.response(invalid, null))
        }
    }

    @Test fun eachChoiceCreatesOneNewRequestedRoleAndIdPair() {
        for (role in DisplayRoleRequest.Role.entries) {
            val first = DisplayRoleRequest.create(role)
            val second = DisplayRoleRequest.create(role)
            assertTrue(first.id.matches(Regex("[0-9a-f]{32}")))
            assertNotEquals(first.id, second.id)
            assertEquals(first, DisplayRoleRequest.fromStoredValue(first.storedValue()))
            assertEquals(second, DisplayRoleRequest.fromStoredValue(second.storedValue()))
        }
        for (invalid in listOf("$id:graphics", "${id.dropLast(1)}:mirror", "$id:mirror:x", "${id.uppercase()}:mirror")) {
            assertNull(DisplayRoleRequest.fromStoredValue(invalid))
        }
    }
}
