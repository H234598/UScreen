package com.uscreen

import org.junit.Assert.assertEquals
import org.junit.Test

class HostDisplayRoleTest {
    @Test fun anUnconfirmedConnectionDoesNotLookLikeASecondDisplay() {
        assertEquals(HostDisplayRole.UNKNOWN, HostControls().displayRole)
        assertEquals(HostDisplayRole.UNKNOWN, HostDisplayRole.fromHost(mirror = false, penOnly = null))
    }

    @Test fun theHostRoleTakesPrecedenceOverThePenMode() {
        assertEquals(HostDisplayRole.MIRROR, HostDisplayRole.fromHost(mirror = true, penOnly = null))
        assertEquals(HostDisplayRole.MIRROR, HostDisplayRole.fromHost(mirror = true, penOnly = false))
        assertEquals(HostDisplayRole.EXTENDED, HostDisplayRole.fromHost(mirror = false, penOnly = false))
        assertEquals(HostDisplayRole.GRAPHICS, HostDisplayRole.fromHost(mirror = false, penOnly = true))
    }
}
