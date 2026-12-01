package com.uscreen

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class WifiAdbConnectionTest {
    private val saved = WifiAdbConnection("192.168.10.0/24|192.168.10.1|192.168.10.1", 3, 42L)

    @Test fun activeConnectionCannotBeReenabledAfterManualDisable() {
        assertFalse(saved.isNewConnectionOnSavedRoute(saved))
    }

    @Test fun reconnectToMatchingRouteUsesANewNetworkHandle() {
        assertTrue(saved.copy(handle = 44L).isNewConnectionOnSavedRoute(saved))
    }

    @Test fun rebootDoesNotDependOnAChangedHandle() {
        assertTrue(saved.copy(boot = 4).isNewConnectionOnSavedRoute(saved))
    }

    @Test fun aDifferentRouteDoesNotPromptForWirelessDebugging() {
        val changed = saved.copy(route = "192.168.20.0/24|192.168.20.1|192.168.20.1", handle = 44L)
        assertFalse(changed.isNewConnectionOnSavedRoute(saved))
    }
}
