package com.uscreen

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertSame
import org.junit.Assert.assertTrue
import org.junit.Test

class VideoReceiverSurfaceRetryTest {
    @Test fun anAlreadyReplacedSurfaceSkipsTheWait() = runBlocking {
        val attempted = Any()
        val surface = MutableStateFlow(Any())
        val retry = launch(start = CoroutineStart.UNDISPATCHED) {
            VideoReceiver.waitForSurfaceRetry(surface, attempted)
        }
        try {
            assertTrue(retry.isCompleted)
        } finally {
            retry.cancel()
        }
    }

    @Test fun aReplacementWakesAnActiveRetryEvenWhenItReusesTheHandle() = runBlocking {
        val handle = Any()
        val attempted = SurfacePublication(handle)
        val surface = MutableStateFlow(attempted)
        val retry = launch(Dispatchers.Unconfined, start = CoroutineStart.UNDISPATCHED) {
            VideoReceiver.waitForSurfaceRetry(surface, attempted)
        }
        try {
            assertTrue(retry.isActive)
            surface.value = SurfacePublication(handle)
            assertSame(attempted.handle, surface.value.handle)
            assertTrue(retry.isCompleted)
        } finally {
            retry.cancel()
        }
    }

    @Test fun losingTheSurfaceReleasesTheRetryToWaitForTheNextPublication() = runBlocking {
        val attempted = Any()
        val surface = MutableStateFlow<Any?>(attempted)
        val retry = launch(Dispatchers.Unconfined, start = CoroutineStart.UNDISPATCHED) {
            VideoReceiver.waitForSurfaceRetry(surface, attempted)
        }
        try {
            assertTrue(retry.isActive)
            surface.value = null
            assertTrue(retry.isCompleted)
        } finally {
            retry.cancel()
        }
    }

    private class SurfacePublication(val handle: Any)
}
