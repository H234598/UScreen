package com.uscreen

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class VideoSurfaceSizeTest {
    @Test fun onlyPositiveMatchingDimensionsConfirmTheViewport() {
        val size = VideoSurfaceSize(1920, 1080)
        assertFalse(size.matchesViewport(0, 0))
        assertFalse(size.matchesViewport(1920, 1079))
        assertFalse(size.matchesViewport(1919, 1080))
        assertTrue(size.matchesViewport(1920, 1080))
        assertFalse(VideoSurfaceSize(0, 1080).matchesViewport(0, 1080))
    }

    @Test fun resizeKeepsQueryingWhileEglStillReportsTheOldBufferSize() {
        val portrait = VideoSurfaceSize(1200, 1920)
        val landscape = VideoSurfaceSize(1920, 1200)
        assertTrue(portrait.matchesViewport(1200, 1920))
        assertFalse(landscape.matchesViewport(1200, 1920))
        assertTrue(landscape.matchesViewport(1920, 1200))
    }
}
