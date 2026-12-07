package com.uscreen

import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class VideoStartupSyncTest {
    @Test fun hevcRejectsIncompleteRandomAccessUntilAllParameterSetsArrive() {
        val sync = VideoStartupSync(hevc = true)
        val vps = hevcNal(32)
        val spsAndPps = hevcNal(33) + hevcNal(34)
        val idr = hevcNal(19)
        val delta = hevcNal(1)
        val cra = hevcNal(21)
        sync.observeConfiguration(spsAndPps, 0, spsAndPps.size)

        assertFalse("An IDR alone cannot start a decoder with missing VPS", sync.acceptsFirstPicture(idr, 0, idr.size))
        sync.observeConfiguration(vps, 0, vps.size)
        assertFalse(sync.acceptsFirstPicture(delta, 0, delta.size))
        assertTrue(sync.acceptsFirstPicture(idr, 0, idr.size))
        assertTrue(sync.acceptsFirstPicture(cra, 0, cra.size))
    }

    @Test fun hevcChecksOnlyTheCurrentAccessUnitAndItsFirstPicture() {
        val sync = VideoStartupSync(hevc = true)
        val sets = hevcNal(32) + hevcNal(33) + hevcNal(34)
        val irap = hevcNal(16)
        val frame = ByteArray(5) + sets + irap
        assertTrue(sync.acceptsFirstPicture(frame, 5, frame.size))
        assertFalse(sync.acceptsFirstPicture(frame, 5, frame.size - 2)) // Missing the second HEVC header byte.
        val deltaAndIrap = sets + hevcNal(1) + irap
        assertFalse(sync.acceptsFirstPicture(deltaAndIrap, 0, deltaAndIrap.size))
    }

    @Test fun avcStillRequiresAnIdrWithBothParameterSets() {
        val sync = VideoStartupSync(hevc = false)
        val sps = byteArrayOf(0, 0, 0, 1, 0x67, 1)
        val pps = byteArrayOf(0, 0, 1, 0x68, 1)
        val idr = byteArrayOf(0, 0, 1, 0x65, 1)
        val delta = byteArrayOf(0, 0, 1, 0x41, 1)
        sync.observeConfiguration(sps, 0, sps.size)
        assertFalse(sync.acceptsFirstPicture(idr, 0, idr.size))
        val inlinePps = pps + idr
        assertTrue(sync.acceptsFirstPicture(inlinePps, 0, inlinePps.size))
        sync.observeConfiguration(pps, 0, pps.size)
        assertFalse(sync.acceptsFirstPicture(delta, 0, delta.size))
        assertTrue(sync.acceptsFirstPicture(idr, 0, idr.size))
    }

    private fun hevcNal(type: Int) = byteArrayOf(0, 0, 0, 1, (type shl 1).toByte(), 1, 0x80.toByte())
}
