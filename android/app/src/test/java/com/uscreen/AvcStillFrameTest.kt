package com.uscreen

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Test

class AvcStillFrameTest {
    private val wireHeader = byteArrayOf(1, 0, 0, 0, 42)
    private val marker = byteArrayOf(0, 0, 0, 1, 6, 5, 0x10,
        0x55, 0x53, 0x63, 0x72, 0x65, 0x65, 0x6e, 0x53, 0x74, 0x69, 0x6c, 0x6c, 0x2e, 0x76, 0x31, 0x21,
        0x80.toByte())
    private val sps = byteArrayOf(0, 0, 0, 1, 0x67, 1, 2, 3)
    private val pps = byteArrayOf(0, 0, 1, 0x68, 4, 5, 6)
    private val idr = byteArrayOf(0, 0, 0, 1, 0x65, 5, 6, 7)
    private val inter = byteArrayOf(0, 0, 1, 0x41, 5, 6, 7)

    @Test fun stripsTheLeadingMarkerAndKeepsTheEntireAccessUnit() {
        val packet = wireHeader + marker + inter
        val start = AvcStillFrame.strip(packet, wireHeader.size, packet.size)

        assertEquals(wireHeader.size + 24, start)
        assertArrayEquals(wireHeader, packet.copyOf(wireHeader.size))
        assertArrayEquals(inter, packet.copyOfRange(start, packet.size))
    }

    @Test fun preservesParameterSetsAndOtherLeadingSeiAroundTheMarker() {
        val ordinarySei = marker.copyOf().apply { this[7] = 0x56 }
        val prefix = byteArrayOf(1, 2, 3, 4) + wireHeader
        val nextPacket = byteArrayOf(0, 0, 0, 2, 7, 8)
        val packet = prefix + sps + pps + ordinarySei + marker + ordinarySei + idr + nextPacket
        val end = packet.size - nextPacket.size
        val start = AvcStillFrame.strip(packet, prefix.size, end)

        assertEquals(prefix.size + 24, start)
        assertArrayEquals(prefix, packet.copyOf(prefix.size))
        assertArrayEquals(sps + pps + ordinarySei + ordinarySei + idr, packet.copyOfRange(start, end))
        assertArrayEquals(nextPacket, packet.copyOfRange(end, packet.size))
    }

    @Test fun preservesUnmarkedPacketsAndMarkersThatAreNotLeadingCompleteNals() {
        val ordinarySei = marker.copyOf().apply { this[7] = 0x56 }
        for (payload in listOf(
            idr, sps + pps + ordinarySei + idr, marker.copyOfRange(1, marker.size) + inter,
            marker.copyOf(marker.size - 1) + inter, marker + byteArrayOf(1) + inter, idr + marker + inter,
        )) {
            val packet = wireHeader + payload
            assertEquals(wireHeader.size, AvcStillFrame.strip(packet, wireHeader.size, packet.size))
            assertArrayEquals(wireHeader + payload, packet)
        }
    }

    @Test fun onlyUsesBytesFromTheCurrentPacket() {
        val packet = wireHeader + marker + idr
        val end = wireHeader.size + marker.size - 1

        assertEquals(wireHeader.size, AvcStillFrame.strip(packet, wireHeader.size, end))
        assertArrayEquals(wireHeader + marker + idr, packet)
    }
}
