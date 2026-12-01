package com.uscreen

/** A user-data-unregistered SEI requesting that this picture only update decoder references. */
internal object AvcStillFrame {
    private val marker = byteArrayOf(0, 0, 0, 1, 6, 5, 16) +
        "UScreenStill.v1!".toByteArray(Charsets.US_ASCII) + byteArrayOf(0x80.toByte())

    /**
     * Strip a leading marker in-place and return the new payload offset.
     * Move the NALs before the marker to avoid copying the slices that follow it.
     */
    fun strip(data: ByteArray, start: Int, end: Int): Int {
        var offset = start
        while (offset < end - 3) {
            val startCode = startCodeSize(data, offset, end)
            if (startCode == 0) {
                offset++
                continue
            }
            val header = offset + startCode
            if (header >= end) break
            when (data[header].toInt() and 31) {
                in 1..5, in 19..21 -> break
                6 -> {
                    val next = offset + marker.size
                    if (startCode == 4 && next < end &&
                        startCodeSize(data, next, end) != 0 &&
                        marker.indices.all { data[offset + it] == marker[it] }
                    ) {
                        if (offset > start) data.copyInto(data, start + marker.size, start, offset)
                        return start + marker.size
                    }
                }
            }
            offset = header + 1
        }
        return start
    }

    private fun startCodeSize(data: ByteArray, offset: Int, end: Int): Int {
        if (end - offset < 3 || data[offset] != 0.toByte() || data[offset + 1] != 0.toByte()) {
            return 0
        }
        if (data[offset + 2] == 1.toByte()) return 3
        return if (end - offset >= 4 && data[offset + 2] == 0.toByte() &&
            data[offset + 3] == 1.toByte()
        ) 4 else 0
    }
}
