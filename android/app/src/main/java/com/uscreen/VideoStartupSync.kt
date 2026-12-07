package com.uscreen

/** Match the host's Annex B entry points before feeding a new decoder. */
internal class VideoStartupSync(private val hevc: Boolean) {
    private val required = if (hevc) HEVC_PARAMETERS else AVC_PARAMETERS
    private val entryPoints = if (hevc) HEVC_IRAP else AVC_IDR
    private var configured = 0L

    fun observeConfiguration(data: ByteArray, start: Int, end: Int) {
        configured = configured or (leadingNals(data, start, end) and required)
    }

    fun acceptsFirstPicture(data: ByteArray, start: Int, end: Int): Boolean {
        val nals = leadingNals(data, start, end)
        return (configured or nals) and required == required && nals and entryPoints != 0L
    }

    /** Leading parameter sets and the first VCL NAL, with either start-code length. */
    private fun leadingNals(data: ByteArray, start: Int, end: Int): Long {
        var found = 0L
        val headerBytes = if (hevc) 2 else 1
        for (i in start until end - 2 - headerBytes) {
            if (data[i] != 0.toByte() || data[i + 1] != 0.toByte() || data[i + 2] != 1.toByte()) continue
            val header = data[i + 3].toInt()
            val type = if (hevc) (header ushr 1) and 63 else header and 31
            val bit = 1L shl type
            val picture = if (hevc) type <= 31 else type in 1..5
            if (picture) return found or bit
            found = found or (bit and required)
        }
        return found
    }

    private companion object {
        const val AVC_PARAMETERS = (1L shl 7) or (1L shl 8)
        const val AVC_IDR = 1L shl 5
        const val HEVC_PARAMETERS = (1L shl 32) or (1L shl 33) or (1L shl 34)
        // The host treats all IRAP types 16 through 23 as random access points.
        const val HEVC_IRAP = 0xffL shl 16
    }
}
