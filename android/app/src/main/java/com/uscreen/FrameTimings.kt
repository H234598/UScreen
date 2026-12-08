package com.uscreen

private const val HISTORY_SIZE = 64
private const val HISTORY_MASK = HISTORY_SIZE - 1

// Valid duration samples are nonnegative, including sub-microsecond intervals.
internal const val NO_FRAME_TIMING_US = -1L

/** Timing history for one decoder. The receiver, output thread and callback share it. */
internal class FrameTimings {
    private val sequences = IntArray(HISTORY_SIZE)
    private val sequenceSlots = IntArray(HISTORY_SIZE) { -1 }
    private val arrivals = LongArray(sequences.size)
    private val releases = LongArray(sequences.size)
    private val released = BooleanArray(sequences.size)
    private val holdRequests = BooleanArray(sequences.size)
    private var hasSurfaceFrame = false
    private var next = 0
    private var count = 0

    data class Sample(
        var acknowledgementUs: Int,
        var decodeUs: Long = NO_FRAME_TIMING_US,
        var releaseToCallbackUs: Long = NO_FRAME_TIMING_US,
        var releaseToCodecTimestampUs: Long = NO_FRAME_TIMING_US,
        var callbackDeliveryUs: Long = NO_FRAME_TIMING_US,
        var arrivalToCodecTimestampUs: Long = NO_FRAME_TIMING_US,
    )

    @Synchronized
    fun arrived(seq: Int, nowNanos: Long, holdPresentation: Boolean = false) {
        val bucket = seq and HISTORY_MASK
        val previous = sequenceSlots[bucket]
        // A previous slot other than the one being evicted can still hold
        // another ID in this bucket. Keep that hint above the slot bits.
        val mayCollide = previous >= 0 && (previous and HISTORY_MASK) != next
        sequenceSlots[bucket] = next or (if (mayCollide) HISTORY_SIZE else 0)
        sequences[next] = seq
        arrivals[next] = nowNanos
        released[next] = false
        holdRequests[next] = holdPresentation
        next = (next + 1) and HISTORY_MASK
        count = minOf(count + 1, sequences.size)
    }

    private fun find(seq: Int): Int {
        val entry = sequenceSlots[seq and HISTORY_MASK]
        if (entry >= 0) {
            val slot = entry and HISTORY_MASK
            if (sequences[slot] == seq) return slot
        }
        if (entry < HISTORY_SIZE) return -1
        for (offset in 1..count) {
            val i = (next - offset) and HISTORY_MASK
            if (sequences[i] == seq) return i
        }
        return -1
    }

    /** Prepare a picture for surface release. False requests a decoder-only output. */
    @Synchronized
    fun releasing(seq: Int, nowNanos: Long): Boolean {
        val i = find(seq)
        if (i >= 0) {
            if (hasSurfaceFrame && holdRequests[i]) return false
            releases[i] = nowNanos
            released[i] = true
        }
        // The output thread releases this picture immediately. A release
        // failure ends this decoder session before it can drain another one.
        hasSurfaceFrame = true
        return true
    }

    @Synchronized
    fun observed(
        seq: Int, ptsUs: Long, renderNanos: Long, callbackNanos: Long,
        sample: Sample = Sample(0),
    ): Sample? {
        val i = find(seq)
        if (i < 0) return null
        val arrival = arrivals[i]
        if (callbackNanos < arrival) return null
        val release = releases[i]
        val hasRelease = released[i] && release in arrival..callbackNanos
        // Some codecs echo the media PTS or the requested display time.
        // Neither is a measurement of when the surface showed the frame.
        val hasRenderTime = hasRelease && renderNanos > release && renderNanos <= callbackNanos &&
            renderNanos != ptsUs && renderNanos != ptsUs * 1000L
        sample.acknowledgementUs = ((callbackNanos - arrival) / 1000L).coerceAtMost(Int.MAX_VALUE.toLong()).toInt()
        sample.decodeUs = if (hasRelease) (release - arrival) / 1000L else NO_FRAME_TIMING_US
        sample.releaseToCallbackUs = if (hasRelease) (callbackNanos - release) / 1000L else NO_FRAME_TIMING_US
        sample.releaseToCodecTimestampUs = if (hasRenderTime) (renderNanos - release) / 1000L else NO_FRAME_TIMING_US
        sample.callbackDeliveryUs = if (hasRenderTime) (callbackNanos - renderNanos) / 1000L else NO_FRAME_TIMING_US
        sample.arrivalToCodecTimestampUs = if (hasRenderTime) (renderNanos - arrival) / 1000L else NO_FRAME_TIMING_US
        return sample
    }

    // The following aggregate is only used by this decoder's callback thread.
    private var decodeSumUs = 0L
    private var afterReleaseSumUs = 0L
    private var surfaceSumUs = 0L
    private var callbackSumUs = 0L
    private var outputCount = 0
    private var renderCount = 0
    private var lastReportNanos: Long? = null

    fun report(sample: Sample, nowNanos: Long): String? {
        val decode = sample.decodeUs
        val afterRelease = sample.releaseToCallbackUs
        if (decode == NO_FRAME_TIMING_US || afterRelease == NO_FRAME_TIMING_US) return null
        decodeSumUs += decode
        afterReleaseSumUs += afterRelease
        outputCount++
        val surface = sample.releaseToCodecTimestampUs
        val callback = sample.callbackDeliveryUs
        if (surface != NO_FRAME_TIMING_US && callback != NO_FRAME_TIMING_US) {
            surfaceSumUs += surface
            callbackSumUs += callback
            renderCount++
        }
        val last = lastReportNanos
        if (last != null && nowNanos - last < 5_000_000_000L) return null
        lastReportNanos = nowNanos

        val output = "on-device split: arrival→release ${decodeSumUs / outputCount / 1000.0}ms " +
            "release→callback ${afterReleaseSumUs / outputCount / 1000.0}ms ($outputCount frames)"
        val render = if (renderCount > 0) {
            " release→codec timestamp ${surfaceSumUs / renderCount / 1000.0}ms " +
                "callback delivery ${callbackSumUs / renderCount / 1000.0}ms ($renderCount timed frames)"
        } else {
            " (no usable codec timestamp)"
        }
        decodeSumUs = 0
        afterReleaseSumUs = 0
        surfaceSumUs = 0
        callbackSumUs = 0
        outputCount = 0
        renderCount = 0
        return output + render
    }
}
