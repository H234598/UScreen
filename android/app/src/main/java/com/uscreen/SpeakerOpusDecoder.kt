package com.uscreen

import android.media.AudioFormat
import android.media.MediaCodec
import android.media.MediaCodecList
import android.media.MediaFormat
import okio.ByteString
import java.nio.ByteBuffer
import java.nio.ByteOrder

/** Decodes an authenticated 10 ms Opus speaker profile into stereo PCM. */
internal class SpeakerOpusDecoder private constructor(
    private val codec: MediaCodec,
    private val mode: SpeakerOpusMode,
) : AutoCloseable {
    private val info = MediaCodec.BufferInfo()
    private val pcm = ByteArray(PCM_BYTES)
    private val inputWriter = SpeakerOpusPacketWriter()
    private var timestampUs = 0L

    fun decode(packet: ByteString): ByteArray {
        decodeInto(packet, pcm, 0)
        return pcm
    }

    fun decodeInto(packet: ByteString, target: ByteArray, offset: Int): Int = decodeOrFail(mode) {
        require(offset in 0..target.size - PCM_BYTES)
        val input = codec.dequeueInputBuffer(30_000)
        check(input >= 0) { "No Opus input buffer" }
        inputWriter.copy(packet, checkNotNull(codec.getInputBuffer(input)))
        codec.queueInputBuffer(input, 0, packet.size, timestampUs, 0)
        val output = dequeueSpeakerOpusOutput(
            next = { codec.dequeueOutputBuffer(info, 50_000) },
            onFormatChanged = {
                val format = codec.outputFormat
                val encoding = MediaFormat.KEY_PCM_ENCODING
                check(format.getInteger(MediaFormat.KEY_SAMPLE_RATE) == SAMPLE_RATE &&
                    format.getInteger(MediaFormat.KEY_CHANNEL_COUNT) == CHANNELS &&
                    (!format.containsKey(encoding) || format.getInteger(encoding) == AudioFormat.ENCODING_PCM_16BIT)) {
                    "Unsupported Opus PCM format"
                }
            },
        )
        check(output >= 0) { "No PCM from the Opus decoder" }
        try {
            check(info.size == PCM_BYTES && info.presentationTimeUs == timestampUs) { "Unexpected Opus PCM frame" }
            checkNotNull(codec.getOutputBuffer(output)).apply {
                position(info.offset)
                limit(info.offset + info.size)
                get(target, offset, info.size)
            }
        } finally {
            codec.releaseOutputBuffer(output, false)
        }
        timestampUs += 10_000
        PCM_BYTES
    }

    override fun close() = codec.release()

    internal class Unavailable(val mode: SpeakerOpusMode, cause: Exception) :
        Exception("Could not decode tablet Opus audio", cause)

    companion object {
        const val PCM_BYTES = 1920
        private const val MIME = "audio/opus"
        private const val SAMPLE_RATE = 48_000
        private const val CHANNELS = 2

        val supported: Boolean by lazy {
            runCatching { MediaCodecList(MediaCodecList.REGULAR_CODECS).findDecoderForFormat(format()) != null }
                .getOrDefault(false)
        }

        fun open(mode: SpeakerOpusMode): SpeakerOpusDecoder = decodeOrFail(mode) {
            val codec = MediaCodec.createDecoderByType(MIME)
            try {
                val format = format()
                val header = ByteBuffer.allocate(19).order(ByteOrder.LITTLE_ENDIAN).apply {
                    put("OpusHead".toByteArray(Charsets.US_ASCII))
                    put(1)
                    put(CHANNELS.toByte())
                    putShort(0) // Keep a full PCM frame, including the initial encoder delay.
                    putInt(SAMPLE_RATE)
                    putShort(0) // Output gain.
                    put(0) // Standard mono/stereo channel mapping.
                    flip()
                }
                format.setByteBuffer("csd-0", header)
                format.setByteBuffer("csd-1", nanoseconds(0))
                format.setByteBuffer("csd-2", nanoseconds(80_000_000))
                codec.configure(format, null, null, 0)
                codec.start()
                SpeakerOpusDecoder(codec, mode)
            } catch (error: Exception) {
                codec.release()
                throw error
            }
        }

        private fun format() = MediaFormat.createAudioFormat(MIME, SAMPLE_RATE, CHANNELS)

        private fun nanoseconds(value: Long): ByteBuffer =
            ByteBuffer.allocate(8).order(ByteOrder.nativeOrder()).apply {
                putLong(value)
                flip()
            }

        private inline fun <T> decodeOrFail(mode: SpeakerOpusMode, block: () -> T): T = try {
            block()
        } catch (error: Exception) {
            throw Unavailable(mode, error)
        }
    }
}

internal inline fun dequeueSpeakerOpusOutput(next: () -> Int, onFormatChanged: () -> Unit): Int {
    var canRetry = true
    while (true) {
        when (val output = next()) {
            MediaCodec.INFO_TRY_AGAIN_LATER -> {
                // One late output should not restart the speaker connection.
                if (!canRetry) return output
                canRetry = false
            }
            MediaCodec.INFO_OUTPUT_FORMAT_CHANGED -> onFormatChanged()
            MediaCodec.INFO_OUTPUT_BUFFERS_CHANGED -> Unit
            else -> return output
        }
    }
}
