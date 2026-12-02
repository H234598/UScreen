package com.uscreen

/** Fixed 10 ms Opus modes selected in the authenticated speaker challenge. */
internal enum class SpeakerOpusMode(val bitrateKbps: Int, val capability: String, val challengeSuffix: String) {
    LEGACY(96, "speaker_opus", ":speaker-opus-10ms"),
    PAN_72(72, "speaker_opus_72", ":speaker-opus-10ms-72kbps");

    val packetBytes = bitrateKbps * 10 / 8

    fun fallback() = if (this == PAN_72) LEGACY else null

    companion object {
        fun fromChallenge(offer: SpeakerOpusMode?, legacy: Boolean, pan72: Boolean, chunks: Boolean): SpeakerOpusMode? {
            require(!(legacy && pan72) && !(chunks && (legacy || pan72)))
            val mode = when {
                pan72 -> PAN_72
                legacy -> LEGACY
                else -> return null
            }
            require(mode == offer || mode == LEGACY && offer == PAN_72)
            return mode
        }
    }
}
