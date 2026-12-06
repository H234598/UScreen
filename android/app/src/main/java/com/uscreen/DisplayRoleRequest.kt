package com.uscreen

import java.security.SecureRandom
import okio.ByteString.Companion.toByteString

internal data class DisplayRoleRequest(val id: String, val role: Role) {
    init {
        require(hexId.matches(id))
    }

    enum class Role(val wireName: String) {
        MIRROR("mirror"), EXTENDED("extended"),
    }

    fun storedValue() = "$id:${role.wireName}"

    companion object {
        const val ACTION = "com.uscreen.DISPLAY_ROLE_REQUEST_V1"
        const val CHALLENGE = "challenge"
        const val RESULT_CODE = 1
        private val hexId = Regex("[0-9a-f]{32}")
        private val random = SecureRandom()

        fun create(role: Role): DisplayRoleRequest = DisplayRoleRequest(newId(), role)

        fun newId(): String = ByteArray(16).also(random::nextBytes).toByteString().hex()

        fun fromStoredValue(value: String?): DisplayRoleRequest? {
            if (value == null || value.length !in 39..41) return null
            val fields = value.split(':', limit = 3)
            if (fields.size != 2 || !hexId.matches(fields[0])) return null
            val role = Role.entries.firstOrNull { it.wireName == fields[1] } ?: return null
            return DisplayRoleRequest(fields[0], role)
        }

        fun response(challenge: String?, request: DisplayRoleRequest?): String? {
            if (challenge == null || !hexId.matches(challenge)) return null
            return "USCREEN_ROLE_V1:$challenge:${request?.storedValue() ?: "none"}"
        }
    }
}
