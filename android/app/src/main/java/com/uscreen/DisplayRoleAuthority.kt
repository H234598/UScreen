package com.uscreen

import com.uscreen.DisplayRoleRequest.Role
import java.io.IOException
import java.security.MessageDigest
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import okio.ByteString.Companion.toByteString

internal class DisplayRoleAuthority(private val store: Store, val epoch: DisplayRoleEpoch = DisplayRoleEpoch()) {
    enum class Outcome(val wireName: String) {
        CONFIRMED("confirmed"), NO_SLOT("no_slot"), CHANGED("changed"), UNAVAILABLE("unavailable"),
    }

    data class Resolution(val request: DisplayRoleRequest, val outcome: Outcome)

    data class Presentation(
        val effective: Role? = null,
        val revision: Long? = null,
        val pending: DisplayRoleRequest? = null,
        val resolution: Resolution? = null,
    ) {
        fun currentSelection(live: Role?, grant: DisplayRoleEpoch.Grant?): Role? =
            effective?.takeIf { it == live && grant != null && grant.revision == revision }
    }

    private val currentPresentation = MutableStateFlow(Presentation())
    val presentation: StateFlow<Presentation> = currentPresentation.asStateFlow()

    interface Store {
        fun read(): String?
        /** Stage and sync the value, then let the gate authorize its atomic replacement. */
        fun write(value: String, commit: (() -> Unit) -> Boolean = { it(); true }): Boolean
    }

    @Synchronized
    fun refreshPresentation() {
        withStore { publish(readState()) }
    }

    @Synchronized
    fun provision(binding: String, challenge: String, key: String): String? = withStore {
        if (!id.matches(binding) || !id.matches(challenge) || !hexKey.matches(key)) return null
        val saved = readState()
        if (saved == null) {
            if (!store.write(State(binding, key, null, null).encode())) return null
        } else if (saved.binding != binding || !equal(saved.key, key)) {
            return null
        }
        val reply = "$binding:$challenge"
        "USCREEN_ROLE_PROVISION_V2:$reply:${proof(key, "provisioned", reply)}"
    }

    @Synchronized
    fun poll(
        binding: String,
        challenge: String,
        checkpoint: String,
        hostProof: String,
        roleEpoch: String? = null,
        pollSerial: String? = null,
        arrivedAtMillis: Long = epoch.nowMillis(),
    ): String? = withStore {
        if (!id.matches(binding) || !id.matches(challenge) || !hexKey.matches(hostProof)) return null
        val next = Checkpoint.parse(checkpoint) ?: return null
        if ((roleEpoch == null) != (pollSerial == null)) return null
        val lease = if (roleEpoch == null) null else {
            if (!id.matches(roleEpoch)) return null
            val serial = pollSerial?.let(::revision)?.takeIf { it > 0 } ?: return null
            DisplayRoleEpoch.Poll(roleEpoch, serial, arrivedAtMillis)
        }
        val saved = readState() ?: return null
        val fields = if (lease == null) "$binding:$challenge" else "$binding:$challenge:${lease.epoch}:${lease.serial}"
        val checkpointDomain = if (lease == null) "checkpoint" else "checkpoint_lease"
        if (saved.binding != binding || !equal(proof(saved.key, checkpointDomain, "$fields:$checkpoint"), hostProof)) {
            return null
        }
        val previous = saved.checkpoint
        if (previous != null && (next.revision < previous.revision ||
                (next.revision == previous.revision && next.wire != previous.wire))) return null
        if (lease != null && !epoch.claimPoll(lease, next.effective)) return null

        val updated = if (previous?.wire == next.wire) saved else {
            var pending = saved.pending
            var resolved = saved.resolved
            val answered = next.resolution?.request
            if (pending != null && answered != null && pending.request.id == answered.id) {
                if (pending.request.role != answered.role) return null
                pending = null
                resolved = next
            }
            val updated = State(saved.binding, saved.key, next, pending, resolved)
            val written = if (lease == null) store.write(updated.encode()) else {
                store.write(updated.encode()) { epoch.commitPoll(lease, next.effective, it) }
            }
            if (!written) return null
            updated
        }
        publish(updated)
        if (lease != null && !epoch.prove(lease, next.effective, next.revision)) return null
        val request = updated.pending?.let { "${it.request.storedValue()}:${it.baseRevision}" } ?: "none:none:none"
        val status = "${next.revision}:$request"
        val requestDomain = if (lease == null) "request" else "request_lease"
        "USCREEN_ROLE_POLL_V2:$binding:$challenge:$status:${proof(saved.key, requestDomain, "$fields:$status")}"
    }

    @Synchronized
    fun recordChoice(role: Role, grant: DisplayRoleEpoch.Grant? = null, owner: Any? = null): DisplayRoleRequest? = withStore {
        if (grant == null || owner == null || grant.owner !== owner || !epoch.permitsChoice(owner, grant)) return null
        val saved = readState() ?: return null
        val checkpoint = saved.checkpoint ?: return null
        if (checkpoint.revision != grant.revision) return null
        val request = DisplayRoleRequest.create(role)
        val updated = State(saved.binding, saved.key, checkpoint, Pending(request, checkpoint.revision))
        if (!store.write(updated.encode()) { epoch.commitChoice(owner, grant, it) }) return null
        publish(updated)
        request
    }

    private fun publish(saved: State?) {
        currentPresentation.value = Presentation(
            effective = saved?.checkpoint?.effective,
            revision = saved?.checkpoint?.revision,
            pending = saved?.pending?.request,
            resolution = saved?.resolved?.resolution,
        )
    }

    private inline fun <T> withStore(action: () -> T?): T? = try {
        action()
    } catch (_: IOException) {
        null
    }

    private fun readState(): State? {
        val value = store.read() ?: return null
        return State.parse(value) ?: throw IOException("Invalid private display role state")
    }

    private class State(
        val binding: String,
        val key: String,
        val checkpoint: Checkpoint?,
        val pending: Pending?,
        val resolved: Checkpoint? = null,
    ) {
        fun encode(): String = listOf(
            binding, key, checkpoint?.wire.orEmpty(), pending?.request?.storedValue().orEmpty(),
            pending?.baseRevision?.toString().orEmpty(), resolved?.wire.orEmpty(),
        ).joinToString("\n")

        companion object {
            fun parse(value: String): State? {
                val fields = value.split('\n', limit = 7)
                if (fields.size !in 5..6 || !id.matches(fields[0]) || !hexKey.matches(fields[1])) return null
                val checkpoint = if (fields[2].isEmpty()) null else Checkpoint.parse(fields[2]) ?: return null
                val pending = if (fields[3].isEmpty() && fields[4].isEmpty()) {
                    null
                } else {
                    val request = DisplayRoleRequest.fromStoredValue(fields[3]) ?: return null
                    val base = revision(fields[4]) ?: return null
                    if (checkpoint == null || base > checkpoint.revision) return null
                    Pending(request, base)
                }
                val resultWire = fields.getOrNull(5).orEmpty()
                val resolved = if (resultWire.isEmpty()) null else {
                    val result = Checkpoint.parse(resultWire) ?: return null
                    if (result.resolution == null || checkpoint == null ||
                        result.revision > checkpoint.revision || pending != null) return null
                    result
                }
                return State(fields[0], fields[1], checkpoint, pending, resolved)
            }
        }
    }

    private class Pending(val request: DisplayRoleRequest, val baseRevision: Long)

    private class Checkpoint(
        val wire: String,
        val revision: Long,
        val effective: Role,
        val resolution: Resolution?,
    ) {
        companion object {
            fun parse(wire: String): Checkpoint? {
                if (wire.length > 96) return null
                val fields = wire.split(':', limit = 6)
                if (fields.size != 5) return null
                val revision = revision(fields[0]) ?: return null
                val effective = Role.entries.firstOrNull { it.wireName == fields[1] } ?: return null
                val resolution = if (fields[2] == "capability") {
                    if (fields[3] != "none" || fields[4] != "none") return null
                    null
                } else {
                    val outcome = Outcome.entries.firstOrNull { it.wireName == fields[2] } ?: return null
                    val request = DisplayRoleRequest.fromStoredValue("${fields[3]}:${fields[4]}") ?: return null
                    if (outcome == Outcome.CONFIRMED && effective != request.role) return null
                    Resolution(request, outcome)
                }
                return Checkpoint(wire, revision, effective, resolution)
            }
        }
    }

    companion object {
        const val PROVISION = "com.uscreen.DISPLAY_ROLE_PROVISION_V2"
        const val POLL = "com.uscreen.DISPLAY_ROLE_POLL_V2"
        private val id = Regex("[a-f0-9]{32}")
        private val hexKey = Regex("[a-f0-9]{64}")

        private fun revision(value: String): Long? = value.toLongOrNull()?.takeIf {
            it >= 0L && it.toString() == value
        }

        private fun equal(a: String, b: String) = MessageDigest.isEqual(
            a.toByteArray(Charsets.US_ASCII), b.toByteArray(Charsets.US_ASCII),
        )

        private fun proof(key: String, domain: String, fields: String): String {
            val mac = Mac.getInstance("HmacSHA256")
            mac.init(SecretKeySpec(key.toByteArray(Charsets.US_ASCII), "HmacSHA256"))
            return mac.doFinal("uscreen-role-dump-v2:$domain:$fields".toByteArray(Charsets.US_ASCII))
                .toByteString().hex()
        }
    }
}
