package com.uscreen

import com.uscreen.DisplayRoleRequest.Role
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow

/** Volatile authority for one started Activity and its exact control socket. */
internal class DisplayRoleEpoch(
    private val elapsedMillis: () -> Long = { System.nanoTime() / 1_000_000L },
    private val nonce: () -> String = { DisplayRoleRequest.newId() },
) {
    data class Grant(val epoch: String, val revision: Long, val owner: Any, val expiresAtMillis: Long)

    data class Poll(val epoch: String, val serial: Long, val arrivedAtMillis: Long)

    private class Session(val socket: Any, val nonce: String) {
        var role: Role? = null
        var lastPollSerial = 0L
    }

    private var foreground: Any? = null
    private var session: Session? = null
    private val currentGrant = MutableStateFlow<Grant?>(null)
    val grant = currentGrant.asStateFlow()

    companion object {
        // Match host/src/main.rs DEVICE_POLL plus ADB_COMMAND_TIMEOUT.
        private const val GRANT_LIFETIME_MS = 2_000L + 2_000L
    }

    fun nowMillis(): Long = elapsedMillis()

    fun remainingMillis(grant: Grant): Long = (grant.expiresAtMillis - nowMillis()).coerceAtLeast(0)

    @Synchronized
    fun start(owner: Any) {
        foreground = owner
        clear()
    }

    @Synchronized
    fun stop(owner: Any) {
        if (foreground !== owner) return
        foreground = null
        clear()
    }

    @Synchronized
    fun offer(owner: Any, socket: Any): String? {
        if (foreground !== owner) return null
        clear()
        return nonce().also { session = Session(socket, it) }
    }

    @Synchronized
    fun accept(owner: Any, socket: Any, role: Role?) {
        if (foreground !== owner) return
        val active = session?.takeIf { it.socket === socket } ?: return
        if (active.role != null && active.role != role) {
            clear()
        } else {
            active.role = role
        }
    }

    @Synchronized
    fun disconnect(owner: Any, socket: Any?) {
        if (foreground === owner && session?.socket === socket) clear()
    }

    private fun liveSession(poll: Poll, role: Role): Session? = session?.takeIf {
        it.nonce == poll.epoch && it.role == role &&
            nowMillis() - poll.arrivedAtMillis in 0L until GRANT_LIFETIME_MS
    }

    @Synchronized
    fun claimPoll(poll: Poll, role: Role): Boolean {
        val active = liveSession(poll, role) ?: return false
        if (poll.serial <= active.lastPollSerial) return false
        active.lastPollSerial = poll.serial
        return true
    }

    @Synchronized
    fun prove(poll: Poll, role: Role, revision: Long): Boolean {
        if (liveSession(poll, role)?.lastPollSerial != poll.serial) return false
        val owner = foreground ?: return false
        currentGrant.value = Grant(poll.epoch, revision, owner, poll.arrivedAtMillis + GRANT_LIFETIME_MS)
        return true
    }

    // Both guards run only at the atomic rename, with no fsync under this lock.
    @Synchronized
    fun commitPoll(poll: Poll, role: Role, replace: () -> Unit): Boolean {
        if (liveSession(poll, role)?.lastPollSerial != poll.serial) return false
        replace()
        return true
    }

    @Synchronized
    fun permitsChoice(owner: Any, expected: Grant): Boolean =
        foreground === owner && currentGrant.value == expected && remainingMillis(expected) > 0

    @Synchronized
    fun commitChoice(owner: Any, expected: Grant, replace: () -> Unit): Boolean {
        if (!permitsChoice(owner, expected)) return false
        replace()
        return true
    }

    private fun clear() {
        session = null
        currentGrant.value = null
    }
}
