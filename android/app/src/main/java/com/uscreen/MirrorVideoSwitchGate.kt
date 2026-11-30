package com.uscreen

/** Held across Activity recreation until the matching control transaction resumes video. */
internal class MirrorVideoPauseGate {
    @Volatile private var ticket: Long? = null
    val isPaused get() = ticket != null

    @Synchronized
    fun pause(request: Long): Boolean {
        if (ticket != null) return false
        ticket = request
        return true
    }

    fun owns(request: Long) = ticket == request

    @Synchronized
    fun resume(request: Long): Boolean {
        if (ticket != request) return false
        ticket = null
        return true
    }
}

/** UI-thread state: a render callback belongs to the requested video run, or it is ignored. */
internal class MirrorVideoSwitchGate {
    private var pending: Pair<Long, Long>? = null // control ticket, receiver run

    fun arm(ticket: Long, run: Long) {
        pending = ticket to run
    }

    fun firstPresented(run: Long): Long? {
        val current = pending ?: return null
        if (current.second != run) return null
        pending = null
        return current.first
    }

    fun cancel(): Long? {
        val ticket = pending?.first
        pending = null
        return ticket
    }
}
