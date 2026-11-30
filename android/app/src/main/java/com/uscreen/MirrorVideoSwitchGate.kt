package com.uscreen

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
