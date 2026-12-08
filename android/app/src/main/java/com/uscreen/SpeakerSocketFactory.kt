package com.uscreen

import java.net.InetAddress
import java.net.Socket
import javax.net.SocketFactory

/** Owns the socket used by a single speaker sharing attempt. */
internal class SpeakerSocketFactory : SocketFactory() {
    @Volatile private var socket: LoopbackQuickAckSocket? = null

    override fun createSocket(): Socket = LoopbackQuickAckSocket().also { socket = it }

    // OkHttp's direct connection creates a socket before it connects.
    override fun createSocket(host: String, port: Int): Socket = Socket(host, port)
    override fun createSocket(host: InetAddress, port: Int): Socket = Socket(host, port)
    override fun createSocket(host: String, port: Int, local: InetAddress, localPort: Int): Socket =
        Socket(host, port, local, localPort)
    override fun createSocket(host: InetAddress, port: Int, local: InetAddress, localPort: Int): Socket =
        Socket(host, port, local, localPort)

    fun enableQuickAck() {
        socket?.enableQuickAck()
    }
}
