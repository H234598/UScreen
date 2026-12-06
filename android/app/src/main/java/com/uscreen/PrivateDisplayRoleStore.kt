package com.uscreen

import android.content.Context
import android.system.ErrnoException
import android.system.Os
import android.system.OsConstants
import android.os.SystemClock
import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.io.RandomAccessFile

private class PrivateDisplayRoleStore(private val directory: File) : DisplayRoleAuthority.Store {
    private val file = File(directory, "display-role-v2")
    private var directorySynced = false
    private var commitUncertain = false

    override fun read(): String? = disk {
        if (commitUncertain) throw IOException("Display role commit state is uncertain")
        if (!directorySynced) {
            // The platform may create noBackupFilesDir on first access.
            directory.parentFile?.let(::syncDirectory)
            syncDirectory(directory)
            directorySynced = true
        }
        try {
            Os.stat(file.path)
        } catch (failure: ErrnoException) {
            if (failure.errno == OsConstants.ENOENT) return null
            throw failure
        }
        RandomAccessFile(file, "r").use { input ->
            val length = input.length()
            if (length !in 1L..512L) throw IOException("Invalid private display role record size")
            val bytes = ByteArray(length.toInt())
            input.readFully(bytes)
            bytes.toString(Charsets.US_ASCII)
        }
    }

    override fun write(value: String, commit: (() -> Unit) -> Boolean): Boolean = disk {
        val temp = File.createTempFile("display-role-v2-", ".tmp", directory)
        try {
            FileOutputStream(temp).use { output ->
                output.write(value.toByteArray(Charsets.US_ASCII))
                output.fd.sync()
            }
            if (!commit {
                Os.rename(temp.path, file.path)
                commitUncertain = true
            }) return@disk false
            syncDirectory(directory)
            commitUncertain = false
            true
        } finally {
            temp.delete()
        }
    }

    private fun syncDirectory(path: File) {
        val fd = Os.open(path.path, OsConstants.O_RDONLY, 0)
        try {
            if (!OsConstants.S_ISDIR(Os.fstat(fd).st_mode)) throw IOException("Invalid display role directory")
            Os.fsync(fd)
        } finally {
            Os.close(fd)
        }
    }

    private inline fun <T> disk(operation: () -> T): T = try {
        operation()
    } catch (failure: ErrnoException) {
        throw IOException(failure)
    }
}

internal object PrivateDisplayRoles {
    val epoch = DisplayRoleEpoch(elapsedMillis = SystemClock::elapsedRealtime)
    private var authority: DisplayRoleAuthority? = null

    @Synchronized
    fun forContext(context: Context): DisplayRoleAuthority = authority ?: DisplayRoleAuthority(
        PrivateDisplayRoleStore(context.noBackupFilesDir), epoch,
    ).also { authority = it }
}
