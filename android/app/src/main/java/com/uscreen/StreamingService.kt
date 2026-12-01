package com.uscreen

import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.database.ContentObserver
import android.net.wifi.WifiManager
import android.os.Build
import android.os.Handler
import android.os.IBinder
import android.os.Looper
import android.os.PowerManager
import android.provider.Settings
import android.util.Log
import androidx.annotation.MainThread
import androidx.core.app.NotificationCompat
import androidx.core.content.ContextCompat
import java.lang.ref.WeakReference

class StreamingService : Service() {
    private enum class Mode { VIEWING, WIFI_RECOVERY }

    companion object {
        private const val CHANNEL_ID = "uscreen_streaming"
        private const val NOTIFICATION_ID = 1
        private const val TAG = "UScreenService"
        private var viewer: WeakReference<MainActivity>? = null
        private var running: StreamingService? = null

        @MainThread
        internal fun setViewing(activity: MainActivity, visible: Boolean) {
            if (visible) viewer = WeakReference(activity)
            else if (viewer?.get() === activity) viewer = null
            refresh(activity, mayStart = visible)
        }

        @MainThread
        internal fun refreshRecovery(context: Context, mayStart: Boolean) {
            refresh(context, mayStart)
        }

        private fun refresh(context: Context, mayStart: Boolean) {
            running?.let {
                it.updateMode()
                return
            }
            if (!mayStart || desiredMode(context) == null) return
            try {
                ContextCompat.startForegroundService(context, Intent(context, StreamingService::class.java))
            } catch (error: RuntimeException) {
                Log.w(TAG, "Android deferred the UScreen foreground service", error)
            }
        }

        private fun desiredMode(context: Context): Mode? = when {
            viewer?.get() != null -> Mode.VIEWING
            WirelessDebuggingRecovery.canRunInBackground(context) -> Mode.WIFI_RECOVERY
            else -> null
        }
    }

    private var mode: Mode? = null
    private var wakeLock: PowerManager.WakeLock? = null
    private var wifiLock: WifiManager.WifiLock? = null
    private val developerOptions = object : ContentObserver(Handler(Looper.getMainLooper())) {
        override fun onChange(selfChange: Boolean) {
            if (running === this@StreamingService) updateMode()
        }
    }

    override fun onCreate() {
        super.onCreate()
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) createNotificationChannel()
        try {
            contentResolver.registerContentObserver(
                Settings.Global.getUriFor(Settings.Global.DEVELOPMENT_SETTINGS_ENABLED), false, developerOptions,
            )
        } catch (_: SecurityException) {
            // Some variants restrict monitoring developer settings.
        }
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        running = this
        return if (updateMode(startId)) START_STICKY else START_NOT_STICKY
    }

    private fun updateMode(startId: Int? = null): Boolean {
        val next = desiredMode(this)
        if (next == null) {
            // A start request can be pending while the Activity is closed.
            // Fulfil its foreground promotion before ending the service.
            if (startId != null && mode == null) publish(Mode.WIFI_RECOVERY)
            stopRunning(startId)
            return false
        }
        if (mode != next) {
            if (!publish(next)) {
                stopRunning(startId)
                return false
            }
            mode = next
        }
        if (next == Mode.VIEWING) {
            acquireStreamingLocks()
        } else {
            releaseStreamingLocks()
            WirelessDebuggingRecovery.resume(this)
        }
        return true
    }

    private fun publish(next: Mode): Boolean {
        val notificationIntent = Intent(this, MainActivity::class.java)
        val pendingIntent = PendingIntent.getActivity(
            this, 0, notificationIntent,
            PendingIntent.FLAG_IMMUTABLE
        )

        val notification = NotificationCompat.Builder(this, CHANNEL_ID)
            .setContentTitle(getString(R.string.service_notification_title))
            .setContentText(getString(
                if (next == Mode.VIEWING) R.string.service_notification_viewing
                else R.string.service_notification_wifi_recovery
            ))
            .setSmallIcon(android.R.drawable.ic_menu_view)
            .setContentIntent(pendingIntent)
            .setOngoing(true)
            .build()

        return try {
            startForeground(NOTIFICATION_ID, notification)
            true
        } catch (error: RuntimeException) {
            Log.w(TAG, "Android declined foreground mode for UScreen", error)
            false
        }
    }

    private fun acquireStreamingLocks() {
        if (wakeLock?.isHeld != true) {
            val pm = getSystemService(POWER_SERVICE) as PowerManager
            wakeLock = pm.newWakeLock(
                PowerManager.PARTIAL_WAKE_LOCK,
                "UScreen::StreamingWakeLock"
            ).apply {
                setReferenceCounted(false)
                acquire(4 * 60 * 60 * 1000L) // 4 hours max
            }
        }

        // Keep the Wi-Fi radio out of power save.
        //
        // Over USB this changes nothing, but over Wi-Fi it is the difference
        // between a usable fallback and an unusable one. Left alone, Android
        // dozes the radio between frames and the cost of waking it lands on
        // whatever frame arrives next: measured p50 stayed near 33ms while
        // individual frames reached three quarters of a second. A stream of
        // small packets sixty times a second is exactly the traffic pattern
        // power save handles worst.
        //
        // LOW_LATENCY over HIGH_PERF: it also asks the driver for a
        // low-latency mode, and HIGH_PERF is deprecated from API 29. It only
        // applies while the screen is on and this app is foreground, which is
        // precisely when frames are arriving.
        if (wifiLock?.isHeld != true) {
            try {
                val wm = applicationContext.getSystemService(WIFI_SERVICE) as WifiManager
                val mode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                    WifiManager.WIFI_MODE_FULL_LOW_LATENCY
                } else {
                    @Suppress("DEPRECATION")
                    WifiManager.WIFI_MODE_FULL_HIGH_PERF
                }
                wifiLock = wm.createWifiLock(mode, "UScreen::StreamingWifiLock").apply {
                    setReferenceCounted(false)
                    acquire()
                }
                Log.i(TAG, "Wi-Fi lock held (low latency)")
            } catch (e: Exception) {
                // Not fatal: it only costs latency on a wireless link.
                Log.w(TAG, "Could not take a Wi-Fi lock: ${e.message}")
            }
        }
    }

    private fun releaseStreamingLocks() {
        wakeLock?.let {
            if (it.isHeld) it.release()
        }
        wifiLock?.let {
            if (it.isHeld) it.release()
        }
        wakeLock = null
        wifiLock = null
    }

    private fun stopRunning(startId: Int?) {
        releaseStreamingLocks()
        if (startId == null) {
            if (running === this) running = null
            stopSelf()
        } else if (stopSelfResult(startId) && running === this) {
            running = null
        }
    }

    override fun onDestroy() {
        if (running === this) running = null
        contentResolver.unregisterContentObserver(developerOptions)
        releaseStreamingLocks()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun createNotificationChannel() {
        val channel = NotificationChannel(
            CHANNEL_ID,
            getString(R.string.service_notification_title),
            NotificationManager.IMPORTANCE_LOW
        ).apply {
            description = getString(R.string.service_notification_description)
            setShowBadge(false)
        }
        val nm = getSystemService(NotificationManager::class.java)
        nm.createNotificationChannel(channel)
    }
}
