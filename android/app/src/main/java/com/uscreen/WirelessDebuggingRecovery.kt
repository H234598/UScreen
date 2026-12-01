package com.uscreen

import android.app.job.JobInfo
import android.app.job.JobParameters
import android.app.job.JobScheduler
import android.app.job.JobService
import android.content.BroadcastReceiver
import android.content.ComponentName
import android.content.Context
import android.content.Intent
import android.content.SharedPreferences
import android.net.ConnectivityManager
import android.net.LinkProperties
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.provider.Settings
import androidx.annotation.RequiresApi
import java.net.Inet4Address
import java.util.concurrent.TimeUnit

private const val WIFI_SETTLE_MS = 750L

internal data class WifiAdbConnection(val route: String, val boot: Int, val handle: Long) {
    fun isNewConnectionOnSavedRoute(last: WifiAdbConnection): Boolean =
        route == last.route && (boot != last.boot || handle != last.handle)
}

internal object WirelessDebuggingRecovery {
    private const val WATCH = 0x5741
    private const val CHECK = 0x5742
    private const val PERIODIC = 0x5743
    private const val ROUTE = "route"
    private const val BOOT = "boot"
    private const val HANDLE = "handle"
    private val handler by lazy { Handler(Looper.getMainLooper()) }
    private var networkObserver: ConnectivityManager.NetworkCallback? = null

    fun isEnabled(context: Context): Boolean = saved(context) != null

    internal fun canRunInBackground(context: Context): Boolean =
        Build.VERSION.SDK_INT >= Build.VERSION_CODES.R && isEnabled(context) && context.readAdbWifiState().canChange

    @Synchronized
    @RequiresApi(Build.VERSION_CODES.R)
    fun enable(context: Context): Boolean {
        val status = context.readAdbWifiState()
        if (!status.canChange || status.enabled != true) return false
        val connection = currentConnection(context) ?: return false
        if (save(context, connection) && schedule(context, checkNow = false)) {
            observeWifi(context.applicationContext)
            StreamingService.refreshRecovery(context, mayStart = true)
            return true
        }
        disable(context)
        return false
    }

    @Synchronized
    fun disable(context: Context): Boolean {
        val saved = preferences(context).edit().clear().commit()
        networkObserver?.let { observer ->
            handler.removeCallbacksAndMessages(observer)
            context.getSystemService(ConnectivityManager::class.java)?.unregisterNetworkCallback(observer)
        }
        networkObserver = null
        context.getSystemService(JobScheduler::class.java)?.let { scheduler ->
            scheduler.cancel(WATCH)
            scheduler.cancel(CHECK)
            scheduler.cancel(PERIODIC)
        }
        StreamingService.refreshRecovery(context, mayStart = false)
        return saved
    }

    @Synchronized
    fun resume(context: Context) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R && isEnabled(context)) {
            schedule(context, checkNow = true)
            observeWifi(context.applicationContext)
        }
    }

    @Synchronized
    fun run(context: Context, parameters: JobParameters) {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.R || !isEnabled(context)) return
        observeWifi(context.applicationContext)
        parameters.network?.let { evaluate(context, it) }
    }

    @Synchronized
    fun rearmWatch(context: Context, parameters: JobParameters) {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.R || !isEnabled(context)) return
        // Content jobs are one-shot and Android does not persist them.
        if (parameters.jobId == WATCH) submit(context, WATCH) else ensureWatch(context)
    }

    @Synchronized
    @RequiresApi(Build.VERSION_CODES.R)
    private fun evaluate(context: Context, network: Network?) {
        val last = saved(context) ?: return
        val current = currentConnection(context, network) ?: return
        if (!current.isNewConnectionOnSavedRoute(last)) return
        val status = context.readAdbWifiState()
        if (status.canChange && current == currentConnection(context, network)
            && save(context, current) && status.enabled == false
        ) {
            // Remember the attempt before asking Android. A rejection
            // from the native network dialog must not trigger a retry.
            context.setAdbWifiEnabled(true)
        }
    }

    @RequiresApi(Build.VERSION_CODES.R)
    private fun observeWifi(context: Context) {
        if (networkObserver != null) return
        val manager = context.getSystemService(ConnectivityManager::class.java) ?: return
        val callback = object : ConnectivityManager.NetworkCallback() {
            override fun onLinkPropertiesChanged(network: Network, linkProperties: LinkProperties) =
                checkAfterRouteChange(network)

            override fun onLost(network: Network) = checkAfterRouteChange(null)

            private fun checkAfterRouteChange(network: Network?) {
                handler.removeCallbacksAndMessages(this)
                // Wait for Android's own ADB disable and the new route to
                // settle. Query ConnectivityManager outside its callback.
                handler.postDelayed({ evaluate(context, network) }, this, WIFI_SETTLE_MS)
            }
        }
        try {
            manager.registerNetworkCallback(wifiRequest(), callback, handler)
            networkObserver = callback
        } catch (_: RuntimeException) {
            // The system jobs can still recover without this process.
        }
    }

    @RequiresApi(Build.VERSION_CODES.R)
    private fun ensureWatch(context: Context): Boolean {
        val scheduler = context.getSystemService(JobScheduler::class.java) ?: return false
        return scheduler.getPendingJob(WATCH) != null || submit(context, WATCH)
    }

    @RequiresApi(Build.VERSION_CODES.R)
    private fun schedule(context: Context, checkNow: Boolean): Boolean {
        val scheduler = context.getSystemService(JobScheduler::class.java) ?: return false
        val watching = ensureWatch(context)
        val checking = scheduler.getPendingJob(PERIODIC) != null || submit(context, PERIODIC)
        if (checkNow && scheduler.getPendingJob(CHECK) == null) submit(context, CHECK)
        return watching && checking
    }

    @RequiresApi(Build.VERSION_CODES.R)
    private fun submit(context: Context, id: Int): Boolean {
        val scheduler = context.getSystemService(JobScheduler::class.java) ?: return false
        val job = JobInfo.Builder(id, ComponentName(context, WirelessDebuggingRecoveryJob::class.java))
            .setRequiredNetwork(wifiRequest())
        when (id) {
            WATCH -> job
                .addTriggerContentUri(JobInfo.TriggerContentUri(Settings.Global.getUriFor(ADB_WIFI_ENABLED), 0))
                .setTriggerContentUpdateDelay(1000)
                .setTriggerContentMaxDelay(4000)
            PERIODIC -> job.setPersisted(true).setPeriodic(TimeUnit.MINUTES.toMillis(15))
        }
        return try {
            scheduler.schedule(job.build()) == JobScheduler.RESULT_SUCCESS
        } catch (_: IllegalArgumentException) {
            false
        } catch (_: SecurityException) {
            false
        }
    }

    private fun wifiRequest(): NetworkRequest =
        NetworkRequest.Builder().addTransportType(NetworkCapabilities.TRANSPORT_WIFI).build()

    private fun preferences(context: Context): SharedPreferences =
        context.getSharedPreferences("wireless_debugging_return", Context.MODE_PRIVATE)

    private fun saved(context: Context): WifiAdbConnection? {
        val prefs = preferences(context)
        val route = prefs.getString(ROUTE, null) ?: return null
        return WifiAdbConnection(route, prefs.getInt(BOOT, -1), prefs.getLong(HANDLE, 0))
    }

    private fun save(context: Context, connection: WifiAdbConnection): Boolean =
        preferences(context).edit()
            .putString(ROUTE, connection.route)
            .putInt(BOOT, connection.boot)
            .putLong(HANDLE, connection.handle)
            .commit()

    @RequiresApi(Build.VERSION_CODES.R)
    @Suppress("DEPRECATION") // The default network can be a VPN over the relevant Wi-Fi.
    private fun currentConnection(context: Context, required: Network? = null): WifiAdbConnection? {
        val manager = context.getSystemService(ConnectivityManager::class.java) ?: return null
        val network = manager.allNetworks.singleOrNull { candidate ->
            val capabilities = manager.getNetworkCapabilities(candidate)
            capabilities?.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) == true &&
                capabilities.hasCapability(NetworkCapabilities.NET_CAPABILITY_NOT_VPN)
        } ?: return null
        if (required != null && network != required) return null
        val link = manager.getLinkProperties(network) ?: return null
        val gateway = link.routes.filter { it.isDefaultRoute }
            .mapNotNull { it.gateway as? Inet4Address }.distinct().singleOrNull() ?: return null
        val subnet = link.routes.map { it.destination }
            .filter { it.prefixLength > 0 && it.contains(gateway) }
            .maxByOrNull { it.prefixLength } ?: return null
        // This is a local route fingerprint. Android still checks the AP
        // before enabling wireless debugging or offering network approval.
        val route = "$subnet|${gateway.hostAddress}|${link.dhcpServerAddress?.hostAddress.orEmpty()}"
        val boot = context.readGlobalInt(Settings.Global.BOOT_COUNT) ?: return null
        return WifiAdbConnection(route, boot, network.networkHandle)
    }
}

class WirelessDebuggingRecoveryJob : JobService() {
    private val handler = Handler(Looper.getMainLooper())
    private val pending = mutableMapOf<Int, Runnable>()

    override fun onStartJob(params: JobParameters): Boolean {
        val work = Runnable {
            pending.remove(params.jobId)
            WirelessDebuggingRecovery.run(this, params)
            jobFinished(params, false)
            WirelessDebuggingRecovery.rearmWatch(this, params)
        }
        pending.put(params.jobId, work)?.let(handler::removeCallbacks)
        handler.postDelayed(work, WIFI_SETTLE_MS)
        return true
    }

    override fun onStopJob(params: JobParameters): Boolean {
        pending.remove(params.jobId)?.let(handler::removeCallbacks)
        return true
    }
}

class WirelessDebuggingRecoveryReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        WirelessDebuggingRecovery.resume(context)
        if (intent.action == Intent.ACTION_BOOT_COMPLETED) {
            StreamingService.refreshRecovery(context, mayStart = true)
        }
    }
}
