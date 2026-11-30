package com.uscreen

import android.Manifest
import android.content.ActivityNotFoundException
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.database.ContentObserver
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.os.UserManager
import android.provider.Settings
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.res.stringResource

// Used by Android's wireless debugging controller since Android 11. The
// platform key is readable, but is not declared in the public SDK stubs.
private const val ADB_WIFI_ENABLED = "adb_wifi_enabled"

private data class AdbWifiState(
    val enabled: Boolean?,
    val developerOptions: Boolean,
    val restricted: Boolean,
    val granted: Boolean,
) {
    val canChange get() = enabled != null && developerOptions && !restricted && granted
}

private fun Context.readAdbWifiState(): AdbWifiState {
    val enabled = when (readGlobalInt(ADB_WIFI_ENABLED)) {
        0 -> false
        1 -> true
        else -> null
    }
    return AdbWifiState(
        enabled = enabled,
        developerOptions = readGlobalInt(Settings.Global.DEVELOPMENT_SETTINGS_ENABLED) == 1,
        restricted = getSystemService(UserManager::class.java)
            ?.hasUserRestriction(UserManager.DISALLOW_DEBUGGING_FEATURES) == true,
        granted = checkSelfPermission(Manifest.permission.WRITE_SECURE_SETTINGS) == PackageManager.PERMISSION_GRANTED,
    )
}

private fun Context.readGlobalInt(key: String): Int? = try {
    Settings.Global.getString(contentResolver, key)?.toIntOrNull()
} catch (_: SecurityException) {
    null
} catch (_: IllegalArgumentException) {
    null
}

private fun Context.setAdbWifiEnabled(enabled: Boolean): Boolean {
    if (!readAdbWifiState().canChange) return false
    return try {
        Settings.Global.putInt(contentResolver, ADB_WIFI_ENABLED, if (enabled) 1 else 0)
    } catch (_: SecurityException) {
        false
    } catch (_: IllegalArgumentException) {
        false
    }
}

@Composable
internal fun WirelessDebuggingSettings() {
    if (Build.VERSION.SDK_INT < Build.VERSION_CODES.R) return
    val context = LocalContext.current
    if (!context.packageManager.hasSystemFeature(PackageManager.FEATURE_WIFI)) return

    var status by remember(context) { mutableStateOf(context.readAdbWifiState()) }
    var setupVisible by remember { mutableStateOf(false) }
    var error by remember { mutableStateOf<Int?>(null) }
    val openSettings = rememberLauncherForActivityResult(ActivityResultContracts.StartActivityForResult()) {
        status = context.readAdbWifiState()
        error = null
    }

    DisposableEffect(context) {
        val observer = object : ContentObserver(Handler(Looper.getMainLooper())) {
            override fun onChange(selfChange: Boolean) {
                status = context.readAdbWifiState()
            }
        }
        val resolver = context.contentResolver
        try {
            resolver.registerContentObserver(Settings.Global.getUriFor(ADB_WIFI_ENABLED), false, observer)
            resolver.registerContentObserver(Settings.Global.getUriFor(Settings.Global.DEVELOPMENT_SETTINGS_ENABLED), false, observer)
        } catch (_: SecurityException) {
            // Some Android variants restrict access to vendor settings.
        }
        status = context.readAdbWifiState()
        onDispose { resolver.unregisterContentObserver(observer) }
    }

    val detail = when {
        status.restricted -> R.string.settings_adb_wifi_restricted
        status.enabled == null -> R.string.settings_adb_wifi_unknown
        !status.developerOptions -> R.string.settings_adb_wifi_developer_options_required
        !status.granted -> R.string.settings_adb_wifi_permission_required
        else -> R.string.settings_adb_wifi_detail
    }
    SettingsGroup(stringResource(R.string.settings_connection)) {
        SettingSwitch(
            title = stringResource(R.string.settings_adb_wifi),
            detail = stringResource(detail),
            checked = status.enabled == true,
            enabled = status.canChange,
        ) { enabled ->
            error = if (context.setAdbWifiEnabled(enabled)) null else R.string.settings_adb_wifi_change_failed
            status = context.readAdbWifiState()
        }
        SettingsLink(stringResource(R.string.settings_adb_wifi_open_android),
            stringResource(R.string.settings_adb_wifi_open_android_detail)) {
            try {
                openSettings.launch(Intent(Settings.ACTION_APPLICATION_DEVELOPMENT_SETTINGS))
            } catch (_: ActivityNotFoundException) {
                error = R.string.settings_adb_wifi_open_failed
            } catch (_: SecurityException) {
                error = R.string.settings_adb_wifi_open_failed
            }
        }
        if (!status.granted && !status.restricted && status.enabled != null) {
            TextButton(onClick = { setupVisible = true }) {
                Text(stringResource(R.string.settings_adb_wifi_setup))
            }
        }
        error?.let { SettingDetail(stringResource(it)) }
    }

    if (setupVisible) {
        AlertDialog(
            onDismissRequest = {
                setupVisible = false
                status = context.readAdbWifiState()
            },
            title = { Text(stringResource(R.string.settings_adb_wifi_setup)) },
            text = {
                Column {
                    SettingDetail(stringResource(R.string.settings_adb_wifi_setup_detail))
                    SelectionContainer {
                        Text(stringResource(R.string.settings_adb_wifi_setup_command, context.packageName))
                    }
                }
            },
            confirmButton = {
                TextButton(onClick = {
                    setupVisible = false
                    status = context.readAdbWifiState()
                }) { Text(stringResource(android.R.string.ok)) }
            },
        )
    }
}
