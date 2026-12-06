package com.uscreen

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch

/** Protected by android.permission.DUMP in the manifest. */
class MediaSessionReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        when (intent.action) {
            "com.uscreen.MEDIA_SESSION" -> {
                val secret = intent.getStringExtra("secret") ?: return
                if (secret.matches(Regex("[a-f0-9]{64}"))) Prefs(context).mediaSecret = secret
            }
            DisplayRoleRequest.ACTION -> {
                if (!isOrderedBroadcast) return
                val challenge = intent.getStringExtra(DisplayRoleRequest.CHALLENGE) ?: return
                val result = DisplayRoleRequest.response(challenge, Prefs(context).displayRoleRequest) ?: return
                setResult(DisplayRoleRequest.RESULT_CODE, result, null)
            }
            DisplayRoleAuthority.PROVISION, DisplayRoleAuthority.POLL -> {
                if (!isOrderedBroadcast) return
                val binding = intent.getStringExtra("binding_id") ?: return
                val challenge = intent.getStringExtra("challenge") ?: return
                val provision = intent.action == DisplayRoleAuthority.PROVISION
                val payload = intent.getStringExtra(if (provision) "secret" else "checkpoint") ?: return
                val proof = if (provision) "" else intent.getStringExtra("proof") ?: return
                val roleEpoch = if (!provision && intent.hasExtra("role_epoch")) {
                    intent.getStringExtra("role_epoch") ?: return
                } else null
                val pollSerial = if (!provision && intent.hasExtra("poll_serial")) {
                    intent.getStringExtra("poll_serial") ?: return
                } else null
                val arrivedAtMillis = PrivateDisplayRoles.epoch.nowMillis()
                val pending = goAsync()
                val appContext = context.applicationContext
                CoroutineScope(Dispatchers.IO).launch {
                    try {
                        val authority = PrivateDisplayRoles.forContext(appContext)
                        val result = if (provision) {
                            authority.provision(binding, challenge, payload)
                        } else {
                            authority.poll(binding, challenge, payload, proof, roleEpoch, pollSerial, arrivedAtMillis)
                        }
                        if (result != null) {
                            pending.setResult(DisplayRoleRequest.RESULT_CODE, result, null)
                        }
                    } finally {
                        pending.finish()
                    }
                }
            }
        }
    }
}
