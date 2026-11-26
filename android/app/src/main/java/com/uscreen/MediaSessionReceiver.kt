package com.uscreen

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent

/** Only the privileged Android shell can provision a media session. */
class MediaSessionReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent) {
        if (intent.action != "com.uscreen.MEDIA_SESSION") return
        val secret = intent.getStringExtra("secret") ?: return
        if (secret.matches(Regex("[a-f0-9]{64}"))) {
            Prefs(context).mediaSecret = secret
        }
    }
}
