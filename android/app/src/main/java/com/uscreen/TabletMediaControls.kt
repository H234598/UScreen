package com.uscreen

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.material3.FilterChip
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Switch
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.unit.dp

@Composable
internal fun TabletMediaControls(
    status: Map<TabletMediaKind, MediaShareStatus>,
    frontCamera: Boolean,
    onCameraFacing: (Boolean) -> Unit,
    onToggle: (TabletMediaKind, Boolean) -> Unit,
    showIndicator: Boolean,
    onShowIndicator: (Boolean) -> Unit,
) {
    Text("Share with computer", style = MaterialTheme.typography.titleSmall)
    Text("Allowed devices start automatically when UScreen connects.",
        style = MaterialTheme.typography.bodySmall)
    for (kind in TabletMediaKind.values()) {
        val state = status[kind] ?: MediaShareStatus()
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.spacedBy(12.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            Column(Modifier.weight(1f)) {
                Text(kind.title)
                state.message?.let { Text(it, style = MaterialTheme.typography.bodySmall) }
            }
            Switch(
                checked = state.enabled,
                onCheckedChange = { onToggle(kind, it) },
                modifier = Modifier.semantics { contentDescription = "Share ${kind.title.lowercase()}" },
            )
        }
        if (kind == TabletMediaKind.CAMERA) {
            Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                val enabled = !state.enabled
                FilterChip(selected = frontCamera, onClick = { onCameraFacing(true) },
                    enabled = enabled, label = { Text("Front camera") })
                FilterChip(selected = !frontCamera, onClick = { onCameraFacing(false) },
                    enabled = enabled, label = { Text("Rear camera") })
            }
        }
    }
    Row(
        modifier = Modifier.fillMaxWidth(),
        horizontalArrangement = Arrangement.spacedBy(12.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        Text("Show sharing indicator", modifier = Modifier.weight(1f))
        Switch(
            checked = showIndicator,
            onCheckedChange = onShowIndicator,
            modifier = Modifier.semantics { contentDescription = "Show sharing indicator" },
        )
    }
    Spacer(Modifier.height(16.dp))
}
