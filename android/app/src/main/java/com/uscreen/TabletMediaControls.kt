package com.uscreen

import androidx.compose.foundation.layout.padding
import androidx.compose.runtime.Composable
import androidx.compose.ui.Modifier
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.unit.dp

@Composable
internal fun TabletMediaControls(
    mirror: Boolean,
    status: Map<TabletMediaKind, MediaShareStatus>,
    frontCamera: Boolean,
    onCameraFacing: (Boolean) -> Unit,
    onToggle: (TabletMediaKind, Boolean) -> Unit,
    showIndicator: Boolean,
    onShowIndicator: (Boolean) -> Unit,
) {
    SettingsGroup(stringResource(R.string.settings_camera_audio)) {
        SettingDetail(stringResource(R.string.settings_media_auto), Modifier.padding(top = 8.dp))
        if (mirror) {
            SettingDetail(stringResource(R.string.settings_media_mirror), Modifier.padding(top = 4.dp))
        }
        for (kind in TabletMediaKind.entries) {
            val state = status[kind] ?: MediaShareStatus()
            val available = !mirror || kind == TabletMediaKind.SPEAKER
            if (!available && !state.enabled) continue
            val (title, detail) = when (kind) {
                TabletMediaKind.MICROPHONE -> R.string.settings_microphone to R.string.settings_microphone_detail
                TabletMediaKind.CAMERA -> R.string.settings_webcam to R.string.settings_webcam_detail
                TabletMediaKind.SPEAKER -> R.string.settings_speaker to R.string.settings_speaker_detail
            }
            SettingSwitch(
                title = stringResource(title),
                detail = state.message ?: stringResource(detail),
                checked = state.enabled,
            ) { onToggle(kind, it) }
            if (kind == TabletMediaKind.CAMERA && available) {
                SettingChoices(
                    selected = frontCamera,
                    options = listOf(
                        true to stringResource(R.string.settings_front_camera),
                        false to stringResource(R.string.settings_rear_camera),
                    ),
                    enabled = !state.enabled,
                    onChange = onCameraFacing,
                )
            }
        }
        SettingSwitch(
            stringResource(R.string.settings_sharing_indicator),
            stringResource(R.string.settings_sharing_indicator_detail),
            showIndicator,
            onChange = onShowIndicator,
        )
    }
}
