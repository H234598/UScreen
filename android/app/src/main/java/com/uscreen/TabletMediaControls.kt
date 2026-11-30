package com.uscreen

import androidx.annotation.StringRes
import androidx.compose.foundation.layout.padding
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Text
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
    val microphone = status[TabletMediaKind.MICROPHONE] ?: MediaShareStatus()
    val camera = status[TabletMediaKind.CAMERA] ?: MediaShareStatus()
    val speaker = status[TabletMediaKind.SPEAKER] ?: MediaShareStatus()
    SettingsGroup(stringResource(R.string.settings_camera_microphone)) {
        if (mirror) {
            SettingDetail(stringResource(R.string.settings_media_mirror), Modifier.padding(top = 4.dp))
        }
        MediaDeviceSwitch(R.string.settings_microphone, R.string.settings_microphone_detail, microphone, !mirror) {
            onToggle(TabletMediaKind.MICROPHONE, it)
        }
        MediaDeviceSwitch(R.string.settings_webcam, R.string.settings_webcam_detail, camera, !mirror) {
            onToggle(TabletMediaKind.CAMERA, it)
        }
        Text(stringResource(R.string.settings_webcam_camera), style = MaterialTheme.typography.titleSmall)
        val canSelectCamera = mirror || !camera.enabled
        SettingChoices(
            selected = frontCamera,
            options = listOf(
                true to stringResource(R.string.settings_front_camera),
                false to stringResource(R.string.settings_rear_camera),
            ),
            enabled = canSelectCamera,
            onChange = onCameraFacing,
        )
        if (!canSelectCamera) {
            SettingDetail(stringResource(R.string.settings_webcam_camera_in_use))
        }
    }
    SettingsGroup {
        MediaDeviceSwitch(R.string.settings_speaker, R.string.settings_speaker_detail, speaker, available = true) {
            onToggle(TabletMediaKind.SPEAKER, it)
        }
        SettingSwitch(
            stringResource(R.string.settings_sharing_indicator),
            stringResource(R.string.settings_sharing_indicator_detail),
            showIndicator,
            onChange = onShowIndicator,
        )
    }
}

@Composable
private fun MediaDeviceSwitch(
    @StringRes title: Int,
    @StringRes detail: Int,
    status: MediaShareStatus,
    available: Boolean,
    onChange: (Boolean) -> Unit,
) {
    SettingSwitch(
        title = stringResource(title),
        detail = status.message?.takeIf { available } ?: stringResource(detail),
        checked = status.enabled,
        enabled = available || status.enabled,
        onChange = onChange,
    )
}
