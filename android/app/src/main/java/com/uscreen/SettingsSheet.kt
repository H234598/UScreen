package com.uscreen

import androidx.annotation.StringRes
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.selection.toggleable
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.res.stringResource
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.clearAndSetSemantics
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.heading
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.unit.dp
import kotlin.math.roundToInt

private enum class SettingsPage(@StringRes val title: Int, @StringRes val summary: Int) {
    DISPLAY(R.string.settings_display, R.string.settings_display_summary),
    INPUT(R.string.settings_input, R.string.settings_input_summary),
    DEVICES(R.string.settings_devices, R.string.settings_devices_summary),
    VIDEO(R.string.settings_video, R.string.settings_video_summary),
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
internal fun SettingsSheet(
    oledCare: Boolean,
    @StringRes mode: Int,
    updateAvailable: String?,
    onOpenUpdate: () -> Unit,
    onDismiss: () -> Unit,
    display: @Composable () -> Unit,
    input: @Composable () -> Unit,
    devices: @Composable () -> Unit,
    video: @Composable () -> Unit,
) {
    var page by remember { mutableStateOf<SettingsPage?>(null) }
    val sheetState = rememberModalBottomSheetState(skipPartiallyExpanded = true)
    ModalBottomSheet(
        onDismissRequest = onDismiss,
        sheetState = sheetState,
        containerColor = if (oledCare) Color.Black else MaterialTheme.colorScheme.surface,
    ) {
        Column(Modifier.fillMaxWidth().padding(horizontal = 20.dp)) {
            Row(
                Modifier.fillMaxWidth().padding(bottom = 12.dp),
                horizontalArrangement = Arrangement.spacedBy(8.dp),
                verticalAlignment = Alignment.CenterVertically,
            ) {
                if (page != null) {
                    SettingsIconButton("‹", stringResource(R.string.settings_back)) { page = null }
                }
                Column(Modifier.weight(1f)) {
                    Text(
                        stringResource(page?.title ?: R.string.settings_title),
                        style = MaterialTheme.typography.headlineSmall,
                        modifier = Modifier.semantics { heading() },
                    )
                    if (page == null) {
                        Text(
                            stringResource(mode),
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                            style = MaterialTheme.typography.bodyMedium,
                        )
                    }
                }
                SettingsIconButton("×", stringResource(R.string.settings_close), onDismiss)
            }
            key(page) {
                Column(
                    Modifier.fillMaxWidth().weight(1f, fill = false)
                        .verticalScroll(rememberScrollState()).padding(bottom = 20.dp),
                    verticalArrangement = Arrangement.spacedBy(12.dp),
                ) {
                    when (page) {
                        SettingsPage.DISPLAY -> display()
                        SettingsPage.INPUT -> input()
                        SettingsPage.DEVICES -> devices()
                        SettingsPage.VIDEO -> video()
                        null -> {
                            SettingsGroup {
                                SettingsPage.entries.forEachIndexed { index, entry ->
                                    if (index != 0) HorizontalDivider(color = MaterialTheme.colorScheme.outlineVariant)
                                    SettingsLink(
                                        stringResource(entry.title),
                                        stringResource(entry.summary),
                                    ) { page = entry }
                                }
                            }
                            if (updateAvailable != null) {
                                SettingsGroup {
                                    SettingsLink(
                                        stringResource(R.string.settings_update, updateAvailable),
                                        stringResource(R.string.settings_update_detail),
                                        onOpenUpdate,
                                    )
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

@Composable
private fun SettingsIconButton(glyph: String, label: String, onClick: () -> Unit) {
    IconButton(onClick, modifier = Modifier.semantics { contentDescription = label }) {
        Text(glyph, Modifier.clearAndSetSemantics {}, style = MaterialTheme.typography.headlineMedium)
    }
}

@Composable
internal fun SettingsGroup(title: String? = null, content: @Composable ColumnScope.() -> Unit) {
    Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
        if (title != null) {
            Text(
                title,
                modifier = Modifier.padding(start = 4.dp).semantics { heading() },
                style = MaterialTheme.typography.titleSmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
        }
        Surface(
            modifier = Modifier.fillMaxWidth(),
            shape = RoundedCornerShape(16.dp),
            color = Color.Transparent,
            border = BorderStroke(1.dp, MaterialTheme.colorScheme.outlineVariant),
        ) {
            Column(Modifier.padding(horizontal = 14.dp, vertical = 4.dp), content = content)
        }
    }
}

@Composable
internal fun SettingsLink(title: String, detail: String, onClick: () -> Unit) {
    Row(
        Modifier.fillMaxWidth().clip(RoundedCornerShape(10.dp)).clickable(role = Role.Button, onClick = onClick)
            .heightIn(min = 56.dp).padding(horizontal = 6.dp, vertical = 10.dp),
        horizontalArrangement = Arrangement.spacedBy(12.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        SettingLabel(title, detail, Modifier.weight(1f))
        Text("›", Modifier.clearAndSetSemantics {}, color = MaterialTheme.colorScheme.onSurfaceVariant,
            style = MaterialTheme.typography.headlineSmall)
    }
}

@Composable
internal fun SettingSwitch(
    title: String,
    detail: String,
    checked: Boolean,
    enabled: Boolean = true,
    onChange: (Boolean) -> Unit,
) {
    Row(
        Modifier.fillMaxWidth().clip(RoundedCornerShape(10.dp))
            .toggleable(checked, enabled = enabled, role = Role.Switch, onValueChange = onChange)
            .heightIn(min = 56.dp).padding(vertical = 10.dp),
        horizontalArrangement = Arrangement.spacedBy(16.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        SettingLabel(title, detail, Modifier.weight(1f), enabled)
        Switch(checked, onCheckedChange = null, enabled = enabled)
    }
}

@Composable
private fun SettingLabel(title: String, detail: String, modifier: Modifier = Modifier, enabled: Boolean = true) {
    Column(modifier, verticalArrangement = Arrangement.spacedBy(3.dp)) {
        Text(title, style = MaterialTheme.typography.titleSmall,
            color = MaterialTheme.colorScheme.onSurface.copy(alpha = if (enabled) 1f else 0.65f))
        SettingDetail(detail)
    }
}

@Composable
internal fun SettingDetail(detail: String, modifier: Modifier = Modifier) {
    Text(detail, modifier, style = MaterialTheme.typography.bodySmall,
        color = MaterialTheme.colorScheme.onSurfaceVariant)
}

@OptIn(ExperimentalLayoutApi::class)
@Composable
internal fun <T> SettingChoices(
    selected: T,
    options: List<Pair<T, String>>,
    enabled: Boolean = true,
    onChange: (T) -> Unit,
) {
    FlowRow(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
        options.forEach { (value, label) ->
            FilterChip(
                selected = selected == value,
                onClick = { onChange(value) },
                enabled = enabled,
                label = { Text(label) },
            )
        }
    }
}

@Composable
internal fun DisplaySettings(
    role: HostDisplayRole,
    displayRole: DisplayRoleAuthority.Presentation,
    displayRoleGrant: DisplayRoleEpoch.Grant?,
    savingDisplayRole: Boolean,
    onDisplayRoleRequest: (DisplayRoleRequest.Role) -> Unit,
    onPenOnlyChange: (Boolean) -> Unit,
    orientation: Int,
    onOrientationChange: (Int) -> Unit,
    oledCare: Boolean,
    onOledCare: (Boolean) -> Unit,
    followHostStandby: Boolean,
    onFollowHostStandbyChange: (Boolean) -> Unit,
    blankPenOnly: Boolean,
    onBlankPenOnlyChange: (Boolean) -> Unit,
) {
    val managedRole = displayRole.effective
    val canChooseGraphicsMode = role == HostDisplayRole.EXTENDED || role == HostDisplayRole.GRAPHICS
    SettingsGroup(stringResource(R.string.settings_display_mode)) {
        if (managedRole != null) {
            ManagedDisplayRoleSetting(role, managedRole, displayRole, displayRoleGrant, savingDisplayRole, onDisplayRoleRequest)
        } else {
            val description = if (role == HostDisplayRole.UNKNOWN) R.string.settings_mode_unknown
                else R.string.settings_display_role_unmanaged
            SettingDetail(stringResource(description), Modifier.padding(vertical = 10.dp))
        }
        if (canChooseGraphicsMode) {
            SettingSwitch(
                stringResource(R.string.settings_graphics_tablet),
                stringResource(R.string.settings_graphics_tablet_detail),
                role == HostDisplayRole.GRAPHICS,
                enabled = !savingDisplayRole && displayRole.pending == null,
                onChange = onPenOnlyChange,
            )
        }
    }
    SettingsGroup(stringResource(R.string.settings_orientation)) {
        SettingDetail(stringResource(R.string.settings_orientation_detail), Modifier.padding(top = 8.dp))
        SettingChoices(
            orientation,
            listOf(
                Prefs.ORIENTATION_AUTO to stringResource(R.string.settings_automatic),
                Prefs.ORIENTATION_CAMERA_UP to stringResource(R.string.settings_camera_up),
                Prefs.ORIENTATION_CAMERA_DOWN to stringResource(R.string.settings_camera_down),
            ),
            onChange = onOrientationChange,
        )
    }
    SettingsGroup(stringResource(R.string.settings_screen_protection)) {
        SettingSwitch(
            stringResource(R.string.settings_follow_host_standby),
            stringResource(R.string.settings_follow_host_standby_detail),
            followHostStandby,
            onChange = onFollowHostStandbyChange,
        )
        SettingSwitch(
            stringResource(R.string.settings_oled),
            stringResource(R.string.settings_oled_detail),
            oledCare,
            onChange = onOledCare,
        )
        if (canChooseGraphicsMode) {
            SettingSwitch(
                stringResource(R.string.settings_blank_pen),
                stringResource(R.string.settings_blank_pen_detail),
                blankPenOnly,
                onChange = onBlankPenOnlyChange,
            )
        }
    }
}

@Composable
private fun ManagedDisplayRoleSetting(
    liveRole: HostDisplayRole,
    effective: DisplayRoleRequest.Role,
    state: DisplayRoleAuthority.Presentation,
    grant: DisplayRoleEpoch.Grant?,
    saving: Boolean,
    onRequest: (DisplayRoleRequest.Role) -> Unit,
) {
    val mirror = stringResource(R.string.settings_mode_mirror)
    val extended = stringResource(R.string.settings_mode_extended)
    val selected = state.currentSelection(liveRole.managedRole(), grant)
    if (selected != null) {
        SettingChoices(
            selected = selected,
            options = listOf(DisplayRoleRequest.Role.MIRROR to mirror, DisplayRoleRequest.Role.EXTENDED to extended),
            enabled = !saving,
            onChange = onRequest,
        )
    } else {
        val active = when (liveRole) {
            HostDisplayRole.UNKNOWN -> null
            HostDisplayRole.MIRROR -> mirror
            HostDisplayRole.EXTENDED -> extended
            HostDisplayRole.GRAPHICS -> stringResource(R.string.settings_mode_graphics)
        }
        SettingDetail(if (active == null) stringResource(R.string.settings_mode_unknown)
            else stringResource(R.string.settings_display_role_active, active))
        val last = if (effective == DisplayRoleRequest.Role.MIRROR) mirror else extended
        SettingDetail(stringResource(R.string.settings_display_role_last_confirmed, last))
    }
    val pending = state.pending
    if (pending != null) {
        val requested = if (pending.role == DisplayRoleRequest.Role.MIRROR) mirror else extended
        SettingDetail(stringResource(R.string.settings_display_role_pending, requested))
    } else {
        val status = when (state.resolution?.outcome) {
            DisplayRoleAuthority.Outcome.NO_SLOT -> R.string.settings_display_role_no_slot
            DisplayRoleAuthority.Outcome.CHANGED -> R.string.settings_display_role_changed
            DisplayRoleAuthority.Outcome.UNAVAILABLE -> R.string.settings_display_role_unavailable
            else -> if (selected == null) R.string.settings_display_role_waiting else null
        }
        if (status != null) SettingDetail(stringResource(status))
    }
}

@Composable
internal fun InputSettings(
    mirror: Boolean,
    mirrorInput: Boolean,
    mirrorInputAvailable: Boolean,
    onMirrorInput: (Boolean) -> Unit,
    touchEnabled: Boolean,
    onTouchEnabled: (Boolean) -> Unit,
    touchpadMode: Boolean,
    onTouchpadMode: (Boolean) -> Unit,
    touchpadSpeed: Int,
    onTouchpadSpeed: (Int) -> Unit,
    osdInput: Int,
    onOsdInput: (Int) -> Unit,
) {
    if (mirror) {
        SettingsGroup {
            SettingSwitch(
                stringResource(R.string.settings_mirror_input),
                stringResource(if (mirrorInputAvailable) R.string.settings_mirror_input_detail
                    else R.string.settings_mirror_input_unavailable),
                mirrorInput,
                enabled = mirrorInputAvailable,
                onChange = onMirrorInput,
            )
        }
    }
    if (!mirror || mirrorInputAvailable && mirrorInput) {
        SettingsGroup(stringResource(R.string.settings_touch_and_pen)) {
            SettingSwitch(
                stringResource(R.string.settings_touch),
                stringResource(R.string.settings_touch_detail),
                touchEnabled,
                onChange = onTouchEnabled,
            )
            SettingSwitch(
                stringResource(R.string.settings_touchpad),
                stringResource(R.string.settings_touchpad_detail),
                touchpadMode,
                enabled = touchEnabled,
                onChange = onTouchpadMode,
            )
            if (touchEnabled && touchpadMode) {
                val title = stringResource(R.string.settings_touchpad_speed, touchpadSpeed)
                Text(title, style = MaterialTheme.typography.titleSmall)
                Slider(
                    value = touchpadSpeed.toFloat(),
                    onValueChange = { onTouchpadSpeed((it / 5f).roundToInt() * 5) },
                    valueRange = 25f..300f,
                    modifier = Modifier.semantics { contentDescription = title },
                )
            }
        }
        SettingsGroup(stringResource(R.string.settings_input_button)) {
            SettingDetail(stringResource(R.string.settings_input_button_detail), Modifier.padding(top = 8.dp))
            SettingChoices(
                osdInput,
                listOf(
                    Prefs.OSD_INPUT_OFF to stringResource(R.string.settings_off),
                    Prefs.OSD_INPUT_KEYBOARD to stringResource(R.string.settings_keyboard),
                    Prefs.OSD_INPUT_VOICE to stringResource(R.string.settings_voice),
                ),
                onChange = onOsdInput,
            )
        }
    }
}

@Composable
internal fun StreamSettings(
    prefs: Prefs?,
    mirror: Boolean,
    penOnly: Boolean,
    showStats: Boolean,
    onShowStats: (Boolean) -> Unit,
    onApply: (bitrateKbps: Int, fps: Int) -> Unit,
) {
    if (mirror || penOnly) {
        SettingsGroup {
            SettingDetail(
                stringResource(if (mirror) R.string.settings_video_mirror else R.string.settings_video_pen_only),
                Modifier.padding(vertical = 10.dp),
            )
        }
    } else {
        val savedBitrate = prefs?.bitrateKbps ?: Prefs.DEFAULT_BITRATE_KBPS
        val savedFps = prefs?.fps ?: Prefs.DEFAULT_FPS
        val savedChoice = prefs?.fpsChoice
        val globalAuto = prefs?.fpsGlobalAuto == true
        var bitrateMbps by remember { mutableFloatStateOf(savedBitrate / 1000f) }
        var fps by remember { mutableIntStateOf(savedChoice ?: savedFps) }
        val bitrateKbps = (bitrateMbps * 1000).roundToInt()
        SettingsGroup(stringResource(R.string.settings_video_quality)) {
            val bitrateTitle = stringResource(R.string.settings_bitrate, bitrateMbps.roundToInt())
            Text(bitrateTitle, style = MaterialTheme.typography.titleSmall, modifier = Modifier.padding(top = 8.dp))
            SettingDetail(stringResource(R.string.settings_bitrate_detail), Modifier.padding(top = 3.dp))
            Slider(
                value = bitrateMbps,
                onValueChange = { bitrateMbps = it },
                valueRange = (Prefs.MIN_BITRATE_KBPS / 1000f)..(Prefs.MAX_BITRATE_KBPS / 1000f),
                modifier = Modifier.semantics { contentDescription = bitrateTitle },
            )
            Text(stringResource(R.string.settings_frame_rate), style = MaterialTheme.typography.titleSmall)
            if (globalAuto) {
                SettingDetail(stringResource(R.string.settings_fps_global_auto, savedFps))
            } else {
                val panelFps = prefs?.panelFps ?: Prefs.DEFAULT_FPS
                val maxChoice = if (savedChoice == null) minOf(panelFps, 90) else panelFps
                val manual = (listOf(30, 60, 90, 120).filter { it <= maxChoice } +
                    listOfNotNull(savedChoice?.takeIf { it > 0 } ?: savedFps)).distinct().sorted()
                val choices = manual.map { it to stringResource(R.string.settings_fps, it) }
                val auto = if (savedChoice != null) {
                    listOf(Prefs.AUTO_FPS to stringResource(R.string.settings_fps_auto))
                } else emptyList()
                SettingChoices(fps, auto + choices) { fps = it }
            }
            Button(
                onClick = { onApply(bitrateKbps, fps) },
                modifier = Modifier.fillMaxWidth().padding(top = 6.dp),
                colors = ButtonDefaults.buttonColors(
                    containerColor = Color(0xFFC4BEFF),
                    contentColor = Color(0xFF2D275D),
                ),
            ) {
                Text(stringResource(R.string.settings_apply_video))
            }
            SettingDetail(stringResource(R.string.settings_apply_video_detail), Modifier.padding(bottom = 8.dp))
        }
    }
    SettingsGroup(stringResource(R.string.settings_diagnostics)) {
        SettingSwitch(
            stringResource(R.string.settings_stats),
            stringResource(R.string.settings_stats_detail),
            showStats,
            onChange = onShowStats,
        )
    }
}
