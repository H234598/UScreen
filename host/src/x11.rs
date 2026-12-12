//! X11 sessions that are not Plasma — Cinnamon, XFCE, MATE, i3, GNOME on
//! Xorg: switch the virtual output on with `xrandr` and map the tablet's
//! devices to it through XInput.
//!
//! Plasma has its own path (KWin over D-Bus) and is left to it, also on X11.
//! Under Wayland `xrandr` only shows an emulation, so this is for real X
//! sessions only.
//!
//! The pointer device is mapped too, unlike on KWin: XInput mapping works on
//! any absolute device, so the cursor parked where the pen was lifted needs
//! no desktop-wide conversion here.

use std::sync::{Arc, Mutex, Weak, atomic::{AtomicBool, Ordering}};
use tracing::{info, warn};
use x11rb::protocol::randr::{GetCrtcInfoReply, Rotation};

mod cinnamon;
mod restart_layout;
// Used by the ADB role transaction when that path is enabled.
#[allow(dead_code)]
pub(crate) mod role_output;
pub mod text_input;

// All tablet sessions share one RandR screen, including its framebuffer.
// Take a fresh snapshot under the same lock used to apply each change.
static LAYOUT_CHANGE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static LAYOUT_CLOSING: AtomicBool = AtomicBool::new(false);

// Card ownership lasts only while this exact child is alive.
static CAPTURE_HELPERS: Mutex<Vec<(u32, u32, u64)>> = Mutex::new(Vec::new());
// A request only stays eligible while its enable task holds these targets.
static PENDING_ENABLE: Mutex<Vec<Weak<[Target]>>> = Mutex::new(Vec::new());

struct Changes {
    output: tokio::sync::watch::Receiver<()>,
    device: Option<tokio::sync::watch::Receiver<()>>,
}

fn changes() -> Option<&'static Changes> {
    use std::os::fd::{AsFd, OwnedFd};
    use tokio::io::{Interest, unix::{AsyncFd, AsyncFdReadyGuard}};
    use x11rb::connection::Connection;
    use x11rb::protocol::{
        randr::{ConnectionExt as _, NotifyMask},
        xinput::{ConnectionExt as _, DeviceType, EventMask, HierarchyMask, XIEventMask},
        Event,
    };
    static CHANGES: std::sync::OnceLock<Option<Changes>> = std::sync::OnceLock::new();
    if !active() { return None; }
    CHANGES.get_or_init(|| {
        let (conn, screen) = x11rb::connect(None).ok()?;
        let root = conn.setup().roots[screen].root;
        conn.randr_select_input(root, NotifyMask::SCREEN_CHANGE | NotifyMask::CRTC_CHANGE | NotifyMask::OUTPUT_CHANGE)
            .ok()?.check().ok()?;
        let watch_devices = conn.xinput_xi_query_version(2, 0).ok().and_then(|c| c.reply().ok()).is_some()
            && conn.xinput_xi_select_events(
                root, &[EventMask { deviceid: 0, mask: vec![XIEventMask::HIERARCHY] }],
            ).ok().and_then(|c| c.check().ok()).is_some();
        if !watch_devices {
            warn!("XInput2 hierarchy events are unavailable for late stylus mapping");
        }
        let fd = conn.stream().as_fd().try_clone_to_owned().ok()?;
        let socket = AsyncFd::with_interest(fd, Interest::READABLE).ok()?;
        let (out_tx, output) = tokio::sync::watch::channel(());
        let (device_tx, device) = tokio::sync::watch::channel(());
        tokio::spawn(async move {
            let mut last_layout = None;
            let mut readable: Option<AsyncFdReadyGuard<'_, OwnedFd>> = None;
            loop {
                let mut changed = false;
                let mut device_added = false;
                // Start by draining events buffered during subscription setup.
                loop {
                    match conn.poll_for_event() {
                        Ok(Some(Event::RandrNotify(_) | Event::RandrScreenChangeNotify(_))) => changed = true,
                        Ok(Some(Event::XinputHierarchy(event))) => {
                            let added = HierarchyMask::SLAVE_ADDED | HierarchyMask::SLAVE_ATTACHED | HierarchyMask::DEVICE_ENABLED;
                            device_added |= event.infos.iter().any(|info| {
                                info.type_ == DeviceType::SLAVE_POINTER && u32::from(info.flags & added) != 0
                            });
                        }
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(error) => { warn!("X11 monitor subscription ended: {}", error); return; }
                    }
                }
                if let Some(mut ready) = readable.take() { ready.clear_ready(); }
                if device_added { device_tx.send_replace(()); }
                if changed {
                    // Keep the full current output, including the screen size
                    // and rotation, which also affect input mapping.
                    let layout = match run("xrandr", &["--current", "--prop"]).await {
                        Some((true, text)) if !parse_outputs(&text).is_empty() => Some(text),
                        _ => None,
                    };
                    if layout.is_none() || layout != last_layout {
                        out_tx.send_replace(());
                    }
                    last_layout = layout;
                }
                match socket.readable().await {
                    Ok(ready) => readable = Some(ready),
                    Err(error) => { warn!("X11 monitor subscription ended: {}", error); return; }
                }
            }
        });
        Some(Changes { output, device: watch_devices.then_some(device) })
    }).as_ref()
}

/// Notify input listeners when RandR reports a changed layout.
pub fn output_changes() -> Option<tokio::sync::watch::Receiver<()>> {
    changes().map(|watches| {
        let mut rx = watches.output.clone();
        rx.borrow_and_update();
        rx
    })
}

/// Notify input listeners when Xorg creates or enables a slave pointer.
pub fn device_changes() -> Option<tokio::sync::watch::Receiver<()>> {
    let mut rx = changes()?.device.clone()?;
    rx.borrow_and_update();
    Some(rx)
}

fn command_exists(name: &str) -> bool {
    std::env::var("PATH")
        .unwrap_or_default()
        .split(':')
        .any(|d| std::path::Path::new(d).join(name).exists())
}

pub fn active() -> bool {
    let session = std::env::var("XDG_SESSION_TYPE").unwrap_or_default();
    let desktop = std::env::var("XDG_CURRENT_DESKTOP").unwrap_or_default().to_uppercase();
    session == "x11"
        && !desktop.contains("KDE")
        && std::env::var_os("DISPLAY").is_some()
        && command_exists("xrandr")
        && command_exists("xinput")
}

// X11 window classes for terminals whose default clipboard shortcut is
// Ctrl+Shift+V. A program can use its executable name or its application ID.
const SHIFT_PASTE_CLASSES: &[&[u8]] = &[
    b"Alacritty", b"org.alacritty.Alacritty",
    b"Ghostty", b"com.mitchellh.ghostty",
    b"kgx", b"org.gnome.Console",
    b"Gnome-terminal", b"org.gnome.Terminal",
    b"kitty",
    b"konsole", b"org.kde.konsole",
    b"Lxterminal",
    b"Mate-terminal", b"org.mate.Terminal",
    b"Ptyxis", b"app.devsuite.Ptyxis", b"org.gnome.Ptyxis",
    b"qterminal", b"org.lxqt.qterminal",
    b"st", b"st-256color",
    b"Terminator",
    b"Tilix", b"com.gexperts.Tilix",
    b"wezterm", b"org.wezfurlong.wezterm",
    b"Xfce4-terminal", b"org.xfce.Terminal",
];

/// The focused X11 window and whether its clipboard shortcut uses Shift.
pub fn focused_paste_window() -> Option<(u32, bool)> {
    use x11rb::connection::Connection;
    use x11rb::protocol::xproto::{AtomEnum, ConnectionExt};

    let (conn, screen) = x11rb::connect(None).ok()?;
    let root = conn.setup().roots[screen].root;
    let active = conn.intern_atom(true, b"_NET_ACTIVE_WINDOW").ok()?.reply().ok()?.atom;
    let window = if active != 0 {
        conn.get_property(false, root, active, AtomEnum::WINDOW, 0, 1)
            .ok()?.reply().ok()?.value32().and_then(|mut values| values.next())
            .filter(|&window| window != 0)
    } else {
        None
    };
    let window = match window {
        Some(window) => window,
        None => conn.get_input_focus().ok()?.reply().ok()?.focus,
    };
    let class = conn.get_property(false, window, AtomEnum::WM_CLASS, AtomEnum::STRING, 0, 64)
        .ok()?.reply().ok()?;
    Some((window, uses_shift_paste(&class.value)))
}

fn uses_shift_paste(property: &[u8]) -> bool {
    // WM_CLASS contains an instance name followed by the application class.
    // Match the class only, since launchers can choose an arbitrary instance.
    property.split(|&byte| byte == 0).nth(1).is_some_and(|class| {
        SHIFT_PASTE_CLASSES.iter().any(|known| class.eq_ignore_ascii_case(known))
    })
}

async fn run(program: &str, args: &[&str]) -> Option<(bool, String)> {
    let out = tokio::process::Command::new(program)
        .args(args)
        .kill_on_drop(true)
        .output()
        .await
        .ok()?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    Some((out.status.success(), text))
}

#[derive(Debug, Clone, PartialEq)]
pub struct Output {
    pub name: String,
    pub connected: bool,
    /// Width, height, x, y reported by RandR, including stale CRTC geometry.
    pub geometry: Option<(i64, i64, i64, i64)>,
    pub primary: bool,
    /// The output's EDID as `xrandr --prop` prints it; empty if it has none.
    pub edid: Vec<u8>,
}

impl Output {
    fn visible_geometry(&self) -> Option<(i64, i64, i64, i64)> {
        self.geometry.filter(|_| self.connected)
    }
}

/// One of our virtual outputs, as the kernel knows it.
#[derive(Clone)]
struct Target {
    name: String,
    edid: Vec<u8>,
}

fn targets_for(names: &[String]) -> Vec<Target> {
    crate::vdisplay::evdi_connectors()
        .into_iter()
        .filter(|c| names.contains(&c.name))
        .map(|c| Target { name: c.name, edid: c.edid })
        .collect()
}

/// Whether the X output `o` is one of `targets`.
///
/// Xorg does not call an EVDI output by its kernel name: an output of a
/// secondary GPU gets a suffix, so `DVI-I-1` in sysfs shows up as `DVI-I-1-1`
/// in xrandr. Match that connector name and, when present, its EDID: two
/// identical tablets can have identical EDIDs. The EDID also keeps a real DVI
/// monitor called `DVI-I-1` from being taken for our suffixed output.
fn is_ours(o: &Output, targets: &[Target]) -> bool {
    targets.iter().any(|t| {
        if !o.edid.is_empty() && !t.edid.is_empty() && o.edid != t.edid {
            return false;
        }
        o.name == t.name
            || o.name
                .strip_prefix(t.name.as_str())
                .and_then(|r| r.strip_prefix('-'))
                .is_some_and(|d| !d.is_empty() && d.bytes().all(|c| c.is_ascii_digit()))
    })
}

fn helper_start_tick(pid: u32, owner: u32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut fields = stat.rsplit_once(") ")?.1.split_whitespace();
    let state = fields.next()?;
    let parent: u32 = fields.next()?.parse().ok()?;
    if matches!(state, "Z" | "X") || parent != owner {
        return None;
    }
    fields.nth(17)?.parse().ok()
}

pub(crate) fn record_capture_helper(card: u32, pid: u32) {
    if let Some(start) = helper_start_tick(pid, std::process::id()) {
        let mut helpers = CAPTURE_HELPERS.lock().unwrap();
        helpers.retain(|(previous, _, _)| *previous != card);
        helpers.push((card, pid, start));
    }
}

fn shutdown_outputs<'a>(all: &'a [Output], targets: &[Target]) -> Option<Vec<&'a str>> {
    let mut names = Vec::new();
    for target in targets {
        let mut matches = all.iter().filter(|output| {
            output.connected && output.geometry.is_some() && !target.edid.is_empty()
                && output.edid == target.edid && is_ours(output, std::slice::from_ref(target))
        });
        if let Some(output) = matches.next() {
            if matches.next().is_some() {
                return None;
            }
            names.push(output.name.as_str());
        }
    }
    // Let the compositor handle shutdown itself when the tablet is the only
    // visible output. Never actively blank the last output in the batch.
    (!names.is_empty() && all.iter().any(|o| o.geometry.is_some() && !names.contains(&o.name.as_str())))
        .then_some(names)
}

pub(crate) async fn prepare_daemon_shutdown(restart_layout: Option<tokio::task::JoinHandle<()>>) {
    LAYOUT_CLOSING.store(true, Ordering::Release);
    if let Some(handle) = restart_layout {
        // A granted transaction must finish its rollback while it still owns
        // the live EVDI helpers. Only ordinary quiescing is time-bounded.
        let _ = handle.await;
    }
    let helpers = CAPTURE_HELPERS.lock().unwrap().clone();
    if helpers.is_empty() {
        return;
    }
    let result = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let _change = LAYOUT_CHANGE.lock().await;
        // A separate connection in a kill-on-drop subprocess bounds the
        // server grab even when Xorg never answers a synchronous X11 request.
        // /proc/self/exe remains valid when replacing the daemon's RPM.
        let mut command = tokio::process::Command::new("/proc/self/exe");
        command.arg("x11-quiesce")
            .arg(serde_json::to_string(&helpers).expect("integer helper identities serialize"));
        if let Some(job) = restart_layout::systemd_job("restart").await {
            command.arg(serde_json::to_string(&job).expect("restart job serializes"));
        }
        command.kill_on_drop(true).output().await
    }).await;
    match result {
        Ok(Ok(output)) if output.status.success() => {
            let names = String::from_utf8_lossy(&output.stdout);
            if !names.trim().is_empty() {
                info!("Disabled X11 outputs {} together without changing the framebuffer", names.trim());
            }
        }
        Ok(Ok(output)) => warn!("Could not disable X11 capture outputs together: {}",
            String::from_utf8_lossy(&output.stderr).trim()),
        Ok(Err(error)) => warn!("Could not start X11 display shutdown helper: {error}"),
        Err(_) => warn!("X11 layout is still changing; continuing capture cleanup"),
    }
}

enum CapturePurpose { Quiesce, Restore }

fn owned_capture_targets(encoded_helpers: &str, purpose: CapturePurpose) -> anyhow::Result<Vec<Target>> {
    let helpers: Vec<(u32, u32, u64)> = serde_json::from_str(encoded_helpers)?;
    let owner = unsafe { libc::getppid() } as u32;
    Ok(select_owned_capture_targets(&helpers, owner, crate::vdisplay::evdi_connectors(), purpose))
}

fn select_owned_capture_targets(helpers: &[(u32, u32, u64)], owner: u32,
    connectors: Vec<crate::vdisplay::EvdiConnector>, purpose: CapturePurpose,
) -> Vec<Target> {
    connectors.into_iter()
        // RandR can still show the last EDID and mode after the kernel
        // disconnected a tablet whose helper has not exited yet.
        .filter(|connector| connector.connected || matches!(purpose, CapturePurpose::Quiesce))
        .filter(|connector| helpers.iter().any(|&(card, pid, start)| {
            card == connector.card && helper_start_tick(pid, owner) == Some(start)
        }))
        .map(|connector| Target { name: connector.name, edid: connector.edid })
        .collect()
}

pub(crate) fn quiesce_in_child(encoded_helpers: &str, restart: Option<&str>) -> anyhow::Result<()> {
    let targets = owned_capture_targets(encoded_helpers, CapturePurpose::Quiesce)?;
    if !targets.is_empty() {
        let restart = restart.and_then(|job| restart_layout::BeforeStop::read(job).ok());
        disable_owned_crtcs(&targets, restart)?;
    }
    Ok(())
}

fn disable_owned_crtcs(targets: &[Target], restart: Option<restart_layout::BeforeStop>) -> anyhow::Result<()> {
    use x11rb::connection::Connection;
    use x11rb::protocol::randr::{self, ConnectionExt as _};
    use x11rb::protocol::xproto::{AtomEnum, ConnectionExt as _};

    let (conn, screen) = x11rb::connect(None)?;
    let root = conn.setup().roots[screen].root;
    let edid = conn.intern_atom(true, b"EDID")?.reply()?.atom;
    if edid == x11rb::NONE {
        return Ok(());
    }
    // Hold the server only for the local queries and CRTC changes below.
    // The connection's drop also releases the grab on every error path.
    conn.grab_server()?.check()?;
    let resources = conn.randr_get_screen_resources_current(root)?.reply()?;
    let mut active = Vec::new();
    let mut crtcs = Vec::new();
    for output in resources.outputs {
        let info = conn.randr_get_output_info(output, resources.config_timestamp)?.reply()?;
        if info.crtc == x11rb::NONE || info.connection != randr::Connection::CONNECTED {
            continue;
        }
        let crtc = conn.randr_get_crtc_info(info.crtc, resources.config_timestamp)?.reply()?;
        anyhow::ensure!(crtc.status == randr::SetConfig::SUCCESS && crtc.mode != x11rb::NONE
            && crtc.outputs.contains(&output), "Could not verify RandR output {output:#x}");
        let reply = conn.randr_get_output_property(output, edid, AtomEnum::INTEGER,
            0, 256, false, false)?.reply()?;
        let property = if reply.format == 8 && reply.bytes_after == 0 { reply.data } else { Vec::new() };
        active.push(Output {
            name: String::from_utf8_lossy(&info.name).into_owned(),
            connected: true,
            geometry: Some((crtc.width.into(), crtc.height.into(), crtc.x.into(), crtc.y.into())),
            primary: false,
            edid: property,
        });
        crtcs.push((output, info.crtc, crtc.outputs));
    }
    let Some(names) = shutdown_outputs(&active, targets) else { return Ok(()) };
    let indices: Vec<_> = active.iter().enumerate().filter_map(|(index, output)|
        names.contains(&output.name.as_str()).then_some(index)).collect();
    let outputs_only = |output| indices.iter().any(|&i| crtcs[i].0 == output);
    if !indices.iter().all(|&i| crtcs[i].2.iter().copied().all(outputs_only)) {
        return Ok(()); // A cloned physical output shares one of these CRTCs.
    }
    if let Some(restart) = restart {
        if let Err(error) = restart.capture(&conn, screen, &names) {
            tracing::debug!(%error, "No verified Cinnamon layout to retain across restart");
        }
    }

    let mut pending = std::collections::BTreeSet::new();
    for &index in &indices {
        pending.insert(crtcs[index].1);
    }
    // Do not call SetScreenSize or touch any remaining CRTC. xrandr
    // normalizes the remaining outputs' positions even with --fb set.
    let mut config_time = resources.config_timestamp;
    for crtc in pending {
        let reply = conn.randr_set_crtc_config(crtc, x11rb::CURRENT_TIME, config_time,
            0, 0, x11rb::NONE, Rotation::ROTATE0, &[])?.reply()?;
        anyhow::ensure!(reply.status == randr::SetConfig::SUCCESS,
            "RandR could not disable CRTC {crtc:#x} ({:?})", reply.status);
        config_time = conn.randr_get_screen_resources_current(root)?.reply()?.config_timestamp;
    }
    conn.ungrab_server()?.check()?;
    println!("{}", names.join(", "));
    Ok(())
}

pub(crate) fn check_saved_restart_layout() -> anyhow::Result<()> {
    let outputs = restart_layout::check_saved_layout()?;
    println!("Saved Cinnamon layout matches {outputs} active X11 outputs.");
    Ok(())
}

pub(crate) async fn restart_pre(job: Option<&str>) -> anyhow::Result<()> {
    if let Some(job) = job {
        return restart_layout::claim(serde_json::from_str(job)?);
    }
    let Some(job) = restart_layout::systemd_job("start").await else { return Ok(()) };
    let status = tokio::time::timeout(std::time::Duration::from_secs(1),
        tokio::process::Command::new("/proc/self/exe").arg("x11-restart-pre")
            .arg(serde_json::to_string(&job)?).kill_on_drop(true).status()).await??;
    anyhow::ensure!(status.success(), "Could not claim the Cinnamon restart layout");
    Ok(())
}

pub(crate) fn restore_restart_in_child(helpers: &str, claim: [u8; 32]) -> anyhow::Result<()> {
    use std::io::{Read, Write};
    let authorize = || -> anyhow::Result<()> {
        println!("ready");
        std::io::stdout().flush()?;
        let mut permit = [0];
        std::io::stdin().read_exact(&mut permit)?;
        anyhow::ensure!(permit == [b'Y'], "Cinnamon restore was not authorized by the daemon");
        Ok(())
    };
    match restart_layout::restore(claim, || owned_capture_targets(helpers, CapturePurpose::Restore), authorize)? {
        restart_layout::Outcome::Done => println!("restored"),
        restart_layout::Outcome::Pending => println!("pending"),
        restart_layout::Outcome::Changed => println!("changed"),
    }
    Ok(())
}

pub(crate) fn restore_restart_hint_in_child(helpers: &str, claim: &str, target: &str) -> anyhow::Result<()> {
    use std::io::{Read, Write};
    let claim: [u8; 32] = serde_json::from_str(claim)?;
    let (name, edid): (String, Vec<u8>) = serde_json::from_str(target)?;
    if restart_layout::claimed_hint_for(&name, &edid)? != Some(claim) {
        println!("changed");
        return Ok(());
    }
    let target = Target { name, edid };
    let output = Output {
        name: target.name.clone(), connected: true, geometry: None, primary: false,
        edid: target.edid.clone(),
    };
    let owned = owned_capture_targets(helpers, CapturePurpose::Restore)?;
    if !owned.iter().any(|owner| owner.edid == output.edid
        && is_ours(&output, std::slice::from_ref(owner)))
    {
        println!("changed");
        return Ok(());
    }
    let verify_owner = || -> anyhow::Result<()> {
        let current = owned_capture_targets(helpers, CapturePurpose::Restore)?;
        anyhow::ensure!(current.iter().any(|owner| owner.edid == output.edid
            && is_ours(&output, std::slice::from_ref(owner))),
            "EVDI helper ownership changed during restart position activation");
        Ok(())
    };
    let authorize = || -> anyhow::Result<()> {
        println!("ready");
        std::io::stdout().flush()?;
        let mut permit = [0];
        std::io::stdin().read_exact(&mut permit)?;
        anyhow::ensure!(permit == [b'Y'], "Restart position activation was not authorized by the daemon");
        Ok(())
    };
    if restart_layout::try_activate_hint(&target, &owned, claim, verify_owner, authorize)? {
        println!("restored");
    } else {
        println!("changed");
    }
    Ok(())
}

async fn activate_restart_hint(name: &str, edid: &[u8]) -> anyhow::Result<bool> {
    use std::{process::Stdio, time::Duration};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let Some(claim) = restart_layout::claimed_hint_for(name, edid)? else { return Ok(false) };
    let helpers = CAPTURE_HELPERS.lock().unwrap().clone();
    if helpers.is_empty() {
        return Ok(false);
    }
    let target = serde_json::to_string(&(name, edid))?;
    let mut command = tokio::process::Command::new("/proc/self/exe");
    command.arg("x11-restart-hint")
        .arg(serde_json::to_string(&helpers)?)
        .arg(serde_json::to_string(&claim)?)
        .arg(target)
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit())
        .kill_on_drop(true);
    let mut child = command.spawn()?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let mut stdout = BufReader::new(child.stdout.take().expect("piped restart hint readiness"));
    let mut status = String::new();
    let prepared = tokio::time::timeout_at(deadline, stdout.read_line(&mut status)).await;
    let permitted = matches!(&prepared, Ok(Ok(_))) && status == "ready\n"
        && !LAYOUT_CLOSING.load(Ordering::Acquire)
        && CAPTURE_HELPERS.lock().unwrap().as_slice() == helpers.as_slice()
        && restart_layout::claimed_hint_for(name, edid)? == Some(claim);
    if !permitted {
        let _ = child.kill().await;
        let _ = child.wait().await;
        if matches!(&prepared, Err(_)) {
            anyhow::bail!("Restart position helper exceeded its one-second preparation bound");
        }
        return Ok(false);
    }
    let mut stdin = child.stdin.take().expect("piped restart hint permit");
    if !matches!(tokio::time::timeout_at(deadline, stdin.write_all(b"Y")).await, Ok(Ok(()))) {
        let _ = child.kill().await;
        let _ = child.wait().await;
        anyhow::bail!("Could not authorize restart position helper within one second");
    }
    drop(stdin);
    status.clear();
    let completed = tokio::time::timeout_at(deadline, stdout.read_line(&mut status)).await;
    if !matches!(completed, Ok(Ok(_))) {
        let _ = child.kill().await;
        let _ = child.wait().await;
        anyhow::bail!("Restart position helper exceeded its one-second apply bound");
    }
    match status.as_str() {
        "restored\n" => {
            match tokio::time::timeout_at(deadline, child.wait()).await {
                Ok(Ok(exit)) if exit.success() => Ok(true),
                Ok(Ok(exit)) => anyhow::bail!("Restart position helper exited with {exit}"),
                Ok(Err(error)) => Err(error.into()),
                Err(_) => {
                    let _ = child.kill().await;
                    anyhow::bail!("Restart position helper did not exit within one second")
                }
            }
        }
        "changed\n" => {
            let _ = tokio::time::timeout_at(deadline, child.wait()).await;
            Ok(false)
        }
        other => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            anyhow::bail!("Restart position helper returned unexpected status {other:?}")
        }
    }
}

pub(crate) async fn restore_restart_layout(admission: crate::admission::Admission) {
    use std::{process::Stdio, time::Duration};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    if !cinnamon::active() {
        return;
    }
    let mut original_claim = None;
    loop {
        let _change = LAYOUT_CHANGE.lock().await;
        if LAYOUT_CLOSING.load(Ordering::Acquire) {
            return;
        }
        let Ok(Some(claim)) = restart_layout::claimed_snapshot() else { return };
        if original_claim.is_some_and(|original| original != claim) {
            return;
        }
        original_claim = Some(claim);
        // Reload drains admitted operations before it enumerates children.
        // Keep this lease until the child is reaped, and release it before retrying.
        let Some(activity) = admission.enter().await else { return };
        let paused = admission.subscribe();
        let helpers = CAPTURE_HELPERS.lock().unwrap().clone();
        let Ok(mut child) = tokio::process::Command::new("/proc/self/exe")
            .arg("x11-restart-restore")
            .arg(serde_json::to_string(&helpers).expect("integer helper identities serialize"))
            .arg(serde_json::to_string(&claim).expect("claim digest serializes"))
            .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit()).spawn()
        else { return };
        let prepare_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut stdout = BufReader::new(child.stdout.take().expect("piped restart check output"));
        let mut status = String::new();
        let prepared = tokio::time::timeout_at(prepare_deadline, stdout.read_line(&mut status)).await;
        let retry = if matches!(prepared, Ok(Ok(_))) {
            let mut stdin = child.stdin.take().expect("piped restart permit input");
            let permitted = status == "ready\n" && !*paused.borrow()
                && LAYOUT_CLOSING.compare_exchange(false, false, Ordering::AcqRel, Ordering::Acquire).is_ok();
            if permitted && stdin.write_all(b"Y").await.is_ok() {
                // After the permit the child may be moving CRTCs. Wait through its
                // rollback even during shutdown instead of killing a partial apply.
                drop(stdin);
                status.clear();
                let read = stdout.read_line(&mut status).await;
                let exit = child.wait().await;
                match (read.is_ok() && exit.as_ref().is_ok_and(|status| status.success()), status.as_str()) {
                    (true, "restored\n") => info!("Restored the Cinnamon layout from the same UScreen restart"),
                    (true, "changed\n") => warn!("Cinnamon restart layout changed after the permit"),
                    _ => warn!(?exit, "Cinnamon layout restore failed after the permit"),
                }
                return;
            }
            drop(stdin);
            match tokio::time::timeout_at(prepare_deadline, child.wait()).await {
                Ok(Ok(exit)) if exit.success() => {
                    if status == "changed\n" {
                        info!("Cinnamon restart layout changed before the permit");
                    }
                    status == "pending\n"
                }
                Ok(Ok(exit)) if status.is_empty() => {
                    tracing::debug!(%exit, "Cinnamon layout preparation exited before sending a result");
                    true
                }
                Ok(_) => false,
                Err(_) => {
                    let reaped = child.kill().await.is_ok();
                    reaped && matches!(status.as_str(), "" | "pending\n")
                }
            }
        } else {
            warn!(result = ?prepared, "Cinnamon layout preparation did not return a result before the permit");
            child.kill().await.is_ok()
        };
        if !retry { return; }
        drop(activity);
        drop(_change);
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// `1920x1080+0+0` → (1920, 1080, 0, 0).
fn parse_geometry(token: &str) -> Option<(i64, i64, i64, i64)> {
    let (size, rest) = token.split_once('+')?;
    let (w, h) = size.split_once('x')?;
    let (x, y) = rest.split_once('+')?;
    Some((w.parse().ok()?, h.parse().ok()?, x.parse().ok()?, y.parse().ok()?))
}

fn hex_bytes(s: &str) -> Option<Vec<u8>> {
    if s.is_empty() || !s.len().is_multiple_of(2) || !s.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok()).collect()
}

fn parse_outputs(text: &str) -> Vec<Output> {
    let mut outs: Vec<Output> = Vec::new();
    let mut in_edid = false;
    for line in text.lines() {
        // Mode and property lines are indented; output lines start at column 0.
        if line.starts_with(char::is_whitespace) {
            let t = line.trim();
            if t == "EDID:" {
                in_edid = true;
            } else if in_edid {
                match (hex_bytes(t), outs.last_mut()) {
                    (Some(b), Some(o)) => o.edid.extend(b),
                    _ => in_edid = false,
                }
            }
            continue;
        }
        in_edid = false;
        if line.starts_with("Screen") {
            continue;
        }
        let mut t = line.split_whitespace();
        let (Some(name), Some(state)) = (t.next(), t.next()) else { continue };
        if state != "connected" && state != "disconnected" {
            continue;
        }
        let rest: Vec<&str> = t.collect();
        outs.push(Output {
            name: name.to_string(),
            connected: state == "connected",
            geometry: rest.iter().take(2).find_map(|x| parse_geometry(x)),
            primary: rest.first() == Some(&"primary"),
            edid: Vec::new(),
        });
    }
    outs
}

async fn current_outputs(targets: &[Target], ready: impl Fn(&[Output]) -> bool) -> Option<Vec<Output>> {
    let (true, text) = run("xrandr", &["--current", "--prop"]).await? else { return None };
    let all = parse_outputs(&text);
    // A matching name without its expected EDID can be a different
    // connector. Ask RandR to probe before relying on that snapshot.
    let ambiguous = all.iter().any(|o| {
        (o.connected || o.geometry.is_some()) && o.edid.is_empty()
            && targets.iter().any(|t| !t.edid.is_empty() && is_ours(o, std::slice::from_ref(t)))
    });
    (!ambiguous && ready(&all)).then_some(all)
}

async fn probe_outputs() -> Option<Vec<Output>> {
    let (ok, text) = run("xrandr", &["--prop"]).await?;
    ok.then(|| parse_outputs(&text))
}

async fn outputs(targets: &[Target], ready: impl Fn(&[Output]) -> bool) -> Option<Vec<Output>> {
    match current_outputs(targets, ready).await {
        Some(all) => Some(all),
        None => probe_outputs().await,
    }
}

/// Restore a saved Cinnamon position or enable the output on the requested side.
pub async fn enable_output(
    names: &[String],
    position: crate::config::Position,
    assigned: tokio::sync::watch::Receiver<Vec<u32>>,
) {
    const ENABLE_ATTEMPTS: usize = 15;
    let targets: Arc<[Target]> = targets_for(names).into();
    let matches = |o: &Output| o.connected && is_ours(o, &targets);
    let saved = cinnamon::saved_layout().await;
    if saved.is_some() {
        let mut pending = PENDING_ENABLE.lock().unwrap();
        pending.retain(|entry| entry.strong_count() > 0);
        pending.push(Arc::downgrade(&targets));
    }
    let mut restoring = false;
    let mut tried_edge = false;
    let mut batch = true;
    for attempt in 0..ENABLE_ATTEMPTS {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        let _change = LAYOUT_CHANGE.lock().await;
        if LAYOUT_CLOSING.load(Ordering::Acquire) {
            return;
        }
        let Some(mut all) = outputs(&targets, |all| all.iter().any(matches)).await else { continue };
        let Some(mine) = all.iter().find(|o| matches(o)) else {
            continue;
        };
        let native_layout = saved.as_ref().is_some_and(|layout| {
            cinnamon::uses_native_layout(layout, &all, mine, &assigned.borrow())
        });
        if native_layout {
            if mine.geometry.is_some() {
                return;
            }
            if attempt + 1 < ENABLE_ATTEMPTS {
                continue;
            }
        }
        let projectable = saved.as_ref().filter(|_| !native_layout);
        if let Some(layout) = projectable.filter(|_| {
            batch && mine.geometry.is_none() && attempt + 1 < ENABLE_ATTEMPTS
        }) {
            // Only enable outputs that have their own live activation request.
            // Assigned slots can also include tablets that have yet to start capture.
            let positions = {
                let pending: Vec<_> = PENDING_ENABLE.lock().unwrap().iter().filter_map(Weak::upgrade).collect();
                let ready = |output: &Output| output.connected && output.geometry.is_none()
                    && pending.iter().any(|targets| is_ours(output, targets));
                cinnamon::exact_positions(layout, &all, ready, &assigned.borrow())
            };
            if let Some(positions) = positions.filter(|positions| {
                positions.iter().filter(|(output, _)| output.geometry.is_none()).count() > 1
            }) {
                batch = apply_tablet_positions(&positions).await;
                restoring |= batch;
                // Refresh the RandR snapshot even if a command failed after
                // applying part of the batch. Retry through the single-output path.
                continue;
            }
        }
        let exact = projectable.and_then(|layout| {
            cinnamon::exact_positions(layout, &all, |output| output.name == mine.name, &assigned.borrow())
        });
        if let Some(positions) = exact {
            if positions.iter().all(|(output, placement)| output.geometry == Some(placement.geometry)) {
                if restoring {
                    info!("Restored saved Cinnamon layout for assigned tablets");
                }
                return;
            }
            restoring |= apply_tablet_positions(&positions).await;
            continue;
        }
        if let Some(placement) = projectable.and_then(|layout| cinnamon::saved_position(layout, &all, mine)) {
            if mine.geometry == Some(placement.geometry) {
                if restoring {
                    info!("Restored saved Cinnamon position for {}", mine.name);
                }
                return;
            }
            if apply_tablet_positions(&[(mine, placement)]).await {
                // Verify the position against the fresh layout after any
                // RandR origin shift.
                restoring = true;
                continue;
            }
            // RandR may have applied part of a failed change. Read its state
            // again before deciding whether to use the usual placement.
            let Some(current) = outputs(&targets, |all| all.iter().any(matches)).await else { return };
            all = current;
        }
        let Some(mine) = all.iter().find(|o| matches(o)) else { continue };
        if mine.geometry.is_none() {
            match activate_restart_hint(&mine.name, &mine.edid).await {
                Ok(true) => {
                    info!("Restored the captured restart position for {}", mine.name);
                    return;
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::debug!(%error, "The restart position hint is no longer safe");
                    let Some(current) = outputs(&targets, |all| all.iter().any(matches)).await else { return };
                    if current.iter().find(|output| matches(output)).is_some_and(|output| output.geometry.is_some()) {
                        return;
                    }
                    all = current;
                }
            }
        }
        if LAYOUT_CLOSING.load(Ordering::Acquire) {
            return;
        }
        if let Some(mine) = all.iter().find(|o| matches(o)) {
            if !tried_edge {
                enable_at_edge(&all, mine, &targets, position).await;
                tried_edge = true;
            }
            // The current layout can still be settling after a hotplug.
            // Let a known tablet start at the edge, then retry its saved position.
            if saved.as_ref().is_some_and(|layout| cinnamon::has_saved_tablet(layout, mine)) {
                continue;
            }
        }
        return;
    }
    if restoring {
        warn!("The Cinnamon position did not settle within 3s");
    } else if !tried_edge {
        warn!("The EVDI output did not appear in `xrandr --prop` within 3s");
    }
}

fn root_resize_has_valid_mm() -> Option<bool> {
    use x11rb::connection::Connection;
    use x11rb::protocol::randr::ConnectionExt;

    let (connection, index) = x11rb::connect(None).ok()?;
    let root = connection.setup().roots.get(index)?;
    let range = connection.randr_get_screen_size_range(root.root).ok()?.reply().ok()?;
    Some(resize_has_valid_mm(root.height_in_pixels,
        (root.width_in_millimeters, root.height_in_millimeters),
        (range.min_width, range.min_height)))
}

fn resize_has_valid_mm(height_px: u16, (width_mm, height_mm): (u16, u16), minimum_px: (u16, u16)) -> bool {
    // xrandr preserves vertical DPI and truncates the resulting millimeters.
    // The RandR minimum bounds both dimensions even with transforms or panning.
    height_px > 0 && width_mm > 0 && height_mm > 0
        && u32::from(minimum_px.0.min(minimum_px.1)) * u32::from(height_mm) > u32::from(height_px)
}

async fn run_layout_xrandr(mut args: Vec<&str>) -> Option<(bool, String)> {
    let valid = tokio::task::spawn_blocking(root_resize_has_valid_mm).await.ok().flatten();
    if valid != Some(true) {
        // A zero-millimeter request aborts xrandr after it may already have
        // changed CRTCs. Use the Xorg default DPI when the current size is unsafe.
        args.extend(["--dpi", "96"]);
    }
    run("xrandr", &args).await
}

async fn apply_saved_xrandr(args: Vec<&str>) -> bool {
    match run_layout_xrandr(args).await {
        Some((true, _)) => true,
        Some((false, text)) => {
            warn!("Could not restore saved Cinnamon tablet layout: {}", text.trim());
            false
        }
        None => false,
    }
}

fn tablet_position_args(positions: &[(&Output, cinnamon::TabletPlacement)]) -> Vec<String> {
    let mut args = vec!["--current".to_owned()];
    for (output, placement) in positions {
        let (w, h, x, y) = placement.geometry;
        if output.geometry == Some(placement.geometry) {
            continue;
        }
        args.extend(["--output".into(), output.name.clone()]);
        if output.geometry.is_none() {
            args.extend(["--mode".into(), format!("{w}x{h}")]);
            if let Some(rate) = placement.rate {
                args.extend(["--rate".into(), rate.to_string()]);
            }
        }
        args.extend(["--pos".into(), format!("{x}x{y}")]);
    }
    args
}

async fn apply_tablet_positions(positions: &[(&Output, cinnamon::TabletPlacement)]) -> bool {
    let args = tablet_position_args(positions);
    if args.len() == 1 {
        return true;
    }
    apply_saved_xrandr(args.iter().map(String::as_str).collect()).await
}

/// A removal may leave an exact saved arrangement for the surviving outputs.
/// Additions are handled by the task that enables the new output.
pub async fn restore_after_tablet_removals(mut assigned: tokio::sync::watch::Receiver<Vec<u32>>) {
    let mut previous = assigned.borrow_and_update().clone();
    while assigned.changed().await.is_ok() {
        let slots = assigned.borrow_and_update().clone();
        let removed = previous.iter().any(|slot| !slots.contains(slot));
        previous = slots.clone();
        if !removed || slots.is_empty() {
            continue;
        }
        let Some(saved) = cinnamon::saved_layout().await else { continue };
        for attempt in 0..15 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            let _change = LAYOUT_CHANGE.lock().await;
            if LAYOUT_CLOSING.load(Ordering::Acquire) {
                return;
            }
            if assigned.has_changed().unwrap_or(true) {
                break;
            }
            let Some(all) = current_outputs(&[], |all| all.iter().any(|output| output.geometry.is_some())).await
                else { continue };
            if assigned.has_changed().unwrap_or(true) {
                break;
            }
            if cinnamon::active_tablet_slots(&all) != slots {
                continue;
            }
            let Some(positions) = cinnamon::exact_positions(&saved, &all, |_| false, &slots) else { break };
            if positions.iter().all(|(output, placement)| output.geometry == Some(placement.geometry)) {
                break;
            }
            if apply_tablet_positions(&positions).await {
                info!("Restored saved Cinnamon layout after tablet removal");
            }
        }
    }
}

async fn enable_at_edge(all: &[Output], mine: &Output, targets: &[Target], position: crate::config::Position) {
    if mine.visible_geometry().is_some() {
        return;
    }
    let active = all.iter()
        .filter(|o| !is_ours(o, targets))
        .filter_map(|o| Some((o.name.as_str(), o.visible_geometry()?)));
    // Relative to the screen at the edge it is going next to.
    use crate::config::Position::*;
    let (flag, reference) = match position {
        Right => ("--right-of", active.max_by_key(|(_, (w, _, x, _))| x + w)),
        Left => ("--left-of", active.min_by_key(|(_, (_, _, x, _))| *x)),
        Above => ("--above", active.min_by_key(|(_, (_, _, _, y))| *y)),
        Below => ("--below", active.max_by_key(|(_, (_, h, _, y))| y + h)),
    };
    let mut args = vec!["--current", "--output", mine.name.as_str(), "--auto"];
    if let Some((name, _)) = reference {
        args.extend([flag, name]);
    }
    info!("X11 left {} off — xrandr {}", mine.name, args.join(" "));
    match run_layout_xrandr(args).await {
        Some((true, _)) => info!("xrandr enable {}: ok", mine.name),
        Some((false, text)) => warn!("xrandr failed: {}", text.trim()),
        None => warn!("xrandr could not be run"),
    }
}

pub(crate) async fn disable_capture(
    card: u32,
    disable_owned: impl AsyncFnOnce(u32) -> anyhow::Result<()>,
) {
    let _change = LAYOUT_CHANGE.lock().await;
    if !LAYOUT_CLOSING.load(Ordering::Acquire) {
        if let Err(error) = disable_owned(card).await {
            warn!("Could not disable the owned X11 output for card{card}: {error:#}");
        }
    }
}

pub async fn disable_output(names: &[String]) {
    let targets = targets_for(names);
    let _change = LAYOUT_CHANGE.lock().await;
    if LAYOUT_CLOSING.load(Ordering::Acquire) {
        return;
    }
    let Some(all) = outputs(&targets, |all| {
        // This path may need to turn off more than one output.
        targets.iter().all(|target| all.iter().any(|o| {
            o.connected && is_ours(o, std::slice::from_ref(target))
        }))
    }).await else { return };
    for o in all.iter().filter(|o| is_ours(o, &targets) && o.geometry.is_some()) {
        info!("Disabling X11 output {}", o.name);
        match run_layout_xrandr(vec!["--current", "--output", &o.name, "--off"]).await {
            Some((true, _)) => {}
            Some((false, text)) => warn!("Could not disable X11 output {}: {}", o.name, text.trim()),
            None => warn!("xrandr could not be run to disable {}", o.name),
        }
    }
}

/// The first of `names` that is showing something, waiting up to `timeout`.
pub(crate) async fn wait_active(
    names: &[String],
    timeout: std::time::Duration,
    updates: &crate::input::MappingUpdates,
) -> Option<String> {
    let targets = targets_for(names);
    let matches = |o: &Output| o.visible_geometry().is_some() && is_ours(o, &targets);
    // A reported CRTC or matching connected EDID is enough for the current
    // snapshot. Polling the hardware cannot assign a waiting output's CRTC.
    let current_is_enough = |all: &[Output]| {
        all.iter().any(|o| {
            (o.geometry.is_some() && is_ours(o, &targets))
                || (o.connected && !o.edid.is_empty() && targets.iter().any(|t| {
                    t.edid == o.edid && is_ours(o, std::slice::from_ref(t))
                }))
        })
    };
    let deadline = tokio::time::Instant::now() + timeout;
    while !updates.pending() {
        // A snapshot started during a layout change can still be stale when
        // the change finishes. Retry it before deciding to poll the hardware.
        let layout_was_idle = LAYOUT_CHANGE.try_lock().is_ok();
        let all = match current_outputs(&targets, current_is_enough).await {
            Some(all) => Some(all),
            None if layout_was_idle => match LAYOUT_CHANGE.try_lock() {
                // A hardware poll covers the whole screen. Let other
                // mappers retry the current state while this poll runs.
                Ok(_change) => tokio::time::timeout_at(deadline, probe_outputs()).await.ok().flatten(),
                Err(_) => None,
            },
            None => None,
        };
        if let Some(o) = all.and_then(|all| all.into_iter().find(matches)) {
            return Some(o.name);
        }
        if tokio::time::Instant::now() >= deadline || !updates.retry().await {
            return None;
        }
    }
    None
}

/// The screen the user is looking at, for graphics-tablet mode: the primary
/// one unless it is ours, else the first real one that is on.
pub async fn primary_output(ours: &[String]) -> Option<String> {
    let targets = targets_for(ours);
    let is_real = |o: &Output| !is_ours(o, &targets);
    let all = outputs(&targets, |all| all.iter().any(|o| o.geometry.is_some() && is_real(o))).await?;
    let real: Vec<&Output> = all.iter().filter(|o| o.visible_geometry().is_some() && is_real(o)).collect();
    real.iter().find(|o| o.primary).or_else(|| real.first()).map(|o| o.name.clone())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DesktopRegion {
    pub x: u32,
    pub y: u32,
    pub width: u32,
    pub height: u32,
}

pub async fn desktop_regions() -> Option<Vec<(String, DesktopRegion)>> {
    let targets: Vec<_> = crate::vdisplay::evdi_connectors().into_iter()
        .map(|connector| Target { name: connector.name, edid: connector.edid }).collect();
    let mut regions: Vec<_> = current_outputs(&targets, |_| true).await?.into_iter()
        .filter(|output| output.connected && !is_ours(output, &targets))
        .filter_map(|output| {
            let (width, height, x, y) = output.geometry?;
            if width < 2 || height < 2 { return None; }
            let region = DesktopRegion {
                x: u32::try_from(x).ok()?, y: u32::try_from(y).ok()?,
                width: u32::try_from(width).ok()?, height: u32::try_from(height).ok()?,
            };
            Some((output.name, region))
        }).collect();
    regions.sort_unstable_by(|(a, first), (b, second)| (first.y, first.x, a).cmp(&(second.y, second.x, b)));
    Some(regions)
}

/// Whether the `xinput` device `listed` is `wanted` or one of its sub-devices
/// (`"UScreen Pen Pen (0)"`), and not the next tablet's `"UScreen Pen 2"`.
fn belongs_to(listed: &str, wanted: &str) -> bool {
    match listed.strip_prefix(wanted) {
        Some("") => true,
        Some(rest) => {
            rest.starts_with(' ') && !rest.split_whitespace().next()
                .is_some_and(|word| word.chars().all(|c| c.is_ascii_digit()))
        }
        None => false,
    }
}

fn coordinate_matrix(crtc: &GetCrtcInfoReply, width: u16, height: u16) -> Option<[f32; 9]> {
    let rotations = Rotation::ROTATE0 | Rotation::ROTATE90 | Rotation::ROTATE180 | Rotation::ROTATE270;
    let reflections = Rotation::REFLECT_X | Rotation::REFLECT_Y;
    if width == 0 || height == 0 || crtc.width == 0 || crtc.height == 0
        || u16::from(crtc.rotation) & !u16::from(rotations | reflections) != 0
    {
        return None;
    }
    // Each row describes one axis in the output's own unit square.
    let mut axes: [[f32; 3]; 2] = match crtc.rotation & rotations {
        Rotation::ROTATE0 => [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0]],
        Rotation::ROTATE90 => [[0.0, -1.0, 1.0], [1.0, 0.0, 0.0]],
        Rotation::ROTATE180 => [[-1.0, 0.0, 1.0], [0.0, -1.0, 1.0]],
        Rotation::ROTATE270 => [[0.0, 1.0, 0.0], [-1.0, 0.0, 1.0]],
        _ => return None,
    };
    for (axis, flag) in axes.iter_mut().zip([Rotation::REFLECT_X, Rotation::REFLECT_Y]) {
        if crtc.rotation & flag == flag {
            *axis = [-axis[0], -axis[1], 1.0 - axis[2]];
        }
    }
    let w = f32::from(crtc.width) / f32::from(width);
    let h = f32::from(crtc.height) / f32::from(height);
    let x = f32::from(crtc.x) / f32::from(width);
    let y = f32::from(crtc.y) / f32::from(height);
    let [[a, b, c], [d, e, f]] = axes;
    Some([a * w, b * w, x + c * w, d * h, e * h, y + f * h, 0.0, 0.0, 1.0])
}

fn active_crtc(
    conn: &x11rb::rust_connection::RustConnection,
    root: u32,
    output: &str,
) -> anyhow::Result<GetCrtcInfoReply> {
    use x11rb::protocol::randr;
    use randr::ConnectionExt as _;
    // The current RandR snapshot avoids probing every physical connector
    // for each device as xinput map-to-output does.
    let resources = conn.randr_get_screen_resources_current(root)?.reply()?;
    let mut target = None;
    for id in resources.outputs {
        let info = conn.randr_get_output_info(id, resources.config_timestamp)?.reply()?;
        if info.name == output.as_bytes()
            && info.status == randr::SetConfig::SUCCESS
            && info.connection == randr::Connection::CONNECTED
            && info.crtc != 0
        {
            target = Some(info.crtc);
            break;
        }
    }
    let crtc = conn.randr_get_crtc_info(
        target.ok_or_else(|| anyhow::anyhow!("RandR output is inactive"))?,
        resources.config_timestamp,
    )?.reply()?;
    anyhow::ensure!(crtc.status == randr::SetConfig::SUCCESS, "RandR layout changed");
    Ok(crtc)
}

fn scroll_pixel(crtc: &GetCrtcInfoReply, x: f64, y: f64) -> anyhow::Result<(i16, i16)> {
    anyhow::ensure!(x.is_finite() && y.is_finite(), "Invalid scroll position");
    anyhow::ensure!(crtc.width > 0 && crtc.height > 0, "Scroll output has no visible pixels");
    let axis = |fraction: f64, origin: i16, size: u16| {
        let offset = (fraction.clamp(0.0, 1.0) * f64::from(size - 1)).round() as i32;
        i16::try_from(i32::from(origin) + offset)
    };
    // The anchor is a position on the picture the tablet displays. RandR's
    // CRTC bounds already describe that picture after output rotation.
    Ok((axis(x, crtc.x, crtc.width)?, axis(y, crtc.y, crtc.height)?))
}

/// Place the X11 seat cursor under the fingers before delivering the scroll.
pub(crate) fn point_at_scroll_anchor(output: &str, x: f64, y: f64) -> anyhow::Result<()> {
    use x11rb::connection::Connection;
    use x11rb::protocol::xproto::ConnectionExt;

    let (conn, screen) = x11rb::connect(None)?;
    let root = conn.setup().roots[screen].root;
    let (x, y) = scroll_pixel(&active_crtc(&conn, root, output)?, x, y)?;
    // Wait for X11 to apply the warp before the wheel event reaches the seat
    // through uinput. Input devices and the X socket have independent queues.
    conn.warp_pointer(x11rb::NONE, root, 0, 0, 0, 0, x, y)?.check()?;
    Ok(())
}

fn map_current_devices(wanted: &[String], output: &str, watch_tools: bool) -> anyhow::Result<usize> {
    use x11rb::connection::Connection;
    use x11rb::protocol::{xinput::{self, DeviceType}, xproto::{self, PropMode}};
    use xinput::ConnectionExt as _;
    use xproto::ConnectionExt as _;

    let (conn, screen) = x11rb::connect(None)?;
    let root = conn.setup().roots[screen].root;
    let geometry = conn.get_geometry(root)?.reply()?;
    let crtc = active_crtc(&conn, root, output)?;
    let matrix = coordinate_matrix(&crtc, geometry.width, geometry.height)
        .ok_or_else(|| anyhow::anyhow!("Invalid RandR geometry"))?;

    conn.xinput_xi_query_version(2, 0)?.reply()?;
    let float = conn.intern_atom(true, b"FLOAT")?.reply()?.atom;
    let property = conn.intern_atom(true, b"Coordinate Transformation Matrix")?.reply()?.atom;
    anyhow::ensure!(float != 0 && property != 0, "XInput matrix property is unavailable");
    let devices = conn.xinput_xi_query_device(xinput::Device::ALL)?.reply()?.infos;
    let matrix_bits = matrix.map(f32::to_bits);
    let mut mapped = 0;
    for name in wanted {
        let mut found = false;
        let mut tablet_parent = false;
        for device in &devices {
            let Ok(listed) = std::str::from_utf8(&device.name) else { continue };
            if !belongs_to(listed, name) {
                continue;
            }
            if device.type_ != DeviceType::SLAVE_POINTER || !device.enabled {
                tablet_parent |= listed == name && device.enabled && device.type_ == DeviceType::SLAVE_KEYBOARD;
                continue;
            }
            let existing = conn.xinput_xi_get_property(device.deviceid, false, property, float, 0, 9)?.reply()?;
            let xinput::XIGetPropertyItems::Data32(ref current) = existing.items else {
                anyhow::bail!("Unexpected XInput matrix property for {listed}");
            };
            anyhow::ensure!(existing.type_ == float && existing.bytes_after == 0 && current.len() == matrix_bits.len(),
                "Unexpected XInput matrix property for {listed}");
            if current.as_slice() != matrix_bits {
                let values = xinput::XIChangePropertyAux::Data32(matrix_bits.to_vec());
                conn.xinput_xi_change_property(device.deviceid, PropMode::REPLACE, property, float, 9, &values)?.check()?;
                info!("Mapped '{}' to output {}", listed, output);
            }
            found = true;
        }
        // libinput creates the actual pointer tools on first proximity.
        mapped += usize::from(found || (tablet_parent && watch_tools));
    }
    Ok(mapped)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlaveDevice {
    Pointer,
    Keyboard,
}

fn parse_xinput_line(line: &str) -> Option<(&str, &str, SlaveDevice)> {
    let (name, rest) = line.split_once("\tid=")?;
    let name = name.trim_start_matches(|c: char| c.is_whitespace() || "⎡⎜⎣↳∼".contains(c)).trim();
    let id = rest.split_whitespace().next()?;
    if name.is_empty() || id.parse::<u16>().is_err() { return None; }
    let mut kind = rest.split_once('[')?.1.split_once(']')?.0.split_whitespace();
    if kind.next()? != "slave" { return None; }
    let device = match kind.next()? {
        "pointer" => SlaveDevice::Pointer,
        "keyboard" => SlaveDevice::Keyboard,
        _ => return None,
    };
    Some((name, id, device))
}

/// Map each group of matching XInput devices onto the named output.
pub async fn map_devices(wanted: &[&str], output: &str) -> usize {
    let names: Vec<String> = wanted.iter().map(|name| name.to_string()).collect();
    let target = output.to_owned();
    let watch_tools = changes().and_then(|watches| watches.device.as_ref())
        .is_some_and(|rx| rx.has_changed().is_ok());
    if let Ok(Ok(mapped)) =
        tokio::task::spawn_blocking(move || map_current_devices(&names, &target, watch_tools)).await
    {
        return mapped;
    }

    let Some((true, listing)) = run("xinput", &["list", "--short"]).await else {
        return 0;
    };
    let mut done = 0;
    for w in wanted {
        let mut found = false;
        let mut parent = false;
        let mut ok = true;
        for (listed, id, kind) in listing.lines().filter_map(parse_xinput_line) {
            if !belongs_to(listed, w) { continue; }
            if kind == SlaveDevice::Keyboard {
                parent |= listed == *w;
                continue;
            }
            found = true;
            match run("xinput", &["map-to-output", id, output]).await {
                Some((true, _)) => {
                    info!("Mapped '{}' to output {}", listed, output);
                }
                Some((false, text)) => {
                    warn!("xinput map-to-output '{}': {}", listed, text.trim());
                    ok = false;
                }
                None => return done,
            }
        }
        done += usize::from(if found { ok } else { parent && watch_tools });
    }
    done
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xinput_lists_distinguish_lazy_pointer_tools_from_the_pen_parent() {
        let rows = [
            "⎣ Virtual core keyboard       \tid=3\t[master keyboard (2)]",
            "    ↳ UScreen Pen             \tid=19\t[slave  keyboard (3)]",
            "⎜   ↳ UScreen Pen Pen (0)     \tid=20\t[slave  pointer  (2)]",
            "⎜   ↳ UScreen Pen 2 Eraser (0)\tid=21\t[slave  pointer (2)]",
        ];
        let devices: Vec<_> = rows.into_iter().filter_map(parse_xinput_line).collect();
        assert_eq!(devices, [
            ("UScreen Pen", "19", SlaveDevice::Keyboard),
            ("UScreen Pen Pen (0)", "20", SlaveDevice::Pointer),
            ("UScreen Pen 2 Eraser (0)", "21", SlaveDevice::Pointer),
        ]);
        assert!(belongs_to(devices[1].0, "UScreen Pen"));
        assert!(!belongs_to(devices[2].0, "UScreen Pen"));
    }

    #[tokio::test]
    async fn restore_requires_a_connected_connector_even_with_a_live_helper_and_edid() {
        let mut helper = tokio::process::Command::new("sleep").arg("30").kill_on_drop(true).spawn().unwrap();
        let pid = helper.id().unwrap();
        let owner = std::process::id();
        let start = helper_start_tick(pid, owner).unwrap();
        let helpers = [(2, pid, start)];
        let connector = |connected| vec![crate::vdisplay::EvdiConnector {
            name: "DVI-I-1".into(), card: 2, connected, edid: vec![1; 128],
        }];
        assert_eq!(select_owned_capture_targets(&helpers, owner, connector(true), CapturePurpose::Restore).len(), 1);
        assert!(select_owned_capture_targets(&helpers, owner, connector(false), CapturePurpose::Restore).is_empty());
        assert_eq!(select_owned_capture_targets(&helpers, owner, connector(false), CapturePurpose::Quiesce).len(), 1);
        helper.kill().await.unwrap();
        assert!(select_owned_capture_targets(&helpers, owner, connector(true), CapturePurpose::Restore).is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_keeps_capture_alive_through_an_admitted_restart_rollback() {
        let (finish, held) = tokio::sync::oneshot::channel();
        let worker = tokio::spawn(async { held.await.unwrap() });
        let (notify_capture, mut capture) = tokio::sync::watch::channel(false);
        let mut shutting_down = Box::pin(async {
            prepare_daemon_shutdown(Some(worker)).await;
            // Same order as run_daemon: signal capture only after quiesce.
            notify_capture.send_replace(true);
        });
        assert!(futures_util::poll!(&mut shutting_down).is_pending());
        assert!(LAYOUT_CLOSING.load(Ordering::Acquire));
        tokio::time::advance(std::time::Duration::from_secs(4)).await;
        assert!(futures_util::poll!(&mut shutting_down).is_pending());
        assert!(!*capture.borrow_and_update());
        finish.send(()).unwrap();
        shutting_down.await;
        assert!(*capture.borrow());
        LAYOUT_CLOSING.store(false, Ordering::Release);
    }

    #[test]
    fn shutdown_batch_requires_exact_identity_and_a_surviving_output() {
        let target = Target { name: "DVI-I-1".into(), edid: vec![1, 2, 3] };
        let tablet = Output { name: "DVI-I-1-1".into(), connected: true,
            geometry: Some((1920, 1200, 0, 0)), primary: false, edid: target.edid.clone() };
        let physical = Output { name: "DP-3".into(), connected: true,
            geometry: Some((1920, 1080, 2560, 1200)), primary: true, edid: vec![4, 5, 6] };
        let target = std::slice::from_ref(&target);
        assert_eq!(shutdown_outputs(&[tablet.clone(), physical.clone()], target), Some(vec!["DVI-I-1-1"]));
        assert!(shutdown_outputs(std::slice::from_ref(&tablet), target).is_none());
        assert!(shutdown_outputs(&[Output { edid: Vec::new(), ..tablet.clone() }, physical.clone()], target).is_none());
        assert!(shutdown_outputs(&[tablet.clone(), Output { name: "DVI-I-1-2".into(), ..tablet }, physical], target).is_none());
    }

    #[test]
    fn shift_paste_matches_known_terminal_classes() {
        for class in [
            b"custom-instance\0Alacritty\0".as_slice(),
            b"ghostty\0com.mitchellh.ghostty\0",
            b"kgx\0org.gnome.Console\0",
            b"gnome-terminal-server\0Gnome-terminal\0",
            b"custom-instance\0Kitty\0",
            b"konsole\0org.kde.konsole\0",
            b"lxterminal\0Lxterminal\0",
            b"mate-terminal\0Mate-terminal\0",
            b"ptyxis\0app.devsuite.Ptyxis\0",
            b"qterminal\0QTerminal\0",
            b"st-256color\0st-256color\0",
            b"terminator\0Terminator\0",
            b"tilix\0com.gexperts.Tilix\0",
            b"wezterm\0org.wezfurlong.wezterm\0",
            b"xfce4-terminal\0Xfce4-terminal\0",
        ] {
            assert!(uses_shift_paste(class), "{class:?}");
        }
    }

    #[test]
    fn shift_paste_ignores_instances_and_unlisted_windows() {
        for class in [
            b"ghostty\0TextEditor\0".as_slice(),
            b"gnome-terminal\0Code\0",
            b"gnome-terminal\0Gnome-terminal-preferences\0",
            b"term\0Konsole-extra\0",
            b"xterm\0XTerm\0",
            b"ghostty",
            b"",
        ] {
            assert!(!uses_shift_paste(class), "{class:?}");
        }
    }

    #[test]
    fn coordinate_matrix_maps_rotated_and_reflected_outputs() {
        let mut crtc = GetCrtcInfoReply {
            x: 512,
            y: 128,
            width: 256,
            height: 256,
            ..Default::default()
        };
        for (rotation, expected) in [
            (Rotation::ROTATE0, [0.25, 0.0, 0.5, 0.0, 0.5, 0.25, 0.0, 0.0, 1.0]),
            (Rotation::ROTATE90, [0.0, -0.25, 0.75, 0.5, 0.0, 0.25, 0.0, 0.0, 1.0]),
            (Rotation::ROTATE180 | Rotation::REFLECT_X,
                [0.25, 0.0, 0.5, 0.0, -0.5, 0.75, 0.0, 0.0, 1.0]),
            (Rotation::ROTATE270 | Rotation::REFLECT_Y,
                [0.0, 0.25, 0.5, 0.5, 0.0, 0.25, 0.0, 0.0, 1.0]),
        ] {
            crtc.rotation = rotation;
            assert_eq!(coordinate_matrix(&crtc, 1024, 512), Some(expected));
        }
        assert!(coordinate_matrix(&crtc, 0, 512).is_none());
    }

    #[test]
    fn scroll_uses_visible_pixels_of_the_selected_output() {
        let crtc = GetCrtcInfoReply {
            x: 1079, y: 1200, width: 1920, height: 1080,
            rotation: Rotation::ROTATE90, ..Default::default()
        };
        assert_eq!(scroll_pixel(&crtc, 0.0, 0.0).unwrap(), (1079, 1200));
        assert_eq!(scroll_pixel(&crtc, 0.5, 0.5).unwrap(), (2039, 1740));
        assert_eq!(scroll_pixel(&crtc, 1.0, 1.0).unwrap(), (2998, 2279));
        assert!(scroll_pixel(&crtc, f64::NAN, 0.5).is_err());
    }

    fn hex_block(edid: &[u8]) -> String {
        edid.chunks(16)
            .map(|c| format!("\t\t{}\n", c.iter().map(|b| format!("{:02x}", b)).collect::<String>()))
            .collect()
    }

    fn prop_output(edid_ours: &[u8], edid_real: &[u8]) -> String {
        format!(
            "Screen 0: minimum 320 x 200, current 1920 x 1080, maximum 16384 x 16384\n\
eDP-1 connected primary 1920x1080+0+0 (normal left inverted right x axis y axis) 344mm x 193mm\n\
\tEDID:\n{real}\tscaling mode: Full aspect\n\
   1920x1080     60.01*+  48.01\n\
HDMI-1 disconnected (normal left inverted right x axis y axis)\n\
DVI-I-1 connected 1280x1024+1920+0 (normal left inverted right x axis y axis) 376mm x 301mm\n\
\tEDID:\n{real}\
DVI-I-1-1 connected (normal left inverted right x axis y axis) 314mm x 195mm\n\
\tEDID:\n{ours}\tBorder: 0 0 0 0\n\
   2960x1848     90.00 +\n",
            real = hex_block(edid_real),
            ours = hex_block(edid_ours),
        )
    }

    #[test]
    fn reads_outputs_and_their_edid_from_xrandr_prop() {
        let ours = crate::edid::make_edid(2960, 1848, 90);
        let real = vec![0x11u8; 128];
        let o = parse_outputs(&prop_output(&ours, &real));
        assert_eq!(o.len(), 4);
        assert_eq!(o[0].geometry, Some((1920, 1080, 0, 0)));
        assert!(o[0].primary && o[0].edid == real);
        assert!(!o[1].connected);
        assert_eq!(o[3].name, "DVI-I-1-1");
        assert!(o[3].connected && o[3].geometry.is_none());
        assert_eq!(o[3].edid, ours);
    }

    #[test]
    fn disconnected_crtc_geometry_is_not_visible() {
        let outputs = parse_outputs(
            "DP-1-1 disconnected 1600x1200+0+0 (normal)\n\
             DP-3-1 connected primary 1920x1080+1600+0 (normal)",
        );
        assert_eq!(outputs[0].geometry, Some((1600, 1200, 0, 0)));
        assert_eq!(outputs[0].visible_geometry(), None);
        assert_eq!(outputs[1].visible_geometry(), Some((1920, 1080, 1600, 0)));
    }

    #[test]
    fn saved_layout_keeps_normal_dpi_and_guards_against_zero_millimeters() {
        assert!(resize_has_valid_mm(2280, (1524, 603), (320, 200)));
        assert!(resize_has_valid_mm(3000, (1016, 793), (64, 64)));
        assert!(!resize_has_valid_mm(3000, (1, 1), (64, 64)));
        assert!(!resize_has_valid_mm(2280, (1524, 0), (320, 200)));
        assert!(!resize_has_valid_mm(2280, (0, 603), (320, 200)));
        assert!(!resize_has_valid_mm(2000, (10, 10), (320, 200)));
    }

    #[test]
    fn finds_our_output_by_edid_not_by_name() {
        let ours = crate::edid::make_edid(2960, 1848, 90);
        let o = parse_outputs(&prop_output(&ours, &[0x11u8; 128]));
        // The kernel calls it DVI-I-1; so does a real monitor on the main GPU.
        let targets = vec![Target { name: "DVI-I-1".into(), edid: ours }];
        let found: Vec<&str> = o.iter().filter(|x| is_ours(x, &targets)).map(|x| x.name.as_str()).collect();
        assert_eq!(found, ["DVI-I-1-1"]);
    }

    #[test]
    fn falls_back_to_the_suffixed_name_without_an_edid() {
        let o = |name: &str| Output { name: name.into(), connected: true, geometry: None, primary: false, edid: Vec::new() };
        let t = vec![Target { name: "DVI-I-2".into(), edid: Vec::new() }];
        assert!(is_ours(&o("DVI-I-2"), &t));
        assert!(is_ours(&o("DVI-I-2-1"), &t));
        assert!(!is_ours(&o("DVI-I-2-x"), &t));
        assert!(!is_ours(&o("DVI-I-1-1"), &t));
    }

    #[test]
    fn identical_tablet_edids_still_select_the_requested_connector() {
        let edid = crate::edid::make_edid(2560, 1600, 60);
        let target = vec![Target { name: "DVI-I-2".into(), edid: edid.clone() }];
        for (name, expected) in [("DVI-I-1-1", false), ("DVI-I-2-2", true)] {
            let output = Output { name: name.into(), connected: true,
                geometry: Some((2560, 1600, 0, 0)), primary: false, edid: edid.clone() };
            assert_eq!(is_ours(&output, &target), expected, "{name}");
        }
    }

    #[test]
    fn matches_a_device_and_its_sub_devices_but_not_the_next_tablet() {
        assert!(belongs_to("UScreen Pen", "UScreen Pen"));
        assert!(belongs_to("UScreen Pen Pen (0)", "UScreen Pen"));
        assert!(!belongs_to("UScreen Pen 2", "UScreen Pen"));
        assert!(!belongs_to("UScreen Pen 2 stylus", "UScreen Pen"));
        assert!(!belongs_to("UScreen Pen 3 eraser", "UScreen Pen"));
        assert!(belongs_to("UScreen Pen 2 stylus", "UScreen Pen 2"));
        assert!(!belongs_to("UScreen Pointer", "UScreen Pen"));
        assert!(belongs_to("UScreen Pen 2", "UScreen Pen 2"));
    }

    #[test]
    fn cinnamon_restores_tablets_above_the_same_physical_layout_in_any_order() {
        let spec = |connector: &str, vendor: &str, product: &str, serial: &str| {
            format!("<monitorspec><connector>{connector}</connector><vendor>{vendor}</vendor>\
                     <product>{product}</product><serial>{serial}</serial></monitorspec>")
        };
        let logical = |spec: &str, x, y, height| {
            format!("<logicalmonitor><x>{x}</x><y>{y}</y><scale>1</scale><monitor>\
                     {spec}<mode><width>1920</width><height>{height}</height></mode>\
                     </monitor></logicalmonitor>")
        };
        let left = spec("DP-1", "LKV", "Desk monitor", "0x00000010");
        let right = spec("DP-2", "LKV", "Desk monitor", "0x00000010");
        let middle = spec("DVI-I-2-2", "USC", "UScreen", "0x00000002");
        let tablet = spec("DVI-I-3-3", "USC", "UScreen", "0x00000003");
        let saved = format!(
            "<monitors version=\"2\"><configuration>{}{}{}</configuration>\
             <configuration>{}{}{}{}</configuration></monitors>",
            logical(&left, 0, 1200, 1080),
            logical(&right, 1920, 1200, 1080),
            logical(&tablet, 320, 0, 1200),
            logical(&left, 800, 1200, 1080),
            logical(&right, 2720, 1200, 1080),
            logical(&middle, 0, 0, 1200),
            logical(&tablet, 1920, 0, 1200),
        );
        let saved = quick_xml::de::from_str(&saved).unwrap();
        let mut physical = crate::edid::make_edid(1920, 1080, 60);
        physical[8..10].copy_from_slice(&[0x31, 0x76]); // LKV
        physical[12..16].copy_from_slice(&16_u32.to_le_bytes());
        physical[95..108].copy_from_slice(b"Desk monitor\n");
        let tablet_edid = |instance| crate::edid::make_edid_sized(1920, 1200, 60, 290, 179, instance);
        let output = |name: &str, edid: Vec<u8>, geometry| Output {
            name: name.into(), connected: true, geometry, primary: false, edid,
        };
        let mut outputs = vec![
            output("DP-1", physical.clone(), Some((1920, 1080, 0, 0))),
            output("DP-2", physical, Some((1920, 1080, 1920, 0))),
            output("DVI-I-2-2", tablet_edid(1), None),
            output("DVI-I-3-3", tablet_edid(2), None),
        ];
        let position = |outputs: &[Output], index: usize| {
            cinnamon::saved_position(&saved, outputs, &outputs[index])
                .map(|p| (p.geometry.2, p.geometry.3))
        };
        assert_eq!(position(&outputs, 3), Some((1120, -1200)));
        assert_eq!(position(&outputs, 2), Some((-800, -1200)));

        let middle_requested = |output: &Output| output.name == "DVI-I-2-2";
        let one = cinnamon::exact_positions(&saved, &outputs, middle_requested, &[1, 2]).unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].0.name, "DVI-I-2-2");
        let both_requested = |output: &Output| middle_requested(output) || output.name == "DVI-I-3-3";
        let batch = cinnamon::exact_positions(&saved, &outputs, both_requested, &[1, 2]).unwrap();
        assert_eq!(batch[0].1.geometry, (1920, 1200, -800, -1200));
        assert_eq!(batch[1].1.geometry, (1920, 1200, 1120, -1200));

        // After XRandR shifts the origin, the rest of the saved layout still lines up.
        outputs[0].geometry = Some((1920, 1080, 0, 1200));
        outputs[1].geometry = Some((1920, 1080, 1920, 1200));
        // The running tablet keeps its smaller arrangement when tablet 2
        // was not assigned, even though the larger one is also saved.
        outputs[3].geometry = Some((1920, 1200, 1120, 0));
        assert_eq!(position(&outputs, 3), Some((1120, 0)));
        let one_tablet = cinnamon::exact_positions(&saved, &outputs, |_| false, &[2]).unwrap();
        assert_eq!(one_tablet[0].1.geometry, (1920, 1200, 320, 0));

        // On reattachment the new tablet's position overlaps the other tablet's
        // old position. Apply both saved positions together.
        outputs[3].geometry = Some((1920, 1200, 320, 0));
        let both = cinnamon::exact_positions(&saved, &outputs, middle_requested, &[1, 2]).unwrap();
        assert_eq!((both[0].0.name.as_str(), both[0].1.geometry), ("DVI-I-2-2", (1920, 1200, -800, 0)));
        assert_eq!((both[1].0.name.as_str(), both[1].1.geometry), ("DVI-I-3-3", (1920, 1200, 1120, 0)));

        outputs[2].geometry = Some((1920, 1200, 0, 0));
        assert!(cinnamon::exact_positions(&saved, &outputs, |_| false, &[2]).is_none());
        outputs[2].geometry = None;
        outputs[3].geometry = Some((1920, 1200, 1120, 0));
        assert_eq!(position(&outputs, 2), Some((-800, 0)));
        outputs[2].geometry = Some((1920, 1200, 3840, 1200));
        assert_eq!(position(&outputs, 2), Some((-800, 0)));

        // An active tablet at a different position must not be overlaid.
        outputs[3].geometry = Some((1920, 1200, 0, 0));
        assert_eq!(cinnamon::saved_position(&saved, &outputs, &outputs[2]), None);

        // A replacement screen on the same port invalidates the physical anchors.
        outputs[3].geometry = Some((1920, 1200, 1120, 0));
        outputs[1].edid[12] = 42;
        assert_eq!(cinnamon::saved_position(&saved, &outputs, &outputs[2]), None);
    }

    #[test]
    fn cinnamon_restores_selected_mode_for_inactive_tablets_and_leaves_scaling_to_muffin() {
        let mut physical = crate::edid::make_edid(1920, 1080, 60);
        physical[8..10].copy_from_slice(&[0x31, 0x76]); // LKV
        physical[95..108].copy_from_slice(b"Desk monitor\n");
        let mut outputs = [
            Output { name: "DP-1".into(), connected: true, geometry: Some((1920, 1080, 0, 0)),
                primary: true, edid: physical },
            Output { name: "DVI-I-2-2".into(), connected: true, geometry: None, primary: false,
                edid: crate::edid::make_edid_sized(1920, 1200, 120, 290, 179, 1) },
        ];
        let xml = r#"<monitors version="2"><configuration>
            <logicalmonitor><x>0</x><y>0</y><scale>1</scale><monitor>
                <monitorspec><connector>DP-1</connector><vendor>LKV</vendor><product>Desk monitor</product><serial>0x00000001</serial></monitorspec>
                <mode><width>1920</width><height>1080</height><rate>60</rate></mode>
            </monitor></logicalmonitor>
            <logicalmonitor><x>1920</x><y>0</y><scale>1</scale><monitor>
                <monitorspec><connector>DVI-I-2-2</connector><vendor>USC</vendor><product>UScreen</product><serial>0x00000002</serial></monitorspec>
                <mode><width>1440</width><height>900</height><rate>90</rate></mode>
            </monitor></logicalmonitor>
        </configuration></monitors>"#;
        let saved = cinnamon::parse_saved_layout(xml).unwrap();
        let exact = cinnamon::exact_positions(&saved, &outputs, |o| !o.primary, &[1]).unwrap();
        assert_eq!(tablet_position_args(&exact), [
            "--current", "--output", "DVI-I-2-2", "--mode", "1440x900", "--rate", "90", "--pos", "1920x0",
        ]);
        let single = cinnamon::saved_position(&saved, &outputs, &outputs[1]).unwrap();
        assert_eq!(single, exact[0].1);

        outputs[1].geometry = Some((1440, 900, 1920, 0));
        let exact = cinnamon::exact_positions(&saved, &outputs, |o| !o.primary, &[1]).unwrap();
        assert_eq!(tablet_position_args(&exact), ["--current"]);

        let native = cinnamon::parse_saved_layout(&xml.replace(
            "<x>1920</x><y>0</y><scale>1</scale>", "<x>1920</x><y>0</y><scale>1.5</scale>",
        )).unwrap();
        assert!(cinnamon::uses_native_layout(&native, &outputs, &outputs[1], &[1]));
        assert!(cinnamon::exact_positions(&native, &outputs, |o| !o.primary, &[1]).is_none());
    }
}
