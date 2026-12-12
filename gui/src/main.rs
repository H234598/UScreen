#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use eframe::egui;
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

#[path = "../../shared/adb_endpoint.rs"]
mod adb_endpoint;
#[path = "../../shared/tablet_limit.rs"]
mod tablet_limit;
#[path = "../../shared/config_store.rs"]
mod config_store;
#[path = "../../shared/daemon_process.rs"]
mod daemon_process;
use tablet_limit::TabletLimit;

/// Mirror of the daemon's config file (~/.config/uscreen/config.toml).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(default)]
struct FileConfig {
    encoder: String,
    fps: u32,
    bitrate: u32,
    width: u32,
    height: u32,
    quality: u32,
    stream_scale: u32,
    pen_only: bool,
    /// Which side of the desktop the virtual screen sits on. Kept here even
    /// though this window does not need it for anything else: the GUI writes
    /// the whole file back, so a field it does not know about is a field it
    /// silently erases.
    position: String,
    ten_bit: bool,
    require_token: bool,
    check_updates: bool,
    max_tablets: TabletLimit,
    /// `ip:port` remembered by `uscreen wifi`. Same rule as `position`: the
    /// GUI rewrites the whole file, so leaving this out wiped the Wi-Fi
    /// setup on every save.
    wifi_address: String,
    /// Mirrors the daemon's field; see the rule above about unknown fields.
    adb_transport: String,
    /// Mirrors the daemon's field; see the rule above about unknown fields.
    vaapi_device: String,
    /// Per-tablet profiles. The GUI does not edit them, but it rewrites the
    /// whole file, so a field it does not know is a field it deletes.
    #[serde(default)]
    tablets: toml::value::Table,
    /// Mirrors the daemon's field; see the rule above about unknown fields.
    pointer_handoff: bool,
    auto_resolution: bool,
    video_port: u16,
    input_port: u16,
    auto_launch_app: bool,
}

impl Default for FileConfig {
    fn default() -> Self {
        Self {
            encoder: "h264_nvenc".into(),
            fps: 60,
            bitrate: 20000,
            width: 2960,
            height: 1848,
            quality: DEFAULT_QUALITY,
            stream_scale: 1,
            pen_only: false,
            position: "right".into(),
            ten_bit: false,
            require_token: true,
            check_updates: true,
            max_tablets: TabletLimit::Auto,
            wifi_address: String::new(),
            adb_transport: "auto".into(),
            vaapi_device: String::new(),
            tablets: toml::value::Table::new(),
            pointer_handoff: true,
            auto_resolution: true,
            video_port: 8890,
            input_port: 8891,
            auto_launch_app: true,
        }
    }
}

fn config_path() -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_default();
    PathBuf::from(home).join(".config/uscreen/config.toml")
}

// Kept in sync with `host/src/config.rs`. TODO: share that module instead of
// mirroring it here — the duplication is what let these drift in the first place.
const MAX_BITRATE_KBPS: u32 = 60_000;
const MIN_BITRATE_KBPS: u32 = 1_000;
const MAX_FPS: u32 = 120;
const MIN_FPS: u32 = 10;
const AUTO_FPS: u32 = 0;
const DEFAULT_QUALITY: u32 = 18;
const MIN_QUALITY: u32 = 12;
const MAX_QUALITY: u32 = 32;

impl FileConfig {
    fn rate_edits(&self, draft: &Self) -> Option<RateEdits> {
        let edits = RateEdits {
            fps: (self.fps != draft.fps).then_some(draft.fps),
            bitrate: (self.bitrate != draft.bitrate).then_some(draft.bitrate),
            quality: (self.quality != draft.quality).then_some(draft.quality),
        };
        let other = Self {
            fps: self.fps, bitrate: self.bitrate, quality: self.quality, ..draft.clone()
        };
        (&other == self && edits.args().any(|(_, value)| value.is_some())).then_some(edits)
    }

    fn load() -> Self {
        let mut cfg: Self = std::fs::read_to_string(config_path())
            .ok()
            .and_then(|t| toml::from_str(&t).ok())
            .unwrap_or_default();
        cfg.sanitize();
        cfg
    }

    fn sanitize(&mut self) {
        // Older installs persisted 200 Mbps / 90 fps pushed from the tablet.
        // Without this the GUI would display that value and write it straight
        // back on the next save.
        self.bitrate = self.bitrate.clamp(MIN_BITRATE_KBPS, MAX_BITRATE_KBPS);
        if self.fps != AUTO_FPS {
            self.fps = self.fps.clamp(MIN_FPS, MAX_FPS);
        }
        self.quality = self.quality.clamp(MIN_QUALITY, MAX_QUALITY);
        self.stream_scale = self.stream_scale.clamp(1, 4);
        self.max_tablets.sanitize();
    }

    fn merge_edits(
        &self,
        draft: &Self,
        current: Option<&[u8]>,
    ) -> Result<(Self, String), Box<dyn std::error::Error>> {
        let baseline = toml::Table::try_from(self)?;
        let edits = toml::Table::try_from(draft)?;
        let mut disk: toml::Table = match current {
            Some(bytes) => toml::from_str(std::str::from_utf8(bytes)?)?,
            None => baseline.clone(),
        };
        // The encoder check validates an encoder/device pair selected in the GUI.
        let encoder_edited = self.encoder != draft.encoder || self.vaapi_device != draft.vaapi_device;
        for (key, value) in edits {
            if baseline.get(&key) != Some(&value)
                || (encoder_edited && matches!(key.as_str(), "encoder" | "vaapi_device"))
            {
                disk.insert(key, value);
            }
        }
        let mut applied: Self = toml::Value::Table(disk.clone()).try_into()?;
        applied.sanitize();
        Ok((applied, toml::to_string_pretty(&disk)?))
    }

    #[cfg(test)]
    fn save(&self) -> std::io::Result<()> {
        let store = config_store::ConfigStore::lock(config_path())?;
        let text = toml::to_string_pretty(self).map_err(std::io::Error::other)?;
        store.publish(text.as_bytes())
    }
}

/// Whether the systemd user service is enabled, i.e. whether plugging the
/// cable in is enough on its own.
fn autostart_enabled() -> bool {
    Command::new("systemctl")
        .args(["--user", "is-enabled", "uscreen.service"])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim() == "enabled")
        .unwrap_or(false)
}

fn set_autostart(on: bool) -> Result<(), String> {
    let verb = if on { "enable" } else { "disable" };
    let out = Command::new("systemctl")
        .args(["--user", verb, "--now", "uscreen.service"])
        .output()
        .map_err(|e| format!("systemctl failed: {}", e))?;
    if out.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).trim().to_string())
    }
}

#[derive(Default, Clone)]
struct Status {
    daemon_running: bool,
    daemon_pid: u32,
    tablet_connected: bool,
    tablet_model: String,
    /// -1 = evdi module not loaded, otherwise the device count
    evdi_count: i32,
    ffmpeg_ok: bool,
    adb_ok: bool,
    autostart: bool,
}

fn home() -> String {
    std::env::var("HOME").unwrap_or_default()
}

fn pid_path() -> PathBuf {
    PathBuf::from(format!("{}/.local/share/uscreen/uscreen.pid", home()))
}

fn find_uscreen_bin() -> Option<PathBuf> {
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            let sibling = dir.join("uscreen");
            if sibling.exists() {
                return Some(sibling);
            }
        }
    }
    let installed = PathBuf::from(format!("{}/.local/bin/uscreen", home()));
    if installed.exists() {
        return Some(installed);
    }
    // Fall back to PATH
    if Command::new("uscreen").arg("--version").output().is_ok() {
        return Some(PathBuf::from("uscreen"));
    }
    None
}

fn command_exists(name: &str) -> bool {
    Command::new("which")
        .arg(name)
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

#[allow(clippy::field_reassign_with_default)]
fn poll_status() -> Status {
    let mut s = Status::default();

    s.evdi_count = std::fs::read_to_string("/sys/devices/evdi/count")
        .ok()
        .and_then(|t| t.trim().parse::<i32>().ok())
        .unwrap_or(-1);
    s.ffmpeg_ok = command_exists("ffmpeg");
    s.autostart = autostart_enabled();
    s.adb_ok = command_exists("adb");

    if let Ok(pid_str) = std::fs::read_to_string(pid_path()) {
        if let Ok(pid) = pid_str.trim().parse::<u32>() {
            if daemon_process::uscreen_proc(pid).is_some() {
                s.daemon_running = true;
                s.daemon_pid = pid;
            }
        }
    }

    if let Some(text) = adb_device_listing() {
        let ready: Vec<&str> = text
            .lines()
            .filter(|l| l.split_whitespace().nth(1) == Some("device"))
            .collect();
        // Prefer the USB entry (no colon in the serial), like the daemon does.
        if let Some(line) = ready
            .iter()
            .find(|l| !l.split_whitespace().next().unwrap_or("").contains(':'))
            .or(ready.first())
        {
            s.tablet_connected = true;
            if let Some(model) = line.split_whitespace().find_map(|t| t.strip_prefix("model:")) {
                s.tablet_model = model.replace('_', " ");
            }
        }
    }
    s
}

fn adb_device_listing() -> Option<String> {
    if adb_endpoint::explicitly_configured() {
        let output = Command::new("adb").args(["devices", "-l"]).output().ok()?;
        return output.status.success().then(|| String::from_utf8_lossy(&output.stdout).into_owned());
    }

    // A status check should never start the default server or replace it
    // because of a mismatch with the adb executable on PATH.
    let timeout = Duration::from_millis(500);
    let mut socket = TcpStream::connect_timeout(&adb_endpoint::DEFAULT_ADDRESS, timeout).ok()?;
    socket.set_read_timeout(Some(timeout)).ok()?;
    socket.set_write_timeout(Some(timeout)).ok()?;
    socket.write_all(b"000Ehost:devices-l").ok()?;
    let mut header = [0; 8];
    socket.read_exact(&mut header).ok()?;
    if &header[..4] != b"OKAY" {
        return None;
    }
    let size = u16::from_str_radix(std::str::from_utf8(&header[4..]).ok()?, 16).ok()?;
    let mut rows = vec![0; usize::from(size)];
    socket.read_exact(&mut rows).ok()?;
    Some(String::from_utf8_lossy(&rows).into_owned())
}

/// One-time privileged setup via the desktop's graphical password prompt:
/// pre-create an EVDI device now and at every boot.
fn run_system_setup() -> Result<(), String> {
    let script = "set -e; \
        echo 'options evdi initial_device_count=2' > /etc/modprobe.d/uscreen-evdi.conf; \
        printf 'evdi\nuinput\n' > /etc/modules-load.d/uscreen.conf; \
        modprobe evdi || true; modprobe uinput || true; \
        if [ \"$(cat /sys/devices/evdi/count 2>/dev/null || echo 0)\" = \"0\" ]; then echo 1 > /sys/devices/evdi/add; fi";
    let out = Command::new("pkexec")
        .args(["sh", "-c", script])
        .output()
        .map_err(|e| format!("pkexec failed to run: {}", e))?;
    if out.status.success() {
        Ok(())
    } else {
        Err(format!(
            "Setup failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
}

fn daemon_unit_action(verb: &str) -> Result<(), String> {
    let out = Command::new("systemctl")
        .args(["--user", verb, "uscreen.service"])
        .output()
        .map_err(|error| format!("systemctl {verb} failed: {error}"))?;
    if out.status.success() {
        Ok(())
    } else {
        Err(format!("systemctl {verb} failed: {}", String::from_utf8_lossy(&out.stderr).trim()))
    }
}

fn start_daemon() -> Result<(), String> {
    // Starting a loaded (but inactive) unit keeps its drop-ins and Android
    // package selection. Only a genuinely absent unit uses standalone mode.
    match Command::new("systemctl")
        .args(["--user", "show", "--property=LoadState", "--value", "uscreen.service"])
        .output()
    {
        Ok(out) if out.status.success() => match String::from_utf8_lossy(&out.stdout).trim() {
            "not-found" => (),
            "" => return Err("systemctl did not report the UScreen service load state".into()),
            _ => return daemon_unit_action("start"),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
        Ok(out) => return Err(format!("systemctl show failed: {}", String::from_utf8_lossy(&out.stderr).trim())),
        Err(error) => return Err(format!("systemctl show failed: {error}")),
    }

    let bin = find_uscreen_bin().ok_or("uscreen binary not found — run `make install`")?;
    let log_dir = PathBuf::from(format!("{}/.local/share/uscreen", home()));
    let _ = std::fs::create_dir_all(&log_dir);
    let log = std::fs::File::create(log_dir.join("daemon.log")).map_err(|e| e.to_string())?;
    let log_err = log.try_clone().map_err(|e| e.to_string())?;
    let mut child = Command::new(bin)
        .arg("start")
        .stdout(log)
        .stderr(log_err)
        .stdin(std::process::Stdio::null())
        .spawn()
        .map_err(|e| format!("Failed to start daemon: {}", e))?;
    // The daemon detaches and keeps running in the background, but the
    // std::process::Child handle must still be waited on or the kernel
    // leaves a zombie behind once it exits. Reap it on a background thread
    // instead of blocking the GUI.
    std::thread::spawn(move || {
        let _ = child.wait();
    });
    Ok(())
}

fn stop_daemon() -> Result<(), String> {
    let bin = find_uscreen_bin().ok_or("uscreen binary not found")?;
    let out = Command::new(bin)
        .arg("stop")
        .output()
        .map_err(|e| format!("Failed to stop daemon: {}", e))?;
    if out.status.success() {
        Ok(())
    } else {
        let reason = String::from_utf8_lossy(&out.stderr);
        Err(if reason.trim().is_empty() {
            format!("Failed to stop daemon: {}", out.status)
        } else {
            reason.trim().into()
        })
    }
}

#[derive(Clone, Copy)]
struct RateEdits {
    fps: Option<u32>,
    bitrate: Option<u32>,
    quality: Option<u32>,
}

impl RateEdits {
    fn args(&self) -> impl Iterator<Item = (&'static str, Option<u32>)> {
        [("--fps", self.fps), ("--bitrate", self.bitrate), ("--quality", self.quality)].into_iter()
    }

    fn apply(self) -> Result<(), String> {
        let bin = find_uscreen_bin().ok_or("uscreen binary not found")?;
        let mut command = Command::new(bin);
        command.arg("apply-rates");
        for (flag, value) in self.args() {
            if let Some(value) = value {
                command.args([flag, &value.to_string()]);
            }
        }
        let output = command.output().map_err(|error| error.to_string())?;
        if output.status.success() {
            Ok(())
        } else {
            Err(String::from_utf8_lossy(&output.stderr).trim().to_owned())
        }
    }
}

#[derive(Clone, Copy)]
enum DaemonAction {
    Start,
    Stop,
    Restart,
    ApplyRates(RateEdits),
}

impl DaemonAction {
    fn run(self) -> Result<(), String> {
        let verb = match self {
            Self::Start => return start_daemon(),
            Self::Stop => "stop",
            Self::Restart => "restart",
            Self::ApplyRates(edits) => return edits.apply(),
        };
        let managed = Command::new("systemctl")
            .args(["--user", "is-active", "--quiet", "uscreen.service"])
            .output()
            .is_ok_and(|out| out.status.success());
        if managed {
            return daemon_unit_action(verb);
        }
        stop_daemon()?;
        if matches!(self, Self::Restart) {
            start_daemon()?;
        }
        Ok(())
    }
}

fn check_encoder(encoder: &str, vaapi_device: &str, ten_bit: bool) -> Result<(), String> {
    let bin = find_uscreen_bin().ok_or("uscreen binary not found — run `make install`")?;
    let mut command = Command::new(bin);
    command.args(["check-encoder", "--vaapi-device", vaapi_device]);
    if ten_bit {
        command.arg("--ten-bit");
    }
    let out = command.args(["--", encoder]).output()
        .map_err(|e| format!("Could not check encoder: {}", e))?;
    if out.status.success() {
        Ok(())
    } else {
        let reason = String::from_utf8_lossy(&out.stderr).trim().to_string();
        Err(if reason.is_empty() { format!("Encoder check failed: {}", out.status) } else { reason })
    }
}

struct EncoderCheck {
    cfg: FileConfig,
    applied: FileConfig,
    contents_to_save: String,
    file_contents: Result<Vec<u8>, std::io::ErrorKind>,
    restart: bool,
    stale: bool,
    result: mpsc::Receiver<Result<(), String>>,
}

struct App {
    ctx: egui::Context,
    cfg: FileConfig,
    saved_cfg: FileConfig,
    status: Arc<Mutex<Status>>,
    message: String,
    encoder_check: Option<EncoderCheck>,
    encoder_error: Option<String>,
    daemon_action: Option<(DaemonAction, mpsc::Receiver<Result<(), String>>)>,
    /// Newer release, if the check made when the window opened found one.
    update: Arc<Mutex<Option<String>>>,
}

const RELEASES_API: &str = "https://api.github.com/repos/majmichu1/UScreen/releases/latest";
const RELEASES_PAGE: &str = "https://github.com/majmichu1/UScreen/releases/latest";

fn os_release_name() -> String {
    std::fs::read_to_string("/etc/os-release")
        .ok()
        .and_then(|t| t.lines().find_map(|l| l.strip_prefix("PRETTY_NAME=").map(|v| v.trim_matches('"').to_string())))
        .unwrap_or_default()
        + " / " + &std::env::var("XDG_CURRENT_DESKTOP").unwrap_or_default()
        + " (" + &std::env::var("XDG_SESSION_TYPE").unwrap_or_default() + ")"
}

fn urlencode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}

fn version_parts(v: &str) -> (u32, u32, u32) {
    let mut it = v.trim().trim_start_matches('v').split('.').map(|p| p.parse().unwrap_or(0));
    (it.next().unwrap_or(0), it.next().unwrap_or(0), it.next().unwrap_or(0))
}

/// One request when the window opens. Reports; never installs.
fn check_for_update() -> Option<String> {
    let out = Command::new("curl")
        .args(["-sS", "--max-time", "4", "-H", "Accept: application/vnd.github+json",
               "-H", concat!("User-Agent: uscreen-gui/", env!("CARGO_PKG_VERSION")), RELEASES_API])
        .output().ok()?;
    if !out.status.success() { return None; }
    let body = String::from_utf8_lossy(&out.stdout);
    let tag = body.split("\"tag_name\"").nth(1)?.split('"').nth(1)?.trim_start_matches('v').to_string();
    (version_parts(&tag) > version_parts(env!("CARGO_PKG_VERSION"))).then_some(tag)
}

impl App {
    fn new(cc: &eframe::CreationContext<'_>) -> Self {
        let cfg = FileConfig::load();
        let status = Arc::new(Mutex::new(Status::default()));

        let update = Arc::new(Mutex::new(None));
        if cfg.check_updates {
            let slot = update.clone();
            std::thread::spawn(move || {
                if let Some(v) = check_for_update() {
                    if let Ok(mut g) = slot.lock() { *g = Some(v); }
                }
            });
        }

        // Background poller: daemon + adb state every 2 seconds
        let status_bg = status.clone();
        std::thread::spawn(move || loop {
            let s = poll_status();
            if let Ok(mut guard) = status_bg.lock() {
                *guard = s;
            }
            std::thread::sleep(Duration::from_secs(2));
        });

        Self {
            ctx: cc.egui_ctx.clone(),
            saved_cfg: cfg.clone(),
            cfg,
            status,
            message: String::new(),
            encoder_check: None,
            encoder_error: None,
            daemon_action: None,
            update,
        }
    }

    fn apply(&mut self, restart: bool) {
        if self.encoder_check.is_some() || self.daemon_action.is_some() {
            return;
        }
        if let Some(edits) = self.saved_cfg.rate_edits(&self.cfg) {
            self.save_rates(edits, restart);
            return;
        }
        let file_contents = std::fs::read(config_path()).map_err(|e| e.kind());
        if let Err(kind) = file_contents.as_ref() {
            if *kind != std::io::ErrorKind::NotFound {
                self.message = format!("Cannot read settings before checking encoder: {}", kind);
                return;
            }
        }
        let (applied, contents_to_save) = match self.saved_cfg.merge_edits(
            &self.cfg, file_contents.as_deref().ok(),
        ) {
            Ok(merged) => merged,
            Err(error) => {
                self.message = format!("Cannot prepare settings: {error}");
                return;
            }
        };
        let encoder = applied.encoder.clone();
        let vaapi_device = applied.vaapi_device.clone();
        let ten_bit = applied.ten_bit && matches!(encoder.as_str(), "hevc_vaapi" | "hevc_nvenc");
        let (tx, result) = mpsc::channel();
        let ctx = self.ctx.clone();
        std::thread::spawn(move || {
            let _ = tx.send(check_encoder(&encoder, &vaapi_device, ten_bit));
            ctx.request_repaint();
        });
        self.encoder_check = Some(EncoderCheck {
            cfg: self.cfg.clone(),
            applied,
            contents_to_save,
            file_contents,
            restart,
            stale: false,
            result,
        });
        self.encoder_error = None;
        self.message = "Checking encoder…".into();
    }

    fn save_rates(&mut self, edits: RateEdits, daemon_running: bool) {
        let saved = (|| -> Result<FileConfig, Box<dyn std::error::Error>> {
            let store = config_store::ConfigStore::lock(config_path())?;
            let current = match store.read() {
                Ok(contents) => Some(contents),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            let (applied, contents) = self.saved_cfg.merge_edits(&self.cfg, current.as_deref())?;
            store.publish(contents.as_bytes())?;
            Ok(applied)
        })();
        match saved {
            Ok(applied) => {
                self.saved_cfg = applied.clone();
                self.cfg = applied;
                self.encoder_error = None;
                self.message = "Settings saved".into();
                if daemon_running {
                    self.begin_daemon_action(DaemonAction::ApplyRates(edits));
                }
            }
            Err(error) => self.message = format!("Save failed: {error}"),
        }
    }

    fn poll_encoder_check(&mut self) {
        let Some(check) = self.encoder_check.as_mut() else { return };
        // Remember intermediate edits too, even if the user changes back.
        check.stale |= self.cfg != check.cfg;
        let result = match check.result.try_recv() {
            Ok(result) => result,
            Err(mpsc::TryRecvError::Empty) => return,
            Err(mpsc::TryRecvError::Disconnected) => Err("Encoder check stopped without a result".into()),
        };
        let check = self.encoder_check.take().unwrap();
        self.ctx.request_repaint();
        if check.stale {
            self.message = "Settings changed during the encoder check. Apply again.".into();
            return;
        }
        let store = match config_store::ConfigStore::lock(config_path()) {
            Ok(store) => store,
            Err(error) => {
                self.message = format!("Cannot lock settings: {error}");
                return;
            }
        };
        if store.read().map_err(|error| error.kind()) != check.file_contents {
            self.message = "Settings changed during the encoder check. Apply again.".into();
            return;
        }
        if let Err(reason) = result {
            self.encoder_error = Some(format!(
                "Cannot use {}: {}\n\nSettings were not saved. The running daemon was left unchanged.",
                check.applied.encoder, reason
            ));
            self.message = "Encoder check failed — settings were not saved".into();
            return;
        }
        let saved = store.publish(check.contents_to_save.as_bytes());
        drop(store);
        match saved {
            Ok(_) => {
                self.cfg = check.applied;
                self.saved_cfg = self.cfg.clone();
                self.message = "Settings saved".into();
                if check.restart {
                    self.begin_daemon_action(DaemonAction::Restart);
                }
            }
            Err(e) => self.message = format!("Save failed: {}", e),
        }
    }

    fn begin_daemon_action(&mut self, action: DaemonAction) {
        let (tx, result) = mpsc::channel();
        let ctx = self.ctx.clone();
        std::thread::spawn(move || {
            let _ = tx.send(action.run());
            ctx.request_repaint();
        });
        self.daemon_action = Some((action, result));
        self.message = match action {
            DaemonAction::Start => "Starting daemon…",
            DaemonAction::Stop => "Stopping daemon…",
            DaemonAction::Restart => "Settings saved — restarting daemon…",
            DaemonAction::ApplyRates(_) => "Settings saved — applying video defaults…",
        }.into();
    }

    fn poll_daemon_action(&mut self) {
        let Some((action, result)) = self.daemon_action.as_ref() else { return };
        self.message = match result.try_recv() {
            Err(mpsc::TryRecvError::Empty) => return,
            Err(mpsc::TryRecvError::Disconnected) => "Daemon action stopped without a result".into(),
            Ok(Err(error)) if matches!(action, DaemonAction::Restart) => {
                format!("Settings saved — restart failed: {error}")
            }
            Ok(Err(error)) if matches!(action, DaemonAction::ApplyRates(_)) => {
                format!("Settings saved — live update unconfirmed: {error}")
            }
            Ok(Err(error)) => error,
            Ok(Ok(())) => match action {
                DaemonAction::Start => "Daemon start requested",
                DaemonAction::Stop => "Daemon stopped",
                DaemonAction::Restart => "Settings saved — daemon start requested",
                DaemonAction::ApplyRates(_) => "Video defaults applied",
            }.into(),
        };
        self.daemon_action = None;
    }
}

fn scale_label(n: u32) -> &'static str {
    match n {
        3 => "Third — very soft",
        _ => "Quarter — very soft",
    }
}

fn status_dot(ui: &mut egui::Ui, on: bool, label: &str, detail: &str) {
    ui.horizontal(|ui| {
        let color = if on {
            egui::Color32::from_rgb(76, 175, 80)
        } else {
            egui::Color32::from_rgb(120, 120, 130)
        };
        let (rect, _) = ui.allocate_exact_size(egui::vec2(10.0, 10.0), egui::Sense::hover());
        ui.painter().circle_filled(rect.center(), 5.0, color);
        ui.label(egui::RichText::new(label).strong());
        if !detail.is_empty() {
            ui.label(egui::RichText::new(detail).weak());
        }
    });
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        ctx.request_repaint_after(Duration::from_secs(1));
        self.poll_daemon_action();
        let busy = self.encoder_check.is_some() || self.daemon_action.is_some();
        let status = self.status.lock().map(|s| s.clone()).unwrap_or_default();

        egui::CentralPanel::default().show(ctx, |ui| {
            // The settings run longer than a small window, and longer than a
            // 1080p screen at 100 % once every section is open. Without this
            // egui simply clips: no scrollbar, and the wheel does nothing (#14).
            egui::ScrollArea::vertical().auto_shrink([false, false]).show(ui, |ui| {
            ui.add_space(6.0);
            ui.heading(egui::RichText::new("UScreen").size(26.0));
            ui.label(egui::RichText::new("USB second display for your tablet").weak());
            ui.horizontal(|ui| {
                if ui.small_button("Report compatibility").on_hover_text(
                    "Opens a GitHub issue pre-filled with your setup. Nothing is sent until you submit it.").clicked()
                {
                    let body = format!(
                        "Result: \n\nDistribution and desktop: {}\nGPU and encoder: {}\nTablet, Android, stylus: {}\nUScreen version: {}\n\nLatency line from the log (optional):\n\nNotes:\n",
                        os_release_name(), self.cfg.encoder, status.tablet_model, env!("CARGO_PKG_VERSION"));
                    let url = format!(
                        "https://github.com/majmichu1/UScreen/issues/new?template=compatibility.yml&title={}&body={}",
                        urlencode("Compatibility: "), urlencode(&body));
                    let _ = Command::new("xdg-open").arg(url).spawn();
                }
                if ui.small_button("Star on GitHub").clicked() {
                    let _ = Command::new("xdg-open").arg("https://github.com/majmichu1/UScreen").spawn();
                }
            });
            if let Some(v) = self.update.lock().ok().and_then(|g| g.clone()) {
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.label(egui::RichText::new(format!("Update available: {}", v)).strong());
                    if ui.link("open release page").clicked() {
                        let _ = Command::new("xdg-open").arg(RELEASES_PAGE).spawn();
                    }
                });
            }
            ui.add_space(12.0);

            // ----- First-run system setup -----
            let needs_setup = status.evdi_count <= 0;
            let missing_pkgs = !status.ffmpeg_ok || !status.adb_ok;
            if needs_setup || missing_pkgs {
                egui::Frame::group(ui.style())
                    .fill(egui::Color32::from_rgb(50, 38, 22))
                    .inner_margin(12.0)
                    .show(ui, |ui| {
                        ui.set_min_width(ui.available_width());
                        ui.label(
                            egui::RichText::new("Setup needed")
                                .strong()
                                .color(egui::Color32::from_rgb(255, 180, 80)),
                        );
                        if missing_pkgs {
                            let mut pkgs = vec![];
                            if !status.ffmpeg_ok {
                                pkgs.push("ffmpeg");
                            }
                            if !status.adb_ok {
                                pkgs.push("android-tools (adb)");
                            }
                            ui.label(format!(
                                "Install with your package manager: {}",
                                pkgs.join(", ")
                            ));
                        }
                        if needs_setup {
                            ui.label(if status.evdi_count < 0 {
                                "The EVDI kernel module is not loaded (install evdi/evdi-dkms)."
                            } else {
                                "The virtual display device needs to be enabled (one time)."
                            });
                            if ui.button("Enable virtual display (asks for password)").clicked()
                            {
                                match run_system_setup() {
                                    Ok(_) => self.message = "System setup complete".into(),
                                    Err(e) => self.message = e,
                                }
                            }
                        }
                    });
                ui.add_space(10.0);
            }

            // ----- Status -----
            egui::Frame::group(ui.style())
                .inner_margin(12.0)
                .show(ui, |ui| {
                    ui.set_min_width(ui.available_width());
                    status_dot(
                        ui,
                        status.daemon_running,
                        if status.daemon_running { "Daemon running" } else { "Daemon stopped" },
                        &if status.daemon_running {
                            format!("PID {}", status.daemon_pid)
                        } else {
                            String::new()
                        },
                    );
                    ui.add_space(4.0);
                    status_dot(
                        ui,
                        status.tablet_connected,
                        if status.tablet_connected { "Tablet connected" } else { "No tablet detected" },
                        &status.tablet_model,
                    );
                    if !status.tablet_connected {
                        ui.add_space(4.0);
                        ui.label(
                            egui::RichText::new(
                                "Plug in via USB and enable USB debugging on the tablet",
                            )
                            .weak()
                            .size(11.0),
                        );
                    }
                });

            ui.add_space(10.0);

            // ----- Start / Stop -----
            ui.horizontal(|ui| {
                if busy { ui.disable(); }
                let big = egui::vec2(ui.available_width(), 34.0);
                if status.daemon_running {
                    if ui
                        .add_sized(big, egui::Button::new(egui::RichText::new("Stop").size(16.0)))
                        .clicked()
                    {
                        self.begin_daemon_action(DaemonAction::Stop);
                    }
                } else if ui
                    .add_sized(big, egui::Button::new(egui::RichText::new("Start").size(16.0)))
                    .clicked()
                {
                    self.begin_daemon_action(DaemonAction::Start);
                }
            });

            ui.add_space(14.0);
            ui.separator();
            ui.add_space(8.0);

            // ----- Settings -----
            ui.label(egui::RichText::new("Settings").strong().size(15.0));
            ui.add_space(8.0);

            egui::Grid::new("settings")
                .num_columns(2)
                .spacing([16.0, 10.0])
                .show(ui, |ui| {
                    ui.label("Encoder");
                    egui::ComboBox::from_id_salt("encoder")
                        .selected_text(match self.cfg.encoder.as_str() {
                            "h264_nvenc" => "NVIDIA H.264 (NVENC)",
                            "hevc_nvenc" => "NVIDIA HEVC (NVENC)",
                            "h264_vaapi" | "vaapih264enc" => "AMD / Intel H.264 (VAAPI)",
                            "hevc_vaapi" => "AMD / Intel HEVC (VAAPI)",
                            "libx264" => "CPU (libx264)",
                            other => other,
                        })
                        .show_ui(ui, |ui| {
                            ui.selectable_value(
                                &mut self.cfg.encoder,
                                "h264_nvenc".to_string(),
                                "NVIDIA H.264 (NVENC)",
                            );
                            ui.selectable_value(
                                &mut self.cfg.encoder,
                                "hevc_nvenc".to_string(),
                                "NVIDIA HEVC (NVENC)",
                            );
                            ui.selectable_value(
                                &mut self.cfg.encoder,
                                "h264_vaapi".to_string(),
                                "AMD / Intel H.264 (VAAPI)",
                            );
                            ui.selectable_value(
                                &mut self.cfg.encoder,
                                "hevc_vaapi".to_string(),
                                "AMD / Intel HEVC (VAAPI)",
                            );
                            ui.selectable_value(
                                &mut self.cfg.encoder,
                                "libx264".to_string(),
                                "CPU (libx264)",
                            );
                        });
                    ui.end_row();

                    ui.label("Quality");
                    ui.vertical(|ui| {
                        // Shown the intuitive way round — dragging right means
                        // sharper — while the stored value is the encoder's
                        // quantiser, where lower is better.
                        let mut sharpness =
                            (MAX_QUALITY - self.cfg.quality.clamp(MIN_QUALITY, MAX_QUALITY)) as f32;
                        let span = (MAX_QUALITY - MIN_QUALITY) as f32;
                        if ui
                            .add(egui::Slider::new(&mut sharpness, 0.0..=span).show_value(false))
                            .changed()
                        {
                            self.cfg.quality = MAX_QUALITY - sharpness.round() as u32;
                        }
                        ui.label(
                            egui::RichText::new(
                                "This, not the bitrate, sets how sharp text looks",
                            )
                            .weak()
                            .size(11.0),
                        );
                    });
                    ui.end_row();

                    ui.label("Bitrate ceiling");
                    ui.vertical(|ui| {
                        let mut mbps = self.cfg.bitrate as f32 / 1000.0;
                        // Capped at what the USB transport actually sustains:
                        // past that the encoder just outruns the link and the
                        // extra bits turn into queueing delay, not sharpness.
                        if ui
                            .add(egui::Slider::new(&mut mbps, 5.0..=60.0).suffix(" Mbps"))
                            .changed()
                        {
                            self.cfg.bitrate = (mbps * 1000.0) as u32;
                        }
                        ui.label(
                            egui::RichText::new(
                                "Only a cap for bursts — a desktop streams well below it",
                            )
                            .weak()
                            .size(11.0),
                        );
                    });
                    ui.end_row();

                    ui.label("Frame rate");
                    let frame_rate = if self.cfg.fps == AUTO_FPS {
                        "Auto for all tablets".to_owned()
                    } else {
                        format!("{} fps", self.cfg.fps)
                    };
                    egui::ComboBox::from_id_salt("fps")
                        .selected_text(frame_rate)
                        .show_ui(ui, |ui| {
                            ui.selectable_value(&mut self.cfg.fps, AUTO_FPS, "Auto for all tablets");
                            for f in [30u32, 60, 90, 120] {
                                ui.selectable_value(&mut self.cfg.fps, f, format!("{} fps", f));
                            }
                        });
                    ui.end_row();

                    ui.label("Security");
                    ui.vertical(|ui| {
                        ui.checkbox(&mut self.cfg.require_token, "Require the session token");
                        ui.label(egui::RichText::new(
                            "Off only for an app older than 1.1.0. Without it any local process \
                             can read the screen and inject input.").small().weak());
                    });
                    ui.end_row();

                    ui.label("Updates");
                    ui.checkbox(&mut self.cfg.check_updates, "Check for a newer release on start");
                    ui.end_row();

                    ui.label("Connection");
                    ui.vertical(|ui| {
                        egui::ComboBox::from_id_salt("adb_transport")
                            .selected_text(match self.cfg.adb_transport.as_str() {
                                "usb" => "USB only",
                                "wifi" => "Wi-Fi only",
                                _ => "Automatic (USB first)",
                            })
                            .show_ui(ui, |ui| {
                                for (v, label) in [
                                    ("auto", "Automatic (USB first)"),
                                    ("usb", "USB only"),
                                    ("wifi", "Wi-Fi only"),
                                ] {
                                    ui.selectable_value(&mut self.cfg.adb_transport, v.to_string(), label);
                                }
                            });
                        ui.label(egui::RichText::new(
                            "Which adb link the tablet is driven over. Applies on the next start.")
                            .small().weak());
                    });
                    ui.end_row();

                    ui.label("Position");
                    egui::ComboBox::from_id_salt("position")
                        .selected_text(match self.cfg.position.as_str() {
                            "left" => "Left of the other screens",
                            "above" => "Above the other screens",
                            "below" => "Below the other screens",
                            _ => "Right of the other screens",
                        })
                        .show_ui(ui, |ui| {
                            for (v, label) in [
                                ("right", "Right of the other screens"),
                                ("left", "Left of the other screens"),
                                ("above", "Above the other screens"),
                                ("below", "Below the other screens"),
                            ] {
                                ui.selectable_value(&mut self.cfg.position, v.to_string(), label);
                            }
                        });
                    ui.end_row();

                    ui.label("Colour depth");
                    ui.vertical(|ui| {
                        let hevc = self.cfg.encoder.contains("hevc");
                        ui.add_enabled(
                            hevc,
                            egui::Checkbox::new(&mut self.cfg.ten_bit, "10-bit (HEVC Main10)"),
                        );
                        ui.label(
                            egui::RichText::new(if hevc {
                                "Smooths banding on gradients. The desktop itself is 8-bit, \
                                 so this adds precision, not colour."
                            } else {
                                "Needs the HEVC encoder — H.264 here is 8-bit only."
                            })
                            .small()
                            .weak(),
                        );
                    });
                    ui.end_row();

                    ui.label("Resolution");
                    ui.vertical(|ui| {
                        ui.checkbox(&mut self.cfg.auto_resolution, "Auto (match the tablet)");
                        ui.horizontal(|ui| {
                            ui.add_enabled(
                                !self.cfg.auto_resolution,
                                egui::DragValue::new(&mut self.cfg.width)
                                    .range(640..=8192)
                                    .speed(8),
                            );
                            ui.label("×");
                            ui.add_enabled(
                                !self.cfg.auto_resolution,
                                egui::DragValue::new(&mut self.cfg.height)
                                    .range(480..=8192)
                                    .speed(8),
                            );
                        });
                        if self.cfg.auto_resolution {
                            ui.label(
                                egui::RichText::new(format!(
                                    "currently {} × {}",
                                    self.cfg.width, self.cfg.height
                                ))
                                .weak()
                                .size(11.0),
                            );
                        }
                    });
                    ui.end_row();

                    ui.label("Mode");
                    ui.vertical(|ui| {
                        ui.checkbox(
                            &mut self.cfg.pen_only,
                            "Graphics tablet instead of a second screen",
                        );
                        ui.label(
                            egui::RichText::new(
                                "Nothing is streamed: the pen drives this machine's own \
                                 screen, so there is no display latency at all. Pressure, \
                                 tilt and the eraser still work.",
                            )
                            .weak()
                            .size(11.0),
                        );
                    });
                    ui.end_row();

                    ui.label("Stream detail");
                    ui.vertical(|ui| {
                        egui::ComboBox::from_id_salt("stream_scale")
                            .selected_text(match self.cfg.stream_scale {
                                1 => "Full — sharpest",
                                2 => "Half — lowest latency",
                                n => scale_label(n),
                            })
                            .show_ui(ui, |ui| {
                                ui.selectable_value(&mut self.cfg.stream_scale, 1,
                                    "Full — sharpest");
                                ui.selectable_value(&mut self.cfg.stream_scale, 2,
                                    "Half — lowest latency");
                            });
                        ui.label(
                            egui::RichText::new(
                                "The desktop keeps its full resolution either way. Half sends \
                                 a quarter of the pixels, which the tablet decodes sooner — \
                                 good for games, softer for text.",
                            )
                            .weak()
                            .size(11.0),
                        );
                    });
                    ui.end_row();

                    ui.label("Plug & play");
                    ui.vertical(|ui| {
                        ui.checkbox(
                            &mut self.cfg.auto_launch_app,
                            "Open the app on the tablet automatically",
                        );
                        ui.label(egui::RichText::new(
                            "With app auto-launch on, authorized ADB tablets with UScreen installed can get a slot. \
                             With it off, closing the tablet app frees its slot. USB and Wi-Fi count once per tablet.")
                            .small().weak());
                        ui.horizontal(|ui| {
                            ui.label("Tablet limit");
                            let label = match self.cfg.max_tablets {
                                TabletLimit::Auto => "Automatic".into(),
                                TabletLimit::Fixed(limit) => limit.to_string(),
                            };
                            egui::ComboBox::from_id_salt("tablet_limit")
                                .selected_text(label)
                                .show_ui(ui, |ui| {
                                    ui.selectable_value(
                                        &mut self.cfg.max_tablets,
                                        TabletLimit::Auto,
                                        "Automatic",
                                    );
                                    for limit in 1..=TabletLimit::MAX_FIXED {
                                        ui.selectable_value(
                                            &mut self.cfg.max_tablets,
                                            TabletLimit::Fixed(limit),
                                            limit.to_string(),
                                        );
                                    }
                                });
                        });
                        ui.label(egui::RichText::new(
                            "Automatic uses the available EVDI displays. A number sets a maximum.")
                            .small().weak());
                        ui.checkbox(
                            &mut self.cfg.pointer_handoff,
                            "Leave the mouse cursor where the pen was lifted",
                        )
                        .on_hover_text(
                            "Off: the pen and touch only drive the tablet's screen, \
                             and the mouse cursor stays wherever it was.",
                        );
                        let mut auto = status.autostart;
                        if ui
                            .add_enabled(!busy && self.daemon_action.is_none(),
                                egui::Checkbox::new(&mut auto, "Start UScreen with the desktop"))
                            .changed()
                        {
                            match set_autostart(auto) {
                                Ok(_) => {
                                    self.message = if auto {
                                        "Autostart on — plugging the cable in is now enough".into()
                                    } else {
                                        "Autostart off".into()
                                    }
                                }
                                Err(e) => self.message = e,
                            }
                        }
                    });
                    ui.end_row();
                });

            ui.add_space(12.0);

            let dirty = self.cfg != self.saved_cfg;
            ui.horizontal(|ui| {
                let label = if status.daemon_running {
                    if self.saved_cfg.rate_edits(&self.cfg).is_some() { "Apply" } else { "Apply & restart" }
                } else {
                    "Save"
                };
                if ui
                    .add_enabled(dirty && !busy && self.daemon_action.is_none(), egui::Button::new(label))
                    .clicked()
                {
                    self.apply(status.daemon_running);
                }
                if dirty && ui.button("Discard").clicked() {
                    self.cfg = self.saved_cfg.clone();
                }
            });

            if !self.message.is_empty() {
                ui.add_space(8.0);
                ui.label(egui::RichText::new(&self.message).weak());
            }

            // In the flow, not pinned to the bottom: a bottom-up layout
            // inside a scroll area put this on top of whatever the last
            // line was — the status message, in the report (#16).
            ui.add_space(12.0);
            ui.label(
                egui::RichText::new(format!("config: {}", config_path().display()))
                    .weak()
                    .size(10.0),
            );
            });
        });
        self.poll_encoder_check();
        if let Some(error) = self.encoder_error.clone() {
            egui::Window::new("Encoder unavailable")
                .collapsible(false)
                .resizable(false)
                .show(ctx, |ui| {
                    ui.colored_label(ui.visuals().warn_fg_color, error);
                    if ui.button("OK").clicked() {
                        self.encoder_error = None;
                    }
                });
        }
    }
}

fn main() -> eframe::Result {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([400.0, 600.0])
            .with_min_inner_size([360.0, 520.0])
            .with_app_id("uscreen")
            // Window icon from the same picture as the launcher and tray, so
            // the task bar shows it even where the theme icon is not installed.
            .with_icon(egui::IconData {
                rgba: include_bytes!("../../packaging/icons/uscreen-64.rgba").to_vec(),
                width: 64,
                height: 64,
            }),
        ..Default::default()
    };
    eframe::run_native(
        "UScreen",
        options,
        Box::new(|cc| Ok(Box::new(App::new(cc)))),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gui_keeps_automatic_tablet_slots_when_saving_other_settings() {
        for (mode, expected) in [
            ("\"auto\"", toml::Value::String("auto".into())),
            ("3", toml::Value::Integer(3)),
        ] {
            let source = format!("max_tablets = {mode}\nencoder = \"libx264\"\nfps = 30\n");
            let mut config: FileConfig = toml::from_str(&source).unwrap();
            assert_eq!(config.encoder, "libx264");
            config.fps = 45;
            let saved = toml::Value::try_from(config).unwrap();
            assert_eq!(saved["max_tablets"], expected);
            assert_eq!(saved["fps"].as_integer(), Some(45));
        }
    }

    fn isolated(name: &str, script: &str) -> bool {
        if std::env::var("USCREEN_ENCODER_TEST_CASE").as_deref() == Ok(name) {
            return true;
        }
        let root = std::env::temp_dir().join(format!("uscreen-{name}-{}", std::process::id()));
        std::fs::create_dir_all(root.join(".local/bin")).unwrap();
        if !script.is_empty() {
            let bin = root.join(".local/bin/uscreen");
            std::fs::write(&bin, script).unwrap();
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let result = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("tests::{name}"), "--nocapture"])
            .env("HOME", &root)
            .env("PATH", &root)
            .env("USCREEN_ENCODER_TEST_CASE", name)
            .status().unwrap();
        std::fs::remove_dir_all(root).unwrap();
        assert!(result.success());
        false
    }

    fn app_with_encoder(encoder: &str) -> App {
        let saved = FileConfig { encoder: "libx264".into(), ..FileConfig::default() };
        saved.save().unwrap();
        App {
            ctx: egui::Context::default(),
            cfg: FileConfig { encoder: encoder.into(), ..saved.clone() },
            saved_cfg: saved,
            status: Arc::new(Mutex::new(Status::default())),
            message: String::new(),
            encoder_check: None,
            encoder_error: None,
            daemon_action: None,
            update: Arc::new(Mutex::new(None)),
        }
    }

    fn wait_for_check(app: &mut App) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while app.encoder_check.is_some() {
            app.poll_encoder_check();
            assert!(std::time::Instant::now() < deadline, "Encoder check did not finish");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn wait_for_daemon_action(app: &mut App) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while app.daemon_action.is_some() {
            app.poll_daemon_action();
            assert!(std::time::Instant::now() < deadline, "Daemon action did not finish");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn unavailable_encoder_preserves_saved_settings() {
        // Keep HOME and the host executable isolated from the user's daemon.
        if std::env::var_os("USCREEN_ENCODER_TEST_CHILD").is_none() {
            let root = std::env::temp_dir().join(format!("uscreen-encoder-test-{}", std::process::id()));
            std::fs::create_dir_all(root.join(".local/bin")).unwrap();
            let bin = root.join(".local/bin/uscreen");
            std::fs::write(&bin, "#!/bin/sh\necho 'Cannot load libcuda.so.1' >&2\nexit 1\n").unwrap();
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o700)).unwrap();
            let result = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "tests::unavailable_encoder_preserves_saved_settings", "--nocapture"])
                .env("HOME", &root)
                .env("USCREEN_ENCODER_TEST_CHILD", "1")
                .status().unwrap();
            std::fs::remove_dir_all(root).unwrap();
            assert!(result.success());
            return;
        }

        let saved = FileConfig { encoder: "libx264".into(), ..FileConfig::default() };
        saved.save().unwrap();
        let original = std::fs::read(config_path()).unwrap();
        let mut app = App {
            ctx: egui::Context::default(),
            cfg: FileConfig { encoder: "h264_nvenc".into(), ..saved.clone() },
            saved_cfg: saved.clone(),
            status: Arc::new(Mutex::new(Status::default())),
            message: String::new(),
            encoder_check: None,
            encoder_error: None,
            daemon_action: None,
            update: Arc::new(Mutex::new(None)),
        };
        app.apply(false);
        assert_eq!(std::fs::read(config_path()).unwrap(), original,
            "An unchecked encoder must not replace the saved config");
        assert_eq!(app.saved_cfg, saved);
    }

    #[test]
    fn failed_check_warns_without_restarting() {
        if !isolated("failed_check_warns_without_restarting", "#!/bin/sh\nif [ \"$1\" = check-encoder ]; then\n echo 'Cannot load libcuda.so.1' >&2\n exit 1\nfi\necho \"$1\" >> \"$HOME/daemon-actions\"\n") { return; }
        let mut app = app_with_encoder("h264_nvenc");
        let original = std::fs::read(config_path()).unwrap();
        app.apply(true);
        wait_for_check(&mut app);
        let warning = app.encoder_error.as_deref().expect("A visible warning is required");
        assert!(warning.contains("h264_nvenc") && warning.contains("Cannot load libcuda.so.1"));
        assert_eq!(std::fs::read(config_path()).unwrap(), original);
        assert_eq!(app.saved_cfg.encoder, "libx264");
        assert!(!PathBuf::from(home()).join("daemon-actions").exists());
    }

    #[test]
    fn successful_check_saves_the_selection() {
        if !isolated("successful_check_saves_the_selection", "#!/bin/sh\nexit 0\n") { return; }
        let mut app = app_with_encoder("h264_nvenc");
        app.apply(false);
        wait_for_check(&mut app);
        assert_eq!(FileConfig::load().encoder, "h264_nvenc");
        assert_eq!(app.saved_cfg, app.cfg);
        assert!(app.encoder_error.is_none());
    }

    #[test]
    fn failed_stop_prevents_restart() {
        if !isolated("failed_stop_prevents_restart", r#"#!/bin/sh
case "$1" in
    stop) echo 'Daemon did not exit' >&2; exit 1 ;;
    start) echo start > "$HOME/daemon-actions" ;;
esac
"#) { return; }
        let mut app = app_with_encoder("h264_nvenc");
        app.apply(true);
        wait_for_check(&mut app);
        wait_for_daemon_action(&mut app);
        assert_eq!(FileConfig::load().encoder, "h264_nvenc");
        assert!(app.message.contains("Daemon did not exit"), "{}", app.message);
        assert!(!PathBuf::from(home()).join("daemon-actions").exists());
    }

    #[test]
    fn applying_video_defaults_does_not_restart_the_daemon() {
        if !isolated("applying_video_defaults_does_not_restart_the_daemon", r#"#!/bin/sh
printf '%s\n' "$*" >> "$HOME/daemon-actions"
test "$1" = apply-rates
"#) {
            return;
        }
        let mut app = app_with_encoder("libx264");
        app.cfg.fps = AUTO_FPS;
        app.cfg.quality = 16;
        app.apply(true);
        assert!(app.encoder_check.is_none());
        wait_for_daemon_action(&mut app);
        assert_eq!(app.message, "Video defaults applied");
        assert_eq!(FileConfig::load().fps, AUTO_FPS);
        assert_eq!(FileConfig::load().quality, 16);
        assert_eq!(
            std::fs::read_to_string(PathBuf::from(home()).join("daemon-actions")).unwrap(),
            "apply-rates --fps 0 --quality 16\n"
        );
    }

    #[test]
    fn inactive_installed_service_starts_via_systemd() {
        if !isolated("inactive_installed_service_starts_via_systemd", r#"#!/bin/sh
echo standalone > "$HOME/standalone"
"#) {
            return;
        }
        use std::os::unix::fs::PermissionsExt;
        let root = PathBuf::from(home());
        let systemctl = root.join("systemctl");
        std::fs::write(&systemctl, r#"#!/bin/sh
printf '%s\n' "$*" >> "$HOME/unit-actions"
case "$2" in
    show) printf '%s\n' loaded ;;
    start) test ! -f "$HOME/start-fails" || { echo 'User unit start failed' >&2; exit 1; } ;;
    *) exit 1 ;;
esac
"#).unwrap();
        std::fs::set_permissions(&systemctl, std::fs::Permissions::from_mode(0o700)).unwrap();
        DaemonAction::Start.run().unwrap();
        assert_eq!(std::fs::read_to_string(root.join("unit-actions")).unwrap(),
            "--user show --property=LoadState --value uscreen.service\n--user start uscreen.service\n");
        std::fs::write(root.join("start-fails"), "").unwrap();
        assert!(DaemonAction::Start.run().unwrap_err().contains("User unit start failed"));
        assert!(!root.join("standalone").exists());
    }

    #[test]
    fn missing_user_service_keeps_the_standalone_start() {
        if !isolated("missing_user_service_keeps_the_standalone_start", r#"#!/bin/sh
echo "$1" > "$HOME/standalone"
"#) {
            return;
        }
        use std::os::unix::fs::PermissionsExt;
        let root = PathBuf::from(home());
        let systemctl = root.join("systemctl");
        std::fs::write(&systemctl, r#"#!/bin/sh
if [ "$2" = show ]; then
    printf '%s\n' not-found
else
    exit 1
fi
"#).unwrap();
        std::fs::set_permissions(&systemctl, std::fs::Permissions::from_mode(0o700)).unwrap();
        DaemonAction::Start.run().unwrap();
        let started = root.join("standalone");
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !started.exists() {
            assert!(std::time::Instant::now() < deadline, "Standalone daemon did not start");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(std::fs::read_to_string(started).unwrap(), "start\n");
    }

    #[test]
    fn managed_restart_stays_with_systemd() {
        if !isolated("managed_restart_stays_with_systemd", "#!/bin/sh\nexit 1\n") {
            return;
        }
        use std::os::unix::fs::PermissionsExt;
        let root = PathBuf::from(home());
        let systemctl = root.join("systemctl");
        std::fs::write(&systemctl, r#"#!/bin/sh
printf '%s\n' "$*" >> "$HOME/daemon-actions"
case "$2" in
    is-active | restart) exit 0 ;;
    *) exit 1 ;;
esac
"#).unwrap();
        std::fs::set_permissions(&systemctl, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut app = app_with_encoder("libx264");
        app.begin_daemon_action(DaemonAction::Restart);
        wait_for_daemon_action(&mut app);
        assert_eq!(app.message, "Settings saved — daemon start requested");
        assert_eq!(std::fs::read_to_string(root.join("daemon-actions")).unwrap(),
            "--user is-active --quiet uscreen.service\n--user restart uscreen.service\n");
    }

    #[test]
    fn edits_during_slow_check_discard_the_result() {
        if !isolated("edits_during_slow_check_discard_the_result", "#!/bin/sh\n/usr/bin/sleep 1\nexit 0\n") { return; }
        let mut app = app_with_encoder("h264_nvenc");
        let original = std::fs::read(config_path()).unwrap();
        let started = std::time::Instant::now();
        app.apply(false);
        assert!(started.elapsed() < Duration::from_millis(500), "Checking must not block the GUI thread");
        app.cfg.bitrate = 30_000;
        app.poll_encoder_check();
        app.cfg.bitrate = 20_000;
        wait_for_check(&mut app);
        assert_eq!(std::fs::read(config_path()).unwrap(), original);
        assert_eq!(app.saved_cfg.encoder, "libx264");
        assert!(app.message.contains("Apply again"));
    }

    #[test]
    fn missing_host_warns_without_saving() {
        if !isolated("missing_host_warns_without_saving", "") { return; }
        let mut app = app_with_encoder("h264_nvenc");
        app.apply(false);
        wait_for_check(&mut app);
        assert!(app.encoder_error.as_deref().unwrap().contains("uscreen binary not found"));
        assert_eq!(FileConfig::load().encoder, "libx264");
    }

    #[test]
    fn review_probe_passes_the_exact_gui_device() {
        if !isolated("review_probe_passes_the_exact_gui_device", "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$HOME/probe-args\"\nexit 1\n") { return; }
        let mut app = app_with_encoder("h264_vaapi");
        let mut disk = FileConfig::load();
        disk.vaapi_device = "/dev/dri/renderD129".into();
        disk.save().unwrap();
        let original = std::fs::read(config_path()).unwrap();
        for device in ["/dev/dri/renderD128", ""] {
            app.cfg.vaapi_device = device.into();
            app.apply(false);
            wait_for_check(&mut app);
            assert_eq!(std::fs::read_to_string(PathBuf::from(home()).join("probe-args")).unwrap(),
                format!("check-encoder\n--vaapi-device\n{device}\n--\nh264_vaapi\n"));
            assert_eq!(std::fs::read(config_path()).unwrap(), original);
        }
    }

    #[test]
    fn review_concurrent_disk_updates_are_preserved() {
        if !isolated("review_concurrent_disk_updates_are_preserved", "#!/bin/sh\n/usr/bin/sleep 1\nexit 0\n") { return; }
        let mut app = app_with_encoder("h264_vaapi");
        app.cfg.vaapi_device = "/dev/dri/renderD128".into();
        app.apply(false);
        let mut external = FileConfig::load();
        external.vaapi_device = "/dev/dri/renderD129".into();
        external.save().unwrap();
        let original = std::fs::read(config_path()).unwrap();
        wait_for_check(&mut app);
        assert_eq!(std::fs::read(config_path()).unwrap(), original,
            "An asynchronous check must not overwrite a configuration written during its probe");
        assert_eq!(app.saved_cfg.vaapi_device, "");
        assert!(app.message.contains("Apply again"));
    }

    #[test]
    fn edits_keep_tablet_profiles_saved_before_apply() {
        if !isolated("edits_keep_tablet_profiles_saved_before_apply",
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$HOME/probe-args\"\nexit 0\n")
        {
            return;
        }
        let mut app = app_with_encoder("libx264");
        app.cfg.fps = 45;
        let path = config_path();
        let mut disk: toml::Table = toml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        disk.insert("encoder".into(), toml::Value::String("h264_vaapi".into()));
        disk.insert("tablet_profiles_revision".into(), toml::Value::Integer(2));
        disk.insert("tablets".into(), toml::from_str(r#"[Pad200]
width = 1920
height = 1200
"#).unwrap());
        std::fs::write(&path, toml::to_string(&disk).unwrap()).unwrap();
        app.apply(false);
        wait_for_check(&mut app);

        let disk: toml::Table = toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(disk["fps"].as_integer(), Some(45));
        assert!(disk["tablets"].get("Pad200").is_some(), "GUI erased a newer tablet profile");
        assert_eq!(disk["tablet_profiles_revision"].as_integer(), Some(2));
        assert_eq!(disk["encoder"].as_str(), Some("h264_vaapi"));
        assert_eq!(app.saved_cfg.encoder, "h264_vaapi");
        assert!(!PathBuf::from(home()).join("probe-args").exists(), "Saving only a rate probed an encoder");
    }

    #[test]
    fn review_autostart_is_disabled_during_a_probe() {
        if !isolated("review_autostart_is_disabled_during_a_probe", "") { return; }
        let mut app = app_with_encoder("libx264");
        app.status.lock().unwrap().autostart = true;
        let (_tx, result) = mpsc::channel();
        app.encoder_check = Some(EncoderCheck {
            cfg: app.cfg.clone(),
            applied: app.cfg.clone(),
            contents_to_save: String::new(),
            file_contents: std::fs::read(config_path()).map_err(|e| e.kind()),
            restart: true, stale: false, result,
        });
        let ctx = egui::Context::default();
        ctx.enable_accesskit();
        let mut frame = eframe::Frame::_new_kittest();
        for checking in [true, false] {
            if !checking { app.encoder_check = None; }
            let output = ctx.run(egui::RawInput {
                screen_rect: Some(egui::Rect::from_min_size(egui::Pos2::ZERO, egui::vec2(1200.0, 3000.0))),
                ..Default::default()
            }, |ctx| eframe::App::update(&mut app, ctx, &mut frame));
            let tree = output.platform_output.accesskit_update.unwrap();
            let checkbox = tree.nodes.iter().map(|(_, node)| node)
                .find(|node| node.label() == Some("Start UScreen with the desktop"))
                .expect("Autostart checkbox must be present in the rendered UI");
            assert_eq!(checkbox.is_disabled(), checking,
                "Autostart must not stop the daemon underneath an in-flight Apply & restart");
        }
    }
}
