use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[path = "../../shared/tablet_limit.rs"]
mod tablet_limit;
pub use tablet_limit::TabletLimit;

/// Highest bitrate the USB transport actually sustains. Beyond this the encoder
/// outruns the link, frames pile up in every queue along the way and latency
/// grows without bound — the stream does not get sharper, only later.
///
/// This is a hard ceiling rather than a hint because the value is persisted:
/// a bad number pushed once from the tablet stays in the config file and keeps
/// poisoning every subsequent run.
pub const MAX_BITRATE_KBPS: u32 = 60_000;
pub const MIN_BITRATE_KBPS: u32 = 1_000;

pub const AUTO_FPS: u32 = 0;
pub const DEFAULT_FPS: u32 = 60;
pub const MAX_FPS: u32 = 120;
pub const MIN_FPS: u32 = 10;

pub fn sanitize_fps(fps: u32) -> u32 {
    if fps == AUTO_FPS { AUTO_FPS } else { fps.clamp(MIN_FPS, MAX_FPS) }
}

/// Constant-quality target for the encoder (lower = sharper, more bits).
///
/// 18 rather than a more conservative value because bandwidth stopped being the
/// constraint: in constant-quality mode a desktop streams at a few Mbps against
/// a ceiling tens of times higher, so spending bits on crisp text is close to
/// free. Text sharpness is ultimately limited by 4:2:0 chroma subsampling, not
/// by this number — below roughly 16 there is nothing left to gain.
pub const DEFAULT_QUALITY: u32 = 18;
pub const MIN_QUALITY: u32 = 12;
pub const MAX_QUALITY: u32 = 32;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum MirrorSourceId {
    Tablet(String),
    X11Output(String),
}

impl MirrorSourceId {
    pub fn name(&self) -> &str {
        match self {
            Self::Tablet(id) | Self::X11Output(id) => id,
        }
    }
}

/// What one tablet reported about itself, and anything set specifically for
/// it, keyed in the config by its adb serial.
///
/// Two tablets are rarely the same size, and the panel size goes into the
/// EDID, so without this the daemon starts every session with whatever the
/// last tablet was and rebuilds the display as soon as this one says what it
/// really is — several helper restarts and, on a slow machine, half a minute
/// before the first picture. Remembering per serial builds the right display
/// first time, and is the natural place to hang per-tablet settings.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Default)]
#[serde(default)]
pub struct TabletProfile {
    /// Model name, so the file reads sensibly to a human.
    pub label: String,
    pub width: u32,
    pub height: u32,
    /// Panel size in millimetres; feeds the EDID and so the desktop's scale.
    pub width_mm: u32,
    pub height_mm: u32,
    /// Preferred virtual output index. Its EDID is tied to the index.
    pub display_slot: Option<u32>,
    /// Mirror this tablet's display over ADB. Use another active
    /// display if the preferred source is absent. The mirror uses no slot.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mirror_source: Option<String>,
    /// Permit authenticated role requests from this tablet's app in either role.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub apk_role_managed: Option<bool>,
    /// Prefer the reduced H.264 rendition for devices with a limited decoder.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mirror_preview: Option<bool>,
    /// Last explicit monitor choice, independent of its current display number.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mirror_selection: Option<MirrorSourceId>,
    /// Set only where this tablet should differ from the global settings.
    pub fps: Option<u32>,
    /// Highest refresh reported by the authenticated tablet at its native size.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub panel_fps: Option<u32>,
    pub bitrate: Option<u32>,
    pub quality: Option<u32>,
    /// Prefer the software AVC encoder when streaming at up to 5 Mbit/s and 30 fps.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub low_bitrate_software_avc: Option<bool>,
    /// Prefer hardware HEVC for a tablet with a proven high-rate HEVC decoder.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hevc_vaapi: Option<bool>,
    pub stream_scale: Option<u32>,
    pub position: Option<String>,
    #[serde(flatten)]
    pub extra: toml::Table,
}

impl TabletProfile {
    /// Whether this tablet's own dimensions are known.
    pub fn has_display(&self) -> bool {
        self.width > 0 && self.height > 0
    }

    /// Older daemon versions saved settings under the ADB transport name.
    pub fn with_legacy_settings(&self, legacy: &Self) -> Self {
        let mut profile = self.clone();
        if !profile.has_display() {
            (profile.width, profile.height) = (legacy.width, legacy.height);
        }
        if profile.width_mm == 0 || profile.height_mm == 0 {
            (profile.width_mm, profile.height_mm) = (legacy.width_mm, legacy.height_mm);
        }
        if profile.label.is_empty() {
            profile.label.clone_from(&legacy.label);
        }
        profile.fps = profile.fps.or(legacy.fps);
        profile.panel_fps = profile.panel_fps.or(legacy.panel_fps);
        profile.bitrate = profile.bitrate.or(legacy.bitrate);
        profile.quality = profile.quality.or(legacy.quality);
        profile.low_bitrate_software_avc = profile.low_bitrate_software_avc.or(legacy.low_bitrate_software_avc);
        profile.hevc_vaapi = profile.hevc_vaapi.or(legacy.hevc_vaapi);
        profile.stream_scale = profile.stream_scale.or(legacy.stream_scale);
        profile
    }
}

impl TabletLimit {
    pub fn capacity(self, cards: usize, video_port: u16, input_port: u16) -> u32 {
        let port_pairs = u32::from((u16::MAX - video_port.max(input_port)) / 2) + 1;
        let mut slots = (cards as u32).min(port_pairs);
        if video_port % 2 == input_port % 2 {
            // With the same parity, video and input port ranges can overlap.
            slots = slots.min(u32::from(video_port.abs_diff(input_port) / 2).max(1));
        }
        match self {
            Self::Auto => slots,
            Self::Fixed(limit) => slots.min(limit),
        }
    }
}

/// Persistent settings, shared by the CLI daemon, the GUI and the tablet app
/// (which pushes changes over the input WebSocket).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(default)]
pub struct FileConfig {
    pub encoder: String,
    pub fps: u32,
    /// kbps
    pub bitrate: u32,
    pub width: u32,
    pub height: u32,
    /// Encoder constant-quality target: lower is sharper and costs more bits.
    ///
    /// This, not the bitrate, is what governs picture quality now that the
    /// encoder runs in constant-quality mode — the bitrate is only a ceiling
    /// for bursts, and on a desktop the stream sits far below it.
    pub quality: u32,
    /// Integer downscale for the stream only; the desktop keeps its native
    /// mode. 1 = native, 2 = half. Trades sharpness for latency: the tablet's
    /// decoder costs roughly 7-8ms fixed plus 1.2ms per megapixel, so fewer
    /// pixels arrive on screen sooner.
    pub stream_scale: u32,
    /// Use the tablet as a graphics tablet for the laptop's own screen rather
    /// than as a second display: no capture, no encoding, nothing streamed —
    /// the pen and touch simply drive the screen you are already looking at.
    /// For drawing that removes display latency from the loop entirely, which
    /// is worth more than any amount of tuning the video path.
    pub pen_only: bool,
    /// Where the virtual screen sits relative to the physical ones:
    /// "right" (default), "left", "above" or "below". Anything else is
    /// treated as "right" rather than refusing to start over a typo.
    pub position: String,
    /// Encode in 10 bits (HEVC Main10). The captured desktop is 8-bit and
    /// cannot be otherwise, so this adds no colour — it gives the encoder
    /// more precision to work in, which is what removes banding from
    /// gradients at a given bitrate. Costs a format conversion per frame.
    pub ten_bit: bool,
    /// Require the tablet to present this run's session token before it is
    /// sent any video or allowed to inject input. The token is handed to the
    /// app over adb when it is launched. Without this, any local process —
    /// or any other app on the tablet — could connect to the loopback ports,
    /// read the screen and drive the mouse. Off only if you need an app
    /// older than 1.1.0 to keep working.
    pub require_token: bool,
    /// Ask GitHub once a day whether a newer release exists, and say so in
    /// the tray and in `uscreen doctor`. Nothing is ever downloaded or
    /// installed by the daemon; updating stays with you or your package
    /// manager. One HTTPS request a day to api.github.com.
    pub check_updates: bool,
    /// "auto" uses the available EVDI devices. A number sets a fixed ceiling.
    pub max_tablets: TabletLimit,
    /// The tablet's address on the network, as `ip:port`, remembered by
    /// `uscreen wifi`. When the cable is not plugged in the daemon tries to
    /// reconnect to it by itself, so the tablet comes back as a screen
    /// without anyone typing an adb command. Empty disables that.
    pub wifi_address: String,
    /// Which ADB connections to use: `"auto"` (prefer USB), `"usb"`
    /// (USB only), or `"wifi"` (network ADB only, including Bluetooth PAN).
    /// Each physical tablet counts once.
    pub adb_transport: String,
    /// The DRM render node VAAPI encodes on, e.g. `/dev/dri/renderD129`.
    /// Empty picks the first node that really encodes a frame: on a laptop
    /// with two GPUs `renderD128` is whichever driver loaded first, and when
    /// that is NVIDIA's (which cannot encode through VAAPI) a perfectly good
    /// Intel or AMD encoder next to it went unused.
    pub vaapi_device: String,
    /// Remembered per tablet, keyed by adb serial. Written when a tablet
    /// reports its panel, read the next time that tablet is plugged in.
    pub tablets: std::collections::HashMap<String, TabletProfile>,
    /// Leave an ordinary mouse cursor where the pen was lifted. A tablet
    /// tool's cursor disappears when it leaves proximity, which loses the
    /// place you were pointing at; the "UScreen Pointer" device parks the
    /// desktop cursor there instead. The price is that the shared cursor now
    /// sits on the tablet's screen and has to be brought back with the mouse,
    /// and on mixed-scale layouts KWin places an absolute pointer slightly
    /// off (#18). `false` creates no such device: the pen and touch drive
    /// the tablet's screen, the mouse stays wherever it was.
    pub pointer_handoff: bool,
    /// Match the virtual display to whatever resolution the tablet reports
    pub auto_resolution: bool,
    pub video_port: u16,
    pub input_port: u16,
    /// Launch the UScreen app on the tablet automatically when it's plugged in
    pub auto_launch_app: bool,
    #[serde(flatten)]
    pub extra: toml::Table,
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
            tablets: std::collections::HashMap::new(),
            pointer_handoff: true,
            auto_resolution: true,
            video_port: 8890,
            input_port: 8891,
            auto_launch_app: true,
            extra: toml::Table::new(),
        }
    }
}

/// Where the virtual screen goes relative to everything already on the desktop.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Position {
    Right,
    Left,
    Above,
    Below,
}

impl Position {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "right" => Some(Position::Right),
            "left" => Some(Position::Left),
            "above" | "top" => Some(Position::Above),
            "below" | "bottom" => Some(Position::Below),
            _ => None,
        }
    }

    /// Unknown values are a typo in a config file, not a reason to refuse to
    /// bring the screen up at all.
    pub fn parse_or_default(s: &str) -> Self {
        Self::parse(s).unwrap_or(Position::Right)
    }
}

pub fn config_path() -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_default();
    PathBuf::from(home).join(".config/uscreen/config.toml")
}

impl FileConfig {
    pub fn load() -> Self {
        let path = config_path();
        let mut cfg = match std::fs::read_to_string(&path) {
            Ok(text) => toml::from_str(&text).unwrap_or_else(|e| {
                tracing::warn!("Invalid config at {:?}: {} — using defaults", path, e);
                Self::default()
            }),
            Err(_) => Self::default(),
        };
        cfg.sanitize();
        cfg
    }

    /// Pull persisted values back into the range the pipeline can actually
    /// serve. Older builds let the tablet push 200 Mbps @ 90 fps and wrote it
    /// straight to disk, so existing installs carry settings that guarantee
    /// multi-second latency until they are clamped here.
    pub fn sanitize(&mut self) {
        let bitrate = self.bitrate.clamp(MIN_BITRATE_KBPS, MAX_BITRATE_KBPS);
        if bitrate != self.bitrate {
            tracing::warn!(
                "Bitrate {} kbps is beyond what the USB transport sustains — clamped to {} kbps",
                self.bitrate,
                bitrate
            );
            self.bitrate = bitrate;
        }

        let fps = sanitize_fps(self.fps);
        if fps != self.fps {
            tracing::warn!("fps {} out of range — clamped to {}", self.fps, fps);
            self.fps = fps;
        }

        self.quality = self.quality.clamp(MIN_QUALITY, MAX_QUALITY);
        self.stream_scale = self.stream_scale.clamp(1, 4);
        self.max_tablets.sanitize();
        if !matches!(self.adb_transport.as_str(), "auto" | "usb" | "wifi") {
            tracing::warn!(
                "Unknown adb_transport {:?} — falling back to \"auto\"",
                self.adb_transport
            );
            self.adb_transport = "auto".into();
        }
        self.width = self.width.clamp(640, 8192);
        self.height = self.height.clamp(480, 8192);

        if Position::parse(&self.position).is_none() {
            tracing::warn!(
                "Unknown position {:?} — falling back to \"right\"",
                self.position
            );
            self.position = "right".into();
        }
    }

    pub fn update(edit: impl FnOnce(&mut Self)) -> Result<bool> {
        Self::update_at(config_path(), edit)
    }

    pub async fn update_async(edit: impl FnOnce(&mut Self) + Send + 'static) -> Result<bool> {
        tokio::task::spawn_blocking(move || Self::update(edit))
            .await
            .context("config writer task")?
    }

    fn update_at(path: PathBuf, edit: impl FnOnce(&mut Self)) -> Result<bool> {
        let store = crate::config_store::ConfigStore::lock(path).context("lock config file")?;
        let mut config: Self = match store.read() {
            Ok(bytes) => toml::from_str(std::str::from_utf8(&bytes)?).context("parse config file")?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Self::default(),
            Err(error) => return Err(error).context("read config file"),
        };
        let before = config.clone();
        config.sanitize();
        edit(&mut config);
        if config == before {
            return Ok(false);
        }
        let text = toml::to_string_pretty(&config).context("serialize config")?;
        store.publish(text.as_bytes()).context("replace config file")?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn concurrent_config_updates_keep_both_changes_and_unknown_fields() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, r#"
future_option = "keep"
[tablets.Pad200]
height = 1200
future_profile_option = 7
[tablets.mirror]
mirror_source = "Pad200"
mirror_preview = true
"#).unwrap();

        std::thread::scope(|scope| {
            let (entered_tx, entered_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let first_path = path.clone();
            let first = scope.spawn(move || {
                FileConfig::update_at(first_path, |config| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    config.pen_only = true;
                })
                .unwrap()
            });
            entered_rx.recv().unwrap();
            let contender = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path.with_extension("toml.lock"))
                .unwrap();
            assert!(matches!(contender.try_lock(), Err(std::fs::TryLockError::WouldBlock)));
            let second = scope.spawn(|| {
                FileConfig::update_at(path.clone(), |config| {
                    config.tablets.get_mut("Pad200").unwrap().width = 1920;
                    config.tablets.get_mut("mirror").unwrap().mirror_selection =
                        Some(MirrorSourceId::X11Output("DP-3-1".into()));
                })
                .unwrap()
            });
            release_tx.send(()).unwrap();
            assert!(first.join().unwrap());
            assert!(second.join().unwrap());
        });

        let disk: toml::Table = toml::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(disk["pen_only"].as_bool(), Some(true));
        assert_eq!(disk["future_option"].as_str(), Some("keep"));
        let tablet = &disk["tablets"]["Pad200"];
        assert_eq!(tablet["width"].as_integer(), Some(1920));
        assert_eq!(tablet["height"].as_integer(), Some(1200));
        assert_eq!(tablet["future_profile_option"].as_integer(), Some(7));
        let cfg: FileConfig = disk.try_into().unwrap();
        assert_eq!(cfg.tablets["mirror"].mirror_source.as_deref(), Some("Pad200"));
        assert_eq!(cfg.tablets["mirror"].mirror_preview, Some(true));
        assert_eq!(cfg.tablets["mirror"].mirror_selection, Some(MirrorSourceId::X11Output("DP-3-1".into())));
    }

    #[test]
    fn malformed_config_is_kept_when_persistence_cannot_parse_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let broken = b"fps = \"";
        std::fs::write(&path, broken).unwrap();
        assert!(FileConfig::update_at(path.clone(), |cfg| cfg.pen_only = true).is_err());
        assert_eq!(std::fs::read(path).unwrap(), broken);
    }
}
