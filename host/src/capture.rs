use anyhow::{Context, Result};
use bytes::Bytes;
use smallvec::SmallVec;
use crate::helper_process::{HelperIdentity, HelperProcess};
use crate::frame_revision::{OutputFrameRevisions, SharedRawRevisions, MUX_STATS_DESTINATION, MUX_STATS_FORMAT};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::collections::BTreeMap;
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::unix::pipe::{Receiver as HelperEvents, Sender as HelperControl};
use tokio::process::{Child, Command};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinSet;
use tracing::{debug, error, info, warn};

const RECONNECT_DELAY_MS: u64 = 2000;
const ENCODER_IDLE_GRACE: Duration = Duration::from_secs(8);
const VAAPI_OPTION_QUERY_TIMEOUT: Duration = Duration::from_secs(3);
// libevdi can scan /proc while waiting for the DRM master, then retry open.
// Allow for both waits and the helper's device discovery.
const HELPER_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const ENCODER_START_STALL: Duration = Duration::from_secs(3);
const RAW_PROGRESS_MAX_GAP: Duration = Duration::from_secs(2);
const START_REPAIR_BACKOFF: Duration = Duration::from_secs(10);

pub(crate) const LOW_BITRATE_AVC_KBPS: u32 = 4_000;
const LOW_RATE_X264_KBPS: u32 = 5_000;

static ASYNC_DEPTH_SUPPORTED: tokio::sync::OnceCell<bool> = tokio::sync::OnceCell::const_new();

static HEVC_ASYNC_DEPTH_SUPPORTED: tokio::sync::OnceCell<bool> = tokio::sync::OnceCell::const_new();

fn is_vaapi(encoder: &str) -> bool {
    matches!(encoder, "h264_vaapi" | "vaapih264enc" | "hevc_vaapi")
}

fn low_rate_x264(encoder: &str, fps: u32, bitrate: u32) -> bool {
    encoder == "libx264" && fps <= 30 && bitrate <= LOW_RATE_X264_KBPS
}

fn early_still_repeats(encoder: &str, fps: u32, bitrate: u32, (width, height): (u32, u32)) -> u8 {
    // Both the 4 Mbit/s veryfast and 5 Mbit/s superfast profiles benefit.
    if low_rate_x264(encoder, fps, bitrate) && bitrate >= LOW_BITRATE_AVC_KBPS {
        return 1;
    }
    // At 720p the legacy AVC decoder can wait for two successors. Keep the
    // faster cadence within the measured VAAPI profile.
    if matches!(encoder, "h264_vaapi" | "vaapih264enc") && (30..=60).contains(&fps)
        && bitrate == LOW_BITRATE_AVC_KBPS && (1..=1280).contains(&width) && (1..=720).contains(&height)
    {
        return 2;
    }
    0
}

fn track_raw_revision(encoder: &str, fps: u32, bitrate: u32) -> bool {
    is_vaapi(encoder) || low_rate_x264(encoder, fps, bitrate)
}

fn capture_helper_controls(
    native_backend: bool,
    encoder: &str,
    fps: u32,
    bitrate: u32,
    size: (u32, u32),
) -> [u8; 2] {
    let metadata = if !native_backend && track_raw_revision(encoder, fps, bitrate) {
        241
    } else {
        242
    };
    let repeat = match early_still_repeats(encoder, fps, bitrate, size) {
        1 => CAPTURE_EARLY_REPEAT_ENABLE,
        2 => CAPTURE_EARLY_REPEAT_TWO,
        _ => CAPTURE_EARLY_REPEAT_DISABLE,
    };
    [metadata, repeat]
}

fn cached_keyframe_encoder(encoder: &str, fps: u32, bitrate: u32) -> Option<&'static str> {
    if is_vaapi(encoder) {
        Some("VAAPI")
    } else if low_rate_x264(encoder, fps, bitrate) {
        Some("libx264")
    } else {
        None
    }
}

fn vaapi_async_depth_probe(codec: Codec) -> (&'static str, &'static tokio::sync::OnceCell<bool>) {
    match codec {
        Codec::H264 => ("h264_vaapi", &ASYNC_DEPTH_SUPPORTED),
        Codec::Hevc => ("hevc_vaapi", &HEVC_ASYNC_DEPTH_SUPPORTED),
    }
}

async fn cached_async_depth_probe<Fut>(
    encoder: &str,
    supported: &tokio::sync::OnceCell<bool>,
    probe: impl FnOnce() -> Fut,
) -> bool
where
    Fut: std::future::Future<Output = anyhow::Result<bool>>,
{
    match tokio::time::timeout(VAAPI_OPTION_QUERY_TIMEOUT, supported.get_or_try_init(probe)).await {
        Ok(Ok(value)) => *value,
        Ok(Err(error)) => {
            warn!(encoder, %error, "Could not query VAAPI async-depth support; retrying on next generation");
            false
        }
        Err(_) => {
            warn!(encoder, "Timed out waiting for VAAPI async-depth probe; retrying on next generation");
            false
        }
    }
}

async fn vaapi_async_depth_supported(codec: Codec) -> bool {
    let (encoder, supported) = vaapi_async_depth_probe(codec);
    cached_async_depth_probe(
        encoder,
        supported,
        || crate::encoders::has_option(encoder, "async_depth"),
    )
    .await
}

fn warm_vaapi_async_depth(encoder: &str) {
    if is_vaapi(encoder) {
        let codec = Codec::from_encoder(encoder);
        let (_, supported) = vaapi_async_depth_probe(codec);
        if !supported.initialized() {
            tokio::spawn(vaapi_async_depth_supported(codec));
        }
    }
}

pub(crate) fn vaapi_buffer_kbits(bitrate_kbps: u32, fps: u32) -> u32 {
    let two_frames = bitrate_kbps.saturating_mul(2) / fps.max(1);
    let standard_window = if bitrate_kbps <= LOW_BITRATE_AVC_KBPS {
        bitrate_kbps * 13 / 80
    } else {
        (bitrate_kbps / 8).min(500)
    };
    // Dense desktop text needs room to rebuild after each intra picture.
    // At 30 fps, cap the text allowance at 200 ms of data and 1 Mbit.
    // Scale it down at higher refresh rates to limit bursts per frame.
    let text_window = (bitrate_kbps / 8).clamp(800, 1_000).min(bitrate_kbps / 5) * 30 / fps.max(30);
    two_frames.max(standard_window).max(text_window).max(200)
}

fn vaapi_output_args(
    codec: Codec, fps: u32, bitrate: u32, quality: u32,
    async_depth: bool, ten_bit: bool, low_power: bool,
) -> Vec<String> {
    // With bitrate and quality configured FFmpeg prefers QVBR when the driver
    // supports it. A low-rate AVC stream needs extra time between intra pictures.
    let gop = fps.max(1);
    let (gop, idr_interval) = if codec == Codec::H264 && bitrate <= LOW_BITRATE_AVC_KBPS {
        (gop.saturating_mul(2), "0")
    } else {
        (gop, "1")
    };
    let mut args = vec![
        "-global_quality".into(), quality.to_string(),
        "-b:v".into(), format!("{bitrate}k"),
        "-maxrate".into(), format!("{bitrate}k"),
        "-bufsize".into(), format!("{}k", vaapi_buffer_kbits(bitrate, fps)),
        "-bf".into(), "0".into(),
        "-g".into(), gop.to_string(),
        "-idr_interval".into(), idr_interval.into(),
    ];
    if async_depth {
        args.extend(["-async_depth", "1"].map(String::from));
    }
    if codec == Codec::Hevc {
        let profile = if ten_bit { "main10" } else { "main" };
        // The default AVI tag for HEVC can be interpreted as raw video.
        args.extend(["-profile:v", profile, "-tag:v", "HEVC"].map(String::from));
        if bitrate > 40_000 {
            args.extend(["-tier", "high"].map(String::from));
        }
        if low_power {
            args.extend(["-low_power", "1"].map(String::from));
        }
    }
    args
}

pub(crate) struct X264Profile {
    pub(crate) preset: &'static str,
    pub(crate) buffer_kbits: u32,
    pub(crate) gop: u32,
    pub(crate) params: &'static str,
    pub(crate) threads: Option<usize>,
    pub(crate) aq_mode: Option<&'static str>,
}

pub(crate) fn x264_profile(fps: u32, bitrate: u32, quality: u32, size: (u32, u32)) -> X264Profile {
    let gop = fps.max(1);
    let low_rate = low_rate_x264("libx264", fps, bitrate);
    let (preset, buffer, gop, params) = if low_rate {
        // The 5 Mbit preset keeps small text updates sharp with a bounded
        // buffer and enough CPU headroom to sustain the capture cadence.
        let (preset, buffer) = if bitrate <= LOW_BITRATE_AVC_KBPS {
            ("veryfast", (bitrate * 3 / 20).max(200))
        } else {
            ("superfast", 550)
        };
        (preset, buffer, gop * 2, "scenecut=0:repeat-headers=1:ref=1")
    } else {
        ("ultrafast", (bitrate * 2 / gop).max(200), gop, "scenecut=0")
    };
    // At this profile, biased AQ preserved more thin glyphs on constrained
    // keyframes. The 5 Mbit/s superfast profile regressed in the same test.
    let aq_mode = (size == (1920, 1200) && fps == 30 && bitrate == 4_000 && quality == 16)
        .then_some("autovariance-biased");
    X264Profile { preset, buffer_kbits: buffer, gop, params, threads: low_rate.then_some(2), aq_mode }
}

fn x264_output_args(fps: u32, bitrate: u32, quality: u32, size: (u32, u32)) -> Vec<String> {
    let profile = x264_profile(fps, bitrate, quality, size);
    let mut args = vec![
        "-preset".into(), profile.preset.into(),
        "-tune".into(), "zerolatency".into(),
        "-crf".into(), quality.to_string(),
        "-maxrate".into(), format!("{bitrate}k"),
        "-bufsize".into(), format!("{}k", profile.buffer_kbits),
        "-g".into(), profile.gop.to_string(),
        "-x264-params".into(), profile.params.into(),
    ];
    if let Some(threads) = profile.threads {
        args.extend(["-threads".into(), threads.to_string(), "-bf".into(), "0".into()]);
    }
    if let Some(aq_mode) = profile.aq_mode {
        args.extend(["-aq-mode", aq_mode].map(String::from));
    }
    args
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct VaapiMode {
    size: (u32, u32),
    fps: u32,
    bitrate: u32,
    quality: u32,
}

impl VaapiMode {
    fn for_capture(size: (u32, u32), config: &CaptureConfig) -> Self {
        Self { size, fps: config.fps, bitrate: config.bitrate, quality: config.quality }
    }

    fn reject_low_power(self, cached: &mut Option<(Self, bool)>) -> bool {
        if *cached != Some((self, true)) {
            return false;
        }
        *cached = Some((self, false));
        true
    }
}

/// Capture FIFO, in the per-user runtime directory. It used to be
/// /tmp/uscreen_capture.fifo with mode 0666, which let any local account read
/// the raw frames off it.
pub fn fifo_path() -> String {
    crate::runtime::fifo_path().to_string_lossy().into_owned()
}

pub fn fifo_path_for(instance: u32) -> String {
    crate::runtime::fifo_path_for(instance).to_string_lossy().into_owned()
}


/// Which bitstream syntax is in play. H.264 and HEVC agree on Annex B start
/// codes and on nothing else that matters here: the NAL header is one byte
/// against two, the type lives in different bits, and a keyframe is a
/// different set of type numbers.
///
/// Not gated on the packetizer's feature flag: the daemon has to tell the
/// tablet which codec to build a decoder for regardless of how it was
/// compiled.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Codec {
    H264,
    Hevc,
}

impl Codec {
    pub fn from_encoder(name: &str) -> Self {
        if name.contains("hevc") || name.contains("h265") || name.contains("265") {
            Codec::Hevc
        } else {
            Codec::H264
        }
    }

    /// The name the tablet receives in its greeting.
    pub fn name(self) -> &'static str {
        match self {
            Codec::H264 => "h264",
            Codec::Hevc => "hevc",
        }
    }
}

// HEVC types are from H.265 Table 7-1. IRAP covers every type a decoder may
// start from, not only IDR: a stream may open on a CRA.
const HEVC_NAL_VCL_MAX: u8 = 31;
const HEVC_NAL_IRAP_MIN: u8 = 16;
const HEVC_NAL_IRAP_MAX: u8 = 23;
const HEVC_NAL_VPS: u8 = 32;
const HEVC_NAL_SPS: u8 = 33;
const HEVC_NAL_PPS: u8 = 34;
const HEVC_NAL_AUD: u8 = 35;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum NalKind {
    Vps,
    Sps,
    Pps,
    Aud,
    Vcl,
    Other,
}

const NAL_TYPE_NON_IDR: u8 = 1;
const NAL_TYPE_IDR: u8 = 5;
const NAL_TYPE_AUD: u8 = 9;
const NAL_TYPE_SPS: u8 = 7;
const NAL_TYPE_PPS: u8 = 8;

/// One H.264 access unit, tagged so the stream server can drop frames
/// safely (resume only at an IDR).
#[derive(Clone)]
pub struct VideoPacket {
    pub data: Bytes,
    pub(crate) codec: Codec,
    pub is_idr: bool,
    pub generation: u64,
    /// Host monotonic timestamp when the encoder output became a complete access unit.
    pub encoded_at: Instant,
    /// Parameters from this access unit's encoder, attached only to IDRs.
    pub codec_config: Option<Bytes>,
    /// Exact raw content revision, paired with the encoder's input ordinal.
    pub(crate) raw_revision: Option<u64>,
    /// Advances per display across encoder runs and wraps at u32. Echoed back
    /// by the tablet once the frame is on screen to measure latency.
    pub seq: u32,
}

/// Settings that can change at runtime (from the GUI or the tablet app).
/// A change restarts the encoder. Geometry changes also restart the helper
/// to regenerate the EDID. Frame rate changes update the running helper.
#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct EncoderSettings {
    pub encoder: String,
    /// Per-tablet preference, separate from the persisted default encoder.
    pub(crate) tablet_software_avc: bool,
    pub(crate) tablet_hevc_vaapi: bool,
    pub fps: u32,
    pub(crate) fps_choice: u32,
    pub(crate) fps_global_auto: bool,
    pub(crate) panel_fps: Option<u32>,
    pub bitrate: u32,
    pub width: u32,
    pub height: u32,
    /// Constant-quality target; see `config::DEFAULT_QUALITY`.
    pub quality: u32,
    /// Physical panel size for the generated EDID, in millimetres.
    pub width_mm: u32,
    pub height_mm: u32,
    /// Integer downscale for the stream; see `config::FileConfig::stream_scale`.
    pub stream_scale: u32,
    /// Explicit tablet input, kept separate from the effective profile values.
    pub(crate) requested_fps: RateRequest,
    pub(crate) requested_bitrate: RateRequest,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RateRequest {
    pub(crate) value: Option<u32>,
    revision: u64,
}

impl RateRequest {
    pub(crate) fn record(&mut self, value: u32) {
        self.value = Some(value);
        self.revision = self.revision.wrapping_add(1);
    }
}

impl EncoderSettings {
    pub(crate) fn effective_encoder(&self) -> &str {
        if self.tablet_hevc_vaapi {
            return "hevc_vaapi";
        }
        if self.tablet_software_avc && low_rate_x264("libx264", self.fps, self.bitrate)
            && Codec::from_encoder(&self.encoder) == Codec::H264
        {
            return "libx264";
        }
        &self.encoder
    }

    pub(crate) fn codec(&self) -> Codec {
        Codec::from_encoder(self.effective_encoder())
    }

    pub(crate) fn frame_rate_choice(&self) -> u32 {
        if self.fps_global_auto { crate::config::AUTO_FPS } else { self.fps_choice }
    }

    pub(crate) fn refresh_fps(&mut self) {
        let target = match self.frame_rate_choice() {
            crate::config::AUTO_FPS => self.panel_fps.unwrap_or(crate::config::DEFAULT_FPS),
            manual => manual,
        };
        let virtual_limit = crate::edid::max_refresh(self.width, self.height);
        self.fps = target.min(virtual_limit).min(self.panel_fps.unwrap_or(virtual_limit));
    }

    fn changes_capture_mode(&self, config: &CaptureConfig) -> bool {
        self.width != config.width
            || self.height != config.height
            || self.width_mm != config.width_mm
            || self.height_mm != config.height_mm
            || self.stream_scale != config.stream_scale
    }

    fn changes_encoder(&self, config: &CaptureConfig) -> bool {
        self.fps != config.fps || self.changes_encoder_profile(config)
    }

    fn changes_encoder_profile(&self, config: &CaptureConfig) -> bool {
        self.effective_encoder() != config.encoder
            || self.bitrate != config.bitrate || self.quality != config.quality
            || self.changes_capture_mode(config)
    }

    /// Apply a partial update to the current settings and notify only on change.
    pub(crate) fn update(
        sender: &watch::Sender<Self>,
        apply: impl FnOnce(&mut Self),
    ) -> Option<Self> {
        let mut applied = None;
        sender.send_if_modified(|current| {
            let mut next = current.clone();
            apply(&mut next);
            next.refresh_fps();
            if *current == next {
                return false;
            }
            *current = next.clone();
            applied = Some(next);
            true
        });
        applied
    }
}

/// Why the helper cannot get an EVDI device, in the words of someone who can
/// fix it. Returns None when the state looks fine and the failure was
/// something else.
fn evdi_setup_problem() -> Option<String> {
    evdi_setup_problem_in(std::path::Path::new("/sys/devices/evdi"))
}

/// Split out so it can be tested against a temporary directory. Unloading the
/// real module needs root and takes Xwayland down with it, so the three states
/// this has to tell apart are otherwise unreachable from a test.
fn evdi_setup_problem_in(dir: &std::path::Path) -> Option<String> {
    let module_loaded = dir.exists();
    if !module_loaded {
        return Some(
            "The evdi kernel module is not loaded. Install it (evdi-dkms; on Arch it is in \
             the AUR) and run: sudo modprobe evdi"
                .to_string(),
        );
    }

    let count: u32 = std::fs::read_to_string(dir.join("count"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);
    if count > 0 {
        return None;
    }

    // The module is there but has no devices, and creating one needs a write
    // to a root-only file. `initial_device_count` fixes it for good, but only
    // takes effect when the module loads — which is why writing the
    // modprobe.d file is not enough on a machine where evdi is already
    // resident.
    Some(
        "No EVDI device exists and /sys/devices/evdi/add is root-only, so one cannot be \
         created. Fix it for this boot with:\n    echo 1 | sudo tee /sys/devices/evdi/add\n\
         and for every boot with:\n    echo 'options evdi initial_device_count=2' | sudo tee \
         /etc/modprobe.d/uscreen-evdi.conf\n    sudo modprobe -r evdi && sudo modprobe evdi\n\
         Then run: uscreen doctor"
            .to_string(),
    )
}

#[derive(Clone)]
pub struct CaptureConfig {
    pub helper_path: PathBuf,
    /// Explicit EDID override; None = generate one for the configured mode
    pub edid_path: Option<PathBuf>,
    pub encoder: String,
    pub fps: u32,
    pub(crate) panel_fps: Option<u32>,
    pub bitrate: u32,
    pub width: u32,
    pub height: u32,
    pub quality: u32,
    pub width_mm: u32,
    pub height_mm: u32,
    pub stream_scale: u32,
    /// Which edge of the existing desktop the virtual screen sits against.
    /// Not an encoder setting: changing it moves a window, it does not
    /// restart a stream.
    pub position: crate::config::Position,
    pub ten_bit: bool,
    /// Which tablet this pipeline serves (0 = the first): picks the FIFO
    /// name and, together with `card`, keeps two pipelines apart.
    pub instance: u32,
    /// EVDI card to pin the helper to. None lets the helper pick a free one,
    /// which is only safe with a single tablet.
    pub card: Option<u32>,
}

impl Default for CaptureConfig {
    fn default() -> Self {
        Self {
            helper_path: PathBuf::from("host/evdi/evdi_helper"),
            edid_path: None,
            encoder: String::from("h264_nvenc"),
            fps: 60,
            panel_fps: None,
            bitrate: 20000,
            width: 2960,
            height: 1848,
            quality: crate::config::DEFAULT_QUALITY,
            width_mm: crate::edid::DEFAULT_WIDTH_MM,
            height_mm: crate::edid::DEFAULT_HEIGHT_MM,
            stream_scale: 1,
            position: crate::config::Position::Right,
            ten_bit: false,
            instance: 0,
            card: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum EncoderBackend {
    External,
    Native,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EncoderBackendPreference {
    External,
    Auto,
    Native,
}

impl EncoderBackendPreference {
    fn configured() -> Self {
        Self::from_env(std::env::var_os(ENCODER_BACKEND_ENV).as_deref())
    }

    fn from_env(value: Option<&std::ffi::OsStr>) -> Self {
        match value.and_then(std::ffi::OsStr::to_str) {
            Some("auto") => Self::Auto,
            Some("native") => Self::Native,
            _ => Self::External,
        }
    }
}

fn select_encoder_backend(
    preference: EncoderBackendPreference,
    feature_available: bool,
    encoder: &str,
    ten_bit: bool,
) -> EncoderBackend {
    let supports_auto = is_vaapi(encoder) || encoder == "libx264";
    let native_codec_supported = match preference {
        EncoderBackendPreference::External => false,
        EncoderBackendPreference::Auto => supports_auto,
        EncoderBackendPreference::Native => supports_auto || matches!(encoder, "h264_nvenc" | "hevc_nvenc"),
    };
    if feature_available && native_codec_supported && !ten_bit {
        EncoderBackend::Native
    } else {
        EncoderBackend::External
    }
}

pub(crate) fn warm_initial_external_encoder(encoder: &str, ten_bit: bool) {
    if select_encoder_backend(
        EncoderBackendPreference::configured(), cfg!(feature = "inproc-encoder"), encoder, ten_bit,
    ) == EncoderBackend::External {
        warm_vaapi_async_depth(encoder);
    }
}

fn capture_repeat_requested(
    backend_requested: bool,
    feature_available: bool,
    repeat_setting: Option<&std::ffi::OsStr>,
) -> bool {
    backend_requested && feature_available && repeat_setting.is_none_or(|value| value == "1")
}

fn capture_repeat_enabled(requested: bool, native_backend: bool, helper_supported: bool) -> bool {
    requested && native_backend && helper_supported
}

fn native_task_failed(result: &std::result::Result<Result<()>, tokio::task::JoinError>) -> bool {
    match result {
        Ok(Err(_)) => true,
        Err(error) => error.is_panic(),
        Ok(Ok(())) => false,
    }
}

/// The display mode KWin actually negotiated on the virtual output, as
/// reported by the helper's `MODE_CHANGED` line.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DetectedMode {
    pub width: u32,
    pub height: u32,
    pub refresh: u32,
}

impl DetectedMode {
    fn stream_fps(self, limit: u32) -> u32 {
        if self.refresh > 0 { limit.min(self.refresh) } else { limit }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct EncoderFormat {
    size: (u32, u32),
    fps: u32,
}

impl EncoderFormat {
    fn from_reports(
        config: &CaptureConfig, display: Option<DetectedMode>, stream: Option<(u32, u32)>,
    ) -> Self {
        let size = stream.filter(|&(w, h)| w > 0 && h > 0).unwrap_or_else(|| {
            // Older helpers only announce the display mode. Their FIFO
            // carries its even dimensions after the configured downscale.
            let (w, h) = display.filter(|m| m.width > 0 && m.height > 0)
                .map_or((config.width, config.height), |m| (m.width, m.height));
            let n = config.stream_scale.max(1);
            (((w / n) & !1).max(2), ((h / n) & !1).max(2))
        });
        let fps = display.map_or(config.fps, |mode| mode.stream_fps(config.fps));
        Self { size, fps }
    }

    async fn changed(
        self, config: &CaptureConfig,
        mut display: watch::Receiver<Option<DetectedMode>>,
        mut stream: watch::Receiver<Option<(u32, u32)>>,
    ) {
        loop {
            let mode = *display.borrow_and_update();
            let size = *stream.borrow_and_update();
            if self != Self::from_reports(config, mode, size) {
                return;
            }
            tokio::select! {
                Ok(()) = display.changed() => {},
                Ok(()) = stream.changed() => {},
                else => std::future::pending::<()>().await,
            }
        }
    }
}

const CAPTURE_STATE_QUERY: u8 = 243;
const CAPTURE_FIFO_REPEAT_ENV: &str = "USCREEN_CAPTURE_FIFO_REPEAT_V1";
pub(crate) const CAPTURE_FIFO_ROWS_SUFFIX: &str = ".rows-v1";
const CAPTURE_FIFO_STATUS_ENV: &str = "USCREEN_CAPTURE_FIFO_STATUS_V2";
const ENCODER_BACKEND_ENV: &str = "USCREEN_ENCODER_BACKEND";
const CAPTURE_EARLY_REPEAT_ENABLE: u8 = 244;
const CAPTURE_EARLY_REPEAT_DISABLE: u8 = 245;
const CAPTURE_EARLY_REPEAT_TWO: u8 = 246;

fn settled_capture_control((device, inode): (u64, u64), picture: crate::stream::SettledPicture) -> [u8; 89] {
    // Older helpers ignore all these bytes. Neither a grant nor its explicit
    // zero-byte revoke can be mistaken for a frame rate or another control.
    let mut control = [247; 89];
    for (word, digits) in [device, inode, picture.revision, picture.expires_ms].into_iter().zip(control[1..].chunks_exact_mut(22)) {
        for (index, digit) in digits.iter_mut().enumerate() {
            *digit = 248 + ((word >> (63 - 3 * index)) & 7) as u8;
        }
    }
    control
}

fn try_write_settled_control(
    control: &HelperControl,
    settled: &mut watch::Receiver<Option<crate::stream::SettledPicture>>,
    fifo: (u64, u64),
    generation: u64,
) -> std::io::Result<()> {
    // Sample the latest state at the actual nonblocking write. The guard
    // orders revokes against this atomic PIPE_BUF-sized enqueue.
    let latest = settled.borrow_and_update();
    let grant = (*latest).filter(|picture| generation == picture.generation)
        .map(|picture| settled_capture_control(fifo, picture));
    let command = grant.as_ref().map_or(&[0][..], |grant| &grant[..]);
    let written = control.try_write(command);
    drop(latest);
    if written? != command.len() {
        return Err(std::io::Error::other("short settled-picture control write"));
    }
    Ok(())
}

struct RunningHelper {
    process: HelperProcess,
    control: HelperControl,
    handoff: Option<Arc<CaptureEndpoint>>,
    capture_repeat_v1: bool,
    capture_rows_v1: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum FifoStallAction {
    Stale,
    RetryEncoder { delay: bool, published_after_ns: u64 },
}

#[derive(Clone, Copy, Debug)]
struct CaptureFifoReport {
    identity: (u64, u64),
    opened_at_ns: Option<u64>,
}

impl CaptureFifoReport {
    fn parse(record: &str, dated: bool) -> Option<Self> {
        let mut fields = record.split_whitespace();
        let identity = (fields.next()?.parse().ok()?, fields.next()?.parse().ok()?);
        let opened_at_ns = if dated {
            Some(fields.next()?.parse::<std::num::NonZeroU64>().ok()?.get())
        } else {
            None
        };
        fields.next().is_none().then_some(Self { identity, opened_at_ns })
    }

    fn matches(self, identity: Option<(u64, u64)>, published_after_ns: u64) -> bool {
        Some(self.identity) == identity
            && self.opened_at_ns.is_none_or(|opened| opened > published_after_ns)
    }
}

fn capture_fifo_monotonic_ns() -> Result<u64> {
    let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut time) } != 0 {
        return Err(std::io::Error::last_os_error()).context("read capture FIFO clock");
    }
    Ok(time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64)
}

fn capture_fifo_publication_boundary() -> Result<u64> {
    // Called after allocating an inode and before making it reachable by the
    // writer. An old writer's opened timestamp cannot exceed this boundary
    // if the filesystem already had the opportunity to reuse its inode.
    let after = capture_fifo_monotonic_ns()?;
    while capture_fifo_monotonic_ns()? <= after {
        std::thread::yield_now();
    }
    Ok(after)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub(crate) struct CaptureEndpointIdentity {
    pub(crate) instance: u32,
    pub(crate) card: u32,
    pub(crate) helper: HelperIdentity,
}

struct CaptureEndpoint {
    info: CaptureEndpointIdentity,
    control: OwnedFd,
    events: OwnedFd,
    geometry: CaptureGeometry,
    stream: watch::Receiver<Option<(u32, u32)>>,
}

#[derive(Eq, PartialEq)]
struct CaptureGeometry {
    size: (u32, u32),
    physical_size: (u32, u32),
    scale: u32,
}

static CAPTURE_ENDPOINTS: Mutex<BTreeMap<u32, Weak<CaptureEndpoint>>> = Mutex::new(BTreeMap::new());

#[derive(Clone)]
pub(crate) struct RoleCaptureLease {
    endpoint: Weak<CaptureEndpoint>,
    owner: Arc<Mutex<RoleCaptureOwner>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RoleCaptureOwner {
    Staged,
    Abandoned,
    ExtraSession,
}

impl RoleCaptureLease {
    pub(crate) fn current(&self) -> Result<CaptureEndpointIdentity> {
        let endpoint = self.endpoint.upgrade().context("The staged role capture ended")?;
        let registered = CAPTURE_ENDPOINTS.lock().unwrap().get(&endpoint.info.instance).and_then(Weak::upgrade)
            .context("The staged role capture is no longer registered")?;
        anyhow::ensure!(Arc::ptr_eq(&endpoint, &registered)
            && HelperIdentity::for_parent(endpoint.info.helper.pid, std::process::id())? == endpoint.info.helper,
            "The staged role capture owner changed");
        Ok(endpoint.info)
    }

    /// Hold the staged capture through RandR, durable commit and relay publication.
    /// The callback may verify this helper via `current` but must not stop it.
    #[allow(dead_code)] // Called by the role actor when its live route is wired.
    pub(crate) fn commit_and_promote<T>(&self, slot: u32, publish: impl FnOnce() -> Result<T>) -> Result<T> {
        let mut owner = self.owner.lock().map_err(|_| anyhow::anyhow!("Role capture ownership lock failed"))?;
        anyhow::ensure!(*owner == RoleCaptureOwner::Staged, "The role capture is no longer staged");
        anyhow::ensure!(self.current()?.instance == slot, "The role commit belongs to another capture slot");
        let published = publish()?;
        *owner = RoleCaptureOwner::ExtraSession;
        Ok(published)
    }

    fn actor_owns_layout(&self) -> bool {
        self.owner.lock().map_or(true, |owner| *owner != RoleCaptureOwner::ExtraSession)
    }

    fn abandon_if_staged(&self) -> bool {
        let Ok(mut owner) = self.owner.lock() else { return true };
        if *owner == RoleCaptureOwner::ExtraSession {
            return false;
        }
        *owner = RoleCaptureOwner::Abandoned;
        true
    }
}

pub(crate) struct CaptureExport {
    pub(crate) records: Vec<CaptureEndpointIdentity>,
    pub(crate) descriptors: Vec<OwnedFd>,
}

impl CaptureExport {
    pub(crate) fn check_helper_image(&self, executable: &Path) -> Result<()> {
        if self.records.is_empty() {
            return Ok(());
        }
        let expected = std::fs::read(executable).context("Read the installed capture helper image")?;
        for record in &self.records {
            verify_helper_image(record.helper.pid, &expected)
                .with_context(|| format!("Capture slot {} cannot be reloaded with the installed helper", record.instance + 1))?;
        }
        Ok(())
    }

    pub(crate) fn check_active_settings(instance: u32, settings: &EncoderSettings) -> Result<()> {
        let endpoint = CAPTURE_ENDPOINTS.lock().unwrap().get(&instance).and_then(Weak::upgrade)
            .context("Capture helper is no longer active")?;
        let expected = CaptureGeometry {
            size: (settings.width, settings.height),
            physical_size: (settings.width_mm, settings.height_mm),
            scale: settings.stream_scale,
        };
        anyhow::ensure!(endpoint.geometry == expected && endpoint.stream.borrow().is_some(),
            "Capture slot {} has not settled on its current geometry", instance + 1);
        Ok(())
    }

    /// The caller supplies the same slot assignments as the ADB and RandR
    /// owners. Refuse an incomplete export rather than replacing a subset.
    pub(crate) fn for_slots(expected: &[(u32, u32)]) -> Result<Self> {
        let mut endpoints = CAPTURE_ENDPOINTS.lock().unwrap();
        endpoints.retain(|_, entry| entry.strong_count() > 0);
        anyhow::ensure!(endpoints.len() == expected.len(), "Active EVDI helper count changed before handover");
        let mut records: Vec<CaptureEndpointIdentity> = Vec::with_capacity(expected.len());
        let mut descriptors = Vec::with_capacity(expected.len() * 2);
        for &(instance, card) in expected {
            let entry = endpoints.get(&instance).and_then(Weak::upgrade)
                .context("An assigned capture slot is no longer active")?;
            let identity = HelperIdentity::for_parent(entry.info.helper.pid, std::process::id())?;
            anyhow::ensure!(entry.info.card == card && entry.info.helper == identity
                && !records.iter().any(|known| known.card == card), "Capture slot ownership changed before handover");
            records.push(entry.info);
            descriptors.push(entry.control.try_clone()?);
            descriptors.push(entry.events.try_clone()?);
        }
        Ok(Self { records, descriptors })
    }

    pub(crate) fn into_inherited(self) -> Result<Vec<InheritedCapture>> {
        anyhow::ensure!(
            self.descriptors.len() == self.records.len() * 2, "Incomplete capture descriptors"
        );
        let mut descriptors = self.descriptors.into_iter();
        self.records.into_iter().map(|record| {
            Ok(InheritedCapture {
                instance: record.instance,
                identity: record.helper,
                card: record.card,
                control: descriptors.next().context("missing capture control pipe")?,
                events: descriptors.next().context("missing capture event pipe")?,
            })
        }).collect()
    }
}

fn verify_helper_image(pid: u32, expected: &[u8]) -> Result<()> {
    let actual = std::fs::read(format!("/proc/{pid}/exe")).context("Read the running capture helper image")?;
    anyhow::ensure!(actual == expected, "Capture helper binary changed. Restart capture to activate the installed helper");
    Ok(())
}

fn register_capture_endpoint(
    config: &CaptureConfig, card: u32, helper: &RunningHelper, events: &HelperEvents,
    stream: watch::Receiver<Option<(u32, u32)>>,
) -> Result<Arc<CaptureEndpoint>> {
    let instance = config.instance;
    let entry = Arc::new(CaptureEndpoint {
        info: CaptureEndpointIdentity { instance, card, helper: helper.process.identity()? },
        control: helper.control.as_fd().try_clone_to_owned()?,
        events: events.as_fd().try_clone_to_owned()?,
        geometry: CaptureGeometry {
            size: (config.width, config.height),
            physical_size: (config.width_mm, config.height_mm),
            scale: config.stream_scale,
        },
        stream,
    });
    CAPTURE_ENDPOINTS.lock().unwrap().insert(instance, Arc::downgrade(&entry));
    Ok(entry)
}

/// One connected helper and the host ends of its control and event pipes.
pub(crate) struct InheritedCapture {
    pub(crate) instance: u32,
    pub(crate) identity: HelperIdentity,
    pub(crate) card: u32,
    pub(crate) control: OwnedFd,
    pub(crate) events: OwnedFd,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct PreviewFifoProducer {
    pub(crate) epoch: u64,
    pub(crate) repeat_v1: bool,
}

fn preview_repeat_card(line: &str) -> Option<u32> {
    line.strip_prefix("PREVIEW_FIFO_REPEAT_V1 card")?.parse().ok()
}

fn capture_repeat_card(line: &str) -> Option<u32> {
    capture_feature_card(line, "CAPTURE_FIFO_REPEAT_V1 card")
}

fn capture_rows_card(line: &str) -> Option<u32> {
    capture_feature_card(line, "CAPTURE_FIFO_ROWS_V1 card")
}

fn capture_feature_card(line: &str, prefix: &str) -> Option<u32> {
    let suffix = line.strip_prefix(prefix)?;
    let card: u32 = suffix.parse().ok()?;
    (suffix == card.to_string()).then_some(card)
}

fn strip_pipe_line_ending(line: &str) -> &str {
    line.strip_suffix('\n')
        .map_or(line, |line| line.strip_suffix('\r').unwrap_or(line))
}

pub(crate) struct PreparedCapture {
    instance: u32,
    card: u32,
    helper: RunningHelper,
    events: Lines<BufReader<HelperEvents>>,
    mode: DetectedMode,
    stream: (u32, u32),
    preview_repeat_v1: bool,
}

impl PreparedCapture {
    pub(crate) fn instance(&self) -> u32 {
        self.instance
    }

    pub(crate) fn check_stream_scale(&self, scale: u32) -> Result<()> {
        anyhow::ensure!(scale > 0, "Invalid capture scale in handover");
        let expected = ((self.mode.width / scale & !1).max(2), (self.mode.height / scale & !1).max(2));
        anyhow::ensure!(self.stream == expected, "Live capture scale changed before handover");
        Ok(())
    }

    /// Validate the complete set before taking any helper into a live capture
    /// loop. A failed check leaves both the layout and the children alone.
    pub(crate) async fn prepare_batch(
        expected: &[(u32, u32)],
        inherited: Vec<InheritedCapture>,
        executable: &Path,
    ) -> Result<Vec<Self>> {
        let slots: std::collections::BTreeSet<_> = inherited.iter()
            .map(|entry| (entry.instance, entry.card)).collect();
        let instances: std::collections::BTreeSet<_> = slots.iter().map(|(slot, _)| slot).collect();
        let cards: std::collections::BTreeSet<_> = slots.iter().map(|(_, card)| card).collect();
        let helpers: std::collections::BTreeSet<_> = inherited.iter().map(|entry| entry.identity.pid).collect();
        anyhow::ensure!(
            instances.len() == inherited.len() && cards.len() == inherited.len()
                && helpers.len() == inherited.len() && expected.len() == inherited.len()
                && expected.iter().copied().collect::<std::collections::BTreeSet<_>>() == slots,
            "Capture handover does not match the assigned helper slots"
        );
        let verification = std::fs::read(executable).context("read expected capture helper image")?;
        futures_util::future::try_join_all(inherited.into_iter().map(|entry| {
            let verification = &verification;
            async move { Self::prepare(entry, verification).await }
        })).await
    }

    async fn prepare(entry: InheritedCapture, verification: &[u8]) -> Result<Self> {
        let pid = entry.identity.pid;
        let process = HelperProcess::adopt(entry.identity).context("validate inherited capture helper")?;
        verify_helper_image(pid, verification)?;
        verify_helper_pipe(pid, 0, &entry.control)?;
        verify_helper_pipe(pid, 1, &entry.events)?;
        let mut control = HelperControl::from_owned_fd(entry.control).context("use inherited helper stdin")?;
        let events = HelperEvents::from_owned_fd(entry.events).context("use inherited helper stdout")?;
        let mut events = BufReader::new(events).lines();
        let ((mode, stream), preview_repeat_v1, capture_repeat_v1, capture_rows_v1) = tokio::time::timeout(HELPER_CONNECT_TIMEOUT, async {
            control.write_u8(CAPTURE_STATE_QUERY).await?;
            let mut preview_repeat_v1 = false;
            let mut capture_repeat_v1 = false;
            let mut capture_rows_v1 = false;
            while let Some(line) = events.next_line().await? {
                if preview_repeat_card(&line) == Some(entry.card) {
                    preview_repeat_v1 = true;
                }
                if capture_repeat_card(&line) == Some(entry.card) {
                    capture_repeat_v1 = true;
                }
                if capture_rows_card(&line) == Some(entry.card) {
                    capture_rows_v1 = true;
                }
                if let Some(record) = line.strip_prefix("CAPTURE_STATE ") {
                    if let Some(snapshot) = parse_capture_snapshot(record, entry.card) {
                        return Ok((snapshot, preview_repeat_v1, capture_repeat_v1, capture_rows_v1));
                    }
                    anyhow::bail!("Incorrect or unready mode from inherited card{}", entry.card);
                }
            }
            anyhow::bail!("Inherited helper closed its event pipe");
        }).await.context("inherited capture helper did not report its mode")??;
        #[cfg(feature = "inproc-encoder")]
        anyhow::ensure!(preview_repeat_v1, "Inherited helper cannot provide the required preview FIFO");
        anyhow::ensure!(
            process.identity()? == entry.identity, "Capture helper changed during handover"
        );
        Ok(Self {
            instance: entry.instance,
            card: entry.card,
            helper: RunningHelper { process, control, handoff: None, capture_repeat_v1, capture_rows_v1 },
            events, mode, stream, preview_repeat_v1,
        })
    }
}

fn verify_helper_pipe(pid: u32, child_fd: u32, host_fd: &OwnedFd) -> Result<()> {
    let child = std::fs::metadata(format!("/proc/{pid}/fd/{child_fd}"))?;
    let host = std::fs::metadata(format!("/proc/self/fd/{}", host_fd.as_raw_fd()))?;
    anyhow::ensure!(
        child.file_type().is_fifo() && host.file_type().is_fifo()
            && (child.dev(), child.ino()) == (host.dev(), host.ino()),
        "Inherited file descriptor is not capture helper {pid}'s pipe {child_fd}"
    );
    Ok(())
}

fn parse_capture_snapshot(record: &str, card: u32) -> Option<(DetectedMode, (u32, u32))> {
    let mut fields = record.split_whitespace();
    if fields.next()?.parse::<u32>().ok()? != card {
        return None;
    }
    let mode = DetectedMode {
        width: fields.next()?.parse().ok()?,
        height: fields.next()?.parse().ok()?,
        refresh: fields.next()?.parse().ok()?,
    };
    let width: u32 = fields.next()?.parse().ok()?;
    let height: u32 = fields.next()?.parse().ok()?;
    let fps: u32 = fields.next()?.parse().ok()?;
    (mode.width > 0 && mode.height > 0 && width > 0 && height > 0
        && (1..=240).contains(&fps) && fields.next().is_none()).then_some((mode, (width, height)))
}

pub struct CaptureManager {
    config: CaptureConfig,
    encoder_backend_preference: EncoderBackendPreference,
    native_backend_disabled: bool,
    assigned_tablets: watch::Receiver<Vec<u32>>,
    helper_child: Option<RunningHelper>,
    role_capture: Option<RoleCaptureLease>,
    encoder_child: Option<Child>,
    hevc_low_power: Option<(VaapiMode, bool)>,
    fifo_size_link: Option<String>,
    fifo_published_after_ns: u64,
    capture_repeat_requested: bool,
    video_sessions: Arc<crate::stream::VideoSessions>,
    /// `None` until the running helper reports a mode.
    ///
    /// The compositor is free to pick a mode other than the EDID's preferred
    /// one (it remembers per-output settings across sessions). When it does,
    /// the helper produces frames of one size while ffmpeg is told another,
    /// and every frame comes out skewed — a failure that used to be invisible
    /// because the helper's stdout was closed right after the handshake.
    mode_tx: watch::Sender<Option<DetectedMode>>,
    mode_rx: watch::Receiver<Option<DetectedMode>>,
    /// Frame size the helper actually emits. Differs from the display mode
    /// whenever the stream is downscaled, and it is this — not the mode — that
    /// the encoder must be configured for.
    stream_tx: watch::Sender<Option<(u32, u32)>>,
    stream_rx: watch::Receiver<Option<(u32, u32)>>,
    preview_producer_tx: watch::Sender<Option<PreviewFifoProducer>>,
    preview_epoch: u64,
    /// Identity of the FIFO the current helper stopped writing.
    fifo_stall_rx: watch::Receiver<Option<CaptureFifoReport>>,
    fifo_progress_rx: watch::Receiver<Option<CaptureFifoReport>>,
    raw_revisions: SharedRawRevisions,
    helper_stdout_task: Option<tokio::task::JoinHandle<()>>,
    /// DRM card index the running helper attached to, used to address the
    /// virtual output unambiguously.
    helper_card: Option<u32>,
    /// Published once the helper reports which card it opened, for whoever
    /// needs to address this tablet's output (the input mapping does).
    card_tx: watch::Sender<Option<u32>>,
    latency: crate::latency::LatencyTracker,
    /// Set by the stream server when a client attaches. The in-process encoder
    /// turns the next frame into a keyframe, so a client joining an idle screen
    /// gets a picture immediately instead of waiting for the scheduled one.
    /// The external VAAPI encoder uses the shared session state instead.
    idr_wanted: Arc<std::sync::atomic::AtomicBool>,
}

impl CaptureManager {
    pub fn new(
        config: CaptureConfig,
        assigned_tablets: watch::Receiver<Vec<u32>>,
    ) -> Self {
        let (mode_tx, mode_rx) = watch::channel(None);
        let (stream_tx, stream_rx) = watch::channel(None);
        let latency = crate::latency::LatencyTracker::new(config.instance);
        let encoder_backend_preference = EncoderBackendPreference::configured();
        let native_selected = select_encoder_backend(
            encoder_backend_preference,
            cfg!(feature = "inproc-encoder"),
            &config.encoder,
            config.ten_bit,
        ) == EncoderBackend::Native;
        if encoder_backend_preference == EncoderBackendPreference::Native && !native_selected {
            warn!("Native encoder request is unsupported for this build or profile; using external FFmpeg");
        }
        Self {
            config,
            encoder_backend_preference,
            native_backend_disabled: false,
            assigned_tablets,
            helper_child: None,
            role_capture: None,
            encoder_child: None,
            hevc_low_power: None,
            fifo_size_link: None,
            fifo_published_after_ns: 0,
            capture_repeat_requested: capture_repeat_requested(
                encoder_backend_preference != EncoderBackendPreference::External,
                cfg!(feature = "inproc-encoder"),
                std::env::var_os(CAPTURE_FIFO_REPEAT_ENV).as_deref(),
            ),
            video_sessions: Arc::new(crate::stream::VideoSessions::with_latency(latency.clone())),
            mode_tx,
            mode_rx,
            stream_tx,
            stream_rx,
            preview_producer_tx: watch::channel(None).0,
            preview_epoch: 0,
            fifo_stall_rx: watch::channel(None).1,
            fifo_progress_rx: watch::channel(None).1,
            raw_revisions: SharedRawRevisions::default(),
            helper_stdout_task: None,
            helper_card: None,
            card_tx: watch::channel(None).0,
            latency,
            idr_wanted: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    fn native_backend_active(&self) -> bool {
        !self.native_backend_disabled
            && select_encoder_backend(
                self.encoder_backend_preference,
                cfg!(feature = "inproc-encoder"),
                &self.config.encoder,
                self.config.ten_bit,
            ) == EncoderBackend::Native
    }

    fn disable_native_backend(&mut self) {
        self.native_backend_disabled = true;
        self.capture_repeat_requested = false;
    }

    async fn apply_encoder_helper_controls(&mut self, format: EncoderFormat, native: bool) {
        let Some(helper) = &mut self.helper_child else { return };
        let controls = capture_helper_controls(
            native,
            &self.config.encoder,
            format.fps,
            self.config.bitrate,
            format.size,
        );
        if !matches!(
            tokio::time::timeout(
                Duration::from_millis(250),
                helper.control.write_all(&controls),
            )
            .await,
            Ok(Ok(()))
        ) {
            warn!("Could not apply the negotiated encoder profile to the capture helper");
        }
    }

    async fn apply_helper_frame_rate_limit(&mut self, limit: u32) -> bool {
        if self.config.fps == limit {
            return true;
        }
        let Some(helper) = &mut self.helper_child else { return true };
        let fps = u8::try_from(limit).ok().filter(|fps| (1..=240).contains(fps)).unwrap_or(60);
        let updated = matches!(
            tokio::time::timeout(Duration::from_millis(250), helper.control.write_u8(fps)).await,
            Ok(Ok(()))
        );
        if !updated {
            warn!("Could not update the capture helper's frame-rate limit");
        }
        updated
    }

    pub(crate) fn adopt_prepared(&mut self, capture: PreparedCapture) -> Result<()> {
        anyhow::ensure!(
            self.helper_child.is_none() && self.config.instance == capture.instance
                && self.config.card.is_none_or(|card| card == capture.card),
            "Prepared helper does not belong to this capture slot"
        );
        self.install_helper(
            capture.helper, capture.events, capture.card, Some((capture.mode, capture.stream)),
            capture.preview_repeat_v1,
        );
        Ok(())
    }

    /// Start the exact reserved capture helper and FIFO. The caller still
    /// owns the slot and is responsible for temporarily priming the CRTC
    /// before running the normal encoder with this same helper.
    pub(crate) async fn stage_role_capture(
        &mut self,
        mut shutdown: watch::Receiver<bool>,
        mut display: watch::Receiver<bool>,
        settings: watch::Receiver<EncoderSettings>,
    ) -> Result<RoleCaptureLease> {
        let card = self.config.card.context("A role capture requires an exact reserved card")?;
        anyhow::ensure!(self.helper_child.is_none() && self.encoder_child.is_none() && self.role_capture.is_none(),
            "A role capture requires an idle reserved card");
        let instance = self.config.instance;
        let occupied = CAPTURE_ENDPOINTS.lock().unwrap().values().filter_map(Weak::upgrade)
            .any(|active| active.info.instance == instance || active.info.card == card);
        anyhow::ensure!(!occupied, "The role capture slot or card already has a registered helper");
        anyhow::ensure!(!*shutdown.borrow() && *display.borrow(), "The reserved role capture lost its owner");
        Self::seed_capture_settings(&mut self.config, &settings.borrow());
        let lease = self.start_helper(&mut shutdown, &mut display, settings).await.and_then(|()| {
            anyhow::ensure!(!*shutdown.borrow() && *display.borrow(), "The reserved role capture lost its owner");
            let registered = self.helper_child.as_ref().and_then(|helper| helper.handoff.as_ref())
                .context("The staged role capture did not register its helper and pipes")?;
            let lease = RoleCaptureLease {
                endpoint: Arc::downgrade(registered),
                owner: Arc::new(Mutex::new(RoleCaptureOwner::Staged)),
            };
            lease.current()?;
            Ok(lease)
        });
        let lease = match lease {
            Ok(lease) => lease,
            Err(error) => {
                self.shutdown().await;
                return Err(error);
            }
        };
        self.role_capture = Some(lease.clone());
        Ok(lease)
    }

    pub(crate) fn staged_role_capture(&self, settings: &EncoderSettings) -> Result<CaptureEndpointIdentity> {
        anyhow::ensure!(!settings.changes_capture_mode(&self.config), "The staged role capture mode changed");
        self.role_capture.as_ref().context("The capture helper was not staged for a role")?.current()
    }

    // Cancel preparation before invalidating its helper. A successful role
    // publication instead hands all subsequent layout operations to this slot.
    fn abandon_role_preparation(&self) -> bool {
        self.role_capture.as_ref().is_some_and(RoleCaptureLease::abandon_if_staged)
    }

    fn role_actor_owns_layout(&self) -> bool {
        self.role_capture.as_ref().is_some_and(RoleCaptureLease::actor_owns_layout)
    }

    pub(crate) fn seed_capture_settings(config: &mut CaptureConfig, settings: &EncoderSettings) {
        let encoder = settings.effective_encoder();
        if config.encoder != encoder {
            config.encoder = encoder.to_owned();
        }
        config.fps = settings.fps;
        config.panel_fps = settings.panel_fps;
        config.bitrate = settings.bitrate;
        config.width = settings.width;
        config.height = settings.height;
        config.quality = settings.quality;
        config.width_mm = settings.width_mm;
        config.height_mm = settings.height_mm;
        config.stream_scale = settings.stream_scale;
    }

    /// Which EVDI card the helper opened; None until it has.
    pub fn card_rx(&self) -> watch::Receiver<Option<u32>> {
        self.card_tx.subscribe()
    }

    /// Shared with the input server, which receives the tablet's render
    /// acknowledgements and closes the measurement loop.
    pub fn latency_tracker(&self) -> crate::latency::LatencyTracker {
        self.latency.clone()
    }

    /// Shared with the stream server so a connecting client can ask for a
    /// keyframe rather than waiting for one.
    pub fn idr_request_flag(&self) -> Arc<std::sync::atomic::AtomicBool> {
        self.idr_wanted.clone()
    }

    pub fn video_sessions(&self) -> Arc<crate::stream::VideoSessions> {
        self.video_sessions.clone()
    }

    pub fn stream_size_rx(&self) -> watch::Receiver<Option<(u32, u32)>> {
        self.stream_rx.clone()
    }

    pub(crate) fn preview_producer_rx(&self) -> watch::Receiver<Option<PreviewFifoProducer>> {
        self.preview_producer_tx.subscribe()
    }

    /// Geometry and rate of the frames the helper emits.
    fn active_encoder_format(&self) -> EncoderFormat {
        let display = *self.mode_rx.borrow();
        let stream = *self.stream_rx.borrow();
        EncoderFormat::from_reports(&self.config, display, stream)
    }

    fn ensure_fifo(path: &str) -> Result<()> {
        // Anything already there is replaced, whatever it is: a stale FIFO
        // may carry old permissions, and a regular file or symlink in this
        // spot is not ours. mkfifo itself never follows symlinks.
        let _ = std::fs::remove_file(path);
        let c = std::ffi::CString::new(path).context("fifo path")?;
        // 0600: the helper writes it and the encoder reads it, both as this
        // user. Nobody else has any business with a live copy of the screen.
        let rc = unsafe { libc::mkfifo(c.as_ptr(), 0o600) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error()).context("mkfifo");
        }
        Ok(())
    }

    fn fifo_identity(path: &str) -> Option<(u64, u64)> {
        let metadata = std::fs::symlink_metadata(path).ok()?;
        metadata.file_type().is_fifo().then(|| (metadata.dev(), metadata.ino()))
    }

    fn remove_fifo_size_link(&mut self) {
        if let Some(link) = self.fifo_size_link.take() {
            let _ = std::fs::remove_file(link);
        }
    }

    fn capture_repeat_enabled(&self) -> bool {
        capture_repeat_enabled(
            self.capture_repeat_requested,
            self.native_backend_active(),
            self.helper_child.as_ref().is_some_and(|helper| helper.capture_repeat_v1),
        )
    }

    fn bind_fifo_size(&mut self, (width, height): (u32, u32)) -> Result<()> {
        self.remove_fifo_size_link();
        let fifo = fifo_path_for(self.config.instance);
        let raw = format!("{fifo}.{width}x{height}");
        let tagged = format!("{raw}.repeat-v1");
        let rows = format!("{raw}{CAPTURE_FIFO_ROWS_SUFFIX}");
        // Remove stale names before binding one protocol for this inode.
        // On recovery, the old reader has joined before we bind a replacement.
        for alias in [&raw, &tagged, &rows] {
            if let Err(error) = std::fs::remove_file(alias) {
                if error.kind() != std::io::ErrorKind::NotFound {
                    return Err(error).context("remove stale capture FIFO size link");
                }
            }
        }
        let link = if self.capture_repeat_enabled() {
            if self.helper_child.as_ref().is_some_and(|helper| helper.capture_rows_v1) { rows } else { tagged }
        } else {
            raw
        };
        std::fs::hard_link(&fifo, &link).context("bind capture FIFO to frame dimensions")?;
        self.fifo_size_link = Some(link);
        Ok(())
    }

    fn rotate_fifo(path: &str) -> Result<u64> {
        // Reopening the same inode could give the replacement reader the
        // tail of an NV12 frame. The helper's current fd stays on the old
        // inode until ffmpeg goes away; on EPIPE it opens the new inode
        // and starts its next write at the beginning of a frame.
        let next = format!("{path}.next");
        Self::ensure_fifo(&next)?;
        let publish = capture_fifo_publication_boundary().and_then(|boundary| {
            std::fs::rename(&next, path).context("replace capture FIFO")?;
            Ok(boundary)
        });
        if publish.is_err() {
            let _ = std::fs::remove_file(next);
        }
        publish
    }

    fn rotate_capture_fifo(&mut self) -> Result<()> {
        self.fifo_published_after_ns = Self::rotate_fifo(&fifo_path_for(self.config.instance))?;
        Ok(())
    }

    fn prepare_fifo_stall_retry(
        path: &str,
        stalled: Option<CaptureFifoReport>,
        published_after_ns: u64,
        changed_profile: impl FnOnce() -> bool,
        last_fifo_repair: &mut Option<Instant>,
        sessions: &crate::stream::VideoSessions,
    ) -> Result<FifoStallAction> {
        if !stalled.is_some_and(|report| report.matches(Self::fifo_identity(path), published_after_ns)) {
            return Ok(FifoStallAction::Stale);
        }
        let changed_profile = changed_profile();
        let delay = !changed_profile && last_fifo_repair
            .is_some_and(|last| last.elapsed().as_millis() < u128::from(RECONNECT_DELAY_MS));
        let published_after_ns = Self::rotate_fifo(path)?;
        sessions.close_generation();
        *last_fifo_repair = Some(Instant::now());
        Ok(FifoStallAction::RetryEncoder { delay, published_after_ns })
    }

    /// Enable the EVDI output and place it to the right of every other screen.
    ///
    /// The output is identified by the DRM connector names sysfs reports for
    /// EVDI cards, not by whether the name happens to contain "DVI": a real DVI
    /// monitor on a dock produces exactly the same name pattern, and acting on
    /// it would enable and move the user's physical screen instead of ours.
    ///
    /// The position is derived at runtime from the existing display geometry so
    /// it works regardless of the laptop's screen resolution or scaling factor.
    async fn enable_evdi_display(
        card: Option<u32>,
        position: crate::config::Position,
        x11_layout: &mut JoinSet<()>,
        assigned_tablets: &watch::Receiver<Vec<u32>>,
    ) {
        let evdi_names: Vec<String> = crate::vdisplay::evdi_connectors()
            .into_iter()
            .filter(|c| card.is_none_or(|want| c.card == want))
            .map(|c| c.name)
            .collect();
        if evdi_names.is_empty() {
            warn!("No EVDI connector found in sysfs — cannot enable the virtual display");
            return;
        }
        if crate::hyprland::active() {
            crate::hyprland::enable_output(&evdi_names, position).await;
            return;
        }
        if crate::cosmic::active() {
            crate::cosmic::enable_output(&evdi_names).await;
            return;
        }
        // GNOME places and switches on a new monitor by itself.
        if crate::gnome::active() {
            return;
        }
        if crate::x11::active() {
            let _ = x11_layout.try_join_next();
            if x11_layout.is_empty() {
                // The compositor may already be sending frames while RandR
                // restores the saved position. Let the encoder start meanwhile.
                let assigned_tablets = assigned_tablets.clone();
                x11_layout.spawn(async move {
                    crate::x11::enable_output(&evdi_names, position, assigned_tablets).await;
                });
            }
            return;
        }

        // Retry: KWin may not have registered the new EVDI device yet.
        // Use -j (JSON) rather than the plain "-o" text listing: newer
        // kscreen-doctor versions emit ANSI color codes in "-o" output
        // unconditionally, even when piped to a non-tty, which broke the
        // old line-based "Output:"/"Geometry:" parser (it silently matched
        // nothing, since every line actually starts with an escape code).
        for attempt in 0..15 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            let Ok(o) = tokio::process::Command::new("kscreen-doctor")
                .arg("-j")
                .output()
                .await
            else {
                continue;
            };
            let Ok(v) = serde_json::from_slice::<serde_json::Value>(&o.stdout) else {
                continue;
            };
            let Some(outputs) = v.get("outputs").and_then(|o| o.as_array()) else {
                continue;
            };

            // (id, enabled, x, y, logical size)
            let mut evdi: Option<(u32, bool, i64, i64, i64, i64)> = None;
            // Every other enabled output, so the whole layout can be shifted
            // back to the origin when the virtual screen lands above or left
            // of everything.
            let mut others: Vec<(u32, i64, i64)> = Vec::new();
            // Bounding box of everything already on the desktop. The virtual
            // screen is placed against one of its edges, so all four are
            // needed, not just the right one.
            let mut have_any = false;
            let (mut min_x, mut min_y, mut max_x, mut max_y) = (0i64, 0i64, 0i64, 0i64);

            for out in outputs {
                let id = out.get("id").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
                let name = out.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let enabled = out.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
                let x = out.pointer("/pos/x").and_then(|v| v.as_i64()).unwrap_or(0);

                let y = out.pointer("/pos/y").and_then(|v| v.as_i64()).unwrap_or(0);
                let raw_w = out.pointer("/size/width").and_then(|v| v.as_i64()).unwrap_or(0);
                let raw_h = out.pointer("/size/height").and_then(|v| v.as_i64()).unwrap_or(0);
                let sc = out.get("scale").and_then(|v| v.as_f64()).unwrap_or(1.0);
                let logical = |v: i64| {
                    if sc > 0.0 {
                        (v as f64 / sc).round() as i64
                    } else {
                        v
                    }
                };

                if evdi_names.iter().any(|n| n == name) {
                    evdi = Some((id, enabled, x, y, logical(raw_w), logical(raw_h)));
                } else if enabled {
                    // `pos` is already in logical (scaled) coordinates,
                    // matching what "position.X,Y" expects, but `size`
                    // is the raw physical mode resolution — divide by
                    // `scale` to get the logical width before adding,
                    // or the computed edge lands far past the actual
                    // screen (e.g. a 2560px-wide physical panel at
                    // 1.35x scale is only ~1897 logical px wide).
                    others.push((id, x, y));
                    if have_any {
                        min_x = min_x.min(x);
                        min_y = min_y.min(y);
                        max_x = max_x.max(x + logical(raw_w));
                        max_y = max_y.max(y + logical(raw_h));
                    } else {
                        have_any = true;
                        min_x = x;
                        min_y = y;
                        max_x = x + logical(raw_w);
                        max_y = y + logical(raw_h);
                    }
                }
            }

            let Some((id, enabled, x, y, evdi_w, evdi_h)) = evdi else {
                continue;
            };

            // With nothing else on the desktop there is no edge to sit beside,
            // so the origin is as good an answer as any.
            let (want_x, want_y) = if !have_any {
                (0, 0)
            } else {
                use crate::config::Position::*;
                match position {
                    Right => (max_x, min_y),
                    Left => (min_x - evdi_w, min_y),
                    Above => (min_x, min_y - evdi_h),
                    Below => (min_x, max_y),
                }
            };

            // KDE will not take a negative position. It reports success and
            // then quietly leaves the output disabled — which is exactly what
            // "above" did before this: the command said ok and the virtual
            // screen simply never appeared. So when the virtual screen lands
            // above or left of everything, shift the whole layout back to the
            // origin instead, which is what the display settings panel does
            // when you drag a screen off the top-left corner.
            //
            // Normalising to exactly zero rather than merely to non-negative
            // keeps this idempotent: without it, switching to "above" once and
            // then back to "right" would leave the whole desktop permanently
            // offset downwards by the height of the virtual screen, and each
            // switch would add another band of empty space. Shifting every
            // output by the same amount changes no adjacency and nothing the
            // user can see — the coordinates are internal bookkeeping.
            let shift_x = -want_x.min(min_x);
            let shift_y = -want_y.min(min_y);
            let (want_x, want_y) = (want_x + shift_x, want_y + shift_y);
            let moves: Vec<(u32, i64, i64)> = others
                .iter()
                .map(|&(oid, ox, oy)| (oid, ox + shift_x, oy + shift_y))
                .collect();

            // Already where it belongs, and nothing else needs moving.
            // Re-issuing the command would make KWin reconfigure every output,
            // flickering the whole desktop — which is what used to happen on
            // each pass of the capture loop.
            if enabled && x == want_x && y == want_y && shift_x == 0 && shift_y == 0 {
                return;
            }

            info!(
                "Enabling EVDI output.{} at ({}, {}) — {:?} of the other screens",
                id, want_x, want_y, position
            );
            if shift_x != 0 || shift_y != 0 {
                info!(
                    "  Shifting the other screens by ({}, {}) to keep the layout at the origin",
                    shift_x, shift_y
                );
            }
            // All args in one kscreen-doctor call so KDE applies them atomically.
            // Position syntax is "X,Y" (comma-separated).
            let mut cmd = tokio::process::Command::new("kscreen-doctor");
            cmd.arg(format!("output.{}.enable", id))
                .arg(format!("output.{}.position.{},{}", id, want_x, want_y));
            if shift_x != 0 || shift_y != 0 {
                for (oid, nx, ny) in &moves {
                    cmd.arg(format!("output.{}.position.{},{}", oid, nx, ny));
                }
            }
            let r = cmd.output().await;
            match r {
                Ok(o) if o.status.success() => info!("kscreen-doctor enable+position: ok"),
                Ok(o) => warn!(
                    "kscreen-doctor failed: {}",
                    String::from_utf8_lossy(&o.stderr).trim()
                ),
                Err(e) => warn!("kscreen-doctor error: {}", e),
            }
            return;
        }

        warn!("EVDI output did not appear in kscreen-doctor within 3s");
    }

    /// Turn the virtual output back off so its windows return to the real
    /// screens. Without this the desktop keeps a monitor nobody can see after
    /// the tablet is unplugged, and windows left there are effectively lost.
    pub async fn disable_evdi_display(card: Option<u32>) {
        Self::disable_evdi_display_with(
            card, crate::vdisplay::evdi_connectors(), crate::x11::role_output::disable_capture_in_parent,
        ).await;
    }

    pub(crate) async fn disable_evdi_display_with(
        card: Option<u32>,
        connectors: Vec<crate::vdisplay::EvdiConnector>,
        disable_x11_card: impl AsyncFnOnce(u32) -> Result<()>,
    ) {
        let evdi_names: Vec<String> = connectors
            .into_iter()
            .filter(|c| card.is_none_or(|want| c.card == want))
            .map(|c| c.name)
            .collect();
        if evdi_names.is_empty() {
            return;
        }
        if crate::hyprland::active() {
            crate::hyprland::disable_output(&evdi_names).await;
            return;
        }
        if crate::cosmic::active() {
            crate::cosmic::disable_output(&evdi_names).await;
            return;
        }
        if crate::gnome::active() {
            return;
        }
        if crate::x11::active() {
            if let Some(card) = card {
                crate::x11::disable_capture(card, disable_x11_card).await;
            } else {
                crate::x11::disable_output(&evdi_names).await;
            }
            return;
        }
        let Ok(o) = tokio::process::Command::new("kscreen-doctor")
            .arg("-j")
            .output()
            .await
        else {
            return;
        };
        let Ok(v) = serde_json::from_slice::<serde_json::Value>(&o.stdout) else {
            return;
        };
        let Some(outputs) = v.get("outputs").and_then(|o| o.as_array()) else {
            return;
        };
        for out in outputs {
            let name = out.get("name").and_then(|v| v.as_str()).unwrap_or("");
            if !evdi_names.iter().any(|n| n == name) {
                continue;
            }
            if !out.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false) {
                continue;
            }
            let id = out.get("id").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
            info!("Disabling EVDI output.{} ({})", id, name);
            let _ = tokio::process::Command::new("kscreen-doctor")
                .arg(format!("output.{}.disable", id))
                .output()
                .await;
        }
    }

    async fn start_helper(
        &mut self,
        shutdown: &mut watch::Receiver<bool>,
        display: &mut watch::Receiver<bool>,
        mut settings: watch::Receiver<EncoderSettings>,
    ) -> Result<()> {
        let fifo = fifo_path_for(self.config.instance);
        self.remove_fifo_size_link();
        Self::ensure_fifo(&fifo)?;
        self.fifo_published_after_ns = capture_fifo_publication_boundary()?;

        // Kill any stray helper from a previous run before spawning a new one.
        // kill_on_drop only fires on a graceful exit; if the daemon was
        // SIGKILLed, pkill'd, or crashed, its helper is orphaned and keeps
        // writing full frames into the shared FIFO. Several such orphans
        // interleave their output, which the encoder reads as a single
        // stream — producing torn, banded frames mixing several captures.
        // Only a helper writing this session's FIFO is ours to kill: with
        // several tablets each has its own helper, and a plain
        // `pkill -x evdi_helper` here took down every other tablet's screen
        // whenever one of them (re)started. The daemon's own command line
        // never contains the FIFO path, so this cannot match the daemon.
        let killed_helper = Command::new("pkill")
            .args(["-f", &format!("evdi_helper .*--capture-fifo {}( |$)", fifo)])
            .status()
            .await
            .map(|s| s.success())
            .unwrap_or(false);
        // A stray ffmpeg reading the same FIFO is just as bad as a stray
        // helper writing it — two readers/writers on one pipe interleave at
        // pipe granularity and corrupt frames. Match on the FIFO path so we
        // never touch an unrelated ffmpeg invocation.
        let killed_ffmpeg = Command::new("pkill")
            .args(["-f", &format!("ffmpeg.*{}", fifo)])
            .status()
            .await
            .map(|s| s.success())
            .unwrap_or(false);
        if killed_helper || killed_ffmpeg {
            warn!("Killed stray evdi_helper/ffmpeg process(es) before starting");
            // Give the kernel a moment to release the EVDI device(s) and
            // drop the old FIFO write end before we open a fresh one.
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        }

        // Keep the advertised mode stable when the encoder rate changes.
        // An unknown panel starts with headroom for its first capability report.
        let edid_fps = self.config.panel_fps.unwrap_or(crate::config::MAX_FPS);
        let edid_path = match &self.config.edid_path {
            Some(p) => p.clone(),
            None => crate::edid::ensure_edid_sized(
                self.config.width,
                self.config.height,
                edid_fps,
                self.config.width_mm,
                self.config.height_mm,
                self.config.instance,
            )?,
        };

        let mut cmd = Command::new(&self.config.helper_path);
        cmd.args(["--edid", &edid_path.to_string_lossy()]);
        cmd.args(["--fps", &self.config.fps.to_string()]);
        if self.config.stream_scale > 1 {
            cmd.args(["--scale", &self.config.stream_scale.to_string()]);
        }
        // ponytail: two threads are tested through native 2560x1600 at 60 fps;
        // benchmark larger, scaled or faster modes before extending this policy.
        if self.config.stream_scale == 1 && self.config.fps <= 60
            && self.config.width <= 2560 && self.config.height <= 1600 {
            cmd.args(["--conversion-threads", "2"]);
        }

        cmd.args(["--capture-fifo", &fifo]);
        // The helper opens this independent, size-bound FIFO only while a
        // preview reader exists; it does not change the EVDI mode or main FIFO.
        cmd.args(["--preview-fifo", &crate::runtime::preview_fifo_path_for(self.config.instance).to_string_lossy()]);
        cmd.env("USCREEN_SIZE_BOUND_FIFO", "1");
        cmd.env(CAPTURE_FIFO_STATUS_ENV, "1");
        cmd.env("USCREEN_CAPTURE_STATS", if tracing::enabled!(tracing::Level::DEBUG) { "1" } else { "0" });
        if self.capture_repeat_requested {
            cmd.env(CAPTURE_FIFO_REPEAT_ENV, "1");
        } else {
            // Only request support when a native encoder can use it later.
            // The size alias still selects the protocol for each generation.
            cmd.env_remove(CAPTURE_FIFO_REPEAT_ENV);
        }
        cmd.env("USCREEN_FRAME_RATE_CONTROL", "1");
        let native_backend = self.native_backend_active();
        if !native_backend && track_raw_revision(&self.config.encoder, self.config.fps, self.config.bitrate) {
            cmd.env("USCREEN_CAPTURE_FRAME_METADATA", "1");
        }
        cmd.env("USCREEN_CAPTURE_EARLY_STILL_REPEAT", early_still_repeats(
            &self.config.encoder, self.config.fps, self.config.bitrate,
            (self.config.width, self.config.height),
        ).to_string());
        if let Some(card) = self.config.card {
            cmd.args(["--card", &card.to_string()]);
        }

        cmd.stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .stdin(Stdio::piped())
            .kill_on_drop(true);

        let mut child = cmd.spawn().context("Failed to spawn evdi-helper")?;

        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow::anyhow!("No stdout from helper"))?;
        let stdout = HelperEvents::from_owned_fd(stdout.into_owned_fd()?)?;
        let stdin = child.stdin.take().context("No stdin from helper")?;
        let mut control = HelperControl::from_owned_fd(stdin.into_owned_fd()?)?;
        let mut process = HelperProcess::from_spawned(child)?;
        let reader = BufReader::new(stdout);
        let mut lines = reader.lines();

        let configured_card = self.config.card;
        let wait_for_card = async {
            let mut preview_card = None;
            let mut capture_card = None;
            let mut capture_rows = None;
            while let Some(line) = lines.next_line().await.context("evdi-helper stdout error")? {
                if let Some(card) = preview_repeat_card(&line) {
                    preview_card = Some(card);
                }
                if let Some(card) = capture_repeat_card(&line) {
                    capture_card = Some(card);
                }
                if let Some(card) = capture_rows_card(&line) {
                    capture_rows = Some(card);
                }
                if let Some(rest) = line.strip_prefix("EVDI_CONNECTED card") {
                    let card: u32 = rest.trim().parse().context("Invalid card reported by evdi-helper")?;
                    if let Some(expected) = configured_card {
                        anyhow::ensure!(card == expected, "evdi-helper reported card{card}; slot expects card{expected}");
                    }
                    return Ok((card, preview_card == Some(card), capture_card == Some(card), capture_rows == Some(card)));
                }
            }
            anyhow::bail!("evdi-helper exited before reporting a connected card")
        };
        let ready = tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => Ok(None),
            _ = display.wait_for(|active| !*active) => Ok(None),
            Ok(_) = settings.wait_for(|s| s.changes_capture_mode(&self.config)) => Ok(None),
            result = tokio::time::timeout(HELPER_CONNECT_TIMEOUT, wait_for_card) => {
                result.with_context(|| format!(
                    "evdi-helper did not report a connected card within {}s",
                    HELPER_CONNECT_TIMEOUT.as_secs(),
                )).and_then(|result| result).map(Some)
            }
        };
        let (card, preview_repeat_v1, capture_repeat_v1, capture_rows_v1) = match ready {
            Ok(Some(endpoint)) => endpoint,
            stopped_or_failed => {
                Self::terminate_helper(&mut process).await;
                return stopped_or_failed.map(|_| ());
            }
        };
        info!("Helper connected on card{}", card);

        // A helper can already know its mode when the host takes over its
        // control pipes. Older helpers ignore this advisory command.
        let _ = tokio::time::timeout(Duration::from_millis(250), control.write_u8(CAPTURE_STATE_QUERY)).await;
        self.install_helper(
            RunningHelper { process, control, handoff: None, capture_repeat_v1, capture_rows_v1 },
            lines, card, None, preview_repeat_v1,
        );
        Ok(())
    }

    fn install_helper(
        &mut self,
        mut helper: RunningHelper,
        lines: Lines<BufReader<HelperEvents>>,
        card: u32,
        initial_mode: Option<(DetectedMode, (u32, u32))>,
        preview_repeat_v1: bool,
    ) {
        #[cfg(feature = "inproc-encoder")]
        let _ = preview_repeat_v1;
        // Startup ended on a complete line. Keep any later events the
        // buffered reader already pulled from the helper's pipe.
        let mut reader = lines.into_inner();
        helper.handoff = register_capture_endpoint(
            &self.config, card, &helper, reader.get_ref(), self.stream_rx.clone(),
        ).ok();
        // Keep draining stdout for the life of the helper. Dropping the reader
        // here (as this code used to) closes the pipe, so every later
        // MODE_CHANGED line dies with EPIPE and the host never learns what the
        // compositor really picked.
        if let Some(task) = self.helper_stdout_task.take() {
            task.abort();
        }
        // Never pair the previous helper's format with newly published geometry.
        self.preview_producer_tx.send_if_modified(|active| active.take().is_some());
        self.helper_card = Some(card);
        self.card_tx.send_replace(Some(card));
        self.mode_tx.send_replace(initial_mode.map(|(mode, _)| mode));
        self.stream_tx.send_replace(initial_mode.map(|(_, size)| size));

        let mode_tx = self.mode_tx.clone();
        let stream_tx = self.stream_tx.clone();
        let (fifo_stall_tx, fifo_stall_rx) = watch::channel(None);
        let (fifo_progress_tx, fifo_progress_rx) = watch::channel(None);
        self.fifo_stall_rx = fifo_stall_rx;
        self.fifo_progress_rx = fifo_progress_rx;
        let raw_revisions = {
            self.raw_revisions = SharedRawRevisions::default();
            self.raw_revisions.clone()
        };
        let (preview_producer_tx, preview_producer) = {
            self.preview_epoch = self.preview_epoch.wrapping_add(1);
            let producer = PreviewFifoProducer { epoch: self.preview_epoch, repeat_v1: preview_repeat_v1 };
            self.preview_producer_tx.send_replace(Some(producer));
            (self.preview_producer_tx.clone(), producer)
        };
        self.helper_stdout_task = Some(tokio::spawn(async move {
            let mut event = String::new();
            loop {
                event.clear();
                match reader.read_line(&mut event).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
                let line = strip_pipe_line_ending(&event);
                if let Some(record) = line.strip_prefix("CAPTURE_STATE ") {
                    if let Some((mode, size)) = parse_capture_snapshot(record, card) {
                        mode_tx.send_if_modified(|current| crate::replace_if_different(current, Some(mode)));
                        stream_tx.send_if_modified(|current| crate::replace_if_different(current, Some(size)));
                    }
                    continue;
                }
                if let Some(record) = line.strip_prefix("CAPTURE_RAW_FRAME ") {
                    raw_revisions.lock().unwrap().record(record);
                    continue;
                }
                let fifo_event = [
                    ("CAPTURE_FIFO_STALLED_V2 ", &fifo_stall_tx, true),
                    ("CAPTURE_FIFO_PROGRESS_V2 ", &fifo_progress_tx, true),
                    ("CAPTURE_FIFO_STALLED ", &fifo_stall_tx, false),
                    ("CAPTURE_FIFO_PROGRESS ", &fifo_progress_tx, false),
                ].into_iter().find_map(|(prefix, sender, dated)| {
                    line.strip_prefix(prefix).map(|rest| (rest, sender, dated))
                });
                if let Some((rest, sender, dated)) = fifo_event {
                    if let Some(report) = CaptureFifoReport::parse(rest, dated) {
                        let _ = sender.send(Some(report));
                    }
                    continue;
                }
                if let Some(rest) = line.strip_prefix("STREAM_SIZE ") {
                    let mut p = rest.split_whitespace();
                    if let (Some(Ok(w)), Some(Ok(h))) =
                        (p.next().map(str::parse::<u32>), p.next().map(str::parse::<u32>))
                    {
                        if w > 0 && h > 0 {
                            info!("Helper emits {}x{} frames to the encoder", w, h);
                            let _ = stream_tx.send(Some((w, h)));
                        }
                    }
                    continue;
                }
                let Some(rest) = line.strip_prefix("MODE_CHANGED ") else {
                    continue;
                };
                let mut parts = rest.split_whitespace();
                let parsed = (|| {
                    Some(DetectedMode {
                        width: parts.next()?.parse().ok()?,
                        height: parts.next()?.parse().ok()?,
                        refresh: parts.next()?.parse().ok()?,
                    })
                })();
                let Some(mode) = parsed else {
                    warn!("Unparseable MODE_CHANGED from helper: {}", rest);
                    continue;
                };
                if mode.width == 0 || mode.height == 0 {
                    continue;
                }
                info!(
                    "Compositor negotiated {}x{}@{}Hz on the virtual output",
                    mode.width, mode.height, mode.refresh
                );
                let _ = mode_tx.send(Some(mode));
            }
            preview_producer_tx.send_if_modified(|active| {
                if *active != Some(preview_producer) { return false; }
                *active = None;
                true
            });
        }));

        if crate::x11::active() {
            if let Some(pid) = helper.process.id() {
                crate::x11::record_capture_helper(card, pid);
            }
        }
        self.helper_child = Some(helper);
    }

    fn take_helper(&mut self) -> Option<RunningHelper> {
        let helper = self.helper_child.take();
        if helper.is_some() {
            self.preview_producer_tx.send_replace(None);
        }
        helper
    }

    async fn start_encoder(&mut self, format: EncoderFormat) -> Result<Option<EncoderFormat>> {
        let native = self.native_backend_active();
        let config = &self.config;
        let hevc_low_power = &mut self.hevc_low_power;
        let prepare = async {
            if native {
                if is_vaapi(&config.encoder) {
                    // A tablet can select VAAPI after the daemon starts.
                    crate::encoders::ensure_configured_vaapi(&config.encoder).await;
                }
                return Ok(None);
            }
            let fifo = fifo_path_for(config.instance);
            let mut effective = config.clone();
            effective.fps = format.fps;
            let track_frames = track_raw_revision(&effective.encoder, effective.fps, effective.bitrate)
                && crate::frame_revision::mux_stats_supported().await;
            Self::external_encoder_command(&effective, format.size, fifo, hevc_low_power, track_frames)
                .await.map(Some)
        };
        let command = tokio::select! {
            biased;
            _ = format.changed(config, self.mode_rx.clone(), self.stream_rx.clone()) => return Ok(None),
            result = prepare => result,
        };
        if self.active_encoder_format() != format {
            return Ok(None);
        }
        let command = command?;
        // The helper may outlive several encoders and mode changes. Match its
        // metadata and still repeats to the input of this encoder generation.
        self.apply_encoder_helper_controls(format, native).await;
        // A report can arrive while updating the helper.
        // Recheck before publishing a FIFO alias or spawning a reader.
        if self.active_encoder_format() != format {
            return Ok(None);
        }
        let (w, h) = format.size;
        self.bind_fifo_size((w, h))?;
        let n = self.config.stream_scale.max(1);
        let expected = (
            ((self.config.width / n) & !1).max(2),
            ((self.config.height / n) & !1).max(2),
        );
        if (w, h) != expected {
            info!(
                "Encoding at the negotiated {}x{} output size (preferred {}x{})",
                w, h, expected.0, expected.1
            );
        } else if n > 1 {
            info!("Encoding at {}x{} (desktop {}x{}, stream scale {})",
                  w, h, self.config.width, self.config.height, n);
        }
        if let Some(mut command) = command {
            let child = command.spawn().context("Failed to spawn ffmpeg encoder")?;
            info!("Encoder started (PID: {})", child.id().unwrap_or(0));
            self.encoder_child = Some(child);
        }
        Ok(Some(format))
    }

    async fn external_encoder_command(
        config: &CaptureConfig, (w, h): (u32, u32), source: String,
        hevc_low_power: &mut Option<(VaapiMode, bool)>, track_frames: bool,
    ) -> Result<Command> {
        // Accept the old GStreamer-style name as an alias.
        let encoder = if config.encoder == "vaapih264enc" { "h264_vaapi" } else { &config.encoder };
        let vaapi = is_vaapi(encoder);
        let codec = Codec::from_encoder(encoder);
        if vaapi {
            crate::encoders::ensure_configured_vaapi(encoder).await;
        }
        // The default depth of 2 delays each frame until the next arrives.
        let vaapi_async_depth = vaapi && vaapi_async_depth_supported(codec).await;
        let fps = config.fps;
        let bitrate = config.bitrate;
        // Both HEVC encoders can widen the helper's 8-bit input to P010.
        let ten_bit = config.ten_bit && codec == Codec::Hevc;
        if config.ten_bit && !ten_bit {
            warn!("10-bit was asked for but {} is 8-bit only — ignoring", encoder);
        }
        // Keyframe every second: enough for fast client joins without
        // burning the whole bitrate budget on IDR frames.
        let gop = fps.max(1);

        let mut encoder_args: Vec<String> = vec!["-hide_banner".into()];
        // Periodic console progress is unused and floods journald for production encoders.
        encoder_args.push("-nostats".into());
        if track_frames {
            // Progress records end in a carriage return and can obscure the
            // next mux note on the shared diagnostics pipe.
            encoder_args.extend(["-loglevel", "warning"].map(String::from));
        }

        if vaapi {
            encoder_args.extend_from_slice(&[
                "-vaapi_device".into(),
                crate::encoders::vaapi_device(encoder),
            ]);
        }
        if vaapi || encoder == "libx264" {
            // Probing the known raw input with nobuffer can consume the first
            // frames, regardless of whether the encoder caches keyframes.
            encoder_args.push("-nofind_stream_info".into());
        }

        encoder_args.extend_from_slice(&[
            "-fflags".into(),
            "nobuffer".into(),
            "-flags".into(),
            "low_delay".into(),
            // The helper emits BT.709 limited-range NV12. Say so on the
            // INPUT side, before -i. Given as output options (where they used
            // to be), ffmpeg 7+ treats them as a request to *convert* an
            // untagged input to BT.709, auto-inserts a scale filter and runs
            // every frame through swscale via an RGB intermediate on the CPU:
            // measured ~4 cores at 60 fps, 2960x1848, against 0.4 without,
            // plus a full-frame conversion's worth of latency and a colour
            // shift from treating 709 data as 601. Tagged on the input, the
            // stream still carries bt709/tv in the SPS and nothing is
            // converted. Full range was tried and reverted — see the note in
            // evdi_helper.c.
            "-color_primaries".into(),
            "bt709".into(),
            "-color_trc".into(),
            "bt709".into(),
            "-colorspace".into(),
            "bt709".into(),
            "-color_range".into(),
            "tv".into(),
            "-f".into(),
            "rawvideo".into(),
            "-pix_fmt".into(),
            // The helper converts the BGRA framebuffer to NV12 before the
            // FIFO: 1.5 bytes/px instead of 4, so the raw-frame copies that
            // bottleneck the pipeline shrink 2.7x and NVENC takes it directly.
            "nv12".into(),
            "-s".into(),
            format!("{}x{}", w, h),
            "-framerate".into(),
            fps.to_string(),
            "-i".into(),
            source,
        ]);

        // The FIFO carries 8-bit NV12, so 10-bit encoding needs a conversion
        // first. Done here rather than in the helper to keep the FIFO format
        // single: the helper stays the one thing that never has to know which
        // codec is in use.
        let filter = match (vaapi, ten_bit) {
            (true, false) => Some("format=nv12,hwupload"),
            (true, true) => Some("format=p010le,hwupload"),
            (false, true) => Some("format=p010le"),
            (false, false) => None,
        };
        if let Some(filter) = filter {
            encoder_args.extend(["-vf", filter].map(String::from));
        }

        encoder_args.extend(["-c:v", encoder].map(String::from));

        if encoder.ends_with("_nvenc") {
            let bitrate_m = bitrate as f64 / 1000.0;
            // bufsize = 1 frame of bits: keeps VBV under 1-frame delay.
            let bufsize_k = (bitrate / fps.max(1)).max(200);
            encoder_args.extend_from_slice(&[
                "-preset".into(),
                "p1".into(),
                "-tune".into(),
                "ull".into(),
                "-zerolatency".into(),
                "1".into(),
                "-delay".into(),
                "0".into(),
                "-bf".into(),
                "0".into(),
                "-rc-lookahead".into(),
                "0".into(),
                "-multipass".into(),
                "0".into(),
                // Constant-quality VBR, not CBR.
                //
                // CBR pads every frame to hit the target rate, so a completely
                // motionless desktop still pushed the full bitrate down the USB
                // link — measured at 7.5 MB/s with nothing moving on screen.
                // That traffic buys nothing and leaves no headroom for the
                // moments that do need it. With `-b:v 0` plus `-cq`, NVENC
                // spends bits only where the picture actually changes and
                // `-maxrate` still caps the bursts.
                "-rc".into(),
                "vbr".into(),
                "-cq".into(),
                config.quality.to_string(),
                "-b:v".into(),
                "0".into(),
                "-maxrate".into(),
                format!("{:.1}M", bitrate_m),
                "-bufsize".into(),
                format!("{}k", bufsize_k),
                "-g".into(),
                gop.to_string(),
                "-forced-idr".into(),
                "1".into(),
            ]);
            if ten_bit {
                // The source is 8-bit — EVDI hands over ARGB8888 and there is
                // no 10-bit path below us — so this adds no colour the desktop
                // did not have. What it buys is precision in the encoder's own
                // arithmetic: quantisation and motion compensation round in
                // 10 bits instead of 8, which is what smooths the banding that
                // shows up on gradients at low bitrates.
                encoder_args.extend_from_slice(&[
                    "-profile:v".into(),
                    "main10".into(),
                ]);
            }
        } else if vaapi {
            let quality = config.quality;
            let normal = vaapi_output_args(codec, fps, bitrate, quality, vaapi_async_depth, ten_bit, false);
            // Some Intel drivers can reach native 120 fps only through their
            // dedicated encode entrypoint. Test this exact mode once per change.
            if codec == Codec::Hevc && fps >= 120 && !ten_bit {
                let mode = VaapiMode::for_capture((w, h), config);
                let low_power = vaapi_output_args(codec, fps, bitrate, quality, vaapi_async_depth, false, true);
                if hevc_low_power.is_none_or(|(tested, _)| tested != mode) {
                    let probe_started = Instant::now();
                    let result = crate::encoders::probe_hevc_mode(mode.size, fps, &low_power).await;
                    info!(width = w, height = h, fps, bitrate_kbps = bitrate,
                        elapsed_ms = probe_started.elapsed().as_millis() as u64,
                        supported = result.is_ok(), "HEVC VAAPI low-power probe finished");
                    if let Err(error) = &result {
                        info!(%error, "HEVC low-power mode unavailable, using the regular VAAPI encoder");
                    }
                    *hevc_low_power = Some((mode, result.is_ok()));
                }
                encoder_args.extend(if hevc_low_power.is_some_and(|(_, supported)| supported) {
                    low_power
                } else {
                    normal
                });
            } else {
                encoder_args.extend(normal);
            }
        } else if encoder == "libx264" {
            encoder_args.extend(x264_output_args(fps, bitrate, config.quality, (w, h)));
        } else {
            anyhow::bail!(
                "Unknown encoder: {}. Use h264_nvenc, hevc_nvenc, h264_vaapi, hevc_vaapi, or libx264",
                encoder
            );
        }

        if track_frames {
            encoder_args.extend([
                "-fps_mode", "passthrough", "-stats_mux_pre", MUX_STATS_DESTINATION,
                "-stats_mux_pre_fmt", MUX_STATS_FORMAT,
            ].map(String::from));
        }
        // AVI, because raw Annex B cannot say where a frame ends. See avi.rs.
        encoder_args.extend_from_slice(&[
            "-flush_packets".into(),
            "1".into(),
            "-f".into(),
            "avi".into(),
            "pipe:1".into(),
        ]);

        let mut cmd = Command::new("ffmpeg");
        cmd.args(&encoder_args)
            .stdout(Stdio::piped())
            .stderr(if track_frames { Stdio::piped() } else { Stdio::inherit() })
            .stdin(Stdio::null())
            .kill_on_drop(true);

        Ok(cmd)
    }

    fn reject_failed_hevc_start(&mut self, size: Option<(u32, u32)>, fps: u32, output_ready: bool) -> bool {
        if output_ready || self.config.encoder != "hevc_vaapi" || self.config.ten_bit {
            return false;
        }
        if size.is_some_and(|size| {
            let mut mode = VaapiMode::for_capture(size, &self.config);
            mode.fps = fps;
            mode.reject_low_power(&mut self.hevc_low_power)
        }) {
            warn!("Low-power HEVC produced no decodable picture, retrying the regular VAAPI encoder");
            return true;
        }
        false
    }

    async fn wait_or_shutdown(delay: Duration, shutdown: &mut watch::Receiver<bool>, pause: &mut watch::Receiver<bool>) {
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = shutdown.wait_for(|stop| *stop) => {}
            _ = crate::admission::wait_paused(pause) => {}
        }
    }

    async fn wait_before_retry(
        delay: Duration,
        shutdown: &mut watch::Receiver<bool>,
        pause: &mut watch::Receiver<bool>,
        display: &mut watch::Receiver<bool>,
        settings: &mut watch::Receiver<EncoderSettings>,
        settings_changed: impl FnMut(&EncoderSettings) -> bool,
    ) {
        // A stopped display or a corrected configuration supersedes this retry.
        // Closing either watch does not make a failed launch safe to repeat.
        tokio::select! {
            _ = Self::wait_or_shutdown(delay, shutdown, pause) => {}
            Ok(()) = async { display.wait_for(|active| !*active).await.map(|_| ()) } => {}
            Ok(()) = async { settings.wait_for(settings_changed).await.map(|_| ()) } => {}
        }
    }

    async fn wait_before_encoder_retry(
        &mut self,
        failed: Option<EncoderFormat>,
        delay: Duration,
        shutdown: &mut watch::Receiver<bool>,
        pause: &mut watch::Receiver<bool>,
        display: &mut watch::Receiver<bool>,
        settings: &mut watch::Receiver<EncoderSettings>,
    ) {
        tokio::select! {
            _ = Self::wait_before_retry(delay, shutdown, pause, display, settings,
                |s| s.changes_encoder(&self.config)) => {}
            _ = async {
                if let Some(format) = failed {
                    format.changed(&self.config, self.mode_rx.clone(), self.stream_rx.clone()).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }

    pub async fn stream_frames(
        &mut self,
        tx: broadcast::Sender<VideoPacket>,
        mut settings_rx: watch::Receiver<EncoderSettings>,
        mut display_rx: watch::Receiver<bool>,
        mut shutdown_rx: watch::Receiver<bool>,
        admission: crate::admission::Admission,
    ) -> Result<()> {
        // Exponential backoff: a crash-looping helper floods KWin with
        // display hotplug events, which can wedge the whole desktop.
        let mut backoff_ms: u64 = RECONNECT_DELAY_MS;
        let mut explained_evdi = false;
        let mut pipeline_started_at = Instant::now();
        let mut mode_rx = self.mode_rx.clone();
        let mut stream_rx = self.stream_rx.clone();
        let mut x11_layout = JoinSet::new();
        // Frame size the running encoder was configured for, so a later mode
        // change can be detected as a mismatch rather than silently skewing.
        let mut encoder_mode: Option<(u32, u32)> = None;
        let mut encoder_fps = self.config.fps;
        let mut recovering_encoder = self.helper_child.is_some();
        if recovering_encoder {
            self.rotate_capture_fifo()?;
        }
        let mut last_fifo_repair: Option<Instant> = None;
        let mut last_start_repair: Option<Instant> = None;
        let mut rotate_after_handover = false;
        let mut pause = admission.subscribe();

        'pipeline: loop {
            if *shutdown_rx.borrow() || shutdown_rx.has_changed().is_err() {
                let actor_layout = self.abandon_role_preparation();
                x11_layout.shutdown().await;
                if self.helper_child.is_some() && !actor_layout {
                    Self::disable_evdi_display(self.helper_card).await;
                }
                self.shutdown().await;
                return Ok(());
            }
            let _activity = tokio::select! {
                biased;
                _ = shutdown_rx.wait_for(|stop| *stop) => continue 'pipeline,
                activity = admission.enter_when_open() => activity,
            };
            let mut recovering = std::mem::take(&mut recovering_encoder);
            if let Some(role) = self.role_capture.as_ref().filter(|role| role.actor_owns_layout()) {
                if !*display_rx.borrow() && role.abandon_if_staged() {
                    self.shutdown().await;
                    return Ok(());
                }
                if let Err(error) = role.current() {
                    if role.abandon_if_staged() {
                        self.shutdown().await;
                        return Err(error);
                    }
                }
            }
            // Apply the latest runtime settings before (re)starting anything
            {
                let s = settings_rx.borrow_and_update().clone();
                // The physical size is baked into the EDID alongside the mode,
                // so a change there needs a fresh helper too.
                let needs_helper_restart = self.helper_child.is_some()
                    && s.changes_capture_mode(&self.config);
                if needs_helper_restart {
                    if self.abandon_role_preparation() {
                        self.shutdown().await;
                        anyhow::bail!("The role capture requires a new RandR transaction for the changed mode");
                    }
                    // Resolution and physical size are baked into the EDID.
                    info!(
                        "Display mode change: {}x{}@{} ({}x{}mm) → {}x{}@{} ({}x{}mm)",
                        self.config.width, self.config.height, self.config.fps,
                        self.config.width_mm, self.config.height_mm,
                        s.width, s.height, s.fps, s.width_mm, s.height_mm
                    );
                    x11_layout.shutdown().await;
                    if let Some(mut h) = self.take_helper() {
                        let _ = h.process.start_kill();
                    }
                    // Give the compositor a moment to process the unplug
                    Self::wait_or_shutdown(Duration::from_millis(500), &mut shutdown_rx, &mut pause).await;
                    if *shutdown_rx.borrow() {
                        continue 'pipeline;
                    }
                } else {
                    self.apply_helper_frame_rate_limit(s.fps).await;
                }
                Self::seed_capture_settings(&mut self.config, &s);
            }

            // No tablet being used as a screen: no helper, and so no EVDI
            // connector for the desktop to see. Keeping the helper up "just
            // in case" put a connected-but-disabled monitor on the desktop
            // from the moment the daemon started, and KDE remembers layouts
            // by output — one user had set "show only on the UScreen screen"
            // once, and from then on every boot came up with the real screens
            // black and no tablet in sight (#12). Starting the helper only
            // while a tablet is attached makes the virtual monitor appear and
            // disappear exactly like a cable being plugged in and out.
            if !*display_rx.borrow() {
                x11_layout.shutdown().await;
                if let Some(mut h) = self.take_helper() {
                    info!("No tablet is a screen — disconnecting the virtual display");
                    let _ = h.process.start_kill();
                }
                if let Some(mut e) = self.encoder_child.take() {
                    let _ = e.start_kill();
                }
                encoder_mode = None;
                tokio::select! {
                    _ = crate::admission::wait_paused(&mut pause) => {}
                    _ = display_rx.changed() => {}
                    _ = settings_rx.changed() => {}
                    _ = shutdown_rx.changed() => {
                        self.shutdown().await;
                        return Ok(());
                    }
                }
                continue;
            }

            // External FFmpeg uses this option probe. An adopted helper also
            // needs it when the effective slot profile changes to HEVC.
            let native_backend = self.native_backend_active();
            if !native_backend && (self.helper_child.is_none()
                || (self.encoder_child.is_none() && self.config.encoder == "hevc_vaapi"))
            {
                warm_vaapi_async_depth(&self.config.encoder);
            }

            // Start evdi-helper if not running
            if self.helper_child.is_none() {
                anyhow::ensure!(!self.abandon_role_preparation(), "The role capture cannot replace its staged helper");
                if !native_backend && track_raw_revision(&self.config.encoder, self.config.fps, self.config.bitrate) {
                    crate::frame_revision::warm_mux_stats_probe();
                }

                // A simultaneous settings change can replace the helper even
                // during recovery. The new display still needs to be enabled.
                recovering = false;
                if let Err(e) = self
                    .start_helper(&mut shutdown_rx, &mut display_rx, settings_rx.clone())
                    .await
                {
                    error!("Failed to start helper: {}. Retrying within {}ms...", e, backoff_ms);
                    // Say why, once, instead of repeating an opaque line
                    // forever. Retrying is right for a transient failure and
                    // useless for a permissions problem, and the two look
                    // identical from here without asking.
                    if !explained_evdi {
                        if let Some(reason) = evdi_setup_problem() {
                            explained_evdi = true;
                            error!("{}", reason);
                        }
                    }
                    Self::wait_before_retry(
                        Duration::from_millis(backoff_ms), &mut shutdown_rx, &mut pause,
                        &mut display_rx, &mut settings_rx, |s| s.changes_capture_mode(&self.config),
                    ).await;
                    backoff_ms = (backoff_ms * 2).min(30_000);
                    continue;
                }
                if self.helper_child.is_none() || *shutdown_rx.borrow()
                    || shutdown_rx.has_changed().is_err() || !*display_rx.borrow()
                {
                    continue 'pipeline;
                }
                explained_evdi = false;
                rotate_after_handover = false; // A new helper already has a fresh FIFO.
                pipeline_started_at = Instant::now();
            }

            // Enable the display via kscreen-doctor so KWin actively renders
            // to it (which is what makes evdi_grab_pixels produce anything).
            //
            // Only while a tablet is attached and being used as a screen:
            // enabling it unconditionally puts a monitor on the desktop that
            // nobody can see, and KDE happily moves windows onto it. The
            // display_rx branch below enables it the moment that changes.
            if !self.role_actor_owns_layout() && !recovering && *display_rx.borrow() {
                Self::enable_evdi_display(self.helper_card, self.config.position, &mut x11_layout, &self.assigned_tablets).await;
            }

            // Wait (briefly) for the helper to report the mode the compositor
            // settled on before configuring ffmpeg's frame size. Guessing here
            // and getting it wrong yields a skewed picture for the whole
            // session, so a short wait is cheap insurance.
            //
            // Skipped when nothing is using the virtual output: it is
            // disabled then, so no mode is ever reported and the wait would
            // just add three seconds and a warning to every daemon start.
            if *display_rx.borrow() && self.stream_rx.borrow().is_none() {
                let mut wait_rx = self.stream_rx.clone();
                let mut mode_settings = settings_rx.clone();
                let mode_ready = tokio::select! {
                    _ = crate::admission::wait_paused(&mut pause) => {
                        x11_layout.shutdown().await;
                        recovering_encoder = recovering;
                        continue 'pipeline;
                    }
                    _ = async { let _ = shutdown_rx.wait_for(|stop| *stop).await; } => continue 'pipeline,
                    _ = async { let _ = display_rx.wait_for(|active| !*active).await; } => continue 'pipeline,
                    Ok(()) = async { mode_settings.wait_for(|s| s.changes_capture_mode(&self.config)).await.map(|_| ()) } => continue 'pipeline,
                    ready = async { wait_rx.wait_for(Option::is_some).await.map(|_| ()) } => ready.is_ok(),
                    _ = async {
                        // If the output was off, give RandR time to enable it
                        // before starting the existing mode fallback timeout.
                        let _ = x11_layout.join_next().await;
                        tokio::time::sleep(Duration::from_secs(3)).await;
                    } => false,
                };
                if !mode_ready {
                    warn!(
                        "Compositor reported no mode within 3s — encoding at the requested {}x{}",
                        self.config.width, self.config.height
                    );
                }
            }
            if !*display_rx.borrow() {
                continue 'pipeline;
            }
            mode_rx.borrow_and_update();
            stream_rx.borrow_and_update();

            if self.encoder_child.is_none() {
                // Start only once an admitted reader can receive the
                // initial IDR. The display and its preview stay active.
                let mut pending_settings = settings_rx.clone();
                tokio::select! {
                    _ = crate::admission::wait_paused(&mut pause) => {
                        x11_layout.shutdown().await;
                        recovering_encoder = recovering;
                        continue 'pipeline;
                    }
                    _ = async { let _ = shutdown_rx.wait_for(|stop| *stop).await; } => continue 'pipeline,
                    Ok(()) = async { display_rx.wait_for(|active| !*active).await.map(|_| ()) } => continue 'pipeline,
                    Ok(()) = pending_settings.changed() => {
                        recovering_encoder = true;
                        continue 'pipeline;
                    }
                    _ = async { let _ = self.fifo_stall_rx.wait_for(|_| false).await; } => {
                        // While the encoder is parked, only helper EOF matters.
                        warn!("Capture helper closed its event stream — restarting capture");
                        x11_layout.shutdown().await;
                        if let Some(mut helper) = self.take_helper() {
                            Self::terminate_helper(&mut helper.process).await;
                        }
                        if pipeline_started_at.elapsed().as_secs() >= 30 {
                            backoff_ms = RECONNECT_DELAY_MS;
                        } else {
                            backoff_ms = (backoff_ms * 2).min(30_000);
                        }
                        Self::wait_before_retry(
                            Duration::from_millis(backoff_ms), &mut shutdown_rx, &mut pause,
                            &mut display_rx, &mut settings_rx, |s| s.changes_capture_mode(&self.config),
                        ).await;
                        continue 'pipeline;
                    }
                    _ = self.video_sessions.wait_for_viewer() => {}
                }
                // The app can report its settings while the helper starts.
                // Apply them before spawning an encoder or replacing a mode.
                if settings_rx.has_changed().unwrap_or(false) {
                    recovering_encoder = true;
                    continue 'pipeline;
                }
                let mut pending_settings = settings_rx.clone();
                let input = self.active_encoder_format();
                let started = tokio::select! {
                    biased;
                    _ = async { let _ = shutdown_rx.wait_for(|stop| *stop).await; } => continue 'pipeline,
                    _ = crate::admission::wait_paused(&mut pause) => {
                        x11_layout.shutdown().await;
                        recovering_encoder = recovering;
                        continue 'pipeline;
                    }
                    Ok(()) = async { display_rx.wait_for(|active| !*active).await.map(|_| ()) } => continue 'pipeline,
                    Ok(()) = pending_settings.changed() => {
                        recovering_encoder = true;
                        continue 'pipeline;
                    }
                    result = async {
                        if rotate_after_handover {
                            self.rotate_capture_fifo()
                                .context("replace capture FIFO after handover pause")?;
                            rotate_after_handover = false;
                        }
                        self.start_encoder(input).await
                    } => result,
                };
                encoder_mode = match started {
                    Ok(Some(format)) => {
                        encoder_fps = format.fps;
                        Some(format.size)
                    }
                    Ok(None) => {
                        recovering_encoder = true;
                        continue 'pipeline;
                    }
                    Err(e) => {
                        error!("Failed to start encoder: {}. Retrying within {}ms...", e, backoff_ms);
                        // Keep a connected display through an encoder launch
                        // failure once the helper has a valid output mode.
                        let mode_known = self.stream_rx.borrow().is_some();
                        recovering_encoder = mode_known && self.helper_is_running();
                        if !recovering_encoder {
                            x11_layout.shutdown().await;
                            if let Some(mut h) = self.take_helper() {
                                let _ = h.process.start_kill();
                            }
                        }
                        self.wait_before_encoder_retry(
                            recovering_encoder.then_some(input), Duration::from_millis(backoff_ms),
                            &mut shutdown_rx, &mut pause, &mut display_rx, &mut settings_rx,
                        ).await;
                        backoff_ms = (backoff_ms * 2).min(30_000);
                        continue;
                    }
                };
            }

            #[cfg(feature = "inproc-encoder")]
            let mut stop_encode = None;

            // Both encoder paths are driven as one task returning the same
            // type, because tokio::select! cannot take #[cfg] on its branches
            // and duplicating every arm to satisfy that would be worse.
            let generation = self.video_sessions.generation();
            // A stuck libavcodec call cannot be cancelled like an FFmpeg child.
            let output_ready = Arc::new(AtomicBool::new(native_backend));
            let mut raw_progress = None;
            let capture_fifo = Self::fifo_identity(&fifo_path_for(self.config.instance));
            let encoder_fifo = if native_backend { None } else { capture_fifo };
            let cached_keyframe = cached_keyframe_encoder(&self.config.encoder, encoder_fps, self.config.bitrate);
            #[cfg(feature = "inproc-encoder")]
            let native_task = if native_backend {
                    let (w, h) = encoder_mode.expect("encoder dimensions selected before encoding");
                    let (name, fps, bitrate, quality, ten_bit) = (
                        self.config.encoder.clone(),
                        encoder_fps,
                        self.config.bitrate,
                        self.config.quality,
                        self.config.ten_bit,
                    );
                    let (tx2, sessions, idr, lat) = (
                        tx.clone(),
                        self.video_sessions.clone(),
                        self.idr_wanted.clone(),
                        self.latency.clone(),
                    );
                    let fifo = self.fifo_size_link.clone().context("No size-bound capture FIFO")?;
                    let repeat_records = self.capture_repeat_enabled();
                    let (stop, wake) = crate::encoder::EncoderStop::channel();
                    self.video_sessions.set_native_keyframe_request(generation, idr.clone(), stop.keyframe_signal());
                    stop_encode = Some(stop);
                    Some(tokio::task::spawn_blocking(move || {
                        crate::encoder::run(
                            &fifo, &name, w, h, fps, bitrate, quality, ten_bit, tx2, &sessions, generation, idr, wake,
                            lat, repeat_records,
                        )
                    }))
                } else {
                    None
                };
            #[cfg(not(feature = "inproc-encoder"))]
            let native_task: Option<tokio::task::JoinHandle<Result<()>>> = None;
            let mut encode_task: tokio::task::JoinHandle<Result<()>> = if let Some(task) = native_task {
                task
            } else {
                    let child = self.encoder_child.as_mut().unwrap();
                    let stdout = child.stdout.take().context("Encoder has no stdout")?;
                    let tracked = child.stderr.take().map(|stderr| {
                        let revisions = encoder_fifo.map(|fifo|
                            OutputFrameRevisions::new(self.raw_revisions.clone(), fifo, encoder_fps));
                        (stderr, revisions)
                    });
                    let (tx2, sessions, lat) =
                        (tx.clone(), self.video_sessions.clone(), self.latency.clone());
                    let codec = Codec::from_encoder(&self.config.encoder);
                    let output_ready = output_ready.clone();
                    tokio::spawn(async move {
                        Self::read_loop(stdout, tx2, sessions, lat, codec, generation, cached_keyframe, output_ready, tracked).await
                    })
            };

            // The tablet stopped being a screen: a clean stop, not a crash,
            // so no backoff and no wait before the outer loop parks itself.
            let mut display_dropped = false;
            let card = self.helper_card;
            let sessions = self.video_sessions.clone();
            // The row protocol binds content revisions to the current FIFO seed.
            let native_rows = native_backend && self.fifo_size_link.as_ref()
                .is_some_and(|path| path.ends_with(CAPTURE_FIFO_ROWS_SUFFIX));
            let quiet_fifo = if native_rows {
                capture_fifo
            } else {
                encoder_fifo.filter(|_| track_raw_revision(&self.config.encoder, encoder_fps, self.config.bitrate))
            };
            let mut settled = quiet_fifo.map(|_| sessions.settled_pictures());
            let mut settled_pending = false;
            let encoder_started_at = Instant::now();
            let mut fifo_retry_at = None;
            let mut encode_task_joined = false;

            // Events that need no restart at all send us back here without
            // rebuilding the encoder, which now owns the stream and must not be
            // torn down for something spurious.
            #[allow(unused_labels)]
            'session: loop {
            let mut resume_same_encoder = false;
            let mut replace_encoder = false;
            let mut reconfigure_encoder = false;
            let mut delay_encoder_retry = false;
            tokio::select! {
                _ = crate::admission::wait_paused(&mut pause) => {
                    // Release admission with the old reader stopped but the
                    // helper still connected. The inheriting process rotates
                    // when it takes over. On rollback, rotate before rebinding.
                    x11_layout.shutdown().await;
                    sessions.close_generation();
                    rotate_after_handover = true;
                    replace_encoder = true;
                }
                joined = &mut encode_task, if !encode_task_joined => {
                    encode_task_joined = true;
                    let native_failed = native_backend && native_task_failed(&joined);
                    match joined {
                        Ok(Ok(_)) => info!("Encoder finished"),
                        Ok(Err(e)) => warn!("Encoder error: {}. Restarting...", e),
                        Err(e) => warn!("Encoder task failed: {}. Restarting...", e),
                    }
                    if native_failed {
                        warn!("Native encoder stopped; switching this capture to external FFmpeg");
                        self.disable_native_backend();
                        reconfigure_encoder = true;
                    }
                    if self.reject_failed_hevc_start(encoder_mode, encoder_fps, output_ready.load(Ordering::Acquire)) {
                        reconfigure_encoder = true;
                    }
                }
                _ = sessions.restart_requested() => {
                    let encoder = cached_keyframe.unwrap_or("external");
                    match sessions.restart_if_alone(|| self.rotate_capture_fifo()) {
                        Ok(true) => {
                            info!("Sole video receiver requested a fresh {encoder} IDR — restarting ffmpeg");
                            replace_encoder = true;
                        }
                        Ok(false) => resume_same_encoder = true,
                        Err(error) => {
                            warn!("Could not prepare {encoder} encoder restart: {error}");
                            resume_same_encoder = true;
                        }
                    }
                }
                _ = async {
                    if let Some(settled) = &mut settled {
                        let _ = settled.changed().await;
                        return;
                    }
                    std::future::pending::<()>().await
                } => {
                    { settled_pending = true; }
                    resume_same_encoder = true;
                }
                ready = async {
                    if settled_pending {
                        if let Some(helper) = &self.helper_child {
                            return helper.control.writable().await;
                        }
                    }
                    std::future::pending::<std::io::Result<()>>().await
                } => {
                    if let (Some(fifo), Some(settled_rx), Some(helper)) = (quiet_fifo, &mut settled, &self.helper_child) {
                        let written = ready.and_then(|()| try_write_settled_control(&helper.control, settled_rx, fifo, generation));
                        settled_pending = match written {
                            Ok(()) => false,
                            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => true,
                            Err(error) => {
                                tracing::debug!(slot = self.config.instance + 1, %error, "Could not update settled-picture cadence");
                                settled = None;
                                false
                            }
                        };
                    }
                    let _ = ready;
                    resume_same_encoder = true;
                }
                _ = sessions.wait_for_idle(ENCODER_IDLE_GRACE) => {
                    match sessions.park_idle_encoder(ENCODER_IDLE_GRACE, || self.rotate_capture_fifo()) {
                        Ok(true) => {
                            info!(slot = self.config.instance + 1, "No video viewers — parking encoder");
                            replace_encoder = true;
                        }
                        Ok(false) => resume_same_encoder = true,
                        Err(error) => {
                            warn!("Could not prepare idle encoder stop: {error}");
                            resume_same_encoder = true;
                        }
                    }
                }
                event = self.fifo_stall_rx.changed() => {
                    if event.is_err() {
                        warn!("Capture helper closed its event stream — restarting capture");
                    } else {
                        let stalled = *self.fifo_stall_rx.borrow_and_update();
                        let fifo = fifo_path_for(self.config.instance);
                        let published_after_ns = self.fifo_published_after_ns;
                        let changed_profile = || {
                            self.reject_failed_hevc_start(encoder_mode, encoder_fps, output_ready.load(Ordering::Acquire))
                        };
                        match Self::prepare_fifo_stall_retry(
                            &fifo, stalled, published_after_ns, changed_profile, &mut last_fifo_repair, &sessions,
                        ) {
                            Ok(FifoStallAction::Stale) => {
                                // A planned restart may already have replaced this inode.
                                resume_same_encoder = true;
                            }
                            Ok(FifoStallAction::RetryEncoder { delay, published_after_ns }) => {
                                self.fifo_published_after_ns = published_after_ns;
                                if delay {
                                    warn!(
                                        "Replacement capture FIFO stalled again — retrying encoder with the existing display"
                                    );
                                } else {
                                    info!("Capture FIFO stopped draining — restarting encoder on a new FIFO");
                                }
                                delay_encoder_retry = delay;
                                replace_encoder = true;
                            }
                            Err(error) => warn!("Could not replace stalled capture FIFO: {error}"),
                        }
                    }
                }
                event = self.fifo_progress_rx.changed(), if !output_ready.load(Ordering::Acquire) => {
                    resume_same_encoder = true;
                    if event.is_err() {
                        output_ready.store(true, Ordering::Release);
                    } else {
                        let reported = *self.fifo_progress_rx.borrow_and_update();
                        let fifo = fifo_path_for(self.config.instance);
                        if reported.is_some_and(|report| report.matches(Self::fifo_identity(&fifo), self.fifo_published_after_ns))
                            && !output_ready.load(Ordering::Acquire)
                        {
                            let now = Instant::now();
                            let (since, previous) = raw_progress.get_or_insert((now, now));
                            if now.duration_since(*previous) > RAW_PROGRESS_MAX_GAP {
                                *since = now;
                            }
                            *previous = now;
                            if now.duration_since(*since) >= ENCODER_START_STALL {
                                resume_same_encoder = false;
                                if self.reject_failed_hevc_start(encoder_mode, encoder_fps, false) {
                                    reconfigure_encoder = true;
                                }
                                if reconfigure_encoder {
                                    last_start_repair = Some(now);
                                } else if last_start_repair.is_some_and(|last| last.elapsed() < START_REPAIR_BACKOFF) {
                                    warn!("Replacement encoder still silent with raw frames arriving — restarting capture");
                                } else {
                                    warn!("Encoder produced no first frame despite raw frames arriving — replacing encoder");
                                    last_start_repair = Some(now);
                                    reconfigure_encoder = true;
                                }
                            }
                        }
                    }
                }
                _ = settings_rx.changed() => {
                    let settings = settings_rx.borrow_and_update().clone();
                    let display = *self.mode_rx.borrow();
                    let fps = display.map_or(settings.fps, |mode| mode.stream_fps(settings.fps));
                    if settings.changes_encoder_profile(&self.config) || fps != encoder_fps
                        || !self.apply_helper_frame_rate_limit(settings.fps).await
                    {
                        info!("Settings changed — restarting encoder");
                        reconfigure_encoder = true;
                    } else {
                        // Remember a different limit for the next display mode
                        // without interrupting an already matching stream.
                        Self::seed_capture_settings(&mut self.config, &settings);
                        resume_same_encoder = true;
                    }
                }
                _ = async {
                    if let Some(deadline) = fifo_retry_at {
                        tokio::time::sleep_until(deadline).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    fifo_retry_at = None;
                    reconfigure_encoder = true;
                }
                _ = stream_rx.changed() => {
                    let format = self.active_encoder_format();
                    if Some(format.size) == encoder_mode && format.fps == encoder_fps {
                        resume_same_encoder = true;
                    } else {
                        info!("Stream is now {}x{}@{}Hz — restarting encoder",
                            format.size.0, format.size.1, format.fps);
                        reconfigure_encoder = true;
                    }
                }
                _ = mode_rx.changed() => {
                    let format = self.active_encoder_format();
                    if Some(format.size) == encoder_mode && format.fps == encoder_fps {
                        resume_same_encoder = true;
                    } else {
                        info!(
                            "Virtual output now streams at {}x{}@{}Hz — restarting encoder to match",
                            format.size.0, format.size.1, format.fps
                        );
                        reconfigure_encoder = true;
                    }
                }
                _ = display_rx.changed() => {
                    // The tablet stopped being a screen — either unplugged, or
                    // switched to pen-only. Neither must leave a monitor behind
                    // that nobody can see, with windows stranded on it. The
                    // encoder itself is unaffected either way.
                    let wanted = *display_rx.borrow();
                    if wanted {
                        info!("Tablet is a screen — enabling the virtual display");
                        if !self.role_actor_owns_layout() {
                            Self::enable_evdi_display(card, self.config.position, &mut x11_layout, &self.assigned_tablets).await;
                        }
                        resume_same_encoder = true;
                    } else {
                        // Disable first so KWin moves the windows off it, then
                        // fall through to the teardown: the helper goes away
                        // with the session, and the top of the outer loop
                        // waits for a tablet before bringing anything back.
                        info!("Tablet is not a screen — disabling the virtual display");
                        let actor_layout = self.abandon_role_preparation();
                        x11_layout.shutdown().await;
                        if !actor_layout {
                            Self::disable_evdi_display(card).await;
                        }
                        display_dropped = true;
                    }
                }
                _ = shutdown_rx.changed() => {
                    info!("Shutdown requested — tearing down the capture pipeline");
                    let actor_layout = self.abandon_role_preparation();
                    // Drop the encode task, which closes our read end of the
                    // pipe. Nothing drains it during shutdown, so ffmpeg would
                    // otherwise block writing into a full pipe and never reach
                    // its signal handling — a wasted 1.5s SIGTERM timeout on
                    // every stop. Closed, it gets EPIPE and exits at once.
                    #[cfg(feature = "inproc-encoder")]
                    drop(stop_encode.take());
                    sessions.close_generation();
                    encode_task.abort();
                    x11_layout.shutdown().await;
                    if !actor_layout {
                        Self::disable_evdi_display(card).await;
                    }
                    self.shutdown().await;
                    let _ = encode_task.await;
                    return Ok(());
                }
            }

            let retry_encoder = *display_rx.borrow() && !display_dropped && !resume_same_encoder
                && !replace_encoder && !reconfigure_encoder
                && (encode_task_joined || (recovering && !output_ready.load(Ordering::Acquire)))
                && self.helper_is_running();
            if retry_encoder {
                info!("Retrying encoder with the existing display");
                reconfigure_encoder = true;
            }
            if reconfigure_encoder {
                if settings_rx.borrow().changes_capture_mode(&self.config) {
                    self.abandon_role_preparation();
                }
                if fifo_retry_at.is_none() {
                    // The old FIFO may still hold part of a raw frame. Isolate
                    // it before starting the next reader.
                    match self.rotate_capture_fifo() {
                        Ok(()) => {
                            sessions.close_generation();
                            replace_encoder = true;
                        }
                        Err(error) => {
                            warn!("Could not replace capture FIFO for reconfiguration: {error}");
                            fifo_retry_at = Some(tokio::time::Instant::now()
                                + Duration::from_millis(backoff_ms));
                        }
                    }
                }
                // Keep the display attached until a fresh FIFO is available.
                resume_same_encoder = fifo_retry_at.is_some();
            }

            if replace_encoder {
                // Finish the old reader and child before opening the new FIFO.
                #[cfg(feature = "inproc-encoder")]
                drop(stop_encode.take());
                if !encode_task_joined {
                    encode_task.abort();
                    let _ = (&mut encode_task).await;
                }
                if let Some(mut child) = self.encoder_child.take() {
                    if child.try_wait().context("check old encoder")?.is_none() {
                        child.kill().await.context("stop old encoder")?;
                    }
                }
                recovering_encoder = true;
                if retry_encoder || delay_encoder_retry {
                    if retry_encoder && output_ready.load(Ordering::Acquire) && encoder_started_at.elapsed().as_secs() >= 30 {
                        // A healthy encoder's first failure can recover at
                        // once. Back off when its replacement fails early.
                        backoff_ms = RECONNECT_DELAY_MS;
                        continue 'pipeline;
                    }
                    let failed = encoder_mode.map(|size| EncoderFormat { size, fps: encoder_fps });
                    self.wait_before_encoder_retry(
                        failed, Duration::from_millis(backoff_ms),
                        &mut shutdown_rx, &mut pause, &mut display_rx, &mut settings_rx,
                    ).await;
                    backoff_ms = (backoff_ms * 2).min(30_000);
                }
                continue 'pipeline;
            }

            if resume_same_encoder {
                // Nothing about the encoder changed, so it keeps running and we
                // simply go back to waiting on it. The task owns the stream, so
                // it must not be torn down and rebuilt for a spurious event.
                continue 'session;
            }

            self.abandon_role_preparation();
            sessions.close_generation();
            // Close the FFmpeg stdout reader before waiting for it. The helper
            // can keep feeding the child until the pipeline tears down below.
            // Closing the stop channel wakes a blocked native FIFO reader.
            #[cfg(feature = "inproc-encoder")]
            drop(stop_encode.take());
            if !encode_task_joined {
                encode_task.abort();
                let _ = (&mut encode_task).await;
            }

            break;
            }

            // A pipeline that ran for a while was healthy — reset the backoff.
            // A pipeline that died within seconds is crash-looping — back off.
            if pipeline_started_at.elapsed().as_secs() >= 30 {
                backoff_ms = RECONNECT_DELAY_MS;
            } else if !display_dropped {
                backoff_ms = (backoff_ms * 2).min(30_000);
            }

            // Planned reconfiguration takes the encoder-only path above.
            // A failed transition or a detached display tears down the pipeline.
            x11_layout.shutdown().await;
            if let Some(mut h) = self.take_helper() {
                let _ = h.process.start_kill();
            }
            if let Some(mut e) = self.encoder_child.take() {
                let _ = e.start_kill();
            }
            encoder_mode = None;
            if !display_dropped {
                Self::wait_before_retry(
                    Duration::from_millis(backoff_ms), &mut shutdown_rx, &mut pause,
                    &mut display_rx, &mut settings_rx, |s| s.changes_capture_mode(&self.config),
                ).await;
            }
        }
    }

    fn helper_is_running(&mut self) -> bool {
        self.helper_stdout_task.as_ref().is_some_and(|task| !task.is_finished())
            && self.helper_child.as_mut().is_some_and(|helper| matches!(helper.process.try_wait(), Ok(None)))
    }

    /// Find complete start codes without allocating a list of positions.
    fn find_start_codes(data: &[u8]) -> impl Iterator<Item = usize> + '_ {
        use memchr::memmem::Finder;
        use std::sync::LazyLock;

        static PREFIX: LazyLock<Finder<'static>> = LazyLock::new(|| Finder::new(b"\0\0\x01"));
        let last = data.len().saturating_sub(3);
        PREFIX.find_iter(data).filter_map(move |offset| {
            // Both prefix lengths share the last three bytes. Keep the
            // preceding zero as part of a four-byte prefix when present.
            let start = if offset > 0 && data[offset - 1] == 0 {
                offset - 1
            } else {
                offset
            };
            (start < last).then_some(start)
        })
    }

    fn nal_header_offset(data: &[u8], start: usize) -> Option<usize> {
        if start + 4 < data.len()
            && data[start] == 0
            && data[start + 1] == 0
            && data[start + 2] == 0
            && data[start + 3] == 1
        {
            Some(start + 4)
        } else if start + 3 < data.len()
            && data[start] == 0
            && data[start + 1] == 0
            && data[start + 2] == 1
        {
            Some(start + 3)
        } else {
            None
        }
    }

    async fn read_loop(
        mut stdout: impl tokio::io::AsyncRead + Unpin,
        tx: broadcast::Sender<VideoPacket>,
        sessions: Arc<crate::stream::VideoSessions>,
        latency: crate::latency::LatencyTracker,
        codec: Codec,
        generation: u64,
        cached_keyframe: Option<&str>,
        output_ready: Arc<AtomicBool>,
        tracked: Option<(impl tokio::io::AsyncRead + Unpin, Option<OutputFrameRevisions>)>,
    ) -> Result<()> {
        let report_rate = tracing::enabled!(tracing::Level::DEBUG);
        let mut total: u64 = 0;
        let mut frames: u64 = 0;
        let mut last_log = Instant::now();
        let (mut mux_notes, mut revisions) = tracked.map_or((None, None), |(stderr, revisions)| {
            (Some(BufReader::new(stderr)), revisions)
        });
        let mut mux_line = Vec::new();
        let mut avi = if revisions.is_some() {
            crate::avi::AviDemuxer::with_empty_frames()
        } else {
            crate::avi::AviDemuxer::default()
        };
        let mut packetizer = H264AnnexBPacketizer::new(codec);
        let mut waiting_for_first_idr = cached_keyframe;
        let mut first_output = Some(output_ready);

        loop {
            // FFmpeg emits the mux note before writing the corresponding AVI
            // packet. Drain ready notes first, but never wait for correlation.
            let (n, parsed_frames) = tokio::select! {
                biased;
                note = async {
                    match mux_notes.as_mut() {
                        Some(stderr) => stderr.read_until(b'\n', &mut mux_line).await,
                        None => std::future::pending().await,
                    }
                } => {
                    match note {
                        Ok(0) if mux_line.is_empty() => mux_notes = None,
                        Ok(_) => {
                            match std::str::from_utf8(&mux_line) {
                                Ok(line) => {
                                    let line = strip_pipe_line_ending(line);
                                    let note = line.rsplit('\r').next().unwrap_or(line);
                                    if let Some(record) = note.strip_prefix("USCREEN_SLOT ") {
                                        if let Some(revisions) = revisions.as_mut() {
                                            revisions.record(record);
                                        }
                                    } else {
                                        eprintln!("{line}");
                                    }
                                }
                                // Keep draining driver logs even when a line is malformed.
                                Err(_) => revisions = None,
                            }
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {
                            revisions = None;
                        }
                        _ => mux_notes = None,
                    }
                    // A video read may interrupt a partially read stderr line.
                    // Clear it only after this branch has consumed the result.
                    mux_line.clear();
                    continue;
                }
                result = avi.read_frames(&mut stdout, 512 * 1024) => result?,
            };

            if n == 0 {
                if let Some(encoder) = waiting_for_first_idr {
                    anyhow::bail!("{encoder} encoder exited before sending an IDR with SPS/PPS");
                }
                return Ok(());
            }

            if report_rate {
                total += n as u64;
            }

            for mut data in parsed_frames.flat_map(|frame| {
                let revision = revisions.as_mut().and_then(|revisions| revisions.resolve_chunk(frame.is_empty()));
                let mut packets = packetizer.push_direct_frame(frame);
                if let [packet] = packets.as_mut_slice() {
                    packet.raw_revision = revision;
                }
                packets
            }) {
                data.generation = generation;
                if waiting_for_first_idr.is_some() && data.codec_config.is_none() {
                    continue;
                }
                if report_rate {
                    frames += 1;
                }
                if let Some(ready) = first_output.take() {
                    ready.store(true, Ordering::Release);
                }
                if let Some(encoder) = waiting_for_first_idr.take() {
                    let config_len = data.codec_config.as_ref().map_or(0, |config| config.len());
                    info!(
                        "{encoder} generation {generation} ready at IDR, SPS/PPS {} bytes",
                        config_len
                    );
                    data.seq = latency.video_sequence();
                    sessions.publish_first_vaapi_idr(&tx, data);
                    continue;
                }
                if tx.receiver_count() > 0 {
                    data.seq = latency.video_sequence();
                    if cached_keyframe.is_some() {
                        sessions.publish_replay_packet(&tx, data);
                    } else {
                        let _ = tx.send(data);
                    }
                }
            }
            latency.maybe_report();

            if report_rate && last_log.elapsed().as_secs() >= 5 {
                let elapsed = last_log.elapsed().as_secs_f64();
                let mbps = if elapsed > 0.0 {
                    (total as f64 / elapsed) / 1_048_576.0
                } else {
                    0.0
                };
                let kbps = mbps * 8.0 * 1024.0;
                debug!(
                    "Encoder: {} access units in {:.1}s, {:.1} MB/s ({:.0} kbps)",
                    frames, elapsed, mbps, kbps
                );
                frames = 0;
                total = 0;
                last_log = Instant::now();
            }
        }
    }

    pub fn stop(&mut self) {
        self.abandon_role_preparation();
        if let Some(task) = self.helper_stdout_task.take() {
            task.abort();
        }
        if let Some(mut child) = self.take_helper() {
            let _ = child.process.start_kill();
        }
        if let Some(mut child) = self.encoder_child.take() {
            let _ = child.start_kill();
        }
    }

    /// Stop the pipeline and wait for the children to actually be gone.
    ///
    /// The synchronous [`stop`] only *sends* signals, so the daemon could exit
    /// while ffmpeg was still holding the capture FIFO. That window collides
    /// with an immediate restart — which is exactly what "Apply & restart" in
    /// the GUI does — and two processes on one FIFO produce torn frames.
    pub async fn shutdown(&mut self) {
        self.abandon_role_preparation();
        if let Some(task) = self.helper_stdout_task.take() {
            task.abort();
        }
        if let Some(mut child) = self.encoder_child.take() {
            Self::terminate(&mut child, "ffmpeg").await;
        }
        if let Some(mut child) = self.take_helper() {
            Self::terminate_helper(&mut child.process).await;
        }
        self.remove_fifo_size_link();
        let _ = std::fs::remove_file(fifo_path_for(self.config.instance));
    }

    async fn terminate_helper(process: &mut HelperProcess) {
        match process.terminate().await {
            Ok(status) if status.success() => info!("evdi_helper exited cleanly"),
            Ok(status) => warn!(%status, "evdi_helper exited with a failure status"),
            Err(error) => warn!(%error, "Could not reap evdi_helper"),
        }
    }

    /// SIGTERM first, then reap. The helper installs a SIGTERM handler and uses
    /// it to run `evdi_disconnect`; SIGKILL skips that and leaves the connector
    /// attached until the kernel gets around to releasing the fd.
    async fn terminate(child: &mut Child, what: &str) {
        let Some(pid) = child.id() else { return };
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGTERM);
        }
        match tokio::time::timeout(std::time::Duration::from_millis(1500), child.wait()).await {
            Ok(Ok(_)) => info!("{} exited cleanly", what),
            _ => {
                warn!("{} ignored SIGTERM — killing", what);
                let _ = child.start_kill();
                let _ =
                    tokio::time::timeout(std::time::Duration::from_millis(500), child.wait()).await;
            }
        }
    }
}

impl Drop for CaptureManager {
    fn drop(&mut self) {
        self.stop();
        self.remove_fifo_size_link();
        let _ = std::fs::remove_file(fifo_path_for(self.config.instance));
    }
}

#[cfg(test)]
mod helper_snapshot_tests {
    use super::*;
    use std::os::{fd::AsFd, unix::ffi::OsStrExt};

    fn retry_fixture_settings(config: &CaptureConfig) -> EncoderSettings {
        EncoderSettings {
            encoder: config.encoder.clone(),
            tablet_software_avc: false,
            tablet_hevc_vaapi: false,
            fps: config.fps,
            fps_choice: config.fps,
            fps_global_auto: false,
            panel_fps: config.panel_fps,
            bitrate: config.bitrate,
            width: config.width,
            height: config.height,
            quality: config.quality,
            width_mm: config.width_mm,
            height_mm: config.height_mm,
            stream_scale: config.stream_scale,
            requested_fps: RateRequest::default(),
            requested_bitrate: RateRequest::default(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn capture_retry_uses_the_settings_for_the_failed_stage() {
        let config = CaptureConfig::default();
        for helper_failed in [true, false] {
            let (_stop, mut shutdown) = watch::channel(false);
            let (_admission, mut pause) = watch::channel(false);
            let (_tablet, mut display) = watch::channel(true);
            let (options, mut settings) = watch::channel(retry_fixture_settings(&config));
            let mut wait = std::pin::pin!(CaptureManager::wait_before_retry(
                Duration::from_secs(30), &mut shutdown, &mut pause, &mut display,
                &mut settings, |settings| {
                    if helper_failed { settings.changes_capture_mode(&config) }
                    else { settings.changes_encoder(&config) }
                },
            ));

            assert!(futures_util::poll!(&mut wait).is_pending());
            options.send_modify(|current| current.requested_bitrate.record(config.bitrate));
            assert!(futures_util::poll!(&mut wait).is_pending());
            tokio::time::advance(Duration::from_secs(1)).await;
            options.send_modify(|current| current.bitrate /= 2);
            if helper_failed {
                assert!(futures_util::poll!(&mut wait).is_pending(), "stream rate cannot fix an EVDI startup failure");
                options.send_modify(|current| current.width /= 2);
            }
            assert!(futures_util::poll!(&mut wait).is_ready(), "corrected launch settings must release the retry");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn capture_retry_ignores_closed_settings_and_wakes_on_display_stop() {
        let (_stop, mut shutdown) = watch::channel(false);
        let (_admission, mut pause) = watch::channel(false);
        let initial = retry_fixture_settings(&CaptureConfig::default());
        let (options, mut settings) = watch::channel(initial);
        let (tablet, mut display) = watch::channel(true);
        let mut wait = std::pin::pin!(CaptureManager::wait_before_retry(
            Duration::from_secs(30), &mut shutdown, &mut pause, &mut display,
            &mut settings, |_| false,
        ));
        assert!(futures_util::poll!(&mut wait).is_pending());
        drop(options);
        assert!(futures_util::poll!(&mut wait).is_pending());
        tablet.send_replace(false);
        assert!(futures_util::poll!(&mut wait).is_ready(), "a detached tablet must end the retry wait");
    }

    #[tokio::test(start_paused = true)]
    async fn encoder_backoff_releases_a_new_negotiated_format() {
        for size_changed in [false, true] {
            let config = CaptureConfig { fps: 60, ..CaptureConfig::default() };
            let (_options, mut settings) = watch::channel(retry_fixture_settings(&config));
            let (_stop, mut shutdown) = watch::channel(false);
            let (_admission, mut pause) = watch::channel(false);
            let (_tablet, mut display) = watch::channel(true);
            let (_assign, assigned) = watch::channel(Vec::new());
            let mut capture = CaptureManager::new(config, assigned);
            let mode = capture.mode_tx.clone();
            let stream = capture.stream_tx.clone();
            let reported = DetectedMode { width: 1920, height: 1080, refresh: 90 };
            mode.send_replace(Some(reported));
            stream.send_replace(Some((1920, 1080)));
            let failed = capture.active_encoder_format();
            let mut retry = std::pin::pin!(capture.wait_before_encoder_retry(
                Some(failed), Duration::from_secs(30), &mut shutdown, &mut pause, &mut display, &mut settings,
            ));

            assert!(futures_util::poll!(&mut retry).is_pending());
            mode.send_replace(Some(DetectedMode { refresh: 120, ..reported }));
            assert!(futures_util::poll!(&mut retry).is_pending());
            tokio::time::advance(Duration::from_secs(1)).await;
            if size_changed {
                stream.send_replace(Some((1280, 720)));
            } else {
                mode.send_replace(Some(DetectedMode { refresh: 30, ..reported }));
            }
            assert!(futures_util::poll!(&mut retry).is_ready(), "new negotiated encoder format must end the backoff");
        }
    }

    #[tokio::test]
    async fn vaapi_async_depth_probe_retries_transient_failure_then_caches_support() {
        use std::cell::Cell;

        let supported = tokio::sync::OnceCell::new();
        let calls = Cell::new(0);
        assert!(!cached_async_depth_probe("h264_vaapi", &supported, || async {
            calls.set(calls.get() + 1);
            anyhow::bail!("temporary ffmpeg spawn failure")
        }).await);
        assert!(!supported.initialized(), "operational failure must not be cached");

        assert!(cached_async_depth_probe("h264_vaapi", &supported, || async {
            calls.set(calls.get() + 1);
            Ok(true)
        }).await);
        assert!(cached_async_depth_probe("h264_vaapi", &supported, || async {
            calls.set(calls.get() + 1);
            Ok(false)
        }).await);
        assert_eq!(calls.get(), 2, "successful capability result must be cached");
    }

    #[tokio::test]
    async fn vaapi_async_depth_probe_caches_conclusive_absence() {
        use std::cell::Cell;

        let supported = tokio::sync::OnceCell::new();
        let calls = Cell::new(0);
        assert!(!cached_async_depth_probe("hevc_vaapi", &supported, || async {
            calls.set(calls.get() + 1);
            Ok(false)
        }).await);
        assert!(!cached_async_depth_probe("hevc_vaapi", &supported, || async {
            calls.set(calls.get() + 1);
            Ok(true)
        }).await);
        assert_eq!(calls.get(), 1, "conclusive absence must be cached");
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_vaapi_async_depth_waiters_timeout_and_allow_retry() {
        let supported = Arc::new(tokio::sync::OnceCell::new());
        let started = Arc::new(tokio::sync::Notify::new());

        let owner_cell = Arc::clone(&supported);
        let owner_started = Arc::clone(&started);
        let owner = tokio::spawn(async move {
            cached_async_depth_probe(
                "h264_vaapi",
                &owner_cell,
                || {
                    owner_started.notify_one();
                    std::future::pending::<anyhow::Result<bool>>()
                },
            )
            .await
        });
        started.notified().await;

        let waiter_cell = Arc::clone(&supported);
        let waiter = tokio::spawn(async move {
            cached_async_depth_probe(
                "h264_vaapi",
                &waiter_cell,
                || std::future::pending::<anyhow::Result<bool>>(),
            )
            .await
        });
        tokio::task::yield_now().await;
        let started_at = tokio::time::Instant::now();
        tokio::time::advance(VAAPI_OPTION_QUERY_TIMEOUT).await;

        assert!(!owner.await.expect("owner task panicked"));
        assert!(!waiter.await.expect("waiter task panicked"));
        assert!(tokio::time::Instant::now() - started_at <= VAAPI_OPTION_QUERY_TIMEOUT);
        assert!(!supported.initialized(), "timed-out query must remain retryable");
        assert!(cached_async_depth_probe("h264_vaapi", &supported, || async { Ok(true) }).await);
        assert!(supported.initialized(), "later successful probe must initialize the cache");
    }

    #[test]
    fn fifo_progress_uses_the_writer_open_time_from_v2_reports() {
        let current = Some((11, 22));
        assert!(CaptureFifoReport::parse("11 22", false).unwrap().matches(current, 400));
        assert!(CaptureFifoReport::parse("11 22 401", true).unwrap().matches(current, 400));
        assert!(!CaptureFifoReport::parse("11 22 400", true).unwrap().matches(current, 400));
        assert!(!CaptureFifoReport::parse("11 22 399", true).unwrap().matches(current, 400));
        assert!(!CaptureFifoReport::parse("11 23 401", true).unwrap().matches(current, 400));
        for malformed in ["11 22", "11 22 0", "11 22 401 trailing"] {
            assert!(CaptureFifoReport::parse(malformed, true).is_none());
        }
    }

    #[test]
    fn fifo_stall_retry_rotates_only_current_inode_and_closes_generation() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let fifo = directory.path().join("capture.fifo").to_string_lossy().into_owned();
        CaptureManager::ensure_fifo(&fifo)?;
        let sessions = crate::stream::VideoSessions::default();
        let initial_generation = sessions.generation();
        let mut last_repair = None;
        let published_after_ns = capture_fifo_publication_boundary()?;
        let observe = |identity| -> Result<CaptureFifoReport> {
            Ok(CaptureFifoReport { identity, opened_at_ns: Some(capture_fifo_monotonic_ns()?) })
        };

        let first = CaptureManager::fifo_identity(&fifo).context("No initial FIFO")?;
        let first_report = observe(first)?;
        let FifoStallAction::RetryEncoder { delay: false, published_after_ns } =
            CaptureManager::prepare_fifo_stall_retry(
                &fifo, Some(first_report), published_after_ns, || false, &mut last_repair, &sessions,
            )? else { panic!("The current stalled writer needs an immediate retry") };
        let after_first = CaptureManager::fifo_identity(&fifo).context("First retry removed the FIFO")?;
        assert_ne!(after_first, first);
        assert_eq!(sessions.generation(), initial_generation + 1);
        assert!(last_repair.is_some());

        let FifoStallAction::RetryEncoder { delay: true, published_after_ns } =
            CaptureManager::prepare_fifo_stall_retry(
                &fifo, Some(observe(after_first)?), published_after_ns, || false, &mut last_repair, &sessions,
            )? else { panic!("A back-to-back stall must back off") };
        let after_repeat = CaptureManager::fifo_identity(&fifo).context("Repeated retry removed the FIFO")?;
        assert_ne!(after_repeat, after_first);
        assert_eq!(sessions.generation(), initial_generation + 2);

        last_repair = Some(Instant::now() - Duration::from_millis(RECONNECT_DELAY_MS + 1));
        let FifoStallAction::RetryEncoder { delay: false, published_after_ns } =
            CaptureManager::prepare_fifo_stall_retry(
                &fifo, Some(observe(after_repeat)?), published_after_ns, || false, &mut last_repair, &sessions,
            )? else { panic!("The cooldown has expired") };
        let after_cooldown = CaptureManager::fifo_identity(&fifo).context("Cooldown retry removed the FIFO")?;
        assert_ne!(after_cooldown, after_repeat);
        assert_eq!(sessions.generation(), initial_generation + 3);

        last_repair = Some(Instant::now());
        let FifoStallAction::RetryEncoder { delay: false, published_after_ns } =
            CaptureManager::prepare_fifo_stall_retry(
                &fifo, Some(observe(after_cooldown)?), published_after_ns, || true, &mut last_repair, &sessions,
            )? else { panic!("A fallback profile retries immediately") };
        let after_profile_change = CaptureManager::fifo_identity(&fifo).context("Profile retry removed the FIFO")?;
        assert_ne!(after_profile_change, after_cooldown);
        assert_eq!(sessions.generation(), initial_generation + 4);

        // Simulate exact reuse even on filesystems that allocate fresh
        // numbers in this run. The first report predates the new inode.
        let reused = CaptureFifoReport { identity: after_profile_change, ..first_report };
        assert_eq!(CaptureManager::prepare_fifo_stall_retry(
            &fifo, Some(reused), published_after_ns,
            || panic!("a stale event must not change the encoder profile"), &mut last_repair, &sessions,
        )?, FifoStallAction::Stale);
        assert_eq!(CaptureManager::fifo_identity(&fifo), Some(after_profile_change));
        assert_eq!(sessions.generation(), initial_generation + 4);

        let mut long_parent = directory.path().to_path_buf();
        while long_parent.as_os_str().as_bytes().len() + 1 + 255 < 4094 {
            long_parent.push("d".repeat(200));
            std::fs::create_dir(&long_parent)?;
        }
        let name_len = 4094 - long_parent.as_os_str().as_bytes().len() - 1;
        anyhow::ensure!((1..=255).contains(&name_len), "Could not construct a valid near-limit FIFO path");
        let long_fifo = long_parent.join("f".repeat(name_len)).to_string_lossy().into_owned();
        anyhow::ensure!(long_fifo.len() == 4094, "Unexpected test FIFO path length");
        CaptureManager::ensure_fifo(&long_fifo)?;
        let long_publication = capture_fifo_publication_boundary()?;
        let long_identity = CaptureManager::fifo_identity(&long_fifo).context("No near-limit FIFO")?;
        let generation = sessions.generation();
        let mut no_repair_yet = None;
        assert!(CaptureManager::prepare_fifo_stall_retry(
            &long_fifo, Some(observe(long_identity)?), long_publication, || false, &mut no_repair_yet, &sessions,
        ).is_err());
        assert_eq!(CaptureManager::fifo_identity(&long_fifo), Some(long_identity));
        assert_eq!(sessions.generation(), generation);
        assert!(no_repair_yet.is_none());
        std::fs::remove_file(&long_fifo)?;
        while long_parent != directory.path() {
            std::fs::remove_dir(&long_parent)?;
            long_parent.pop();
        }
        Ok(())
    }

    #[test]
    fn role_capture_reuses_the_staged_helper_then_resumes_ordinary_capture() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let status = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", "capture::helper_snapshot_tests::role_capture_stage_child", "--ignored", "--nocapture"])
            .env("XDG_RUNTIME_DIR", directory.path())
            .env("USCREEN_PRIVATE_ROLE_CAPTURE", directory.path())
            .env(ENCODER_BACKEND_ENV, "external")
            .env("LC_ALL", "C")
            .env_remove("DISPLAY").env_remove("WAYLAND_DISPLAY")
            .env_remove("DBUS_SESSION_BUS_ADDRESS").env_remove("XAUTHORITY")
            .status()?;
        anyhow::ensure!(status.success(), "The private role capture test failed");
        Ok(())
    }

    async fn check_negotiated_x264_profile() -> Result<()> {
        let config = CaptureConfig {
            encoder: "libx264".into(), fps: 90, bitrate: 4_000,
            width: 1920, height: 1200, ..CaptureConfig::default()
        };
        let fifo = fifo_path_for(config.instance);
        CaptureManager::ensure_fifo(&fifo)?;
        let mut capture = CaptureManager::new(config, watch::channel(Vec::new()).1);
        let (control, mut helper) = tokio::net::unix::pipe::pipe()?;
        let process = HelperProcess::from_spawned(
            Command::new("sleep").arg("15").kill_on_drop(true).spawn()?,
        )?;
        capture.helper_child = Some(RunningHelper {
            process, control, handoff: None, capture_repeat_v1: false, capture_rows_v1: false,
        });
        for (refresh, metadata, repeats) in [
            (30, true, CAPTURE_EARLY_REPEAT_ENABLE),
            (60, false, CAPTURE_EARLY_REPEAT_DISABLE),
        ] {
            capture.mode_tx.send_replace(Some(DetectedMode { width: 1920, height: 1200, refresh }));
            let format = capture.active_encoder_format();
            assert_eq!(format.fps, refresh);
            assert!(capture.start_encoder(format).await?.is_some());
            let mut encoder = capture.encoder_child.take().context("missing negotiated encoder")?;
            let tracked = encoder.stderr.is_some();
            encoder.kill().await?;
            assert_eq!(tracked, metadata, "FFmpeg metadata must use the negotiated {refresh} Hz");
            let mut controls = [0; 2];
            tokio::time::timeout(Duration::from_secs(2), helper.read_exact(&mut controls)).await??;
            assert_eq!(controls, [if metadata { 241 } else { 242 }, repeats]);
            assert_eq!(capture.config.fps, 90);
            capture.rotate_capture_fifo()?;
        }
        capture.shutdown().await;
        println!("Negotiated 30/60 Hz x264 metadata and still-repeat controls verified");
        Ok(())
    }

    #[tokio::test]
    #[ignore = "only run through the private runtime and synthetic helper fixture"]
    async fn role_capture_stage_child() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let root = std::path::PathBuf::from(std::env::var_os("USCREEN_PRIVATE_ROLE_CAPTURE")
            .context("No private role capture fixture")?);
        anyhow::ensure!(std::env::var_os("XDG_RUNTIME_DIR").as_deref() == Some(root.as_os_str())
            && std::env::var_os("DISPLAY").is_none() && std::env::var_os("WAYLAND_DISPLAY").is_none(),
            "The staged helper fixture must not run in the user's display session");
        if !crate::preview::x264_available().await {
            eprintln!("Skipping the private capture fixture without x264 support");
            return Ok(());
        }
        if crate::frame_revision::mux_stats_supported().await {
            check_negotiated_x264_profile().await?;
        }
        let helper = root.join("fixture-helper");
        std::fs::write(&helper, r#"#!/bin/bash
set -e
while (($#)); do
    case "$1" in
        --card) card="$2"; shift ;;
        --capture-fifo) fifo="$2"; shift ;;
    esac
    shift
done
printf 'EVDI_CONNECTED card%s\n' "$card"
IFS= read -n 1 -r
while [[ ! -e "$USCREEN_PRIVATE_ROLE_CAPTURE/primed" ]]; do sleep 0.02; done
printf 'MODE_CHANGED 320 240 90\nSTREAM_SIZE 320 240\n'
while :; do
    exec 3> "$fifo"
    cat "$USCREEN_PRIVATE_ROLE_CAPTURE/synthetic.nv12" >&3
    while [[ "$fifo" -ef /proc/self/fd/3 ]]; do
        if IFS= read -n 1 -r -t 0.02 control_byte; then
            if [[ "$control_byte" == x ]]; then
                : > "$USCREEN_PRIVATE_ROLE_CAPTURE/fps-limit-120"
            fi
        elif (( $? <= 128 )); then
            exit 0
        fi
    done
    exec 3>&-
done
"#)?;
        std::fs::set_permissions(&helper, std::fs::Permissions::from_mode(0o700))?;
        let edid = root.join("fixture-edid");
        std::fs::write(&edid, [])?;
        std::fs::write(root.join("synthetic.nv12"), vec![128u8; 3 * 320 * 240 * 3 / 2])?;
        let config = CaptureConfig {
            helper_path: helper, instance: 1, card: Some(109), edid_path: Some(edid),
            encoder: "libx264".into(), fps: 90, bitrate: 60_000, quality: 22,
            width: 320, height: 240, ..CaptureConfig::default()
        };
        let (_assign, assigned) = watch::channel(vec![1]);
        let mut capture = CaptureManager::new(config.clone(), assigned);
        let (control, settings) = watch::channel(EncoderSettings {
            encoder: config.encoder.clone(), tablet_software_avc: false, tablet_hevc_vaapi: false, fps: 90,
            fps_choice: 90, fps_global_auto: false, panel_fps: None, bitrate: config.bitrate,
            width: config.width, height: config.height, quality: config.quality, width_mm: config.width_mm,
            height_mm: config.height_mm, stream_scale: config.stream_scale, requested_fps: Default::default(),
            requested_bitrate: Default::default(),
        });
        let (stop, shutdown) = watch::channel(false);
        let (tablet, display) = watch::channel(true);
        let lease = capture.stage_role_capture(shutdown.clone(), display.clone(), settings.clone()).await?;
        let original = lease.current()?;
        assert_eq!((original.instance, original.card), (1, 109));
        assert!(capture.stream_rx.borrow().is_none() && capture.encoder_child.is_none());
        assert!(capture.stage_role_capture(shutdown.clone(), display.clone(), settings.clone()).await.is_err());
        assert_eq!(lease.current()?, original);

        let occupied = CaptureConfig { instance: 2, card: Some(109), ..CaptureConfig::default() };
        let mut conflicting = CaptureManager::new(occupied, watch::channel(vec![2]).1);
        let conflict = conflicting.stage_role_capture(shutdown.clone(), display.clone(), settings.clone()).await
            .err().context("The staged role took a second slot on the same card")?;
        assert!(conflict.to_string().contains("slot or card already has"));

        let invalid = CaptureConfig {
            instance: 3, card: Some(110), helper_path: root.join("missing-helper"),
            edid_path: Some(root.join("fixture-edid")), ..CaptureConfig::default()
        };
        let mut failed = CaptureManager::new(invalid, watch::channel(vec![3]).1);
        assert!(failed.stage_role_capture(shutdown.clone(), display.clone(), settings.clone()).await.is_err());
        assert!(CaptureManager::fifo_identity(&fifo_path_for(3)).is_none());

        let fifo = fifo_path_for(original.instance);
        let original_fifo = CaptureManager::fifo_identity(&fifo).context("No staged FIFO")?;
        let (sender, mut packets) = broadcast::channel(8);
        let sessions = capture.video_sessions();
        let mut size = capture.stream_size_rx();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let token = "a".repeat(64);
        let server = crate::stream::StreamServer::new(
            crate::stream::StreamConfig {
                video_port: port, token: Some(token.clone()), ..Default::default()
            },
            sessions.clone(), capture.idr_request_flag(),
        );
        let server_packets = sender.subscribe();
        let (stop_server, server_shutdown) = watch::channel(false);
        let server_task = tokio::spawn(async move {
            server.run(server_packets, server_shutdown, Some(listener)).await
        });
        let task = tokio::spawn(async move {
            capture.stream_frames(sender, settings, display, shutdown, crate::admission::Admission::default()).await
        });
        let probe = tokio::time::timeout(Duration::from_secs(5), async {
            // The normal encoder takes over with a replacement FIFO inode.
            loop {
                if CaptureManager::fifo_identity(&fifo).is_some_and(|identity| identity != original_fifo) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            std::fs::write(root.join("primed"), [])?;
            size.wait_for(Option::is_some).await?;
            assert!(
                tokio::time::timeout(Duration::from_secs(1), packets.recv()).await.is_err(),
                "Unwatched external encoder produced a frame",
            );
            let activated = Instant::now();
            let viewer = crate::stream::RoleVideoProbe::connect(
                port, &token, packets.resubscribe(), sessions.clone(),
            ).await?.ready_after(activated).await?;
            let first = packets.recv().await?;
            anyhow::ensure!(first.is_idr && first.codec_config.is_some(), "The staged FIFO returned no startup IDR");
            assert_eq!(lease.current()?, original);
            Ok::<_, anyhow::Error>((viewer, first.generation))
        }).await;
        let (_viewer, before) = probe.context("The staged role capture did not deliver a fresh access unit")??;

        // A refused publication must leave the exact helper under the staging
        // actor. A later successful publication hands it to ordinary capture.
        assert!(lease.commit_and_promote(2, || -> Result<()> { panic!("wrong-slot commit was called") }).is_err());
        let refused = lease.commit_and_promote(1, || -> Result<()> { anyhow::bail!("fixture refused publication") });
        assert_eq!(refused.unwrap_err().to_string(), "fixture refused publication");
        assert!(lease.actor_owns_layout());
        assert_eq!(lease.current()?, original);
        lease.commit_and_promote(1, || Ok(std::fs::write(root.join("committed"), [])?))?;
        assert!(!lease.actor_owns_layout());
        assert!(lease.commit_and_promote(1, || -> Result<()> { panic!("repeated commit was called") }).is_err());
        assert_eq!(lease.current()?, original);

        let blocker = format!("{fifo}.next");
        let active_fifo = CaptureManager::fifo_identity(&fifo).context("No active capture FIFO")?;
        control.send_modify(|current| {
            current.fps = 120;
            current.fps_choice = 120;
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            while !root.join("fps-limit-120").exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.context("The helper did not receive the new limit above its 90 Hz display mode")?;
        assert_eq!(lease.current()?, original);
        assert_eq!(sessions.generation(), before, "A limit above the display rate restarted the stream");
        assert_eq!(CaptureManager::fifo_identity(&fifo), Some(active_fifo));
        println!("90 Hz stream preserved when its limit rises to 120 Hz");

        std::fs::create_dir(&blocker)?;
        control.send_modify(|current| {
            current.bitrate /= 2;
            current.fps = 60;
            current.fps_choice = 60;
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(lease.current().ok(), Some(original),
            "Encoder settings dropped the capture helper while the FIFO was blocked");
        assert_eq!(sessions.generation(), before);
        assert_eq!(CaptureManager::fifo_identity(&fifo), Some(active_fifo));
        std::fs::remove_dir(&blocker)?;
        let after_settings = tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let packet = packets.recv().await?;
                if packet.generation > before && packet.is_idr && packet.codec_config.is_some() {
                    break Ok::<_, anyhow::Error>(packet.generation);
                }
            }
        }).await.context("Encoder settings did not retry after the FIFO became available")??;
        assert_eq!(lease.current()?, original);
        assert_ne!(CaptureManager::fifo_identity(&fifo), Some(active_fifo));

        control.send_modify(|current| current.width_mm += 10);
        let changed = tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let packet = packets.recv().await?;
                if packet.generation > after_settings && packet.is_idr {
                    break Ok::<_, anyhow::Error>(packet.generation);
                }
            }
        }).await.context("A committed role never resumed capture after its mode changed")?
            .context("A committed role abandoned capture on an ordinary mode change")?;
        assert!(lease.current().is_err(), "A changed EDID must replace the staged helper");

        // A normal detach parks the capture until reattachment. The staged
        // abnormal-stop path instead exits the pipeline permanently.
        tablet.send_replace(false);
        tokio::time::timeout(Duration::from_secs(4), async {
            while CAPTURE_ENDPOINTS.lock().unwrap().get(&1).and_then(Weak::upgrade).is_some() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.context("The committed role did not release its helper on detach")?;
        assert!(!task.is_finished(), "A committed role must allow reattachment");
        tablet.send_replace(true);
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                let packet = packets.recv().await?;
                if packet.generation > changed && packet.is_idr {
                    break Ok::<_, anyhow::Error>(());
                }
            }
        }).await.context("Reattaching the committed role did not resume capture")??;

        let before_idle = CaptureManager::fifo_identity(&fifo).context("No reattached FIFO")?;
        let helper = CAPTURE_ENDPOINTS.lock().unwrap().get(&1).and_then(Weak::upgrade)
            .context("No reattached helper")?.info.helper;
        stop_server.send_replace(true);
        server_task.await??;
        tokio::time::timeout(ENCODER_IDLE_GRACE + Duration::from_secs(3), async {
            while CaptureManager::fifo_identity(&fifo) == Some(before_idle) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.context("The external encoder did not park after its last viewer left")?;
        assert_eq!(
            CAPTURE_ENDPOINTS.lock().unwrap().get(&1).and_then(Weak::upgrade)
                .context("Parking stopped the display helper")?.info.helper,
            helper,
        );

        stop.send_replace(true);
        task.await??;
        assert!(lease.current().is_err());
        assert!(CaptureManager::fifo_identity(&fifo).is_none());
        std::fs::remove_file(root.join("primed"))?;
        crate::tests::exercise_extra_session_custody(config).await?;
        Ok(())
    }

    #[test]
    fn a_snapshot_certifies_the_requested_card_and_the_exact_stream_size() {
        assert_eq!(
            parse_capture_snapshot("3 1920 1200 120 960 600 120", 3),
            Some((DetectedMode { width: 1920, height: 1200, refresh: 120 }, (960, 600))),
        );
        for invalid in [
            "2 1920 1200 120 960 600 120",
            "3 0 0 0 0 0 120",
            "3 1920 1200 120 960",
            "3 1920 1200 120 960 600 0",
            "3 1920 1200 120 960 600 120 trailing",
        ] {
            assert_eq!(parse_capture_snapshot(invalid, 3), None);
        }
    }

    struct FixtureHelper(std::process::Child);

    impl Drop for FixtureHelper {
        fn drop(&mut self) {
            if matches!(self.0.try_wait(), Ok(None)) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }

    #[test]
    fn adopt_three_capture_slots_only_after_every_helper_is_verified() -> Result<()> {
        let private = tempfile::tempdir()?;
        for (backend, repeat) in [
            (Some("auto"), None),
            (Some("native"), None),
            (Some("native"), Some("1")),
            (Some("auto"), Some("0")),
            (Some("external"), Some("1")),
            (None, None),
        ] {
            let runtime = tempfile::tempdir_in(private.path())?;
            let mut child = std::process::Command::new(std::env::current_exe()?);
            child.args(["--exact", "capture::helper_snapshot_tests::capture_fifo_handover_child",
                        "--ignored", "--nocapture"])
                .env("XDG_RUNTIME_DIR", runtime.path())
                .env("USCREEN_PRIVATE_FIFO_HANDOVER", runtime.path())
                .env_remove("DISPLAY").env_remove("WAYLAND_DISPLAY")
                .env_remove("DBUS_SESSION_BUS_ADDRESS").env_remove("XAUTHORITY")
                .env_remove(CAPTURE_FIFO_REPEAT_ENV)
                .env_remove(ENCODER_BACKEND_ENV);
            if let Some(value) = backend {
                child.env(ENCODER_BACKEND_ENV, value);
            }
            if let Some(value) = repeat {
                child.env(CAPTURE_FIFO_REPEAT_ENV, value);
            }
            anyhow::ensure!(child.status()?.success(), "Private capture FIFO handover failed: backend={backend:?}, repeat={repeat:?}");
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "only run through the isolated FIFO handover fixture"]
    async fn capture_fifo_handover_child() -> Result<()> {
        let runtime = std::env::var_os("USCREEN_PRIVATE_FIFO_HANDOVER").context("No private FIFO fixture")?;
        anyhow::ensure!(Path::new(&runtime).is_dir() && std::env::var_os("XDG_RUNTIME_DIR") == Some(runtime),
            "The FIFO fixture requires a private runtime directory");
        let backend = std::env::var(ENCODER_BACKEND_ENV);
        let native = matches!(backend.as_deref(), Ok("auto" | "native"));
        let repeat = std::env::var_os(CAPTURE_FIFO_REPEAT_ENV);
        let requested = native && repeat.as_deref() != Some(std::ffi::OsStr::new("0"));
        let bash = std::path::Path::new("/bin/bash");
        let slots = [(1022, 422), (1021, 421), (1023, 423)];
        let fixture = r#"
            while IFS= read -n 1 -r command; do
                if [[ $command == $'\xf3' ]]; then
                    case "$1" in
                        421) if [[ $2 == preview ]]; then printf 'PREVIEW_FIFO_REPEAT_V1 card421\n'; fi; printf 'CAPTURE_FIFO_REPEAT_V1 card421\n' ;;
                        422) printf 'PREVIEW_FIFO_REPEAT_V1 card422\nCAPTURE_FIFO_REPEAT_V1 card422\nCAPTURE_FIFO_ROWS_V1 card422\n' ;;
                        423) printf 'PREVIEW_FIFO_REPEAT_V1 card421\n'; if [[ $2 == preview ]]; then printf 'PREVIEW_FIFO_REPEAT_V1 card423\n'; fi; printf 'CAPTURE_FIFO_REPEAT_V1 card421\nCAPTURE_FIFO_REPEAT_V1 card423 trailing\nCAPTURE_FIFO_ROWS_V1 card422\n' ;;
                    esac
                    printf 'CAPTURE_STATE %s 1920 1200 120 960 600 120\r\nCAPTURE_RAW_FRAME 13 29 0 42\r\nCAPTURE_FIFO_PROGRESS_V2 13 29 12345\r\n' "$1"
                fi
            done
        "#;
        let children: Vec<_> = slots.iter().map(|(_, card)| {
            let preview_mode = if cfg!(feature = "inproc-encoder") { "preview" } else { "" };
            std::process::Command::new(bash).env("LC_ALL", "C")
                .args(["-c", fixture, "fixture", &card.to_string(), preview_mode])
                .stdin(Stdio::piped()).stdout(Stdio::piped())
                .spawn().map(FixtureHelper)
        }).collect::<std::io::Result<_>>()?;
        let build_entries = || children.iter().zip(slots).map(|(child, (instance, card))| {
            let child = &child.0;
            Ok(InheritedCapture {
                instance, card,
                identity: HelperIdentity::for_parent(child.id(), std::process::id())?,
                control: child.stdin.as_ref().unwrap().as_fd().try_clone_to_owned()?,
                events: child.stdout.as_ref().unwrap().as_fd().try_clone_to_owned()?,
            })
        }).collect::<std::io::Result<Vec<_>>>();

        assert!(PreparedCapture::prepare_batch(&slots[..2], build_entries()?, bash).await.is_err());
        let mut wrong = build_entries()?;
        wrong[0].control = wrong[1].control.try_clone()?;
        assert!(PreparedCapture::prepare_batch(&slots, wrong, bash).await.is_err());
        // The rejected batches have not signalled or lost any helper.
        let origins: Vec<_> = build_entries()?.iter().map(|entry| entry.identity).collect();
        let prepared = PreparedCapture::prepare_batch(&slots, build_entries()?, bash).await?;
        let mut managers = Vec::new();
        for (resumed, ((instance, card), origin)) in prepared.into_iter().zip(slots.into_iter().zip(origins)) {
            let cap = CaptureConfig {
                instance, card: Some(card), encoder: "h264_vaapi".into(), ..Default::default()
            };
            let mut manager = CaptureManager::new(cap, watch::channel(Vec::new()).1);
            let producer = manager.preview_producer_rx();
            assert_eq!(*producer.borrow(), None);
            manager.adopt_prepared(resumed)?;
            assert_eq!(manager.helper_child.as_ref().unwrap().process.identity()?, origin);
            assert_eq!(*manager.card_rx().borrow(), Some(card));
            assert_eq!(manager.active_encoder_format().size, (960, 600));
            {
                // These events followed the snapshot in the same pipe write.
                let progress = tokio::time::timeout(
                    Duration::from_secs(2),
                    manager.fifo_progress_rx.wait_for(|report| report.is_some()),
                ).await??;
                let progress = progress.as_ref().unwrap();
                assert_eq!(progress.identity, (13, 29));
                assert_eq!(progress.opened_at_ns, Some(12345));
                let mut revisions = OutputFrameRevisions::new(manager.raw_revisions.clone(), (13, 29), 120);
                revisions.record("0 0 0 0 1/120");
                assert_eq!(revisions.resolve_chunk(false), Some(42));
            }
            let base = fifo_path_for(instance);
            CaptureManager::ensure_fifo(&base)?;
            let raw = format!("{base}.960x600");
            let suffix = if card == 422 { CAPTURE_FIFO_ROWS_SUFFIX } else { ".repeat-v1" };
            let tagged = format!("{raw}{suffix}");
            let repeats = cfg!(feature = "inproc-encoder") && requested && matches!(card, 421 | 422);
            let (selected, rejected) = if repeats { (&tagged, &raw) } else { (&raw, &tagged) };
            manager.bind_fifo_size((960, 600))?;
            let old = CaptureManager::fifo_identity(&base).context("No old base FIFO")?;
            assert_eq!(CaptureManager::fifo_identity(selected), Some(old),
                "card{card} does not have the selected FIFO protocol");
            assert!(std::fs::symlink_metadata(rejected).is_err());
            // A stale alias from a previous daemon must not become an active one.
            CaptureManager::ensure_fifo(rejected)?;
            use std::os::unix::fs::OpenOptionsExt;
            let old_reader = std::fs::OpenOptions::new().read(true)
                .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW).open(selected)?;
            CaptureManager::rotate_fifo(&base)?;
            assert_eq!(CaptureManager::fifo_identity(selected), Some(old));
            let replacement = CaptureManager::fifo_identity(&base).context("No replacement FIFO")?;
            assert_ne!(replacement, old);
            let held = old_reader.metadata()?;
            assert_eq!((held.dev(), held.ino()), old);
            drop(old_reader);
            manager.bind_fifo_size((960, 600))?;
            assert_eq!(CaptureManager::fifo_identity(selected), Some(replacement));
            assert!(std::fs::symlink_metadata(rejected).is_err());
            // Geometry already comes from the same adopted helper, but the
            // old size alias must never remain attached to its new stream.
            CaptureManager::rotate_fifo(&base)?;
            manager.bind_fifo_size((800, 480))?;
            let next_raw = format!("{base}.800x480");
            let next_tagged = format!("{next_raw}{suffix}");
            let (next_selected, next_rejected) =
                if repeats { (&next_tagged, &next_raw) } else { (&next_raw, &next_tagged) };
            assert_eq!(CaptureManager::fifo_identity(next_selected), CaptureManager::fifo_identity(&base));
            assert!(std::fs::symlink_metadata(selected).is_err());
            assert!(std::fs::symlink_metadata(next_rejected).is_err());
            assert_eq!(*producer.borrow(), Some(PreviewFifoProducer {
                epoch: 1, repeat_v1: cfg!(feature = "inproc-encoder") || card == 422,
            }));
            if repeats {
                let old_tagged = std::fs::OpenOptions::new().read(true)
                    .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW).open(&next_tagged)?;
                let old_metadata = old_tagged.metadata()?;
                let old_tagged_inode = (old_metadata.dev(), old_metadata.ino());
                let mut old_writer = std::fs::OpenOptions::new().write(true)
                    .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW).open(&next_tagged)?;
                CaptureManager::rotate_fifo(&base)?;
                manager.disable_native_backend();
                manager.bind_fifo_size((800, 480))?;
                let fallback_raw = format!("{base}.800x480");
                let fallback_tagged = format!("{fallback_raw}{suffix}");
                let fallback_inode = CaptureManager::fifo_identity(&base).context("No fallback FIFO")?;
                assert_ne!(fallback_inode, old_tagged_inode);
                assert_eq!(CaptureManager::fifo_identity(&fallback_raw), Some(fallback_inode));
                assert!(std::fs::symlink_metadata(&fallback_tagged).is_err());
                assert_eq!(manager.helper_child.as_ref().unwrap().process.identity()?, origin);

                let mut raw_reader = std::fs::OpenOptions::new().read(true)
                    .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW).open(&fallback_raw)?;
                let mut raw_writer = std::fs::OpenOptions::new().write(true)
                    .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW).open(&fallback_raw)?;
                use std::io::{Read, Write};
                old_writer.write_all(&[0xA5])?;
                let mut byte = [0];
                assert_eq!(raw_reader.read(&mut byte).unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
                raw_writer.write_all(&[0x5a])?;
                raw_reader.read_exact(&mut byte)?;
                assert_eq!(byte, [0x5a]);
                drop(old_tagged);
                drop(old_writer);
            }
            managers.push(manager);
        }
        assert!(CaptureExport::for_slots(&slots[..2]).is_err());
        let exported = CaptureExport::for_slots(&slots)?;
        assert!(exported.check_helper_image(Path::new("/bin/true")).is_err());
        exported.check_helper_image(bash)?;
        let exported = exported.into_inherited()?;
        for entry in exported {
            verify_helper_pipe(entry.identity.pid, 0, &entry.control)?;
            verify_helper_pipe(entry.identity.pid, 1, &entry.events)?;
        }
        for manager in &mut managers {
            manager.shutdown().await;
            assert_eq!(*manager.preview_producer_rx().borrow(), None);
        }
        assert!(CaptureExport::for_slots(&slots).is_err());
        #[cfg(feature = "inproc-encoder")]
        {
            let child = std::process::Command::new(bash).env("LC_ALL", "C")
                .args(["-c", fixture, "fixture", "424"])
                .stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?;
            let _child = FixtureHelper(child);
            let child = &_child.0;
            let missing_preview = InheritedCapture {
                instance: 1024,
                card: 424,
                identity: HelperIdentity::for_parent(child.id(), std::process::id())?,
                control: child.stdin.as_ref().unwrap().as_fd().try_clone_to_owned()?,
                events: child.stdout.as_ref().unwrap().as_fd().try_clone_to_owned()?,
            };
            assert!(PreparedCapture::prepare_batch(&[(1024, 424)], vec![missing_preview], bash).await.is_err());
        }
        Ok(())
    }
}

pub(crate) type VideoPacketList = SmallVec<[VideoPacket; 1]>;

pub(crate) struct H264AnnexBPacketizer {
    pending_access_unit: Vec<u8>,
    pending_has_vcl: bool,
    pending_has_idr: bool,
    pending_codec_config: Option<Bytes>,
    cached_codec_config: Option<Bytes>,
    vps: Vec<u8>,
    sps: Vec<u8>,
    pps: Vec<u8>,
    codec: Codec,
    require_vps: bool,
}

impl H264AnnexBPacketizer {
    pub(crate) fn new(codec: Codec) -> Self {
        Self::with_vps_requirement(codec, false)
    }

    #[cfg(feature = "inproc-encoder")]
    pub(crate) fn new_native(codec: Codec) -> Self {
        Self::with_vps_requirement(codec, true)
    }

    fn with_vps_requirement(codec: Codec, require_vps: bool) -> Self {
        Self {
            pending_access_unit: Vec::new(),
            pending_has_vcl: false,
            pending_has_idr: false,
            pending_codec_config: None,
            cached_codec_config: None,
            vps: Vec::new(),
            sps: Vec::new(),
            pps: Vec::new(),
            codec,
            require_vps,
        }
    }

    /// Parse a complete Annex B payload from the demuxer or codec.
    /// The caller has already assembled the payload, so emit its final picture here.
    pub(crate) fn push_frame(&mut self, frame: &[u8]) -> VideoPacketList {
        self.push_frame_with_capacity(frame, None)
    }

    #[cfg(feature = "inproc-encoder")]
    pub(crate) fn push_native_frame(&mut self, frame: &[u8]) -> VideoPacketList {
        self.push_frame_with_capacity(frame, Some(frame.len()))
    }

    fn push_direct_frame(&mut self, frame: &[u8]) -> VideoPacketList {
        // Direct AVC encoders can put several slices of one picture in the AVI chunk.
        self.push_frame_with_capacity(frame, (self.codec == Codec::H264).then_some(frame.len()))
    }

    fn push_frame_with_capacity(&mut self, frame: &[u8], mut capacity: Option<usize>) -> VideoPacketList {
        let mut out = VideoPacketList::new();
        let mut starts = CaptureManager::find_start_codes(frame).peekable();
        while let Some(start) = starts.next() {
            let end = starts.peek().copied().unwrap_or(frame.len());
            self.process_nal(&frame[start..end], &mut out, &mut capacity);
        }
        out.extend(self.take_pending_access_unit());
        out
    }

    fn codec_config(&mut self) -> Option<Bytes> {
        if let Some(config) = &self.cached_codec_config {
            return Some(config.clone());
        }
        if self.require_vps && self.codec == Codec::Hevc && self.vps.is_empty() {
            return None;
        }
        if !self.sps.is_empty() && !self.pps.is_empty() {
            self.cached_codec_config = Some(Bytes::from([&self.vps[..], &self.sps[..], &self.pps[..]].concat()));
        }
        self.cached_codec_config.clone()
    }

    fn process_nal(&mut self, nal: &[u8], out: &mut VideoPacketList, capacity: &mut Option<usize>) {
        let Some(header_offset) = CaptureManager::nal_header_offset(nal, 0) else {
            return;
        };
        if header_offset >= nal.len() {
            return;
        }

        let (kind, is_key) = match self.codec {
            Codec::H264 => {
                let t = nal[header_offset] & 0x1f;
                let kind = match t {
                    NAL_TYPE_SPS => NalKind::Sps,
                    NAL_TYPE_PPS => NalKind::Pps,
                    NAL_TYPE_AUD => NalKind::Aud,
                    NAL_TYPE_NON_IDR..=NAL_TYPE_IDR => NalKind::Vcl,
                    _ => NalKind::Other,
                };
                (kind, t == NAL_TYPE_IDR)
            }
            Codec::Hevc => {
                // Two-byte header; the type is bits 1..6 of the first byte.
                let t = (nal[header_offset] >> 1) & 0x3f;
                let kind = match t {
                    HEVC_NAL_VPS => NalKind::Vps,
                    HEVC_NAL_SPS => NalKind::Sps,
                    HEVC_NAL_PPS => NalKind::Pps,
                    HEVC_NAL_AUD => NalKind::Aud,
                    0..=HEVC_NAL_VCL_MAX => NalKind::Vcl,
                    _ => NalKind::Other,
                };
                // Any IRAP picture is a valid place for a decoder to join,
                // not only an IDR — refusing a CRA would leave a client
                // waiting for a picture the encoder may never emit.
                (
                    kind,
                    (HEVC_NAL_IRAP_MIN..=HEVC_NAL_IRAP_MAX).contains(&t),
                )
            }
        };

        match kind {
            NalKind::Vps | NalKind::Sps | NalKind::Pps => {
                if self.pending_has_vcl {
                    out.extend(self.take_pending_access_unit());
                }
                let parameter = match kind {
                    NalKind::Vps => &mut self.vps,
                    NalKind::Sps => &mut self.sps,
                    _ => &mut self.pps,
                };
                // Encoders often repeat the same parameter sets at every
                // keyframe. Only rebuild the combined config when one changes.
                if parameter.as_slice() != nal {
                    parameter.clear();
                    parameter.extend_from_slice(nal);
                    self.cached_codec_config = None;
                }
            }
            NalKind::Aud => {
                if let Some(access_unit) = self.take_pending_access_unit() {
                    out.push(access_unit);
                }
                self.pending_access_unit.extend_from_slice(nal);
            }
            NalKind::Vcl => {
                if self.pending_has_vcl && self.starts_new_picture(nal, header_offset) {
                    if let Some(access_unit) = self.take_pending_access_unit() {
                        out.push(access_unit);
                    }
                }
                let config = if is_key && !self.pending_has_idr {
                    self.codec_config()
                } else {
                    None
                };
                let prefix = self.pending_access_unit.len();
                if let Some(capacity) = capacity.take() {
                    let first_slice_end = prefix + nal.len();
                    // A chunk can also contain multiple pictures. Keep a small first
                    // picture from retaining the allocation for the following one.
                    if capacity <= 2 * first_slice_end {
                        let config_bytes = config.as_ref().map_or(0, Bytes::len);
                        self.pending_access_unit.reserve_exact(capacity.saturating_sub(prefix) + config_bytes);
                    }
                }
                if let Some(config) = config {
                    // Prepend the config while only the NALs before this
                    // slice are buffered, then copy the slice into the
                    // allocation that will be sent to the client.
                    let unit = &mut self.pending_access_unit;
                    unit.reserve_exact(config.len() + nal.len());
                    unit.resize(prefix + config.len(), 0);
                    unit.copy_within(..prefix, config.len());
                    unit[..config.len()].copy_from_slice(&config);
                    self.pending_codec_config = Some(config);
                }
                self.pending_has_idr |= is_key;
                self.pending_access_unit.extend_from_slice(nal);
                self.pending_has_vcl = true;
            }
            NalKind::Other => {
                self.pending_access_unit.extend_from_slice(nal);
            }
        }
    }

    /// Is this slice the first of a new picture?
    ///
    /// H.264 encodes `first_mb_in_slice == 0` as the single Exp-Golomb bit 1.
    /// HEVC puts `first_slice_segment_in_pic_flag` in the first payload bit.
    fn starts_new_picture(&self, nal: &[u8], header_offset: usize) -> bool {
        let header_bytes = match self.codec {
            Codec::H264 => 1,
            Codec::Hevc => 2,
        };
        nal.get(header_offset + header_bytes).is_some_and(|b| b & 0x80 != 0)
    }

    fn take_pending_access_unit(&mut self) -> Option<VideoPacket> {
        let has_vcl = std::mem::take(&mut self.pending_has_vcl);
        let is_idr = std::mem::take(&mut self.pending_has_idr);
        let codec_config = self.pending_codec_config.take();
        if !has_vcl || self.pending_access_unit.is_empty() {
            self.pending_access_unit.clear();
            return None;
        }

        Some(VideoPacket {
            data: Bytes::from(std::mem::take(&mut self.pending_access_unit)),
            codec: self.codec,
            is_idr,
            generation: 0,
            encoded_at: Instant::now(),
            codec_config,
            raw_revision: None,
            seq: 0,
        })
    }
}

#[cfg(test)]
#[test]
fn annex_b_packetizer_distinguishes_a_non_idr_i_slice_from_an_idr() {
    let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
    let config = b"\0\0\0\x01\x67\x42\0\0\0\x01\x68\xce";
    assert!(packetizer.push_frame(config).is_empty());

    // first_mb_in_slice=0, slice_type=2 (I), pic_parameter_set_id=0.
    let non_idr = packetizer.push_frame(b"\0\0\0\x01\x61\xb8");
    assert_eq!(non_idr.len(), 1);
    assert!(!non_idr[0].is_idr);
    assert!(non_idr[0].codec_config.is_none());

    let idr = packetizer.push_frame(b"\0\0\0\x01\x65\xb8");
    assert_eq!(idr.len(), 1);
    assert!(idr[0].is_idr);
    assert_eq!(idr[0].codec_config.as_deref(), Some(config.as_slice()));
}

#[cfg(all(test, feature = "inproc-encoder"))]
#[test]
fn native_hevc_irap_needs_all_parameter_sets_for_a_new_reader() {
    let mut packetizer = H264AnnexBPacketizer::new_native(Codec::Hevc);
    let vps = b"\0\0\0\x01\x40\x01\x80";
    let sps_pps = b"\0\0\0\x01\x42\x01\x80\0\0\0\x01\x44\x01\x80";
    let irap = b"\0\0\0\x01\x26\x01\x80";
    assert!(packetizer.push_frame(sps_pps).is_empty());
    let partial = packetizer.push_frame(irap);
    assert_eq!(partial.len(), 1);
    assert!(partial[0].codec_config.is_none());

    assert!(packetizer.push_frame(vps).is_empty());
    let complete = packetizer.push_frame(irap);
    assert_eq!(complete.len(), 1);
    assert!(complete[0].is_idr);
    assert_eq!(complete[0].codec_config.as_deref(), Some([vps.as_slice(), sps_pps].concat().as_slice()));
}

#[cfg(test)]
mod tests {
    #[test]
    fn monitor_refresh_caps_the_stream_without_replacing_the_user_limit() {
        use super::{CaptureConfig, CaptureManager, DetectedMode};
        let (_, assigned) = tokio::sync::watch::channel(Vec::new());
        let manager = CaptureManager::new(CaptureConfig { fps: 90, ..Default::default() }, assigned);
        assert_eq!(manager.active_encoder_format().fps, 90);
        for (refresh, expected) in [(120, 90), (30, 30), (60, 60), (0, 90), (120, 90)] {
            manager.mode_tx.send_replace(Some(DetectedMode { width: 1920, height: 1200, refresh }));
            assert_eq!(manager.active_encoder_format().fps, expected);
            assert_eq!(manager.config.fps, 90);
        }
    }

    #[tokio::test]
    async fn encoder_preparation_follows_only_effective_changes() {
        let config = CaptureConfig { fps: 60, ..CaptureConfig::default() };
        let initial_mode = DetectedMode { width: 1920, height: 1080, refresh: 120 };
        let (mode_tx, mode_rx) = watch::channel(Some(initial_mode));
        let (stream_tx, stream_rx) = watch::channel(Some((1920, 1080)));
        let input = EncoderFormat::from_reports(&config, Some(initial_mode), Some((1920, 1080)));
        {
            let mut changed = std::pin::pin!(input.changed(&config, mode_rx.clone(), stream_rx.clone()));
            assert!(futures_util::poll!(&mut changed).is_pending());
            mode_tx.send_replace(Some(DetectedMode { refresh: 90, ..initial_mode }));
            assert!(futures_util::poll!(&mut changed).is_pending());
            stream_tx.send_replace(Some((1280, 720)));
            assert!(futures_util::poll!(&mut changed).is_ready());
        }
        let input = EncoderFormat::from_reports(&config, *mode_rx.borrow(), *stream_rx.borrow());
        let mut changed = std::pin::pin!(input.changed(&config, mode_rx, stream_rx));
        assert!(futures_util::poll!(&mut changed).is_pending());
        mode_tx.send_replace(Some(DetectedMode { refresh: 30, ..initial_mode }));
        assert!(futures_util::poll!(&mut changed).is_ready());
    }

    #[test]
    fn auto_uses_native_for_eight_bit_vaapi_and_x264_when_available() {
        use super::{select_encoder_backend, EncoderBackend, EncoderBackendPreference::*};

        assert_eq!(select_encoder_backend(External, true, "h264_nvenc", false), EncoderBackend::External);
        assert_eq!(select_encoder_backend(Auto, true, "h264_nvenc", false), EncoderBackend::External);
        assert_eq!(select_encoder_backend(Native, false, "h264_nvenc", false), EncoderBackend::External);
        assert_eq!(select_encoder_backend(Native, true, "h264_nvenc", false), EncoderBackend::Native);

        assert_eq!(select_encoder_backend(Auto, true, "hevc_vaapi", false), EncoderBackend::Native);
        assert_eq!(select_encoder_backend(Auto, false, "hevc_vaapi", false), EncoderBackend::External);
        assert_eq!(select_encoder_backend(External, true, "hevc_vaapi", false), EncoderBackend::External);
        assert_eq!(select_encoder_backend(Auto, true, "vaapih264enc", false), EncoderBackend::Native);

        assert_eq!(select_encoder_backend(Auto, true, "hevc_vaapi", true), EncoderBackend::External);
        assert_eq!(select_encoder_backend(Native, true, "hevc_vaapi", true), EncoderBackend::External);
        assert_eq!(select_encoder_backend(Auto, true, "libx264", false), EncoderBackend::Native);
        assert_eq!(select_encoder_backend(Auto, false, "libx264", false), EncoderBackend::External);
        assert_eq!(select_encoder_backend(Auto, true, "libx264", true), EncoderBackend::External);
        assert_eq!(select_encoder_backend(External, true, "libx264", false), EncoderBackend::External);
        assert_eq!(select_encoder_backend(Native, false, "libx264", false), EncoderBackend::External);
        assert_eq!(select_encoder_backend(Native, true, "libx264", false), EncoderBackend::Native);
    }

    #[test]
    fn native_capture_requests_repeats_by_default_and_accepts_an_override() {
        use std::ffi::OsStr;
        use super::capture_repeat_requested;
        assert!(capture_repeat_requested(true, true, None));
        assert!(capture_repeat_requested(true, true, Some(OsStr::new("1"))));
        assert!(!capture_repeat_requested(true, true, Some(OsStr::new("0"))));
        assert!(!capture_repeat_requested(true, true, Some(OsStr::new(""))));
        assert!(!capture_repeat_requested(false, true, Some(OsStr::new("1"))));
        assert!(!capture_repeat_requested(true, false, None));
        assert!(!super::capture_repeat_enabled(true, false, true));
        assert!(!super::capture_repeat_enabled(true, true, false));
        assert!(super::capture_repeat_enabled(true, true, true));
    }

    #[test]
    fn native_and_external_profiles_keep_same_early_still_cadence() {
        let native = super::capture_helper_controls(true, "h264_vaapi", 30, 4_000, (1280, 720));
        let external = super::capture_helper_controls(false, "h264_vaapi", 30, 4_000, (1280, 720));
        assert_eq!(native[1], super::CAPTURE_EARLY_REPEAT_TWO);
        assert_eq!(external[1], native[1]);
        assert_eq!(native[0], 242, "raw-frame metadata remains disabled for native input");
        assert_eq!(external[0], 241, "external tracked path keeps raw-frame metadata");
    }

    #[tokio::test]
    async fn clean_native_task_exit_retries_and_cancellation_does_not_force_fallback() {
        use super::native_task_failed;

        let clean = tokio::spawn(async { Ok::<(), anyhow::Error>(()) }).await;
        assert!(!native_task_failed(&clean));

        let failed = tokio::spawn(async { Err::<(), anyhow::Error>(anyhow::anyhow!("encoder failed")) }).await;
        assert!(native_task_failed(&failed));

        let cancelled = tokio::spawn(std::future::pending::<anyhow::Result<()>>());
        cancelled.abort();
        assert!(!native_task_failed(&cancelled.await));
    }

    #[test]
    fn external_hevc_packetizer_keeps_legacy_parameter_set_requirement() {
        use super::{Codec, H264AnnexBPacketizer};
        let mut external = H264AnnexBPacketizer::new(Codec::Hevc);
        let sps_pps = b"\0\0\0\x01\x42\x01\x80\0\0\0\x01\x44\x01\x80";
        let irap = b"\0\0\0\x01\x26\x01\x80";
        assert!(external.push_frame(sps_pps).is_empty());
        let packets = external.push_frame(irap);
        assert_eq!(packets.len(), 1);
        assert!(packets[0].is_idr);
        assert_eq!(packets[0].codec_config.as_deref(), Some(sps_pps.as_slice()));
    }

    #[tokio::test]
    async fn pending_settled_control_reads_the_revoked_state_after_backpressure() {
        use tokio::io::AsyncReadExt;
        let (control, mut helper) = tokio::net::unix::pipe::pipe().unwrap();
        let (state, mut settled) = tokio::sync::watch::channel(Some(crate::stream::SettledPicture {
            generation: 1, revision: 3, expires_ms: 10,
        }));

        control.writable().await.unwrap();
        let mut queued = 0;
        while let Ok(count) = control.try_write(&[1; 4096]) { queued += count; }
        assert_ne!(queued, 0);
        assert_eq!(super::try_write_settled_control(&control, &mut settled, (2, 4), 1)
            .unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
        state.send_replace(None);

        helper.read_exact(&mut vec![0; queued]).await.unwrap();
        control.writable().await.unwrap();
        super::try_write_settled_control(&control, &mut settled, (2, 4), 1).unwrap();
        assert_eq!(helper.read_u8().await.unwrap(), 0);
        assert_eq!(helper.try_read(&mut [0]).unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    }

    #[test]
    fn vaapi_buffer_gives_text_room_and_preserves_fast_profiles() {
        assert_eq!(super::vaapi_buffer_kbits(4_000, 30), 800);
        assert_eq!(super::vaapi_buffer_kbits(5_000, 30), 800);
        assert_eq!(super::vaapi_buffer_kbits(12_000, 30), 1_000);
        assert_eq!(super::vaapi_buffer_kbits(12_000, 60), 500);
        assert_eq!(super::vaapi_buffer_kbits(12_000, 90), 500);
        assert_eq!(super::vaapi_buffer_kbits(20_000, 60), 666);
        assert_eq!(super::vaapi_buffer_kbits(44_000, 60), 1_466);
        assert_eq!(super::vaapi_buffer_kbits(60_000, 90), 1_333);
    }

    #[test]
    fn vaapi_output_uses_the_matching_avi_codec_and_keeps_avc_profiles() {
        fn option<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
            args.windows(2).find(|pair| pair[0] == name).map(|pair| pair[1].as_str())
        }

        let avc = vaapi_output_args(Codec::H264, 30, 4_000, 16, true, false, false);
        assert_eq!(option(&avc, "-g"), Some("60"));
        assert_eq!(option(&avc, "-bufsize"), Some("800k"));
        assert_eq!(option(&avc, "-tag:v"), None);
        assert_eq!(option(&avc, "-low_power"), None);

        let hevc = vaapi_output_args(Codec::Hevc, 120, 44_000, 16, true, false, true);
        assert_eq!(option(&hevc, "-tag:v"), Some("HEVC"));
        assert_eq!(option(&hevc, "-profile:v"), Some("main"));
        assert_eq!(option(&hevc, "-tier"), Some("high"));
        assert_eq!(option(&hevc, "-low_power"), Some("1"));
        assert_eq!(option(&hevc, "-async_depth"), Some("1"));
        assert_eq!(option(&hevc, "-bf"), Some("0"));
        assert_eq!(option(&hevc, "-g"), Some("120"));

        let main10 = vaapi_output_args(Codec::Hevc, 60, 12_000, 16, false, true, false);
        assert_eq!(option(&main10, "-profile:v"), Some("main10"));
        assert_eq!(option(&main10, "-tier"), None);
        assert_eq!(option(&main10, "-low_power"), None);
        assert_eq!(option(&main10, "-async_depth"), None);
    }

    #[test]
    fn constrained_x264_uses_the_measured_closed_gop_profile() {
        assert_eq!(
            x264_output_args(30, 4_000, 16, (1920, 1200)),
            [
                "-preset", "veryfast", "-tune", "zerolatency", "-crf", "16",
                "-maxrate", "4000k", "-bufsize", "600k", "-g", "60",
                "-x264-params", "scenecut=0:repeat-headers=1:ref=1", "-threads", "2", "-bf", "0",
                "-aq-mode", "autovariance-biased",
            ]
        );
        assert_eq!(
            x264_output_args(60, 12_000, 22, (1920, 1200)),
            [
                "-preset", "ultrafast", "-tune", "zerolatency", "-crf", "22",
                "-maxrate", "12000k", "-bufsize", "400k", "-g", "60",
                "-x264-params", "scenecut=0",
            ]
        );
        assert_eq!(
            x264_output_args(30, 5_000, 16, (1920, 1200)),
            [
                "-preset", "superfast", "-tune", "zerolatency", "-crf", "16",
                "-maxrate", "5000k", "-bufsize", "550k", "-g", "60",
                "-x264-params", "scenecut=0:repeat-headers=1:ref=1", "-threads", "2", "-bf", "0",
            ]
        );
        for (fps, bitrate, quality, size) in [
            (30, 4_000, 16, (1920, 1080)),
            (29, 4_000, 16, (1920, 1200)),
            (30, 3_999, 16, (1920, 1200)),
            (30, 4_000, 17, (1920, 1200)),
        ] {
            assert!(!x264_output_args(fps, bitrate, quality, size).iter().any(|arg| arg == "-aq-mode"));
        }
        for (fps, rate, eligible) in [(30, 4_000, true), (31, 4_000, false), (30, 5_000, true), (30, 5_001, false)] {
            assert_eq!(low_rate_x264("libx264", fps, rate), eligible);
            assert_eq!(track_raw_revision("libx264", fps, rate), eligible);
            assert_eq!(cached_keyframe_encoder("libx264", fps, rate).is_some(), eligible);
        }
        assert!(!low_rate_x264("h264_vaapi", 30, 4_000));
        assert_eq!(cached_keyframe_encoder("h264_vaapi", 60, 44_000), Some("VAAPI"));
        for (fps, bitrate, repeats) in [
            (30, 3_999, 0), (30, 4_000, 1), (30, 4_001, 1),
            (30, 5_000, 1), (30, 5_001, 0), (31, 5_000, 0),
        ] {
            assert_eq!(early_still_repeats("libx264", fps, bitrate, (1920, 1200)), repeats);
        }
    }

    #[test]
    fn two_still_successors_require_the_measured_vaapi_profile() {
        for (encoder, fps, bitrate, size, repeats) in [
            ("h264_vaapi", 60, 4_000, (1280, 720), 2),
            ("vaapih264enc", 30, 4_000, (1024, 600), 2),
            ("h264_vaapi", 29, 4_000, (1280, 720), 0),
            ("h264_vaapi", 61, 4_000, (1280, 720), 0),
            ("h264_vaapi", 60, 3_999, (1280, 720), 0),
            ("h264_vaapi", 60, 4_001, (1280, 720), 0),
            ("h264_vaapi", 60, 4_000, (1281, 720), 0),
            ("h264_vaapi", 60, 4_000, (1280, 721), 0),
            ("h264_vaapi", 60, 4_000, (0, 0), 0),
            ("hevc_vaapi", 60, 4_000, (1280, 720), 0),
            ("libx264", 30, 4_000, (1280, 720), 1),
        ] {
            assert_eq!(early_still_repeats(encoder, fps, bitrate, size), repeats);
        }
    }

    #[test]
    fn failure_after_a_successful_hevc_probe_only_disables_the_current_mode() {
        let config = CaptureConfig { fps: 120, bitrate: 44_000, ..CaptureConfig::default() };
        let tested = VaapiMode::for_capture((1920, 1200), &config);
        let different = VaapiMode::for_capture((1280, 800), &config);
        let mut cached = Some((tested, true));
        assert!(!different.reject_low_power(&mut cached));
        assert!(tested.reject_low_power(&mut cached));
        assert!(!tested.reject_low_power(&mut cached));
        assert!(cached.is_some_and(|(mode, passed)| mode == tested && !passed));
    }

    #[tokio::test]
    async fn fast_x264_delivers_the_first_raw_fifo_frame_without_waiting_for_more() -> Result<()> {
        if !crate::preview::x264_available().await {
            return Ok(());
        }
        let config = CaptureConfig {
            encoder: "libx264".into(), fps: 90, bitrate: 60_000, quality: 22,
            ..CaptureConfig::default()
        };
        let size = (320, 240);
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("capture.fifo");
        let fifo = path.to_str().context("test FIFO path")?;
        CaptureManager::ensure_fifo(fifo)?;
        let mut writer = tokio::net::unix::pipe::OpenOptions::new()
            .read_write(true).open_sender(&path)?;
        let mut child = CaptureManager::external_encoder_command(&config, size, fifo.into(), &mut None, false)
            .await?.spawn()?;
        let mut stdout = child.stdout.take().context("missing encoder stdout")?;

        let luma_bytes = (size.0 * size.1) as usize;
        let mut frame = vec![128; luma_bytes * 3 / 2];
        frame[..luma_bytes].fill(64);
        tokio::time::timeout(Duration::from_secs(3), async {
            writer.write_all(&frame).await?;
            writer.flush().await?;
            let mut avi = crate::avi::AviDemuxer::default();
            let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
            let mut buf = [0; 8192];
            loop {
                let count = stdout.read(&mut buf).await?;
                anyhow::ensure!(count != 0, "encoder exited before the first FIFO frame");
                for chunk in avi.push(&buf[..count])? {
                    let packets = packetizer.push_frame(chunk);
                    if let Some(first) = packets.first() {
                        assert!(first.is_idr && first.codec_config.is_some());
                        return Ok::<(), anyhow::Error>(());
                    }
                }
            }
        }).await.context("first raw FIFO frame was not delivered")??;
        // The first IDR proves FFmpeg has finished exec; the open FIFO keeps it alive.
        let cmdline = std::fs::read(format!("/proc/{}/cmdline", child.id().context("missing encoder PID")?))?;
        assert!(cmdline.split(|byte| *byte == 0).any(|arg| arg == b"-nostats"),
            "external encoders must disable periodic console progress");
        child.kill().await?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires FFmpeg and a VAAPI HEVC encoder"]
    async fn hevc_vaapi_publishes_all_frames_and_initial_parameter_sets() -> Result<()> {
        use std::io::Write;

        let config = CaptureConfig {
            encoder: "hevc_vaapi".into(), fps: 120, bitrate: 44_000, quality: 16,
            width: 1920, height: 1200, ..CaptureConfig::default()
        };
        let size = (config.width, config.height);
        let mode = VaapiMode::for_capture(size, &config);
        let luma_bytes = (size.0 * size.1) as usize;
        let mut frame = vec![128; luma_bytes * 3 / 2];
        let mut raw = tempfile::NamedTempFile::new()?;
        for index in 0..8 {
            frame[..luma_bytes].fill(32 + index * 8);
            raw.write_all(&frame)?;
        }

        // Check the probed path as well as a device whose driver rejected it.
        for mut low_power in [None, Some((mode, false))] {
            let mut child = CaptureManager::external_encoder_command(
                &config, size, raw.path().display().to_string(), &mut low_power, false,
            ).await?.spawn()?;
            let stdout = child.stdout.take().context("missing encoder stdout")?;
            let (tx, mut rx) = broadcast::channel(16);
            let sessions = Arc::new(crate::stream::VideoSessions::default());
            let ready = Arc::new(AtomicBool::new(false));
            tokio::time::timeout(Duration::from_secs(10), CaptureManager::read_loop(
                stdout, tx, sessions, crate::latency::LatencyTracker::new(0), Codec::Hevc, 0, Some("VAAPI"),
                ready.clone(), None::<(tokio::process::ChildStderr, _)>,
            )).await??;
            assert!(child.wait().await?.success());
            assert!(ready.load(Ordering::Acquire));
            let first = rx.try_recv()?;
            assert!(first.is_idr && first.codec_config.is_some());
            for _ in 1..8 {
                rx.try_recv()?;
            }
            assert!(matches!(rx.try_recv(), Err(broadcast::error::TryRecvError::Closed)));
            println!("HEVC encoded 8/8 frames, low-power mode={}", low_power.is_some_and(|(_, supported)| supported));
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires FFmpeg mux statistics and a VAAPI AVC encoder"]
    async fn low_rate_vaapi_pairs_complete_packets_with_native_revisions() -> Result<()> {
        check_capture_revisions("h264_vaapi", 30, 4_000).await
    }

    #[tokio::test]
    #[ignore = "requires FFmpeg mux statistics and VAAPI AVC and HEVC encoders"]
    async fn high_rate_vaapi_pairs_complete_packets_with_native_revisions() -> Result<()> {
        check_capture_revisions("h264_vaapi", 60, 44_000).await?;
        check_capture_revisions("hevc_vaapi", 120, 12_000).await?;
        check_capture_revisions("hevc_vaapi", 120, 60_000).await
    }

    #[tokio::test]
    async fn mux_notes_keep_partial_lines_across_video_reads_and_recover_from_invalid_utf8() -> Result<()> {
        for invalid_utf8 in [false, true] {
            let (stderr, mut notes) = tokio::io::duplex(128);
            let (stdout, mut video) = tokio::io::duplex(128);
            let raw = SharedRawRevisions::default();
            for record in ["1 12 0 7", "1 12 1 8", "1 12 2 9"] {
                raw.lock().unwrap().record(record);
            }
            let revisions = OutputFrameRevisions::new(raw, (1, 12), 30);
            let (tx, mut rx) = broadcast::channel(8);
            let run = CaptureManager::read_loop(
                stdout, tx, Arc::new(crate::stream::VideoSessions::default()),
                crate::latency::LatencyTracker::new(0), Codec::H264, 0, None,
                Arc::new(AtomicBool::new(false)), Some((stderr, Some(revisions))),
            );
            tokio::pin!(run);

            // A ready AVI header interrupts the first read of this mux note.
            notes.write_all(b"driver progress\rUSCREEN_SLOT 0 0 ").await?;
            video.write_all(b"LIST\0\0\0\0movi").await?;
            assert!(futures_util::poll!(&mut run).is_pending());
            assert!(rx.is_empty());

            let avi_frame = b"00dc\x06\0\0\0\0\0\0\x01\x61\x80";
            notes.write_all(b"0 0 1/30\r\n").await?;
            video.write_all(avi_frame).await?;
            assert!(futures_util::poll!(&mut run).is_pending());
            assert_eq!(rx.try_recv()?.raw_revision, Some(7));

            if invalid_utf8 {
                notes.write_all(b"driver error \xff\n").await?;
            }
            // Preserve the last unterminated line when stderr reaches EOF.
            notes.write_all(b"USCREEN_SLOT 1 1 1 1 1/30").await?;
            assert!(futures_util::poll!(&mut run).is_pending());
            drop(notes);
            video.write_all(avi_frame).await?;
            assert!(futures_util::poll!(&mut run).is_pending());
            assert_eq!(rx.try_recv()?.raw_revision, (!invalid_utf8).then_some(8));

            // AVI frames are still sent after the logging pipe closes.
            video.write_all(avi_frame).await?;
            assert!(futures_util::poll!(&mut run).is_pending());
            assert_eq!(rx.try_recv()?.raw_revision, None);
            drop(video);
            run.await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn low_rate_x264_pairs_complete_packets_with_native_revisions() -> Result<()> {
        if !crate::frame_revision::mux_stats_supported().await || !crate::preview::x264_available().await {
            return Ok(());
        }
        check_capture_revisions("libx264", 30, 4_000).await
    }

    async fn check_capture_revisions(encoder: &str, fps: u32, bitrate: u32) -> Result<()> {
        use std::io::Write;

        assert!(crate::frame_revision::mux_stats_supported().await);
        assert!(track_raw_revision(encoder, fps, bitrate));
        let config = CaptureConfig {
            encoder: encoder.into(), fps, bitrate, quality: 16,
            width: 1920, height: 1200, ..CaptureConfig::default()
        };
        let size = (config.width, config.height);
        let luma_bytes = (size.0 * size.1) as usize;
        let mut frame = vec![128; luma_bytes * 3 / 2];
        let mut input = tempfile::NamedTempFile::new()?;
        let raw_revisions = SharedRawRevisions::default();
        let expected = [0, 7, 7, 8, 8, 8];
        for (ordinal, revision) in expected.into_iter().enumerate() {
            frame[..luma_bytes].fill(32 + revision);
            input.write_all(&frame)?;
            raw_revisions.lock().unwrap().record(&format!("1 12 {ordinal} {revision}"));
        }

        let mut child = CaptureManager::external_encoder_command(
            &config, size, input.path().display().to_string(), &mut None, true,
        ).await?.spawn()?;
        let stdout = child.stdout.take().context("missing encoder stdout")?;
        let stderr = child.stderr.take().context("missing encoder stderr")?;
        let revisions = OutputFrameRevisions::new(raw_revisions, (1, 12), config.fps);
        let (tx, mut rx) = broadcast::channel(16);
        let ready = Arc::new(AtomicBool::new(false));
        let cached_keyframe = cached_keyframe_encoder(encoder, config.fps, config.bitrate);
        tokio::time::timeout(Duration::from_secs(10), CaptureManager::read_loop(
            stdout, tx, Arc::new(crate::stream::VideoSessions::default()),
            crate::latency::LatencyTracker::new(0), Codec::from_encoder(encoder), 0, cached_keyframe,
            ready.clone(), Some((stderr, Some(revisions))),
        )).await??;
        assert!(child.wait().await?.success());
        assert!(ready.load(Ordering::Acquire));
        let first = rx.try_recv()?;
        assert!(first.is_idr && first.codec_config.is_some());
        let mut actual = vec![first.raw_revision];
        while let Ok(packet) = rx.try_recv() {
            actual.push(packet.raw_revision);
        }
        assert_eq!(actual, expected.map(|value| (value != 0).then_some(u64::from(value))));
        Ok(())
    }

    use super::*;

    fn nal(nal_type: u8, payload: &[u8]) -> Vec<u8> {
        let mut data = vec![0, 0, 0, 1, nal_type];
        data.extend_from_slice(payload);
        data
    }

    /// HEVC NAL: two-byte header, type in bits 1..6 of the first byte.
    fn hevc_nal(nal_type: u8, payload: &[u8]) -> Vec<u8> {
        let mut data = vec![0, 0, 0, 1, nal_type << 1, 1];
        data.extend_from_slice(payload);
        data
    }

    /// A slice NAL whose first payload bit is `first_slice_segment_in_pic_flag`.
    fn hevc_slice(nal_type: u8, first_in_pic: bool) -> Vec<u8> {
        hevc_nal(nal_type, &[if first_in_pic { 0x80 } else { 0x00 }, 0x00])
    }

    #[test]
    fn hevc_parameter_sets_and_keyframes_are_recognised() {
        let mut incomplete = H264AnnexBPacketizer::new(Codec::Hevc);
        let parameters = [hevc_nal(HEVC_NAL_VPS, &[1, 2]), hevc_nal(HEVC_NAL_SPS, &[3, 4])].concat();
        assert!(incomplete.push_frame(&parameters).is_empty());
        assert!(
            incomplete.codec_config().is_none(),
            "config is not complete without a PPS"
        );

        let mut p = H264AnnexBPacketizer::new(Codec::Hevc);
        let mut data = Vec::new();
        // VPS, SPS and PPS all belong to the decoder configuration.
        data.extend_from_slice(&hevc_nal(HEVC_NAL_VPS, &[1, 2]));
        data.extend_from_slice(&hevc_nal(HEVC_NAL_SPS, &[3, 4]));
        data.extend_from_slice(&hevc_nal(HEVC_NAL_PPS, &[5, 6]));
        data.extend_from_slice(&hevc_slice(19, true)); // IDR_W_RADL
        let out = p.push_frame(&data);
        assert!(p.codec_config().is_some(), "VPS+SPS+PPS should complete it");
        assert_eq!(out.len(), 1);
        assert!(out[0].is_idr, "IDR_W_RADL must be marked as a keyframe");
    }

    #[test]
    fn hevc_cra_counts_as_a_join_point() {
        // A decoder may start at any IRAP picture, not only an IDR. Treating
        // CRA as an ordinary frame would leave a joining client waiting for a
        // keyframe the encoder never sends.
        let mut p = H264AnnexBPacketizer::new(Codec::Hevc);
        let out = p.push_frame(&hevc_slice(21, true)); // CRA_NUT
        assert_eq!(out.len(), 1);
        assert!(out[0].is_idr, "CRA is a valid random access point");
    }

    #[test]
    fn hevc_splits_pictures_on_the_first_slice_flag() {
        let mut p = H264AnnexBPacketizer::new(Codec::Hevc);
        let mut data = Vec::new();
        data.extend_from_slice(&hevc_slice(1, true)); // picture 1 starts
        data.extend_from_slice(&hevc_slice(1, false)); // ...continues
        data.extend_from_slice(&hevc_slice(1, true)); // picture 2 starts
        let out = p.push_frame(&data);
        assert_eq!(out.len(), 2, "two pictures, not three slices");
    }

    #[test]
    fn evdi_problem_reports_a_missing_module() {
        let dir = std::env::temp_dir().join("uscreen-test-evdi-absent");
        let _ = std::fs::remove_dir_all(&dir);
        let msg = evdi_setup_problem_in(&dir).expect("absent module is a problem");
        assert!(msg.contains("not loaded"), "got: {msg}");
    }

    #[test]
    fn evdi_problem_reports_a_module_with_no_devices() {
        // The state the Arch report landed in: module resident, count 0, and
        // /sys/devices/evdi/add writable only by root.
        let dir = std::env::temp_dir().join("uscreen-test-evdi-empty");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("count"), "0\n").unwrap();
        let msg = evdi_setup_problem_in(&dir).expect("no devices is a problem");
        assert!(msg.contains("initial_device_count"), "got: {msg}");
        assert!(msg.contains("modprobe -r evdi"), "must give the reload, got: {msg}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn evdi_problem_stays_quiet_when_a_device_exists() {
        let dir = std::env::temp_dir().join("uscreen-test-evdi-ok");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("count"), "1\n").unwrap();
        assert!(
            evdi_setup_problem_in(&dir).is_none(),
            "a working setup must not be blamed for an unrelated failure"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn codec_is_picked_from_the_encoder_name() {
        assert_eq!(Codec::from_encoder("h264_nvenc"), Codec::H264);
        assert_eq!(Codec::from_encoder("libx264"), Codec::H264);
        assert_eq!(Codec::from_encoder("hevc_nvenc"), Codec::Hevc);
        assert_eq!(Codec::from_encoder("hevc_vaapi"), Codec::Hevc);
    }

    #[test]
    fn annex_b_scanner_keeps_short_and_long_prefix_boundaries() {
        let payload = b"\xff\0\0\0\0\x01\x67\0\0\x01\x68\0\0\0\x01";
        assert_eq!(
            CaptureManager::find_start_codes(payload).collect::<Vec<_>>(),
            [2, 7, 11]
        );
        let short_tail = b"\0\0\x01\x65\0\0\x01";
        assert_eq!(CaptureManager::find_start_codes(short_tail).collect::<Vec<_>>(), [0]);
    }

    #[test]
    fn packetizer_releases_each_frame_without_waiting_for_the_next() {
        let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
        let idr = [nal(NAL_TYPE_SPS, &[1]), nal(NAL_TYPE_PPS, &[2]), nal(NAL_TYPE_IDR, &[0x80])].concat();

        let first = packetizer.push_frame(&idr);
        assert_eq!(first.len(), 1);
        assert!(!first.spilled());
        assert!(first[0].is_idr);

        let second = packetizer.push_frame(&nal(NAL_TYPE_NON_IDR, &[0x80]));
        assert_eq!(second.len(), 1);
        assert!(!second[0].is_idr);
    }

    #[test]
    fn direct_avc_packetizer_keeps_config_and_slice_boundaries() {
        let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
        let config = [nal(NAL_TYPE_SPS, &[1]), nal(NAL_TYPE_PPS, &[2])].concat();
        assert!(packetizer.push_direct_frame(&config).is_empty());

        let mut idr = nal(NAL_TYPE_IDR, &[0x80]);
        idr.extend(nal(NAL_TYPE_IDR, &[0x40; 128])); // first_mb_in_slice = 1
        let next = nal(NAL_TYPE_NON_IDR, &[0x80]);
        let packets = packetizer.push_direct_frame(&[idr.clone(), next.clone()].concat());
        assert_eq!(packets.len(), 2);
        assert!(packets[0].is_idr);
        assert_eq!(packets[0].codec_config.as_deref(), Some(config.as_slice()));
        assert_eq!(packets[0].data.as_ref(), [config, idr].concat());
        assert!(!packets[1].is_idr);
        assert_eq!(packets[1].data.as_ref(), next);
    }

    #[test]
    fn configured_keyframe_reuses_the_assembled_picture_allocation() {
        for (codec, parameters, prefix, slices) in [
            (
                Codec::H264,
                vec![nal(NAL_TYPE_SPS, &[1]), nal(NAL_TYPE_PPS, &[2])],
                vec![nal(NAL_TYPE_AUD, &[0x10]), nal(6, &[3])],
                vec![nal(NAL_TYPE_IDR, &[0x80; 8192]), nal(NAL_TYPE_IDR, &[0x40; 8192])],
            ),
            (
                Codec::Hevc,
                vec![hevc_nal(HEVC_NAL_VPS, &[1]), hevc_nal(HEVC_NAL_SPS, &[2]), hevc_nal(HEVC_NAL_PPS, &[3])],
                vec![hevc_nal(HEVC_NAL_AUD, &[0x10]), hevc_nal(39, &[4])],
                vec![hevc_nal(19, &[0x80; 8192]), hevc_nal(19, &[0x40; 8192])],
            ),
        ] {
            let mut packetizer = H264AnnexBPacketizer::new(codec);
            assert!(packetizer.push_frame(&parameters.concat()).is_empty());
            let mut out = VideoPacketList::new();
            let mut capacity = Some(prefix.iter().chain(&slices).map(Vec::len).sum());
            for nal in prefix.iter().chain(&slices) {
                packetizer.process_nal(nal, &mut out, &mut capacity);
            }
            assert!(out.is_empty());
            let allocation = packetizer.pending_access_unit.as_ptr();
            let packet = packetizer.take_pending_access_unit().unwrap();
            assert!(packet.is_idr);
            let config = parameters.concat();
            assert_eq!(packet.codec_config.as_deref(), Some(config.as_slice()));
            let expected = [config, prefix.concat(), slices.concat()].concat();
            assert_eq!(packet.data.as_ref(), expected);
            assert_eq!(packet.data.as_ptr(), allocation, "copying the completed keyframe changes its allocation");
        }
    }

    #[cfg(feature = "inproc-encoder")]
    #[test]
    fn native_capacity_hint_preserves_avc_and_hevc_picture_boundaries() {
        for (codec, parameters, slices, next) in [
            (
                Codec::H264,
                vec![nal(NAL_TYPE_SPS, &[1]), nal(NAL_TYPE_PPS, &[2])],
                vec![nal(NAL_TYPE_IDR, &[0x80; 8192]), nal(NAL_TYPE_IDR, &[0x40; 8192])],
                nal(NAL_TYPE_NON_IDR, &[0x80]),
            ),
            (
                Codec::Hevc,
                vec![hevc_nal(HEVC_NAL_VPS, &[1]), hevc_nal(HEVC_NAL_SPS, &[2]), hevc_nal(HEVC_NAL_PPS, &[3])],
                vec![hevc_nal(19, &[0x80; 8192]), hevc_nal(19, &[0x40; 8192])],
                hevc_slice(1, true),
            ),
        ] {
            let config = parameters.concat();
            let picture = slices.concat();
            let mut packetizer = H264AnnexBPacketizer::new_native(codec);
            assert!(packetizer.push_native_frame(&config).is_empty());
            let packets = packetizer.push_native_frame(&[picture.clone(), next.clone()].concat());
            assert_eq!(packets.len(), 2);
            assert!(packets[0].is_idr);
            assert_eq!(packets[0].codec_config.as_deref(), Some(config.as_slice()));
            assert_eq!(packets[0].data.as_ref(), [config, picture].concat());
            assert!(!packets[1].is_idr);
            assert_eq!(packets[1].data.as_ref(), next);
        }
    }

    #[test]
    fn avc_capacity_hint_does_not_reserve_for_a_larger_following_picture() {
        let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
        let first = nal(NAL_TYPE_NON_IDR, &[0x80; 16]);
        let next = nal(NAL_TYPE_NON_IDR, &vec![0x80; 1 << 20]);
        let mut hint = Some(first.len() + next.len());
        let mut packets = VideoPacketList::new();
        packetizer.process_nal(&first, &mut packets, &mut hint);
        assert!(hint.is_none());
        assert!(packetizer.pending_access_unit.capacity() <= 2 * first.len());

        packetizer.process_nal(&next, &mut packets, &mut hint);
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0].data.as_ref(), first);
        assert_eq!(packetizer.take_pending_access_unit().unwrap().data.as_ref(), next);
    }

    #[test]
    fn packetizer_handles_start_code_split_across_reads() {
        let mut avi = crate::avi::AviDemuxer::default();
        let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
        let mut chunk = b"LIST\0\0\0\0movi00dc\x06\0\0\0".to_vec();
        let idr = nal(NAL_TYPE_IDR, &[0x80]);
        chunk.extend_from_slice(&idr[..2]);
        assert!(avi.push(&chunk).unwrap().next().is_none());
        let mut frames = avi.push(&idr[2..]).unwrap();
        let frame = frames.next().unwrap();
        assert_eq!(frame, idr.as_slice());
        assert!(frames.next().is_none());
        let out = packetizer.push_frame(frame);
        assert_eq!(out.len(), 1);
        // No SPS/PPS seen, so IDR is emitted as-is
        assert_eq!(&out[0].data[..], &idr);
    }

    #[test]
    fn packetizer_splits_multiple_access_units_in_one_buffer() {
        let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
        let mut data = nal(NAL_TYPE_AUD, &[0x10]);
        data.extend_from_slice(&nal(NAL_TYPE_IDR, &[0x80]));
        data.extend_from_slice(&nal(NAL_TYPE_AUD, &[0x10]));
        data.extend_from_slice(&nal(NAL_TYPE_NON_IDR, &[0x80]));

        let out = packetizer.push_frame(&data);
        assert_eq!(out.len(), 2);
        assert!(out.spilled());
        // No SPS/PPS seen, so IDR AU emitted as-is
        assert_eq!(
            &out[0].data[..],
            &[
                0,
                0,
                0,
                1,
                NAL_TYPE_AUD,
                0x10,
                0,
                0,
                0,
                1,
                NAL_TYPE_IDR,
                0x80
            ]
        );

        assert_eq!(
            &out[1].data[..],
            &[
                0,
                0,
                0,
                1,
                NAL_TYPE_AUD,
                0x10,
                0,
                0,
                0,
                1,
                NAL_TYPE_NON_IDR,
                0x80
            ]
        );
    }

    #[test]
    fn packetizer_prepends_sps_pps_to_idr() {
        let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
        let mut data = nal(NAL_TYPE_SPS, &[0x64, 0x00]);
        data.extend_from_slice(&nal(NAL_TYPE_PPS, &[0xac]));
        data.extend_from_slice(&nal(NAL_TYPE_IDR, &[0x80]));

        let out = packetizer.push_frame(&data);
        assert_eq!(out.len(), 1);
        let config = out[0].codec_config.as_ref().expect("codec config");
        assert_eq!(
            &config[..],
            &[
                0,
                0,
                0,
                1,
                NAL_TYPE_SPS,
                0x64,
                0x00,
                0,
                0,
                0,
                1,
                NAL_TYPE_PPS,
                0xac
            ]
        );

        // IDR frame should now have SPS+PPS prepended
        assert_eq!(
            &out[0].data[..],
            &[
                // SPS
                0, 0, 0, 1, NAL_TYPE_SPS, 0x64, 0x00,
                // PPS
                0, 0, 0, 1, NAL_TYPE_PPS, 0xac,
                // IDR
                0, 0, 0, 1, NAL_TYPE_IDR, 0x80
            ]
        );
    }

    #[test]
    fn repeated_parameter_sets_do_not_grow_or_leak_into_a_new_encoder() {
        let mut first = H264AnnexBPacketizer::new(Codec::H264);
        let sps = nal(NAL_TYPE_SPS, &[1]);
        let pps = nal(NAL_TYPE_PPS, &[2]);
        let idr = nal(NAL_TYPE_IDR, &[0x80]);
        let config = [&sps[..], &pps[..]].concat();
        let access_unit = [&sps[..], &pps[..], &idr[..]].concat();
        for _ in 0..10 {
            let packets = first.push_frame(&access_unit);
            assert_eq!(&packets[0].data[..], &access_unit);
            assert_eq!(&packets[0].codec_config.as_ref().unwrap()[..], &config);
        }
        let mut next = H264AnnexBPacketizer::new(Codec::H264);
        let packets = next.push_frame(&idr);
        assert!(packets[0].is_idr);
        assert!(packets[0].codec_config.is_none());
    }

    #[test]
    fn identical_parameter_sets_keep_one_configuration_until_a_parameter_changes() {
        for (codec, parameters, replacement_pps, keyframe) in [
            (
                Codec::H264,
                vec![nal(NAL_TYPE_SPS, &[1]), nal(NAL_TYPE_PPS, &[2])],
                nal(NAL_TYPE_PPS, &[3]),
                nal(NAL_TYPE_IDR, &[0x80]),
            ),
            (
                Codec::Hevc,
                vec![hevc_nal(HEVC_NAL_VPS, &[1]), hevc_nal(HEVC_NAL_SPS, &[2]), hevc_nal(HEVC_NAL_PPS, &[3])],
                hevc_nal(HEVC_NAL_PPS, &[4]),
                hevc_slice(19, true),
            ),
        ] {
            let mut packetizer = H264AnnexBPacketizer::new(codec);
            let config = parameters.concat();
            let original = [config.as_slice(), keyframe.as_slice()].concat();
            let first = packetizer.push_frame(&original).pop().unwrap();
            let repeated = packetizer.push_frame(&original).pop().unwrap();
            let first_config = first.codec_config.as_ref().unwrap();
            assert_eq!(repeated.codec_config.as_ref().unwrap().as_ptr(), first_config.as_ptr(),
                "repeating the same parameters must reuse the config allocation");
            assert_eq!(repeated.data, first.data);

            let changed = packetizer.push_frame(&[replacement_pps.as_slice(), keyframe.as_slice()].concat()).pop().unwrap();
            let updated_config = [parameters[..parameters.len() - 1].concat(), replacement_pps].concat();
            assert_eq!(changed.codec_config.as_deref(), Some(updated_config.as_slice()));
            assert_eq!(changed.data.as_ref(), [updated_config, keyframe].concat());
            assert_eq!(first_config.as_ref(), config);
            assert_eq!(first.data.as_ref(), original);
        }
    }

    #[test]
    fn packetizer_does_not_join_bytes_across_avi_payloads() {
        let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
        let idr = nal(NAL_TYPE_IDR, &[0x80, 0x11, 0x22]);
        assert!(packetizer.push_frame(&idr[..2]).is_empty());
        assert!(packetizer.push_frame(&idr[2..]).is_empty());

        let out = packetizer.push_frame(&idr);
        assert_eq!(out.len(), 1);
        assert_eq!(&out[0].data[..], &idr);
    }
}
