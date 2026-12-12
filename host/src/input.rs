use crate::capture::EncoderSettings;
use crate::config::MirrorSourceId;
use crate::admission::{self, Admission};
use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::net::SocketAddr;
use std::os::unix::io::AsRawFd;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_tungstenite::{
    accept_hdr_async_with_config,
    tungstenite::{handshake::server::{Request, Response}, protocol::WebSocketConfig},
    WebSocketStream,
};
use crate::tablet_media::{MediaKind, MediaSessions, SpeakerRoute};
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};

mod external;
pub(crate) mod handover;

// Linux input event constants
const EV_SYN: u16 = 0x00;
const EV_KEY: u16 = 0x01;
const EV_REL: u16 = 0x02;
const EV_ABS: u16 = 0x03;

const SYN_REPORT: u16 = 0x00;
type InputRecord = (u16, u16, i32);
const SYN_REPORT_EVENT: InputRecord = (EV_SYN, SYN_REPORT, 0);

const BTN_TOUCH: u16 = 0x14a;
const BTN_TOOL_FINGER: u16 = 0x145;
const BTN_TOOL_PEN: u16 = 0x140;
const BTN_TOOL_RUBBER: u16 = 0x141;

const ABS_X: u16 = 0x00;
const ABS_Y: u16 = 0x01;
const ABS_PRESSURE: u16 = 0x18;
const ABS_MT_SLOT: u16 = 0x2f;
const ABS_MT_POSITION_X: u16 = 0x35;
const ABS_MT_POSITION_Y: u16 = 0x36;
const ABS_MT_TRACKING_ID: u16 = 0x39;
const ABS_MT_PRESSURE: u16 = 0x3a;
const TOUCH_SLOT_COUNT: i32 = 10;
const ABS_TILT_X: u16 = 0x1a;
const ABS_TILT_Y: u16 = 0x1b;

const BTN_STYLUS: u16 = 0x14b;
const BTN_LEFT: u16 = 0x110;
const BTN_RIGHT: u16 = 0x111;
const BTN_MIDDLE: u16 = 0x112;

const REL_X: u16 = 0x00;
const REL_Y: u16 = 0x01;
const REL_HWHEEL: u16 = 0x06;
const REL_WHEEL: u16 = 0x08;
const REL_WHEEL_HI_RES: u16 = 0x0b;
const REL_HWHEEL_HI_RES: u16 = 0x0c;

// uinput ioctl constants (modern UI_DEV_SETUP/UI_ABS_SETUP API — the legacy
// uinput_user_dev write() API cannot declare axis resolution, which makes
// libinput reject the device: "missing tablet capabilities ... resolution")
const UI_SET_EVBIT: libc::c_ulong = 0x40045564;
const UI_SET_KEYBIT: libc::c_ulong = 0x40045565;
const UI_SET_RELBIT: libc::c_ulong = 0x40045566;
const UI_SET_ABSBIT: libc::c_ulong = 0x40045567;
const UI_SET_PROPBIT: libc::c_ulong = 0x4004556e;
const UI_DEV_SETUP: libc::c_ulong = 0x405c5503;
const UI_ABS_SETUP: libc::c_ulong = 0x401c5504;
const UI_DEV_CREATE: libc::c_ulong = 0x5501;
const UI_DEV_DESTROY: libc::c_ulong = 0x5502;

const BUS_VIRTUAL: u16 = 0x06;
const INPUT_PROP_DIRECT: i32 = 0x01;

/// Coordinates are injected in a fixed 0..65535 space — the compositor maps
/// the device onto the output, so the virtual display resolution can change
/// at runtime without recreating uinput devices.
const COORD_MAX: i32 = 65535;

/// Identity of the virtual input devices. These must stay stable: KDE keys the
/// device→output association in kcminputrc on vendor/product/name, so changing
/// any of them silently orphans the mapping written by `map_devices_to_output`.
const UINPUT_VENDOR: u16 = 0x4553;
const PRODUCT_TOUCH: u16 = 0x0001;
const PRODUCT_PEN: u16 = 0x0002;
const PRODUCT_POINTER: u16 = 0x0003;
const PRODUCT_TOUCHPAD: u16 = 0x0004;
const TOUCH_DEVICE_NAME: &str = "UScreen Touch";
const PEN_DEVICE_NAME: &str = "UScreen Pen";
const POINTER_DEVICE_NAME: &str = "UScreen Pointer";
const TOUCHPAD_DEVICE_NAME: &str = "UScreen Touchpad";

/// Device names and product ids for the N-th tablet. The first keeps the
/// original names and ids so existing KWin input mappings stay valid; every
/// further one gets a numbered name and its own product range, since KWin
/// keys its per-device settings on vendor/product/name.
#[derive(Clone, Debug)]
pub struct DeviceIdentity {
    pub touch: String,
    pub pen: String,
    pub pointer: String,
    pub touchpad: String,
    pub product_touch: u16,
    pub product_pen: u16,
    pub product_pointer: u16,
    pub product_touchpad: u16,
    /// How many of the three devices exist: 2 when pointer_handoff is off.
    pub device_count: usize,
}

impl DeviceIdentity {
    pub fn for_instance(instance: u32) -> Self {
        let suffix = if instance == 0 { String::new() } else { format!(" {}", instance + 1) };
        let base = (instance as u16) * 16;
        Self {
            touch: format!("{}{}", TOUCH_DEVICE_NAME, suffix),
            pen: format!("{}{}", PEN_DEVICE_NAME, suffix),
            pointer: format!("{}{}", POINTER_DEVICE_NAME, suffix),
            touchpad: format!("{}{}", TOUCHPAD_DEVICE_NAME, suffix),
            product_touch: PRODUCT_TOUCH + base,
            product_pen: PRODUCT_PEN + base,
            product_pointer: PRODUCT_POINTER + base,
            product_touchpad: PRODUCT_TOUCHPAD + base,
            device_count: 3,
        }
    }
    fn owns(&self, name: &str) -> bool {
        name == self.touch || name == self.pen || name == self.pointer
    }
}
/// ~310mm wide active area → 65535/310 ≈ 211 units/mm.
/// libinput requires a resolution on touchscreen/tablet axes.
const RESOLUTION_UNITS_PER_MM: i32 = 211;
/// The virtual pen's pressure axis runs 0..=PEN_PRESSURE_MAX.
const PEN_PRESSURE_MAX: i32 = 4096;
const UINPUT_DISCOVERY_DELAY: std::time::Duration = std::time::Duration::from_millis(200);

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct InputAbsInfo {
    value: i32,
    minimum: i32,
    maximum: i32,
    fuzz: i32,
    flat: i32,
    resolution: i32,
}

#[repr(C)]
struct UinputAbsSetup {
    code: u16,
    _pad: u16,
    absinfo: InputAbsInfo,
}

#[repr(C)]
struct UinputSetup {
    bustype: u16,
    vendor: u16,
    product: u16,
    version: u16,
    name: [u8; 80],
    ff_effects_max: u32,
}

#[derive(Clone, Copy, Debug, Deserialize)]
pub struct ScrollAnchor {
    x: f64,
    y: f64,
}

#[derive(Deserialize, Debug)]
#[serde(tag = "type")]
pub enum InputEvent {
    #[serde(rename = "touch")]
    Touch {
        x: f64,
        y: f64,
        pressure: f64,
        action: u8,
        slot: u8,
    },
    #[serde(rename = "pen")]
    Pen {
        x: f64,
        y: f64,
        pressure: f64,
        tilt_x: f64,
        tilt_y: f64,
        /// True when the pen's eraser end is in use (TOOL_TYPE_ERASER).
        /// Emitted as BTN_TOOL_RUBBER so GIMP's eraser works.
        #[serde(default)]
        eraser: bool,
        /// 0=down 1=up 2=move 3=hover 4=hover_exit
        /// 5=stylus button down 6=stylus button up
        action: u8,
    },
    #[serde(rename = "resolution")]
    Resolution {
        width: u32,
        height: u32,
        /// Physical panel size, when the tablet knows it. Feeds the EDID so
        /// the desktop derives the right DPI and default scale.
        #[serde(default)]
        width_mm: u32,
        #[serde(default)]
        height_mm: u32,
        panel_fps: Option<u32>,
    },
    /// Settings pushed from the tablet app's settings UI
    #[serde(rename = "config")]
    Config {
        bitrate: Option<u32>,
        fps: Option<u32>,
        fps_choice: Option<u32>,
        encoder: Option<String>,
    },
    /// The tablet asking to switch between being a second screen and being a
    /// graphics tablet. Applied live: the host remaps the input devices onto
    /// the other output and brings the virtual display up or down to match.
    #[serde(rename = "mode")]
    Mode { pen_only: bool },
    /// Touchpad mode: the finger moved the pointer by this many tablet
    /// pixels, relative to where it was. The tablet does the gesture
    /// recognition; the computer only gets plain mouse events.
    #[serde(rename = "rel")]
    Rel { dx: f64, dy: f64 },
    /// Touchpad mode: a mouse button went down or up. 0 = left, 1 = right,
    /// 2 = middle.
    #[serde(rename = "button")]
    Button { button: u8, down: bool },
    /// Touchpad mode: two-finger scroll, in tablet pixels. Positive `dy` is
    /// the wheel turning forward (the content moves down), positive `dx` the
    /// content moving right; the tablet picks the direction it wants.
    #[serde(rename = "scroll")]
    Scroll {
        dx: f64,
        dy: f64,
        #[serde(default)]
        start: bool,
        anchor: Option<ScrollAnchor>,
    },
    #[serde(rename = "external_control")]
    ExternalControl { request: i32, enabled: bool },
    #[serde(rename = "external_event")]
    ExternalEvent { event: external::Event },
    #[serde(rename = "mirror_input")]
    MirrorInput { enabled: bool },
    #[serde(rename = "display_standby")]
    DisplayStandby { enabled: bool },
    #[serde(rename = "mirror_next")]
    MirrorNext,
    #[serde(rename = "mirror_monitors")]
    MirrorMonitors,
    #[serde(rename = "mirror_select")]
    MirrorSelect { monitor: u16 },
    #[serde(rename = "text_input")]
    TextInput { text: String },
    #[serde(rename = "text_monitors")]
    TextMonitors,
    #[serde(rename = "text_monitor_select")]
    TextMonitorSelect { monitor: Option<String> },
    /// Must be the first message on the socket. Proves the client is the
    /// tablet this daemon launched, not some other process on the loopback.
    #[serde(rename = "auth")]
    Auth {
        token: String,
        #[serde(default)]
        mirror_video_pause: bool,
        #[serde(default)]
        mirror_video_restart: bool,
        #[serde(default)]
        role_epoch: Option<String>,
    },
    #[serde(rename = "mirror_video_paused")]
    MirrorVideoPaused { request: u64, ready: bool },
    #[serde(rename = "mirror_video_ready")]
    MirrorVideoReady { request: u64, ready: bool },
    /// A preview frame entered the output surface queue. Presentation is
    /// reported independently because Android can batch its render callbacks.
    #[serde(rename = "preview_decoder_output")]
    PreviewDecoderOutput { seq: u32 },
    /// The tablet acknowledged a presented frame or decoded a frame while
    /// retaining the current preview image.
    #[serde(rename = "rendered")]
    Rendered {
        seq: u32,
        /// Microseconds between receiving the frame and the render callback.
        #[serde(default)]
        decode_us: i64,
        /// Microseconds from video arrival to the validated surface timestamp.
        #[serde(default)]
        surface_us: Option<i64>,
        #[serde(default)]
        release_us: Option<i64>,
        #[serde(default)]
        presented: Option<bool>,
    },
}

#[derive(Serialize)]
pub struct InputResponse {
    pub status: String,
    pub width: u32,
    pub height: u32,
    /// Which bitstream the tablet should expect: "h264" or "hevc". It has to
    /// build the decoder before the first frame arrives, and the frames
    /// themselves carry nothing that identifies the codec.
    pub codec: String,
    /// Tells the tablet not to expect a video stream: it is acting as a
    /// graphics tablet for the host's own screen, not as a display.
    pub pen_only: bool,
    /// This daemon offers mutually authenticated tablet media.
    pub media: bool,
    pub media_speaker: bool,
    pub external_input: bool,
    pub text_input: bool,
    pub text_monitor_picker: bool,
    pub display_standby: bool,
    /// The computer's current stream settings. The tablet shows these and
    /// sends settings back only when the user presses Apply; until it knew
    /// them it re-sent its own remembered copy on every connect, which
    /// overwrote whatever was set in `config.toml` or the GUI (#37). Absent
    /// from a daemon that does not know about them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fps: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fps_choice: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fps_global_auto: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bitrate_kbps: Option<u32>,
}

#[derive(Clone)]
pub struct InputConfig {
    pub port: u16,
    /// Which tablet this server belongs to (0 = the first). Decides device
    /// names, product ids, and which virtual output the devices map to.
    pub instance: u32,
    /// Session token the client must present first; `None` disables it.
    pub token: Option<String>,
    pub media_token: Option<String>,
    pub(crate) speaker_route: Option<watch::Receiver<SpeakerRoute>>,
    pub(crate) camera_sync_route: Option<watch::Receiver<Option<crate::CameraSyncRoute>>>,
    /// Bitstream the encoder produces, so connecting clients can be told.
    pub codec: String,
    pub virtual_width: u32,
    pub virtual_height: u32,
    /// Whether to create the "UScreen Pointer" device at all; see
    /// `FileConfig::pointer_handoff`.
    pub pointer_handoff: bool,
}

impl Default for InputConfig {
    fn default() -> Self {
        Self {
            port: 8891,
            instance: 0,
            token: None,
            media_token: None,
            speaker_route: None,
            camera_sync_route: None,
            codec: "h264".into(),
            virtual_width: 2960,
            virtual_height: 1848,
            pointer_handoff: true,
        }
    }
}

// Linux input_event struct (for writing to uinput)
#[repr(C, packed)]
#[derive(Clone, Copy)]
struct LinuxInputEvent {
    tv_sec: i64,
    tv_usec: i64,
    type_: u16,
    code: u16,
    value: i32,
}

impl From<InputRecord> for LinuxInputEvent {
    fn from((type_, code, value): InputRecord) -> Self {
        Self { tv_sec: 0, tv_usec: 0, type_, code, value }
    }
}

/// A uinput virtual input device for injecting touch/pen events into Linux.
/// Touch and pen are SEPARATE devices: libinput classifies a touchscreen and
/// a tablet pen differently and rejects a device that mixes both.
struct UInputDevice {
    file: File,
}

impl UInputDevice {
    fn open_uinput() -> Result<File> {
        OpenOptions::new()
            .write(true)
            .open("/dev/uinput")
            .context("Failed to open /dev/uinput. Ensure the uinput module is loaded and you have permissions (try: sudo modprobe uinput)")
    }

    /// Touchscreen device: multitouch + single-touch axes, INPUT_PROP_DIRECT.
    fn new_touch(name: &str, product: u16) -> Result<Self> {
        let file = Self::open_uinput()?;
        let fd = file.as_raw_fd();
        let w = COORD_MAX + 1;
        let h = COORD_MAX + 1;

        unsafe {
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_SYN as i32)?;
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_KEY as i32)?;
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_ABS as i32)?;
            Self::ioctl_val(fd, UI_SET_PROPBIT, INPUT_PROP_DIRECT)?;

            Self::ioctl_val(fd, UI_SET_KEYBIT, BTN_TOUCH as i32)?;
            Self::ioctl_val(fd, UI_SET_KEYBIT, BTN_TOOL_FINGER as i32)?;

            Self::abs_setup(fd, ABS_X, 0, w - 1, RESOLUTION_UNITS_PER_MM)?;
            Self::abs_setup(fd, ABS_Y, 0, h - 1, RESOLUTION_UNITS_PER_MM)?;
            Self::abs_setup(fd, ABS_PRESSURE, 0, 4096, 0)?;
            Self::abs_setup(fd, ABS_MT_SLOT, 0, TOUCH_SLOT_COUNT - 1, 0)?;
            Self::abs_setup(fd, ABS_MT_POSITION_X, 0, w - 1, RESOLUTION_UNITS_PER_MM)?;
            Self::abs_setup(fd, ABS_MT_POSITION_Y, 0, h - 1, RESOLUTION_UNITS_PER_MM)?;
            Self::abs_setup(fd, ABS_MT_TRACKING_ID, 0, 65535, 0)?;
            Self::abs_setup(fd, ABS_MT_PRESSURE, 0, 4096, 0)?;

            Self::dev_setup_and_create(fd, name, product)?;
        }

        info!("uinput touchscreen '{}' created", name);
        Ok(Self { file })
    }

    /// Pen tablet device: stylus tool + pressure + tilt.
    /// No INPUT_PROP_DIRECT — that flag means "touchscreen" and causes KDE to
    /// activate the on-screen keyboard on every pen tap. Without it, libinput
    /// classifies this as a tablet tool (Wacom-style): the cursor follows the
    /// pen position and clicks work as mouse clicks.
    fn new_pen(name: &str, product: u16) -> Result<Self> {
        let file = Self::open_uinput()?;
        let fd = file.as_raw_fd();
        let w = COORD_MAX + 1;
        let h = COORD_MAX + 1;

        unsafe {
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_SYN as i32)?;
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_KEY as i32)?;
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_ABS as i32)?;

            Self::ioctl_val(fd, UI_SET_KEYBIT, BTN_TOUCH as i32)?;
            Self::ioctl_val(fd, UI_SET_KEYBIT, BTN_TOOL_PEN as i32)?;
            // Eraser end: reported as TOOL_TYPE_ERASER on Android, mapped to
            // BTN_TOOL_RUBBER here so GIMP's eraser tool follows the pen.
            Self::ioctl_val(fd, UI_SET_KEYBIT, BTN_TOOL_RUBBER as i32)?;
            // libinput requires the stylus button capability on pen devices
            Self::ioctl_val(fd, UI_SET_KEYBIT, BTN_STYLUS as i32)?;

            Self::abs_setup(fd, ABS_X, 0, w - 1, RESOLUTION_UNITS_PER_MM)?;
            Self::abs_setup(fd, ABS_Y, 0, h - 1, RESOLUTION_UNITS_PER_MM)?;
            Self::abs_setup(fd, ABS_PRESSURE, 0, PEN_PRESSURE_MAX, 0)?;
            // Tilt in whole degrees
            Self::abs_setup(fd, ABS_TILT_X, -90, 90, 0)?;
            Self::abs_setup(fd, ABS_TILT_Y, -90, 90, 0)?;

            Self::dev_setup_and_create(fd, name, product)?;
        }

        info!("uinput pen tablet '{}' created", name);
        Ok(Self { file })
    }

    /// An absolute-positioning pointer, the same shape as a VM's virtual
    /// tablet. It exists for one reason: a tablet tool's cursor is hidden the
    /// moment the tool leaves proximity, which is correct for a Wacom on a desk
    /// but wrong here — lift the pen and you lose all sense of where you were
    /// pointing. Parking this pointer at the last pen position leaves an
    /// ordinary mouse cursor sitting there.
    ///
    /// No INPUT_PROP_DIRECT (that would make it a touchscreen and bring the
    /// on-screen keyboard with it) and no BTN_TOOL_PEN (that would make it a
    /// second tablet).
    fn new_pointer(name: &str, product: u16) -> Result<Self> {
        let file = Self::open_uinput()?;
        let fd = file.as_raw_fd();
        let w = COORD_MAX + 1;

        unsafe {
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_SYN as i32)?;
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_KEY as i32)?;
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_ABS as i32)?;
            Self::ioctl_val(fd, UI_SET_KEYBIT, BTN_LEFT as i32)?;
            Self::abs_setup(fd, ABS_X, 0, w - 1, RESOLUTION_UNITS_PER_MM)?;
            Self::abs_setup(fd, ABS_Y, 0, w - 1, RESOLUTION_UNITS_PER_MM)?;
            Self::dev_setup_and_create(fd, name, product)?;
        }

        info!("uinput pointer '{}' created", name);
        Ok(Self { file })
    }

    /// A plain relative mouse. Created the first time touchpad mode sends
    /// something, so people who never use it never get the extra device.
    fn new_mouse(name: &str, product: u16, buttons: &[u16]) -> Result<Self> {
        let file = Self::open_uinput()?;
        let fd = file.as_raw_fd();

        unsafe {
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_SYN as i32)?;
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_KEY as i32)?;
            Self::ioctl_val(fd, UI_SET_EVBIT, EV_REL as i32)?;
            for &button in buttons {
                Self::ioctl_val(fd, UI_SET_KEYBIT, button.into())?;
            }
            for r in [REL_X, REL_Y, REL_WHEEL, REL_HWHEEL, REL_WHEEL_HI_RES, REL_HWHEEL_HI_RES] {
                Self::ioctl_val(fd, UI_SET_RELBIT, r as i32)?;
            }
            Self::dev_setup_and_create(fd, name, product)?;
        }

        info!("uinput mouse '{}' created", name);
        Ok(Self { file })
    }

    fn move_by(&mut self, dx: i32, dy: i32) -> Result<()> {
        match (dx, dy) {
            (0, 0) => Ok(()),
            (x, 0) => self.emit_events([(EV_REL, REL_X, x), SYN_REPORT_EVENT]),
            (0, y) => self.emit_events([(EV_REL, REL_Y, y), SYN_REPORT_EVENT]),
            (x, y) => self.emit_events([(EV_REL, REL_X, x), (EV_REL, REL_Y, y), SYN_REPORT_EVENT]),
        }
    }

    fn press(&mut self, button: u8, down: bool) -> Result<()> {
        let code = match button {
            1 => BTN_RIGHT,
            2 => BTN_MIDDLE,
            _ => BTN_LEFT,
        };
        self.emit_events([(EV_KEY, code, down as i32), SYN_REPORT_EVENT])
    }

    /// Scroll by `dx`/`dy` in high-resolution units (120 per wheel notch, the
    /// kernel's convention). The legacy whole-notch axes are fed from the
    /// remainder so applications that ignore the hi-res ones still scroll.
    fn scroll_by(&mut self, dx: i32, dy: i32, rest: &mut (i32, i32)) -> Result<()> {
        if dx == 0 && dy == 0 {
            return Ok(());
        }
        let total_x = i64::from(rest.0) + i64::from(dx);
        let total_y = i64::from(rest.1) + i64::from(dy);
        let notches_x = (total_x / 120) as i32;
        let notches_y = (total_y / 120) as i32;
        self.emit_selected_events([
            (dy != 0).then_some((EV_REL, REL_WHEEL_HI_RES, dy)),
            (notches_y != 0).then_some((EV_REL, REL_WHEEL, notches_y)),
            (dx != 0).then_some((EV_REL, REL_HWHEEL_HI_RES, dx)),
            (notches_x != 0).then_some((EV_REL, REL_HWHEEL, notches_x)),
            Some(SYN_REPORT_EVENT),
        ])?;
        *rest = ((total_x % 120) as i32, (total_y % 120) as i32);
        Ok(())
    }

    unsafe fn abs_setup(fd: i32, code: u16, min: i32, max: i32, resolution: i32) -> Result<()> {
        let setup = UinputAbsSetup {
            code,
            _pad: 0,
            absinfo: InputAbsInfo {
                value: 0,
                minimum: min,
                maximum: max,
                fuzz: 0,
                flat: 0,
                resolution,
            },
        };
        Self::ioctl_val(fd, UI_SET_ABSBIT, code as i32)?;
        if libc::ioctl(fd, UI_ABS_SETUP, &setup as *const UinputAbsSetup) < 0 {
            anyhow::bail!(
                "UI_ABS_SETUP({:#x}) failed: {}",
                code,
                std::io::Error::last_os_error()
            );
        }
        Ok(())
    }

    unsafe fn dev_setup_and_create(fd: i32, name: &str, product: u16) -> Result<()> {
        let mut setup = UinputSetup {
            bustype: BUS_VIRTUAL,
            vendor: UINPUT_VENDOR,
            product,
            version: 1,
            name: [0u8; 80],
            ff_effects_max: 0,
        };
        let name_bytes = name.as_bytes();
        let len = name_bytes.len().min(79);
        setup.name[..len].copy_from_slice(&name_bytes[..len]);

        if libc::ioctl(fd, UI_DEV_SETUP, &setup as *const UinputSetup) < 0 {
            anyhow::bail!("UI_DEV_SETUP failed: {}", std::io::Error::last_os_error());
        }
        if libc::ioctl(fd, UI_DEV_CREATE) < 0 {
            anyhow::bail!("UI_DEV_CREATE failed: {}", std::io::Error::last_os_error());
        }
        Ok(())
    }

    unsafe fn ioctl_val(fd: i32, request: libc::c_ulong, value: i32) -> Result<()> {
        if libc::ioctl(fd, request as libc::c_ulong, value) < 0 {
            anyhow::bail!(
                "ioctl({:#x}, {}) failed: {}",
                request,
                value,
                std::io::Error::last_os_error()
            );
        }
        Ok(())
    }

    fn emit(&mut self, type_: u16, code: u16, value: i32) -> Result<()> {
        self.emit_events([(type_, code, value)])
    }

    fn emit_events<const N: usize>(&mut self, events: [InputRecord; N]) -> Result<()> {
        self.write_events(&events.map(LinuxInputEvent::from))
    }

    fn emit_selected_events<const N: usize>(&mut self, events: [Option<InputRecord>; N]) -> Result<()> {
        let mut records = [LinuxInputEvent::from(SYN_REPORT_EVENT); N];
        let mut len = 0;
        for event in events.into_iter().flatten() {
            records[len] = event.into();
            len += 1;
        }
        self.write_events(&records[..len])
    }

    fn write_events(&mut self, events: &[LinuxInputEvent]) -> Result<()> {
        // A packed array contains consecutive, fully initialised input_event records.
        let bytes: &[u8] = unsafe {
            std::slice::from_raw_parts(
                events.as_ptr().cast(),
                std::mem::size_of_val(events),
            )
        };
        self.file.write_all(bytes)?;
        Ok(())
    }

    fn syn(&mut self) -> Result<()> {
        self.emit(EV_SYN, SYN_REPORT, 0)?;
        self.file.flush()?;
        Ok(())
    }

    fn inject_touch(&mut self, x: i32, y: i32, pressure: i32, action: u8, slot: u8, other_contacts: bool) -> Result<()> {
        match action {
            0 => {
                // DOWN
                self.emit_selected_events([
                    Some((EV_ABS, ABS_MT_SLOT, slot as i32)),
                    Some((EV_ABS, ABS_MT_TRACKING_ID, slot as i32)),
                    Some((EV_ABS, ABS_MT_POSITION_X, x)),
                    Some((EV_ABS, ABS_MT_POSITION_Y, y)),
                    Some((EV_ABS, ABS_MT_PRESSURE, pressure)),
                    (!other_contacts).then_some((EV_KEY, BTN_TOUCH, 1)),
                    (!other_contacts).then_some((EV_KEY, BTN_TOOL_FINGER, 1)),
                    Some((EV_ABS, ABS_X, x)),
                    Some((EV_ABS, ABS_Y, y)),
                    Some((EV_ABS, ABS_PRESSURE, pressure)),
                    Some(SYN_REPORT_EVENT),
                ])?;
            }
            1 => {
                // UP
                // These report the state of the whole device, not this slot.
                self.emit_selected_events([
                    Some((EV_ABS, ABS_MT_SLOT, slot as i32)),
                    Some((EV_ABS, ABS_MT_TRACKING_ID, -1)),
                    (!other_contacts).then_some((EV_KEY, BTN_TOUCH, 0)),
                    (!other_contacts).then_some((EV_KEY, BTN_TOOL_FINGER, 0)),
                    (!other_contacts).then_some((EV_ABS, ABS_PRESSURE, 0)),
                    Some(SYN_REPORT_EVENT),
                ])?;
            }
            2 => {
                // MOVE
                self.emit_events([
                    (EV_ABS, ABS_MT_SLOT, slot as i32),
                    (EV_ABS, ABS_MT_POSITION_X, x),
                    (EV_ABS, ABS_MT_POSITION_Y, y),
                    (EV_ABS, ABS_MT_PRESSURE, pressure),
                    (EV_ABS, ABS_X, x),
                    (EV_ABS, ABS_Y, y),
                    (EV_ABS, ABS_PRESSURE, pressure),
                    SYN_REPORT_EVENT,
                ])?;
            }
            _ => {}
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn inject_pen(
        &mut self,
        x: i32,
        y: i32,
        pressure: i32,
        tilt_x: i32,
        tilt_y: i32,
        action: u8,
        eraser: bool,
    ) -> Result<()> {
        // The active tablet-tool key depends on which end of the pen is in
        // use. An S Pen flipped to its eraser end reports TOOL_TYPE_ERASER.
        let tool = if eraser { BTN_TOOL_RUBBER } else { BTN_TOOL_PEN };
        // A pen that is touching reports some pressure. A very light tap can
        // arrive from the tablet as exactly 0 (a Xiaomi Focus Pen Pro does),
        // which says "touching" with BTN_TOUCH and "not touching" with the
        // pressure, and libinput, which decides tip-down from pressure when
        // the device has a pressure axis, then drops the tap. Hover and the
        // lift keep sending 0.
        let contact_pressure = pressure.clamp(1, PEN_PRESSURE_MAX);
        match action {
            0 => {
                // DOWN, in two frames.
                //
                // A tablet tool has to enter proximity before it can touch:
                // libinput wants to see the tool appear at a position, and only
                // then the tip come down. Announcing both in a single event
                // frame makes the first tap after picking up the pen land at
                // the previous cursor position, or get dropped entirely.
                self.emit_events([
                    (EV_KEY, tool, 1),
                    (EV_ABS, ABS_X, x),
                    (EV_ABS, ABS_Y, y),
                    (EV_ABS, ABS_TILT_X, tilt_x),
                    (EV_ABS, ABS_TILT_Y, tilt_y),
                    SYN_REPORT_EVENT,
                    (EV_KEY, BTN_TOUCH, 1),
                    (EV_ABS, ABS_PRESSURE, contact_pressure),
                    SYN_REPORT_EVENT,
                ])?;
            }
            1 => {
                // UP, in two frames, mirroring DOWN.
                //
                // The lift position is the pen's last sample. It goes out with
                // the tip coming up and the tool still in proximity: libinput
                // ignores axes in the frame that takes the tool out, so with
                // everything in one frame the last stretch of every stroke was
                // cut by a sample.
                self.emit_events([
                    (EV_ABS, ABS_X, x),
                    (EV_ABS, ABS_Y, y),
                    (EV_ABS, ABS_TILT_X, tilt_x),
                    (EV_ABS, ABS_TILT_Y, tilt_y),
                    (EV_KEY, BTN_TOUCH, 0),
                    (EV_ABS, ABS_PRESSURE, 0),
                    SYN_REPORT_EVENT,
                    (EV_KEY, tool, 0),
                    SYN_REPORT_EVENT,
                ])?;
            }
            2 => {
                // MOVE (pressing)
                self.emit_events([
                    (EV_ABS, ABS_X, x),
                    (EV_ABS, ABS_Y, y),
                    (EV_ABS, ABS_PRESSURE, contact_pressure),
                    (EV_ABS, ABS_TILT_X, tilt_x),
                    (EV_ABS, ABS_TILT_Y, tilt_y),
                    SYN_REPORT_EVENT,
                ])?;
            }
            3 => {
                // HOVER — pen near screen, cursor follows without clicking.
                // Requires no INPUT_PROP_DIRECT on the device (we removed it)
                // so libinput classifies this as a tablet tool in proximity.
                self.emit_events([
                    (EV_KEY, tool, 1),
                    (EV_ABS, ABS_X, x),
                    (EV_ABS, ABS_Y, y),
                    (EV_ABS, ABS_PRESSURE, 0),
                    (EV_ABS, ABS_TILT_X, tilt_x),
                    (EV_ABS, ABS_TILT_Y, tilt_y),
                    SYN_REPORT_EVENT,
                ])?;
            }
            4 => {
                // HOVER_EXIT — pen left proximity
                self.emit_events([
                    (EV_KEY, BTN_TOUCH, 0),
                    (EV_KEY, BTN_TOOL_PEN, 0),
                    (EV_KEY, BTN_TOOL_RUBBER, 0),
                    (EV_ABS, ABS_PRESSURE, 0),
                    SYN_REPORT_EVENT,
                ])?;
            }
            5 => {
                // STYLUS BUTTON DOWN (S Pen side button → right-click in GIMP)
                self.emit_events([(EV_KEY, BTN_STYLUS, 1), SYN_REPORT_EVENT])?;
            }
            6 => {
                // STYLUS BUTTON UP
                self.emit_events([(EV_KEY, BTN_STYLUS, 0), SYN_REPORT_EVENT])?;
            }
            _ => {}
        }
        Ok(())
    }
}

impl Drop for UInputDevice {
    fn drop(&mut self) {
        unsafe {
            let fd = self.file.as_raw_fd();
            libc::ioctl(fd, UI_DEV_DESTROY as libc::c_ulong);
        }
        info!("uinput device destroyed");
    }
}

/// Virtual input devices shared by successive connections for a tablet slot.
#[cfg_attr(test, derive(Default))]
struct InjectDevices {
    session_generation: u64,
    display_standby: bool,
    role_epoch: Option<String>,
    role_peer: Option<RoleControlPeer>,
    role_poll_serial: u64,
    external: external::ExternalInput,
    touch: Option<UInputDevice>,
    pen: Option<UInputDevice>,
    /// Takes over the cursor when the pen leaves proximity, so it stays where
    /// the user last pointed instead of vanishing.
    pointer: Option<UInputDevice>,
    /// Relative mouse for touchpad mode, made on first use.
    mouse: Option<UInputDevice>,
    mouse_name: String,
    mouse_product: u16,
    /// Mouse buttons held down (bit 0 left, 1 right, 2 middle), so a dropped
    /// connection releases them.
    mouse_buttons: u8,
    /// Scroll left over after whole notches were sent, per axis.
    scroll_rest: (i32, i32),
    /// An anchored gesture whose output disappeared must not scroll the old cursor.
    scroll_blocked: bool,
    /// Sub-pixel remainder of pointer movement.
    rel_rest: (f64, f64),
    last_pen_pos: (i32, i32),
    /// Where the output the pen addresses sits on the desktop, as fractions
    /// of the whole desktop: (x, y, width, height).
    ///
    /// The pen is a tablet tool and KWin puts it inside the output named in
    /// `outputName`. The plain absolute pointer is not a tablet tool, and
    /// KWin spreads it across the entire desktop whatever that property
    /// says — so parking it at the pen's own coordinates dropped the cursor
    /// somewhere else entirely, further left and lower the larger the rest
    /// of the desktop was (#18). Converting here puts it where the pen was.
    pointer_area: Option<(f64, f64, f64, f64)>,
    mapped_output: Option<String>,
    /// Bitmask of MT slots that currently have an active tracking ID
    /// (DOWN received, no matching UP yet). Bit N → slot N, up to slot 15.
    active_slots: u16,
    pen_proximity: bool,
    /// S Pen side button currently held (BTN_STYLUS). Tracked so a held
    /// button is released cleanly if the connection drops.
    pen_button: bool,
}

struct InputSession {
    devices: Arc<Mutex<InjectDevices>>,
    generation: u64,
}

impl InputSession {
    fn claim(devices: Arc<Mutex<InjectDevices>>) -> Result<Self> {
        let generation = {
            let mut state = devices.lock().map_err(|_| anyhow::anyhow!("Input devices lock poisoned"))?;
            // Reset the old session before another connection can inject events.
            state.replace_session()
        };
        Ok(Self { devices, generation })
    }

    fn lock_current(&self) -> Option<MutexGuard<'_, InjectDevices>> {
        self.devices.lock().ok().filter(|state| state.session_generation == self.generation)
    }

    fn offer_role_epoch(&self, epoch: Option<String>, peer: Option<RoleControlPeer>) {
        if let Some(mut state) = self.lock_current() {
            state.set_role_epoch(epoch, peer);
        }
    }

    fn set_display_standby(&self, enabled: bool) {
        if let Some(mut state) = self.lock_current() {
            state.display_standby = enabled;
        }
    }
}

impl Drop for InputSession {
    fn drop(&mut self) {
        if let Some(mut state) = self.lock_current() {
            state.replace_session();
        }
    }
}

impl InjectDevices {
    fn set_role_epoch(&mut self, epoch: Option<String>, peer: Option<RoleControlPeer>) {
        let epoch = epoch.filter(|value| value.len() == 32 && value.bytes().all(|byte| {
            byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
        }));
        if self.role_epoch != epoch {
            self.role_epoch = epoch;
            self.role_poll_serial = 0;
        }
        self.role_peer = self.role_epoch.as_ref().and(peer);
    }

    fn new(ident: &DeviceIdentity) -> Self {
        Self {
            session_generation: 0,
            display_standby: false,
            role_epoch: None,
            role_peer: None,
            role_poll_serial: 0,
            external: external::ExternalInput::default(),
            touch: None,
            pen: None,
            pointer: None,
            mouse: None,
            mouse_name: ident.touchpad.clone(),
            mouse_product: ident.product_touchpad,
            mouse_buttons: 0,
            scroll_rest: (0, 0),
            scroll_blocked: false,
            rel_rest: (0.0, 0.0),
            last_pen_pos: (0, 0),
            active_slots: 0,
            pen_proximity: false,
            pen_button: false,
            pointer_area: None,
            mapped_output: None,
        }
    }

    fn ensure_devices(&mut self, ident: &DeviceIdentity, pointer_handoff: bool) {
        if self.create_devices(ident, pointer_handoff) {
            // Let udev discover the new devices before accepting input.
            std::thread::sleep(UINPUT_DISCOVERY_DELAY);
        }
    }

    fn create_devices(&mut self, ident: &DeviceIdentity, pointer_handoff: bool) -> bool {
        let mut created = false;
        if self.touch.is_none() {
            match UInputDevice::new_touch(&ident.touch, ident.product_touch) {
                Ok(dev) => {
                    self.touch = Some(dev);
                    created = true;
                }
                Err(error) => warn!("No touch device: {error}. Touch will be logged only."),
            }
        }
        if self.pen.is_none() {
            match UInputDevice::new_pen(&ident.pen, ident.product_pen) {
                Ok(dev) => {
                    self.pen = Some(dev);
                    created = true;
                }
                Err(error) => warn!("No pen device: {error}. Pen will be logged only."),
            }
        }
        if pointer_handoff && self.pointer.is_none() {
            match UInputDevice::new_pointer(&ident.pointer, ident.product_pointer) {
                Ok(dev) => {
                    self.pointer = Some(dev);
                    created = true;
                }
                Err(error) => warn!("No pointer device: {error}. The cursor will vanish when the pen lifts."),
            }
        }
        // Register the touchpad with the other devices so the desktop can
        // configure it before the tablet sends its first gesture.
        created |= self.create_mouse();
        created
    }

    fn replace_session(&mut self) -> u64 {
        self.external.disable();
        self.release_all();
        self.display_standby = false;
        self.session_generation = self.session_generation.wrapping_add(1);
        self.set_role_epoch(None, None);
        self.session_generation
    }

    /// Release all active contacts cleanly before the connection closes.
    /// Without this, a stuck MT slot or a pen left in proximity causes
    /// the next connection to inherit phantom input events.
    fn release_all(&mut self) {
        if let Some(ref mut dev) = self.touch {
            for slot in 0u8..16 {
                if self.active_slots & (1u16 << slot) != 0 {
                    let _ = dev.emit(EV_ABS, ABS_MT_SLOT, slot as i32);
                    let _ = dev.emit(EV_ABS, ABS_MT_TRACKING_ID, -1);
                }
            }
            if self.active_slots != 0 {
                let _ = dev.emit(EV_KEY, BTN_TOUCH, 0);
                let _ = dev.emit(EV_KEY, BTN_TOOL_FINGER, 0);
                let _ = dev.syn();
            }
        }
        self.active_slots = 0;

        if self.pen_proximity {
            if let Some(ref mut dev) = self.pen {
                let _ = dev.emit(EV_KEY, BTN_TOUCH, 0);
                let _ = dev.emit(EV_KEY, BTN_TOOL_PEN, 0);
                let _ = dev.emit(EV_KEY, BTN_TOOL_RUBBER, 0);
                let _ = dev.emit(EV_ABS, ABS_PRESSURE, 0);
                let _ = dev.syn();
            }
        }
        self.pen_proximity = false;

        if self.pen_button {
            if let Some(ref mut dev) = self.pen {
                let _ = dev.emit(EV_KEY, BTN_STYLUS, 0);
                let _ = dev.syn();
            }
        }
        self.pen_button = false;

        if self.mouse_buttons != 0 {
            if let Some(ref mut dev) = self.mouse {
                for (bit, code) in [(1u8, BTN_LEFT), (2, BTN_RIGHT), (4, BTN_MIDDLE)] {
                    if self.mouse_buttons & bit != 0 {
                        let _ = dev.emit(EV_KEY, code, 0);
                    }
                }
                let _ = dev.syn();
            }
        }
        self.mouse_buttons = 0;
        self.rel_rest = (0.0, 0.0);
        self.scroll_rest = (0, 0);
        self.scroll_blocked = false;
    }

    fn scroll(&mut self, dx: f64, dy: f64) {
        if self.scroll_blocked { return; }
        let ux = (dx * SCROLL_UNITS_PER_PX) as i32;
        let uy = (dy * SCROLL_UNITS_PER_PX) as i32;
        let mut rest = self.scroll_rest;
        if let Some(dev) = self.mouse() {
            if let Err(error) = dev.scroll_by(ux, uy, &mut rest) {
                warn!("Failed to scroll: {error}");
            }
        }
        self.scroll_rest = rest;
    }

    fn create_mouse(&mut self) -> bool {
        if self.mouse.is_some() {
            return false;
        }
        match UInputDevice::new_mouse(&self.mouse_name, self.mouse_product, &[BTN_LEFT, BTN_RIGHT, BTN_MIDDLE]) {
            Ok(dev) => {
                self.mouse = Some(dev);
                true
            }
            Err(error) => {
                warn!("Could not create touchpad device: {error}");
                false
            }
        }
    }

    fn mouse(&mut self) -> Option<&mut UInputDevice> {
        // Keep the first-event fallback if uinput was unavailable during
        // device setup and has since become available.
        if self.create_mouse() {
            std::thread::sleep(UINPUT_DISCOVERY_DELAY);
        }
        self.mouse.as_mut()
    }
}

/// High-resolution wheel units per tablet pixel of two-finger travel: one
/// notch (120 units) per 40 px, about what a laptop touchpad feels like.
const SCROLL_UNITS_PER_PX: f64 = 3.0;

const KWIN_INPUT_IFACE: &str = "org.kde.KWin.InputDevice";

/// The screen the user is actually looking at: the first enabled output that is
/// not one of ours. In pen-only mode the tablet drives this one, so the pen has
/// to be mapped onto it rather than onto the virtual display.
async fn primary_non_evdi_output() -> Option<String> {
    let evdi: Vec<String> = crate::vdisplay::evdi_connectors()
        .into_iter()
        .map(|c| c.name)
        .collect();
    let out = tokio::process::Command::new("kscreen-doctor")
        .arg("-j")
        .output()
        .await
        .ok()?;
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).ok()?;
    let outputs = v.get("outputs")?.as_array()?;
    let mut fallback = None;
    // Plasma 6 dropped the boolean `primary` for a `priority` where 1 is the
    // primary screen; looking only for `primary` found none and took the first
    // enabled output in the list, which on a multi-monitor desktop is not
    // necessarily the one in front of the user.
    let mut best: Option<(u64, String)> = None;
    for o in outputs {
        let name = o.get("name").and_then(|v| v.as_str())?.to_string();
        if evdi.contains(&name) || !o.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false) {
            continue;
        }
        if o.get("primary").and_then(|v| v.as_bool()).unwrap_or(false) {
            return Some(name);
        }
        if let Some(p) = o.get("priority").and_then(|v| v.as_u64()) {
            if best.as_ref().is_none_or(|(bp, _)| p < *bp) {
                best = Some((p, name.clone()));
            }
        }
        fallback.get_or_insert(name);
    }
    best.map(|(_, n)| n).or(fallback)
}

async fn kwin_device_property(sysname: &str, property: &str) -> Option<String> {
    crate::kwin::get_property(
        &format!("/org/kde/KWin/InputDevice/{}", sysname),
        KWIN_INPUT_IFACE,
        property,
    )
    .await
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MirrorTarget {
    Card(u32),
    X11Output(String),
}

#[derive(Clone)]
enum MappingTarget {
    Card(watch::Receiver<Option<u32>>),
    Mirror(watch::Receiver<Option<MirrorTarget>>),
}

impl MappingTarget {
    fn snapshot(&mut self) -> Option<MirrorTarget> {
        match self {
            Self::Card(receiver) => receiver.borrow_and_update().map(MirrorTarget::Card),
            Self::Mirror(receiver) => receiver.borrow_and_update().clone(),
        }
    }

    fn pending(&self) -> bool {
        match self {
            Self::Card(receiver) => receiver.has_changed().unwrap_or(true),
            Self::Mirror(receiver) => receiver.has_changed().unwrap_or(true),
        }
    }

    async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        match self {
            Self::Card(receiver) => receiver.changed().await,
            Self::Mirror(receiver) => receiver.changed().await,
        }
    }
}

#[derive(Clone)]
struct MappingOwner {
    devices: Arc<Mutex<InjectDevices>>,
    generation: u64,
}

impl MappingOwner {
    fn current(&self) -> bool {
        self.devices.lock().ok().is_some_and(|state| state.session_generation == self.generation)
    }
}

/// The last mode and destination read for a mapping attempt.
#[derive(Clone)]
pub(crate) struct MappingUpdates {
    mode: watch::Receiver<bool>,
    target: MappingTarget,
    require_all: bool,
    owner: Option<MappingOwner>,
}

impl MappingUpdates {
    pub(crate) fn pending(&self) -> bool {
        self.mode.has_changed().unwrap_or(true) || self.target.pending()
            || self.owner.as_ref().is_some_and(|owner| !owner.current())
    }

    pub(crate) async fn retry(&self) -> bool {
        // Leave the original receivers unread so the mapper picks up the update.
        let mut mode = self.mode.clone();
        let mut target = self.target.clone();
        tokio::select! {
            biased;
            _ = mode.changed() => false,
            _ = target.changed() => false,
            _ = tokio::time::sleep(std::time::Duration::from_millis(250)) => true,
        }
    }
}

/// Pin the virtual input devices to the virtual display.
///
/// An absolute-positioning device is meaningless without knowing which screen
/// it addresses. Left unmapped, libinput spreads it across the whole desktop:
/// touching the middle of the tablet lands the cursor somewhere on the laptop
/// panel, and drawing with the pen goes to the wrong monitor entirely.
///
/// This is done over KWin's D-Bus interface rather than by writing kcminputrc.
/// Writing the config file looks like the obvious route and does produce the
/// documented `[Libinput][vendor][product][name] OutputName=` entry, but KWin
/// does not apply it to these devices — verified by reading the property back
/// and finding it empty, both when written before and after device creation.
/// Setting the property directly takes effect immediately, and KWin persists it
/// itself.
async fn map_devices_to_output(
    pen_only: bool,
    ident: &DeviceIdentity,
    card: Option<u32>,
    updates: &MappingUpdates,
) -> Option<String> {
    if crate::hyprland::active() {
        return map_devices_on_hyprland(pen_only, ident, card, updates).await;
    }
    if crate::gnome::active() {
        return map_devices_on_gnome(pen_only, ident, card, updates).await;
    }
    if crate::x11::active() {
        return map_devices_on_x11(pen_only, ident, card, updates).await;
    }
    let output = target_output(pen_only, card, std::time::Duration::from_secs(10), updates).await;
    if updates.pending() {
        return None;
    }
    let Some(output) = output else {
        if pen_only {
            warn!("No physical output found — pen will address the whole desktop");
        } else {
            warn!("No EVDI output found — touch and pen will address the whole desktop");
        }
        return None;
    };

    // KWin registers a device slightly after uinput creates it, so retry
    // rather than racing it. The same loop also covers a mapping that KWin
    // accepted but did not keep, which is what the read-back below catches.
    for attempt in 0..20 {
        if attempt > 0 && !updates.retry().await {
            return None;
        }

        let Some(devices) = crate::kwin::list_strings(
            "/org/kde/KWin/InputDevice",
            "org.kde.KWin.InputDeviceManager",
            "devicesSysNames",
        )
        .await
        else {
            warn!("KWin did not answer — input devices stay unmapped");
            return None;
        };

        let mut mapped = 0;
        for sysname in devices {
            let Some(name) = kwin_device_property(&sysname, "name").await else {
                continue;
            };
            if !ident.owns(&name)
            {
                continue;
            }
            if updates.pending() {
                return None;
            }
            let ok = crate::kwin::set_property(
                &format!("/org/kde/KWin/InputDevice/{}", sysname),
                KWIN_INPUT_IFACE,
                "outputName",
                "s",
                &output,
            )
            .await;
            match ok {
                true => {
                    // A successful Set is not proof: KWin answers ok and then
                    // keeps the old value when the output is not usable yet.
                    // Only what reads back counts, so a lost mapping is
                    // retried on the next pass instead of logged as done.
                    match kwin_device_property(&sysname, "outputName").await {
                        Some(now) if now == output => {
                            info!("Mapped '{}' ({}) to output {}", name, sysname, output);
                            mapped += 1;
                        }
                        now => warn!(
                            "Mapping '{}' to {} did not take (KWin reports {:?}) — retrying",
                            name,
                            output,
                            now.unwrap_or_default()
                        ),
                    }
                }
                false => warn!("Could not map '{}': KWin refused the outputName property", name),
            }
        }

        if mapped >= ident.device_count {
            return Some(output);
        }
    }

    warn!("Input devices did not appear in KWin within 5s — mapping skipped");
    Some(output)
}

/// The Hyprland counterpart of the KWin mapping above. Only touch and pen are
/// pinned: the pointer device is handled by `pointer_area` either way.
async fn map_devices_on_hyprland(
    pen_only: bool,
    ident: &DeviceIdentity,
    card: Option<u32>,
    updates: &MappingUpdates,
) -> Option<String> {
    let connectors = crate::vdisplay::evdi_connectors();
    let output = if pen_only {
        let all: Vec<String> = connectors.into_iter().map(|c| c.name).collect();
        crate::hyprland::primary_output(&all).await
    } else {
        let mine: Vec<String> = connectors
            .into_iter()
            .filter(|c| card.is_none_or(|want| c.card == want))
            .map(|c| c.name)
            .collect();
        crate::hyprland::wait_on(&mine, std::time::Duration::from_secs(10), updates).await
    };
    if updates.pending() {
        return None;
    }
    let Some(output) = output else {
        warn!("Hyprland has no output to map onto — touch and pen will address the whole desktop");
        return None;
    };
    let names = [ident.touch.as_str(), ident.pen.as_str()];
    for attempt in 0..20 {
        if attempt > 0 && !updates.retry().await {
            return None;
        }
        if crate::hyprland::map_devices(&names, &output).await >= names.len() {
            return Some(output);
        }
    }
    warn!("Hyprland did not list both input devices within 5s — mapping incomplete");
    Some(output)
}

/// GNOME on Wayland: per-device settings keyed on the EDID triple; see
/// `gnome.rs`. The plain pointer has no such setting, so it keeps whatever
/// GNOME does with an absolute pointer.
async fn map_devices_on_gnome(
    pen_only: bool,
    ident: &DeviceIdentity,
    card: Option<u32>,
    updates: &MappingUpdates,
) -> Option<String> {
    let mine: Vec<String> = crate::vdisplay::evdi_connectors()
        .into_iter()
        .filter(|c| card.is_none_or(|want| c.card == want))
        .map(|c| c.name)
        .collect();
    crate::gnome::map_devices(
        UINPUT_VENDOR,
        ident.product_touch,
        ident.product_pen,
        &mine,
        pen_only,
        updates,
    )
    .await
}

/// Real X11 sessions other than Plasma: `xinput map-to-output`; see `x11.rs`.
async fn map_devices_on_x11(
    pen_only: bool,
    ident: &DeviceIdentity,
    card: Option<u32>,
    updates: &MappingUpdates,
) -> Option<String> {
    // The card watch wakes the mapper when capture connects. Probing before
    // then can map input to a different tablet and repeatedly rescan RandR.
    if !pen_only && card.is_none() {
        return None;
    }
    let connectors = crate::vdisplay::evdi_connectors();
    let output = if pen_only {
        let all: Vec<String> = connectors.into_iter().map(|c| c.name).collect();
        crate::x11::primary_output(&all).await
    } else {
        let mine: Vec<String> = connectors
            .into_iter()
            .filter(|c| card.is_none_or(|want| c.card == want))
            .map(|c| c.name)
            .collect();
        crate::x11::wait_active(&mine, std::time::Duration::from_secs(10), updates).await
    };
    if updates.pending() {
        return None;
    }
    let Some(output) = output else {
        warn!("X11 has no output to map onto — touch and pen will address the whole desktop");
        return None;
    };
    map_x11_output(pen_only, ident, output, updates).await
}

async fn map_x11_output(pen_only: bool, ident: &DeviceIdentity, output: String,
    updates: &MappingUpdates) -> Option<String> {
    if updates.pending() { return None; }
    if std::env::var("XDG_CURRENT_DESKTOP").unwrap_or_default().to_uppercase().contains("CINNAMON")
        && !crate::gnome::map_cinnamon_devices(UINPUT_VENDOR, ident.product_touch, ident.product_pen,
            (!pen_only).then_some(output.as_str())).await {
        warn!("Cinnamon did not accept its native input mapping; using XInput mapping");
    }
    let mapped = map_x11_devices(ident, &output, updates).await;
    if updates.pending() { return None; }
    if !mapped {
        warn!("xinput did not list and accept every input device within 5s — mapping incomplete");
    }
    (mapped || !updates.require_all).then_some(output)
}

async fn map_x11_devices(ident: &DeviceIdentity, output: &str, updates: &MappingUpdates) -> bool {
    let mut names = vec![ident.touch.as_str(), ident.pen.as_str()];
    if ident.device_count > 2 {
        names.push(ident.pointer.as_str());
    }
    for attempt in 0..20 {
        if (attempt > 0 && !updates.retry().await) || updates.pending() {
            return false;
        }
        if crate::x11::map_devices(&names, output).await >= names.len() {
            return true;
        }
    }
    false
}

/// Map, then tell the pointer device where that output sits on the desktop.
async fn map_and_note_area(
    pen_only: bool,
    ident: &DeviceIdentity,
    card: Option<u32>,
    devices: &Arc<std::sync::Mutex<InjectDevices>>,
    updates: &MappingUpdates,
) {
    let output = map_devices_to_output(pen_only, ident, card, updates).await;
    if updates.pending() {
        return;
    }
    let area = match output.as_deref() {
        Some(o) if crate::hyprland::active() => crate::hyprland::output_area(o).await,
        // Mapped to the output itself (xinput) or left to the desktop
        // (GNOME): the pen's own coordinates are already the right ones.
        Some(_) if crate::gnome::active() || crate::x11::active() => None,
        Some(o) => output_area_on_desktop(o).await,
        None => None,
    };
    if updates.pending() {
        return;
    }
    if let Ok(mut guard) = devices.lock() {
        guard.pointer_area = area;
        guard.mapped_output = output;
    }
    if let Some((x, y, w, h)) = area {
        info!(
            "Pointer area on the desktop: {:.0}%,{:.0}% + {:.0}%x{:.0}%",
            x * 100.0, y * 100.0, w * 100.0, h * 100.0
        );
    }
}

/// Where `output` sits on the desktop, as fractions of the whole desktop:
/// (x, y, width, height). `None` when the layout cannot be read.
///
/// Used only for the plain pointer device — see `InjectDevices::pointer_area`.
async fn output_area_on_desktop(output: &str) -> Option<(f64, f64, f64, f64)> {
    let outputs = kscreen_outputs().await?;
    let logical = |o: &serde_json::Value| -> Option<(f64, f64, f64, f64)> {
        let scale = o.get("scale").and_then(|v| v.as_f64()).unwrap_or(1.0).max(0.01);
        let id = o.get("currentModeId")?.as_str()?;
        let mode = o.get("modes")?.as_array()?.iter().find(|m| m.get("id").and_then(|v| v.as_str()) == Some(id))?;
        let w = mode.pointer("/size/width")?.as_f64()? / scale;
        let h = mode.pointer("/size/height")?.as_f64()? / scale;
        let x = o.pointer("/pos/x")?.as_f64()?;
        let y = o.pointer("/pos/y")?.as_f64()?;
        Some((x, y, w, h))
    };
    let mut mine = None;
    let (mut max_x, mut max_y) = (0.0f64, 0.0f64);
    for o in &outputs {
        if !o.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false) {
            continue;
        }
        let Some((x, y, w, h)) = logical(o) else { continue };
        max_x = max_x.max(x + w);
        max_y = max_y.max(y + h);
        if o.get("name").and_then(|v| v.as_str()) == Some(output) {
            mine = Some((x, y, w, h));
        }
    }
    let (x, y, w, h) = mine?;
    (max_x > 0.0 && max_y > 0.0).then(|| (x / max_x, y / max_y, w / max_x, h / max_y))
}

/// The outputs KWin currently knows, as reported by `kscreen-doctor -j`.
/// `None` when the tool is not there at all (not a KDE session).
async fn kscreen_outputs() -> Option<Vec<serde_json::Value>> {
    let out = tokio::process::Command::new("kscreen-doctor")
        .arg("-j")
        .output()
        .await
        .ok()?;
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).ok()?;
    Some(v.get("outputs")?.as_array()?.clone())
}

/// The output the devices should address in this mode, returned only once
/// KWin lists it as enabled.
///
/// Mapping is not something that can be done ahead of time: set `outputName`
/// while the virtual display is still being brought back and KWin keeps the
/// previous mapping, so after leaving graphics-tablet mode the pen and touch
/// would go on driving the laptop screen (issue #6). Leaving display mode has
/// the opposite problem — the physical screen is always there, but the EVDI
/// output is going away at that moment. So this polls the output list up to
/// `timeout` and only then falls back to the best name it knows, so a mapping
/// is at least attempted on a desktop where kscreen-doctor cannot answer.
async fn target_output(
    pen_only: bool,
    card: Option<u32>,
    timeout: std::time::Duration,
    updates: &MappingUpdates,
) -> Option<String> {
    let deadline = tokio::time::Instant::now() + timeout;
    while !updates.pending() {
        if pen_only {
            if let Some(name) = primary_non_evdi_output().await {
                return Some(name);
            }
            // No kscreen-doctor means no KDE session: nothing to wait for.
            kscreen_outputs().await?;
        } else {
            let connectors = crate::vdisplay::evdi_connectors();
            // This tablet's own card first; "any connected EVDI output" only
            // as a fallback while the card is not known yet.
            let fallback = connectors
                .iter()
                .find(|c| card.is_some_and(|want| c.card == want))
                .or_else(|| connectors.iter().find(|c| c.connected))
                .or_else(|| connectors.first())
                .map(|c| c.name.clone());
            let Some(outputs) = kscreen_outputs().await else {
                return fallback;
            };
            let mine: Vec<&str> = connectors
                .iter()
                .filter(|c| card.is_none_or(|want| c.card == want))
                .map(|c| c.name.as_str())
                .collect();
            let enabled = outputs.iter().find(|o| {
                let name = o.get("name").and_then(|v| v.as_str()).unwrap_or("");
                mine.contains(&name)
                    && o.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false)
            });
            if let Some(o) = enabled {
                return o.get("name").and_then(|v| v.as_str()).map(str::to_string);
            }
            if tokio::time::Instant::now() >= deadline {
                if fallback.is_some() {
                    warn!(
                        "EVDI output not enabled within {:?} — mapping onto {:?} anyway",
                        timeout, fallback
                    );
                }
                return fallback;
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return None;
        }
        if !updates.retry().await {
            return None;
        }
    }
    None
}

/// Owns a slot's devices even when it has no input server or tablet attached.
/// Removing any device from an X11 seat can invalidate GTK's logical touch device.
#[derive(Clone)]
pub(crate) struct InputDeviceSlot(Arc<Mutex<InjectDevices>>);

pub(crate) struct DisplayStandbyConsent {
    slot: InputDeviceSlot,
    generation: u64,
}

impl DisplayStandbyConsent {
    pub(crate) fn is_current(&self) -> bool {
        self.slot.0.lock().is_ok_and(|state| {
            state.session_generation == self.generation && state.display_standby
        })
    }
}

impl InputDeviceSlot {
    pub(crate) fn new(instance: u32) -> Self {
        Self(Arc::new(Mutex::new(InjectDevices::new(&DeviceIdentity::for_instance(instance)))))
    }

    pub(crate) fn display_standby_consent(&self) -> Option<DisplayStandbyConsent> {
        let state = self.0.lock().ok()?;
        state.display_standby.then(|| DisplayStandbyConsent {
            slot: self.clone(),
            generation: state.session_generation,
        })
    }

    pub(crate) fn role_epoch(&self) -> Option<RoleControlLease> {
        let state = self.0.lock().ok()?;
        Some(RoleControlLease { slot: self.clone(), generation: state.session_generation,
            nonce: state.role_epoch.clone()?, peer: state.role_peer })
    }

    #[cfg(test)]
    pub(crate) fn role_fixture(nonce: &str) -> Result<(Self, impl Drop)> {
        let slot = Self::new(0);
        let session = InputSession::claim(slot.0.clone())?;
        session.offer_role_epoch(Some(nonce.to_owned()), None);
        Ok((slot, session))
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub(crate) struct RoleControlPeer {
    pub(crate) relay: SocketAddr,
    pub(crate) backend: SocketAddr,
}

impl RoleControlPeer {
    pub(crate) fn at_backend(socket: &tokio::net::TcpStream) -> std::io::Result<Self> {
        Ok(Self { relay: socket.peer_addr()?, backend: socket.local_addr()? })
    }

    pub(crate) fn at_relay(socket: &tokio::net::TcpStream) -> std::io::Result<Self> {
        Ok(Self { relay: socket.local_addr()?, backend: socket.peer_addr()? })
    }
}

pub(crate) struct RoleControlLease {
    slot: InputDeviceSlot,
    generation: u64,
    nonce: String,
    peer: Option<RoleControlPeer>,
}

impl RoleControlLease {
    pub(crate) fn nonce(&self) -> &str { &self.nonce }
    pub(crate) fn peer(&self) -> Option<RoleControlPeer> { self.peer }

    pub(crate) fn replacement(&self) -> Option<Self> {
        let next = self.slot.role_epoch()?;
        (next.generation != self.generation && next.nonce != self.nonce).then_some(next)
    }

    fn lock_current(&self) -> Option<MutexGuard<'_, InjectDevices>> {
        self.slot.0.lock().ok().filter(|state| state.session_generation == self.generation
            && state.role_epoch.as_deref() == Some(&self.nonce) && state.role_peer == self.peer)
    }

    pub(crate) fn current(&self) -> bool {
        self.lock_current().is_some()
    }

    pub(crate) fn next_poll_serial(&self) -> Result<u64> {
        let mut state = self.lock_current().context("Display role control session changed")?;
        anyhow::ensure!(state.role_poll_serial < i64::MAX as u64, "Display role poll serial exhausted");
        state.role_poll_serial += 1;
        Ok(state.role_poll_serial)
    }
}

pub struct InputServer {
    config: InputConfig,
    device_slot: InputDeviceSlot,
    settings_tx: Option<watch::Sender<EncoderSettings>>,
    /// Which mode the daemon is in, and how the tablet changes it. Owned as a
    /// channel rather than a field because the mode is switchable at runtime
    /// and several parts of the daemon have to follow it.
    mode_tx: watch::Sender<bool>,
    latency: crate::latency::LatencyTracker,
    /// Woken when a client fails to authenticate, so the daemon can push the
    /// token to the app again over adb (a manually launched app never got
    /// one).
    relaunch: watch::Sender<()>,
    /// The EVDI card this tablet's helper opened, once known. The devices are
    /// mapped onto that card's connector, not onto "the first EVDI output" -
    /// with two tablets that would put both pens on one screen.
    card_rx: watch::Receiver<Option<u32>>,
    admission: Admission,
}

impl InputServer {
    pub fn new(
        config: InputConfig,
        settings_tx: Option<watch::Sender<EncoderSettings>>,
        mode_tx: watch::Sender<bool>,
        latency: crate::latency::LatencyTracker,
        relaunch: watch::Sender<()>,
        card_rx: watch::Receiver<Option<u32>>,
        device_slot: InputDeviceSlot,
        admission: Admission,
    ) -> Self {
        Self {
            config,
            device_slot,
            settings_tx,
            mode_tx,
            latency,
            relaunch,
            card_rx,
            admission,
        }
    }

    pub async fn run(&self, mut shutdown: watch::Receiver<bool>, listener: Option<TcpListener>) -> Result<()> {
        // Loopback only — see the note in stream.rs. This socket injects real
        // mouse/pen/touch events into the desktop through uinput, so exposing
        // it on the network hands over control of the machine.
        let addr = format!("127.0.0.1:{}", self.config.port);

        let listener = match listener {
            Some(listener) => listener,
            None => TcpListener::bind(&addr).await.with_context(|| format!("Failed to bind input server to {addr}"))?,
        };

        info!("Input server on ws://{}", addr);

        let mut ident = DeviceIdentity::for_instance(self.config.instance);
        if !self.config.pointer_handoff {
            ident.device_count = 2;
        }
        let uinput = self.device_slot.0.clone();
        let slot = uinput.clone();
        let ident_bg = ident.clone();
        let pointer_handoff = self.config.pointer_handoff;
        let startup = tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => return Ok(()),
            startup = self.admission.enter_when_open() => startup,
        };
        tokio::task::spawn_blocking(move || -> Result<()> {
            let _startup = startup;
            let mut devices = slot.lock().map_err(|_| anyhow::anyhow!("Input devices lock poisoned"))?;
            devices.ensure_devices(&ident_bg, pointer_handoff);
            devices.replace_session();
            devices.last_pen_pos = (0, 0);
            devices.pointer_area = None;
            devices.mapped_output = None;
            Ok(())
        }).await.context("initialize uinput devices")??;
        let mut tasks = JoinSet::new();

        // Follow the mode for as long as the daemon runs. A switch has to move
        // the pen and touch devices onto the other output, and drop anything
        // held at the moment of the switch — a finger or pen tip that was down
        // would otherwise stay down on a screen that is no longer listening.
        {
            let mut updates = MappingUpdates {
                require_all: false,
                mode: self.mode_tx.subscribe(),
                target: MappingTarget::Card(self.card_rx.clone()),
                owner: None,
            };
            let devices = uinput.clone();
            let ident_map = ident.clone();
            let mut output_changes = crate::x11::output_changes();
            let mut device_changes = crate::x11::device_changes();
            let admission = self.admission.clone();
            tasks.spawn(async move {
                'admission: loop {
                    admission.until_open().await;
                    let Some(_mapping) = admission.enter().await else { continue };
                    let mut paused = admission.subscribe();
                    let mut first = true;
                    loop {
                        if *paused.borrow() { continue 'admission; }
                        let pen_only = *updates.mode.borrow_and_update();
                        let card = match updates.target.snapshot() {
                            Some(MirrorTarget::Card(card)) => Some(card),
                            _ => None,
                        };
                        if !first {
                            if let Ok(mut guard) = devices.lock() {
                                guard.release_all();
                                guard.mapped_output = None;
                            }
                            info!(
                                "Mode is now {} — remapping input devices{}",
                                if pen_only { "pen-only" } else { "second screen" },
                                card.map(|c| format!(" (card{})", c)).unwrap_or_default()
                            );
                        }
                        first = false;
                        map_and_note_area(pen_only, &ident_map, card, &devices, &updates).await;

                        loop {
                            tokio::select! {
                                biased;
                                _ = admission::wait_paused(&mut paused) => continue 'admission,
                                r = updates.mode.changed() => { if r.is_err() { return; } }
                                r = updates.target.changed() => { if r.is_err() { return; } }
                                r = async {
                                    match output_changes.as_mut() {
                                        Some(rx) => rx.changed().await,
                                        None => std::future::pending().await,
                                    }
                                } => { if r.is_err() { output_changes = None; continue; } }
                                r = async {
                                    match device_changes.as_mut() {
                                        Some(rx) => rx.changed().await,
                                        None => std::future::pending().await,
                                    }
                                } => {
                                    if r.is_err() {
                                        device_changes = None;
                                    } else {
                                        let output = devices.lock().ok()
                                            .and_then(|devices| devices.mapped_output.clone());
                                        if let Some(output) = output {
                                            tokio::select! {
                                                _ = admission::wait_paused(&mut paused) => continue 'admission,
                                                _ = map_x11_devices(&ident_map, &output, &updates) => {}
                                            }
                                        }
                                    }
                                    continue;
                                }
                            }
                            break;
                        }
                    }
                }
            });
        }

        let config = self.config.clone();
        let media = Arc::new(MediaSessions::default());

        loop {
            let accept = tokio::select! {
                biased;
                _ = shutdown.wait_for(|stop| *stop) => break,
                _ = tasks.join_next(), if !tasks.is_empty() => continue,
                res = async { self.admission.until_open().await; listener.accept().await } => res,
            };

            let (socket, peer) = match accept {
                Ok(s) => s,
                Err(e) => {
                    error!("Input accept failed: {}", e);
                    continue;
                }
            };

            info!("Input client: {}", peer);
            let cfg = config.clone();
            let camera_sync_route = cfg.camera_sync_route.clone().filter(|_| peer.ip().is_loopback())
                .map(|mut route| {
                    // This TCP connection belongs to the route at accept time.
                    // Watch revisions revoke it even if the slot becomes eligible again.
                    let _ = route.borrow_and_update();
                    route
                });
            let settings = self.settings_tx.clone();
            let mode_tx = self.mode_tx.clone();
            let latency = self.latency.clone();
            let devices = uinput.clone();
            let relaunch = self.relaunch.clone();
            let media = media.clone();
            let admission = self.admission.clone();
            tasks.spawn(async move {
                let handler = async {
                    let mut paused = admission.subscribe();
                    let (ws, kind) = tokio::select! {
                        biased;
                        _ = admission::wait_paused(&mut paused) => return Ok(()),
                        connection = accept_connection(socket) => connection?,
                    };
                    if let Some(kind) = kind {
                        let Some(_activity) = admission.enter().await else { return Ok(()) };
                        return tokio::select! {
                            biased;
                            _ = admission::wait_paused(&mut paused) => Ok(()),
                            result = media.serve_routed(ws, kind, cfg.instance, cfg.media_token.as_deref(),
                                cfg.speaker_route, camera_sync_route) => result,
                        };
                    }
                    handle_connection(ws, cfg, settings, mode_tx, latency, devices, relaunch, admission).await
                };
                if let Err(e) = handler.await {
                    warn!("Input handler {}: {}", peer, e);
                }
            });
        }

        drop(listener);
        tasks.shutdown().await;
        if let Ok(mut devices) = uinput.lock() {
            devices.external.disable();
            devices.release_all();
        }
        Ok(())
    }
}

// Tungstenite's handshake callback returns an HTTP error response by value.
#[allow(clippy::result_large_err)]
async fn accept_connection(
    raw_stream: tokio::net::TcpStream,
) -> Result<(WebSocketStream<tokio::net::TcpStream>, Option<MediaKind>)> {
    raw_stream.set_nodelay(true).context("set TCP_NODELAY on tablet WebSocket")?;
    // Input events are small, and media uploads are split into 32 KiB chunks.
    let ws_cfg = WebSocketConfig {
        max_message_size: Some(64 * 1024),
        max_frame_size: Some(64 * 1024),
        ..Default::default()
    };
    let mut media_kind = None;
    let handshake = accept_hdr_async_with_config(raw_stream, |request: &Request, response: Response| {
        media_kind = MediaKind::from_path(request.uri().path());
        Ok(response)
    }, Some(ws_cfg));
    let ws_stream = tokio::time::timeout(std::time::Duration::from_secs(5), handshake)
        .await.context("WebSocket handshake timed out")?
        .context("WebSocket handshake failed")?;
    Ok((ws_stream, media_kind))
}

#[derive(Clone)]
pub struct MirrorInputConfig {
    pub token: String,
    pub input_token: String,
    pub codec: watch::Receiver<Option<crate::capture::Codec>>,
    pub instance: u32,
    pub speaker_token: String,
    pub(crate) speaker_route: watch::Receiver<SpeakerRoute>,
    pub target: watch::Receiver<Option<MirrorTarget>>,
    pub selection: Arc<Mutex<Option<MirrorSelection>>>,
    pub monitors: watch::Receiver<MirrorMonitors>,
    pub wake: Arc<tokio::sync::Notify>,
    pub video_switch: Arc<MirrorVideoSwitch>,
    pub latency: crate::latency::LatencyTracker,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MirrorSelection {
    Next,
    Source(MirrorSourceId),
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct MirrorMonitors {
    available: Arc<[(MirrorSourceId, u16)]>,
    pub selected: Option<u16>,
    last_source: Option<MirrorSourceId>,
    generation: u64,
}

impl MirrorMonitors {
    pub fn update(&mut self, available: Arc<[(MirrorSourceId, u16)]>,
        selected: Option<&(MirrorSourceId, u16)>) -> bool {
        let source_changed = selected.is_some_and(|(source, _)| self.last_source.as_ref() != Some(source));
        let monitor = selected.map(|(_, number)| *number);
        if self.available == available && self.selected == monitor && !source_changed {
            return false;
        }
        self.available = available;
        self.selected = monitor;
        if let Some((source, _)) = selected.filter(|_| source_changed) {
            self.last_source = Some(source.clone());
            self.generation = self.generation.wrapping_add(1);
        }
        true
    }

    pub fn active_source(&self) -> Option<&MirrorSourceId> {
        self.selected.and(self.last_source.as_ref())
    }

    fn text_override(&self, selected: Option<&(u64, String)>) -> Option<String> {
        selected.filter(|(generation, _)| *generation == self.generation).map(|(_, monitor)| monitor.clone())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MirrorVideoPhase {
    Pause,
    Resume,
    Restart,
}

struct MirrorVideoRequest {
    id: u64,
    phase: MirrorVideoPhase,
    reply: tokio::sync::oneshot::Sender<bool>,
}

/// One video transaction at a time for the latest authenticated connection.
#[derive(Default)]
pub struct MirrorVideoSwitch {
    client: Mutex<Option<MirrorVideoClient>>,
    next_id: std::sync::atomic::AtomicU64,
}

struct MirrorVideoClient {
    requests: tokio::sync::mpsc::Sender<MirrorVideoRequest>,
    pause: bool,
    restart: bool,
}

pub struct PausedMirrorVideo {
    client: tokio::sync::mpsc::Sender<MirrorVideoRequest>,
    id: u64,
}

impl PausedMirrorVideo {
    pub async fn resume(self, first_frame_timeout: std::time::Duration) -> bool {
        request_mirror_video(&self.client, self.id, MirrorVideoPhase::Resume, first_frame_timeout).await
    }
}

async fn request_mirror_video(
    client: &tokio::sync::mpsc::Sender<MirrorVideoRequest>, id: u64,
    phase: MirrorVideoPhase, timeout: std::time::Duration,
) -> bool {
    let (reply, result) = tokio::sync::oneshot::channel();
    if client.try_send(MirrorVideoRequest { id, phase, reply }).is_err() {
        return false;
    }
    matches!(tokio::time::timeout(timeout, result).await, Ok(Ok(true)))
}

impl MirrorVideoSwitch {
    fn attach(&self, pause: bool, restart: bool) -> Option<tokio::sync::mpsc::Receiver<MirrorVideoRequest>> {
        let endpoints = (pause || restart).then(|| tokio::sync::mpsc::channel(1));
        let mut client = self.client.lock().unwrap();
        match endpoints {
            Some((send, receive)) => {
                *client = Some(MirrorVideoClient { requests: send, pause, restart });
                Some(receive)
            }
            None => {
                *client = None;
                None
            }
        }
    }

    pub fn available(&self) -> bool {
        self.client.lock().unwrap().as_ref().is_some_and(|client| client.pause && !client.requests.is_closed())
    }

    pub fn can_restart(&self) -> bool {
        self.client.lock().unwrap().as_ref().is_some_and(|client| client.restart && !client.requests.is_closed())
    }

    fn next_request_id(&self) -> u64 {
        self.next_id.fetch_add(1, std::sync::atomic::Ordering::Relaxed).wrapping_add(1)
    }

    pub async fn restart(&self, timeout: std::time::Duration) -> bool {
        let Some(client) = self.client.lock().unwrap().as_ref()
            .filter(|client| client.restart).map(|client| client.requests.clone()) else { return false; };
        request_mirror_video(&client, self.next_request_id(), MirrorVideoPhase::Restart, timeout).await
    }

    pub async fn pause(&self, timeout: std::time::Duration) -> Option<PausedMirrorVideo> {
        let client = self.client.lock().unwrap().as_ref()
            .filter(|client| client.pause)?.requests.clone();
        let id = self.next_request_id();
        // Hold the exact sender through resume. A newly authenticated control
        // socket cannot own a pause acknowledged by its predecessor.
        request_mirror_video(&client, id, MirrorVideoPhase::Pause, timeout)
            .await.then_some(PausedMirrorVideo { client, id })
    }
}

fn acknowledge_mirror_video(pending: &mut Option<MirrorVideoRequest>, id: u64,
    paused: bool, ready: bool) {
    if pending.as_ref().is_some_and(|request| request.id == id && (request.phase == MirrorVideoPhase::Pause) == paused) {
        let _ = pending.take().unwrap().reply.send(ready);
    }
}

pub async fn serve_mirror(
    listener: TcpListener,
    config: MirrorInputConfig,
    mut shutdown: watch::Receiver<bool>,
    device_slot: InputDeviceSlot,
    admission: Admission,
) -> Result<()> {
    let devices = device_slot.0;
    let mapping_serial = Arc::new(tokio::sync::Mutex::new(()));
    let text_monitor_picker = crate::x11::text_input::supported();
    let speakers = Arc::new(MediaSessions::default());
    let mut clients = JoinSet::new();
    loop {
        let (socket, _) = tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => return Ok(()),
            _ = clients.join_next(), if !clients.is_empty() => continue,
            result = async { admission.until_open().await; listener.accept().await } => result?,
        };
        let mut config = config.clone();
        let speakers = speakers.clone();
        let devices = devices.clone();
        let mapping_serial = mapping_serial.clone();
        let admission = admission.clone();
        clients.spawn(async move {
            let mut paused = admission.subscribe();
            let (mut ws, media) = tokio::select! {
                biased;
                _ = admission::wait_paused(&mut paused) => return Ok(()),
                connection = accept_connection(socket) => connection?,
            };
            if media == Some(MediaKind::Speaker) {
                let Some(_activity) = admission.enter().await else { return Ok(()) };
                return tokio::select! {
                    biased;
                    _ = admission::wait_paused(&mut paused) => Ok(()),
                    result = speakers.serve_routed(ws, MediaKind::Speaker, config.instance,
                        Some(&config.speaker_token), Some(config.speaker_route), None) => result,
                };
            }
            if media.is_some() {
                return Ok(());
            }
            let Some(auth) = receive_input_auth(&mut ws).await else { return Ok(()) };
            let privileged = crate::runtime::token_matches(&config.input_token, &auth.token);
            if !privileged && !crate::runtime::token_matches(&config.token, &auth.token) {
                return Ok(());
            }
            // A client may authenticate just before the new video forward is
            // committed. Wait for its actual rendition before naming a codec.
            let codec = *tokio::time::timeout(std::time::Duration::from_secs(3),
                config.codec.wait_for(Option::is_some)).await??;
            let Some(codec) = codec else { return Ok(()) };
            let mut greeting = serde_json::json!({
                "status": "connected",
                "codec": codec.name(),
                "pen_only": false,
                "media_speaker": true,
                "mirror": true,
            });
            if privileged {
                greeting["mirror_control"] = true.into();
                greeting["mirror_monitor_picker"] = true.into();
                greeting["external_input"] = true.into();
                greeting["text_input"] = true.into();
                greeting["text_monitor_picker"] = text_monitor_picker.into();
                greeting["display_standby"] = crate::display_standby::supported().into();
                if auth.mirror_video_restart && codec == crate::capture::Codec::H264
                    && config.speaker_route.borrow().is_pan()
                {
                    greeting["preview_decoder_output"] = true.into();
                }
            }
            ws.send(Message::Text(greeting.to_string())).await?;
            if privileged {
                return handle_mirror_input(ws, config, devices, mapping_serial,
                    auth.mirror_video_pause, auth.mirror_video_restart, auth.role_epoch,
                    apply_mirror_mapping, admission).await;
            }
            // An older Android client can start its decoder using the video
            // credential, with no access to mirror controls.
            while let Some(message) = ws.next().await {
                if message?.is_close() {
                    break;
                }
            }
            Ok::<(), anyhow::Error>(())
        });
    }
}

async fn handle_mirror_input<Apply, Applied>(
    mut ws: WebSocketStream<tokio::net::TcpStream>,
    config: MirrorInputConfig,
    devices: Arc<Mutex<InjectDevices>>,
    mapping_serial: Arc<tokio::sync::Mutex<()>>,
    supports_video_pause: bool,
    supports_video_restart: bool,
    role_epoch: Option<String>,
    apply_mapping: Apply,
    admission: Admission,
) -> Result<()>
where
    Apply: Fn(MirrorMappingRequest) -> Applied + Send,
    Applied: std::future::Future<Output = Result<Option<String>>> + Send + 'static,
{
    let Some(_activity) = admission.enter().await else { return Ok(()) };
    let mut paused = admission.subscribe();
    let session = InputSession::claim(devices)?;
    let latency = config.latency;
    let (mut switches, preview_control) = {
        let Some(mut current) = session.lock_current() else { return Ok(()) };
        current.set_role_epoch(role_epoch, RoleControlPeer::at_backend(ws.get_ref()).ok());
        let switches = config.video_switch.attach(supports_video_pause, supports_video_restart);
        let preview_control = latency.begin_mirror_control(config.speaker_route.clone(), config.codec.clone(),
            supports_video_restart);
        (switches, preview_control)
    };
    let mut pending_video: Option<MirrorVideoRequest> = None;
    let (mode, _) = watch::channel(false);
    let (input_enabled, input_rx) = watch::channel(false);
    let mut mapping = MappingUpdates {
        mode: input_rx, target: MappingTarget::Mirror(config.target), require_all: true,
        owner: Some(MappingOwner { devices: session.devices.clone(), generation: session.generation }),
    };
    let mut ident = DeviceIdentity::for_instance(config.instance);
    ident.device_count = 2;
    let mut device_changes = crate::x11::device_changes();
    let mut mapped = false;
    let mut remap = false;
    let mut mapping_task: Option<tokio::task::JoinHandle<Result<Option<String>>>> = None;
    let mut external_request = None;
    let mut text_override: Option<(u64, String)> = None;
    let mut offered_monitors = None;
    loop {
        if *paused.borrow() { return Ok(()) }
        if remap && mapping_task.is_none() {
            remap = false;
            let enabled = *mapping.mode.borrow_and_update();
            if let Some(target) = mapping.target.snapshot().filter(|_| enabled) {
                let operation = apply_mapping(MirrorMappingRequest {
                    updates: mapping.clone(), target, ident: ident.clone(), serial: mapping_serial.clone(),
                });
                let admission = admission.clone();
                mapping_task = Some(tokio::spawn(async move {
                    let Some(_mapping) = admission.enter().await else { return Ok(None) };
                    operation.await
                }));
            }
        }
        let message = tokio::select! {
            biased;
            _ = admission::wait_paused(&mut paused) => return Ok(()),
            result = mapping.target.changed() => {
                result?;
                mapped = false;
                suspend_mirror_input(&session);
                remap = true;
                continue;
            }
            result = async {
                match device_changes.as_mut() {
                    Some(rx) => rx.changed().await,
                    None => std::future::pending().await,
                }
            } => {
                if result.is_err() {
                    device_changes = None;
                } else if *mapping.mode.borrow() {
                    remap = true;
                }
                continue;
            }
            result = async {
                match mapping_task.as_mut() {
                    Some(task) => task.await,
                    None => std::future::pending().await,
                }
            } => {
                mapping_task = None;
                if remap || mapping.pending() {
                    continue;
                }
                let output = result??;
                {
                    let Some(mut state) = session.lock_current() else { return Ok(()) };
                    mapped = output.is_some();
                    state.mapped_output = output;
                }
                restore_mirror_external(&mut ws, &session, &mapping, config.instance, external_request, mapped).await?;
                continue;
            }
            request = async {
                match switches.as_mut() {
                    Some(switches) => switches.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                let Some(request) = request else { return Ok(()) };
                if request.reply.is_closed() {
                    continue;
                }
                if session.lock_current().is_none() {
                    return Ok(());
                }
                let status = match request.phase {
                    MirrorVideoPhase::Pause => "mirror_video_pause",
                    MirrorVideoPhase::Resume => "mirror_video_resume",
                    MirrorVideoPhase::Restart => "mirror_video_restart",
                };
                let message = Message::Text(serde_json::json!({
                    "status": status, "request": request.id,
                }).to_string());
                tokio::time::timeout(std::time::Duration::from_secs(1), ws.send(message)).await??;
                pending_video = Some(request);
                continue;
            }
            message = ws.next() => message,
        };
        let Some(message) = message else { return Ok(()) };
        let message = message?;
        if message.is_close() {
            return Ok(());
        }
        let Message::Text(text) = message else { continue };
        let Ok(event) = serde_json::from_str(&text) else { continue };
        if session.lock_current().is_none() {
            return Ok(());
        }
        match event {
            InputEvent::MirrorNext => {
                *config.selection.lock().unwrap() = Some(MirrorSelection::Next);
                config.wake.notify_one();
            }
            InputEvent::MirrorMonitors => {
                let reply = {
                    let monitors = config.monitors.borrow();
                    offered_monitors = Some(monitors.available.clone());
                    let numbers: Vec<_> = monitors.available.iter().map(|(_, number)| *number).collect();
                    serde_json::json!({"status": "mirror_monitors", "monitors": numbers,
                        "selected": monitors.selected})
                };
                tokio::time::timeout(std::time::Duration::from_secs(1),
                    ws.send(Message::Text(reply.to_string()))).await??;
            }
            InputEvent::MirrorSelect { monitor } => {
                let source = {
                    let current = config.monitors.borrow();
                    offered_monitors.as_ref().and_then(|offered| {
                        offered.iter().find(|(_, number)| *number == monitor)
                    })
                        .filter(|(source, _)| current.available.iter().any(|(active, _)| active == source))
                        .map(|(source, _)| source.clone())
                };
                if let Some(source) = source {
                    *config.selection.lock().unwrap() = Some(MirrorSelection::Source(source));
                    config.wake.notify_one();
                } else {
                    let reply = serde_json::json!({"status": "mirror_monitor_unavailable"});
                    tokio::time::timeout(std::time::Duration::from_secs(1),
                        ws.send(Message::Text(reply.to_string()))).await??;
                }
            }
            InputEvent::MirrorInput { enabled: next } => {
                mapped = false;
                suspend_mirror_input(&session);
                input_enabled.send_replace(next);
                remap = true;
            }
            InputEvent::ExternalControl { request, enabled: external_enabled } => {
                external_request = external_enabled.then_some(request);
                if external_enabled {
                    restore_mirror_external(&mut ws, &session, &mapping, config.instance, external_request, mapped).await?;
                } else if let Some(mut state) = session.lock_current() {
                    state.external.disable();
                }
            }
            InputEvent::MirrorVideoPaused { request, ready } =>
                acknowledge_mirror_video(&mut pending_video, request, true, ready),
            InputEvent::MirrorVideoReady { request, ready } =>
                acknowledge_mirror_video(&mut pending_video, request, false, ready),
            InputEvent::PreviewDecoderOutput { seq } => {
                let Some(_current) = session.lock_current() else { return Ok(()) };
                preview_control.release_preview_credit(seq);
            }
            InputEvent::Rendered { seq, decode_us, surface_us, release_us, presented } => {
                let Some(_current) = session.lock_current() else { return Ok(()) };
                preview_control.acknowledge(seq, decode_us, surface_us, release_us, presented != Some(false));
            }
            InputEvent::TextMonitors => {
                let selected = config.monitors.borrow().text_override(text_override.as_ref());
                tokio::time::timeout(std::time::Duration::from_secs(1), ws.send(text_monitors_message(selected).await)).await??;
            }
            InputEvent::TextMonitorSelect { monitor } if crate::x11::text_input::supported() => {
                let generation = config.monitors.borrow().generation;
                if text_monitor_is_available(monitor.as_deref()).await {
                    text_override = monitor.map(|name| (generation, name));
                } else {
                    ws.send(text_monitor_unavailable()).await?;
                }
            }
            InputEvent::DisplayStandby { enabled } if crate::display_standby::supported() => {
                session.set_display_standby(enabled);
            }
            InputEvent::TextInput { text } => {
                let selected = config.monitors.borrow().text_override(text_override.as_ref());
                let result = if mapped && !mapping.pending() {
                    paste_text(&session, config.instance, text, selected).await
                } else {
                    Err(anyhow::anyhow!("Mirror input is not active"))
                };
                ws.send(text_status(result)).await?;
            }
            event @ (InputEvent::Touch { .. } | InputEvent::Pen { .. } | InputEvent::Rel { .. }
                | InputEvent::Scroll { .. } | InputEvent::Button { .. } | InputEvent::ExternalEvent { .. })
                if mapped && !mapping.pending() =>
            {
                dispatch_event(event, &session, &None, &mode, &latency).await;
            }
            _ => {}
        }
    }
}

async fn restore_mirror_external(
    ws: &mut WebSocketStream<tokio::net::TcpStream>,
    session: &InputSession,
    mapping: &MappingUpdates,
    instance: u32,
    request: Option<i32>,
    mapped: bool,
) -> Result<()> {
    let Some(request) = request.filter(|_| mapped && !mapping.pending()) else { return Ok(()) };
    ensure_external_devices(session.devices.clone(), instance).await?;
    if mapping.pending() {
        return Ok(());
    }
    let Some(ready) = session.lock_current().map(|mut state| {
        state.external.enabled = state.external.devices.is_some();
        state.external.enabled
    }) else { return Ok(()) };
    tokio::time::timeout(std::time::Duration::from_secs(1), ws.send(external_status(request, ready))).await??;
    Ok(())
}

fn suspend_mirror_input(session: &InputSession) {
    if let Some(mut state) = session.lock_current() {
        state.external.disable();
        state.release_all();
        state.mapped_output = None;
    }
}

struct MirrorMappingRequest {
    updates: MappingUpdates,
    target: MirrorTarget,
    ident: DeviceIdentity,
    serial: Arc<tokio::sync::Mutex<()>>,
}

async fn apply_mirror_mapping(request: MirrorMappingRequest) -> Result<Option<String>> {
    let MirrorMappingRequest { updates, target, ident, serial } = request;
    // Let an in-flight native operation finish even after its socket closes.
    // Drop queued work as soon as its request stops being current.
    let mut enabled = updates.mode.clone();
    let mut destination = updates.target.clone();
    let _operation = tokio::select! {
        biased;
        _ = enabled.changed() => return Ok(None),
        _ = destination.changed() => return Ok(None),
        operation = serial.lock() => operation,
    };
    if updates.pending() {
        return Ok(None);
    }
    let owner = updates.owner.clone().context("missing mirror input owner")?;
    let ident_for_setup = ident.clone();
    let live_setup = updates.clone();
    let created = tokio::task::spawn_blocking(move || {
        if live_setup.pending() {
            return Ok(false);
        }
        let mut state = owner.devices.lock().map_err(|_| anyhow::anyhow!("Input devices lock poisoned"))?;
        if state.session_generation != owner.generation {
            return Ok(false);
        }
        Ok::<_, anyhow::Error>(state.create_devices(&ident_for_setup, false))
    }).await??;
    if created {
        // Discovery must not suspend the WebSocket while it holds the device lock.
        tokio::time::sleep(UINPUT_DISCOVERY_DELAY).await;
    }
    if updates.pending() {
        return Ok(None);
    }
    Ok(match target {
        MirrorTarget::Card(card) => map_devices_to_output(false, &ident, Some(card), &updates).await,
        MirrorTarget::X11Output(name) => map_x11_output(false, &ident, name, &updates).await,
    })
}

async fn authenticate_input(
    stream: &mut (impl futures_util::Stream<
        Item = Result<Message, tokio_tungstenite::tungstenite::Error>,
    > + Unpin),
    expected: &str,
) -> Option<InputAuth> {
    receive_input_auth(stream).await.filter(|auth| crate::runtime::token_matches(expected, &auth.token))
}

struct InputAuth {
    token: String,
    mirror_video_pause: bool,
    mirror_video_restart: bool,
    role_epoch: Option<String>,
}

async fn receive_input_auth(
    stream: &mut (impl futures_util::Stream<
        Item = Result<Message, tokio_tungstenite::tungstenite::Error>,
    > + Unpin),
) -> Option<InputAuth> {
    match tokio::time::timeout(std::time::Duration::from_secs(3), stream.next()).await {
        Ok(Some(Ok(Message::Text(text)))) => match serde_json::from_str(&text).ok()? {
            InputEvent::Auth { token, mirror_video_pause, mirror_video_restart, role_epoch } =>
                Some(InputAuth { token, mirror_video_pause, mirror_video_restart, role_epoch }),
            _ => None,
        },
        _ => None,
    }
}

// A blocking read can outlive its connection. Limit it across replacements
// and tablet slots, since they all read the same host configuration.
static AUTO_RESOLUTION_READ: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
static EXTERNAL_DEVICE_SETUP: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
static CLIPBOARD_PASTE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static X11_CLIPBOARD: Mutex<Option<arboard::Clipboard>> = Mutex::new(None);

async fn ensure_external_devices(devices: Arc<Mutex<InjectDevices>>, instance: u32) -> Result<()> {
    let permit = EXTERNAL_DEVICE_SETUP.acquire().await?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let lock = || devices.lock().map_err(|_| anyhow::anyhow!("Input devices lock poisoned"));
        let initialized = lock()?.external.devices.is_some();
        if !initialized {
            let external = external::Devices::create(instance)?;
            lock()?.external.devices = Some(external);
        }
        Ok(())
    }).await.context("create uinput keyboard and mouse")?
}

async fn text_monitors_message(selected: Option<String>) -> Message {
    let monitors = tokio::task::spawn_blocking(crate::x11::text_input::list).await;
    let list = match monitors {
        Ok(Ok(list)) => list,
        other => {
            tracing::debug!(?other, "Could not list monitors for text input");
            Vec::new()
        }
    };
    Message::Text(serde_json::json!({ "status": "text_monitors", "monitors": list, "selected": selected }).to_string())
}

async fn text_monitor_is_available(monitor: Option<&str>) -> bool {
    let Some(monitor) = monitor.map(str::to_owned) else { return true };
    tokio::task::spawn_blocking(move || crate::x11::text_input::list().is_ok_and(|list| list.contains(&monitor)))
        .await.unwrap_or(false)
}

fn text_monitor_unavailable() -> Message {
    Message::Text(serde_json::json!({ "status": "text_monitor_unavailable" }).to_string())
}

async fn paste_text(session: &InputSession, instance: u32, text: String, monitor: Option<String>) -> Result<()> {
    anyhow::ensure!(!text.is_empty() && text.len() <= 4096 && !text.contains(['\0', '\n', '\r']), "Invalid clipboard text");
    let _lease = CLIPBOARD_PASTE.lock().await;
    ensure_external_devices(session.devices.clone(), instance).await?;
    let target = {
        let state = session.lock_current().context("Input session ended")?;
        if crate::x11::text_input::supported() {
            Some(monitor.or_else(|| state.mapped_output.clone()).context("No displayed input monitor")?)
        } else {
            monitor
        }
    };
    let shortcut = set_desktop_clipboard(text, target).await?;
    let mut state = session.lock_current().context("Input session ended")?;
    state.external.paste(shortcut)
}

async fn set_desktop_clipboard(text: String, monitor: Option<String>) -> Result<external::PasteShortcut> {
    use tokio::io::AsyncWriteExt;

    if std::env::var_os("WAYLAND_DISPLAY").is_none()
        || std::env::var("XDG_SESSION_TYPE").as_deref() == Ok("x11")
    {
        return tokio::task::spawn_blocking(move || {
            let mut owner = X11_CLIPBOARD.lock().map_err(|_| anyhow::anyhow!("Clipboard lock poisoned"))?;
            if owner.is_none() {
                *owner = Some(arboard::Clipboard::new().context("Open the desktop clipboard")?);
            }
            let target = monitor.as_deref().map(crate::x11::text_input::focus).transpose()?;
            owner.as_mut().unwrap().set_text(text).context("Set the desktop clipboard")?;
            let focused = crate::x11::focused_paste_window();
            anyhow::ensure!(target.is_none() || target == focused.map(|(window, _)| window),
                "The text input window lost focus");
            Ok(if focused.is_some_and(|(_, shift_paste)| shift_paste) {
                external::PasteShortcut::Terminal
            } else {
                external::PasteShortcut::Standard
            })
        }).await?;
    }
    anyhow::ensure!(monitor.is_none(), "Monitor targeting requires an X11 desktop");
    let mut child = tokio::process::Command::new("wl-copy")
        .args(["--type", "text/plain;charset=utf-8"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .context("Start wl-copy for clipboard input")?;
    let mut stdin = child.stdin.take().context("Open clipboard input")?;
    let status = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        stdin.write_all(text.as_bytes()).await?;
        drop(stdin);
        child.wait().await
    }).await?.context("Write text to the desktop clipboard")?;
    anyhow::ensure!(status.success(), "Clipboard command failed: {status}");
    Ok(external::PasteShortcut::Standard)
}

fn text_status(result: Result<()>) -> Message {
    if let Err(error) = &result {
        warn!("Could not paste tablet text: {error:#}");
    }
    Message::Text(serde_json::json!({ "status": "text_input", "ready": result.is_ok() }).to_string())
}

fn external_status(request: i32, ready: bool) -> Message {
    Message::Text(serde_json::json!({
        "status": "external_input",
        "request": request,
        "ready": ready,
    }).to_string())
}

struct ReportedResolution {
    width: u32,
    height: u32,
    width_mm: u32,
    height_mm: u32,
    panel_fps: Option<u32>,
}

impl ReportedResolution {
    fn apply(
        self,
        input_session: &InputSession,
        settings_tx: &watch::Sender<EncoderSettings>,
        enabled: bool,
    ) {
        // The authenticated connection might have been replaced during I/O.
        let Some(guard) = input_session.lock_current() else { return };
        let Self { width, height, width_mm, height_mm, panel_fps } = self;
        let applied = EncoderSettings::update(settings_tx, |settings| {
            if let Some(panel_fps) = panel_fps {
                settings.panel_fps = Some(panel_fps);
            }
            if enabled {
                settings.width = width;
                settings.height = height;
                settings.width_mm = width_mm;
                settings.height_mm = height_mm;
            }
        });
        drop(guard);
        if enabled && applied.is_some() {
            info!(
                "Auto-resolution: switching virtual display to {}x{} ({}x{} mm)",
                width, height, width_mm, height_mm
            );
        }
    }
}

async fn handle_connection(
    ws_stream: WebSocketStream<tokio::net::TcpStream>,
    config: InputConfig,
    settings_tx: Option<watch::Sender<EncoderSettings>>,
    mode_tx: watch::Sender<bool>,
    latency: crate::latency::LatencyTracker,
    uinput: Arc<std::sync::Mutex<InjectDevices>>,
    relaunch: watch::Sender<()>,
    admission: Admission,
) -> Result<()> {
    let Some(_activity) = admission.enter().await else { return Ok(()) };
    let mut paused = admission.subscribe();
    let peer = RoleControlPeer::at_backend(ws_stream.get_ref()).ok();
    let (mut ws_sender, mut ws_receiver) = ws_stream.split();
    let mut mode_rx = mode_tx.subscribe();
    // The stream settings as they are now, and a way to hear when they change.
    let mut settings_rx = settings_tx.as_ref().map(|t| t.subscribe());
    let current_settings = |tx: &Option<watch::Sender<EncoderSettings>>| {
        tx.as_ref().map(|t| {
            let s = t.borrow();
            (s.fps, s.bitrate, s.frame_rate_choice(), s.fps_global_auto, s.codec())
        })
    };

    // Authenticate before anything else happens: no greeting, no events.
    let mut role_epoch = None;
    if let Some(expected) = config.token.as_deref() {
        let Some(auth) = authenticate_input(&mut ws_receiver, expected).await else {
            // The app reconnects every two seconds; after a handful of these
            // the log has made its point.
            static DROPS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
            let n = DROPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if n < 5 {
                warn!("Input client did not authenticate — dropped. Re-sending the token to the app.");
            } else if n == 5 {
                warn!("Further unauthenticated clients will be dropped quietly.");
            }
            // Most likely the app was started by hand and never received a
            // token. Launching it again over adb delivers one.
            relaunch.send_replace(());
            let _ = ws_sender.send(Message::Close(None)).await;
            return Ok(());
        };
        role_epoch = auth.role_epoch;
    }

    let codec_name = |codec: Option<crate::capture::Codec>| {
        codec.map(|codec| codec.name().to_owned()).unwrap_or_else(|| config.codec.clone())
    };
    let mut last_sent = current_settings(&settings_tx);
    let supports_external = config.token.is_some();
    let supports_text_monitor = supports_external && crate::x11::text_input::supported();
    let supports_display_standby = supports_external && crate::display_standby::supported();
    let mut text_override = None;
    let resp = InputResponse {
        status: "connected".to_string(),
        width: config.virtual_width,
        height: config.virtual_height,
        codec: codec_name(last_sent.map(|s| s.4)),
        pen_only: *mode_rx.borrow_and_update(),
        media: config.media_token.is_some(),
        media_speaker: config.media_token.is_some(),
        external_input: supports_external,
        text_input: supports_external,
        text_monitor_picker: supports_text_monitor,
        display_standby: supports_display_standby,
        fps: last_sent.map(|s| s.0),
        bitrate_kbps: last_sent.map(|s| s.1),
        fps_choice: last_sent.map(|s| s.2),
        fps_global_auto: last_sent.map(|s| s.3),
    };

    ws_sender
        .send(Message::Text(serde_json::to_string(&resp)?))
        .await?;
    let input_session = InputSession::claim(uinput)?;
    input_session.offer_role_epoch(role_epoch, peer);
    let mut resolution_checks = JoinSet::new();
    let mut pending_resolution: Option<ReportedResolution> = None;
    let mut external_setup = JoinSet::new();
    let mut external_request = None;

    loop {
        if *paused.borrow() { break; }
        if resolution_checks.is_empty() {
            if let Some(resolution) = pending_resolution.take() {
                resolution_checks.spawn(async move {
                    let permit = AUTO_RESOLUTION_READ.acquire().await?;
                    let enabled = tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        crate::config::FileConfig::load().auto_resolution
                    })
                    .await
                    .context("read auto-resolution setting")?;
                    Ok::<_, anyhow::Error>((resolution, enabled))
                });
            }
        }
        let msg = tokio::select! {
            _ = admission::wait_paused(&mut paused) => break,
            Some(result) = external_setup.join_next(), if !external_setup.is_empty() => {
                if let Err(error) = result.context("external input setup").and_then(|result| result) {
                    warn!("Could not set up external input: {error:#}");
                }
                let Some(ready) = input_session.lock_current().map(|mut state| {
                    state.external.enabled = external_request.is_some() && state.external.devices.is_some();
                    state.external.enabled
                }) else { break };
                if let Some(request) = external_request {
                    tokio::time::timeout(std::time::Duration::from_secs(1),
                        ws_sender.send(external_status(request, ready))).await??;
                }
                continue;
            }
            Some(result) = resolution_checks.join_next(), if !resolution_checks.is_empty() => {
                // The newest report gets its own policy read. Do not publish
                // an obsolete size while a newer report is waiting.
                if pending_resolution.is_none() {
                    match result.context("resolution check").and_then(|result| result) {
                        Ok((resolution, enabled)) => {
                            if let Some(tx) = &settings_tx {
                                resolution.apply(&input_session, tx, enabled);
                            }
                        }
                        Err(error) => warn!("Could not check auto-resolution: {error:#}"),
                    }
                }
                continue;
            }
            incoming = ws_receiver.next() => match incoming {
                Some(m) => m,
                None => break,
            },
            // The mode changed — here, from the GUI, or from the command line.
            // Whoever changed it, the tablet has to hear about it: it decides
            // from this whether to expect a video stream at all.
            changed = mode_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let pen_only = *mode_rx.borrow();
                let now = current_settings(&settings_tx);
                let resp = InputResponse {
                    status: "mode".to_string(),
                    width: config.virtual_width,
                    height: config.virtual_height,
                    codec: codec_name(now.map(|s| s.4)),
                    pen_only,
                    media: config.media_token.is_some(),
                    media_speaker: config.media_token.is_some(),
                    external_input: supports_external,
                    text_input: supports_external,
                    text_monitor_picker: supports_text_monitor,
                    display_standby: supports_display_standby,
                    fps: now.map(|s| s.0),
                    bitrate_kbps: now.map(|s| s.1),
                    fps_choice: now.map(|s| s.2),
                    fps_global_auto: now.map(|s| s.3),
                };
                last_sent = now;
                if ws_sender
                    .send(Message::Text(serde_json::to_string(&resp)?))
                    .await
                    .is_err()
                {
                    break;
                }
                continue;
            }
            // The stream settings changed — from the GUI, the config file or
            // this very tablet. Tell it the numbers only when fps or bitrate
            // or codec really differs from what it was last told: the settings also
            // change for reasons the tablet does not care about.
            changed = async {
                match settings_rx.as_mut() {
                    Some(rx) => rx.changed().await.is_ok(),
                    None => std::future::pending::<bool>().await,
                }
            } => {
                if !changed {
                    settings_rx = None;
                    continue;
                }
                let now = current_settings(&settings_tx);
                if now == last_sent {
                    continue;
                }
                last_sent = now;
                let resp = InputResponse {
                    status: "settings".to_string(),
                    width: config.virtual_width,
                    height: config.virtual_height,
                    codec: codec_name(now.map(|s| s.4)),
                    pen_only: *mode_rx.borrow(),
                    media: config.media_token.is_some(),
                    media_speaker: config.media_token.is_some(),
                    external_input: supports_external,
                    text_input: supports_external,
                    text_monitor_picker: supports_text_monitor,
                    display_standby: supports_display_standby,
                    fps: now.map(|s| s.0),
                    bitrate_kbps: now.map(|s| s.1),
                    fps_choice: now.map(|s| s.2),
                    fps_global_auto: now.map(|s| s.3),
                };
                if ws_sender
                    .send(Message::Text(serde_json::to_string(&resp)?))
                    .await
                    .is_err()
                {
                    break;
                }
                continue;
            }
        };

        match msg {
            Ok(Message::Text(text)) => match serde_json::from_str::<InputEvent>(&text) {
                Ok(InputEvent::TextMonitors) if supports_text_monitor => {
                    let response = text_monitors_message(text_override.clone()).await;
                    tokio::time::timeout(std::time::Duration::from_secs(1), ws_sender.send(response)).await??;
                }
                Ok(InputEvent::DisplayStandby { enabled }) if supports_display_standby => {
                    input_session.set_display_standby(enabled);
                }
                Ok(InputEvent::TextMonitorSelect { monitor }) if supports_text_monitor => {
                    if text_monitor_is_available(monitor.as_deref()).await {
                        text_override = monitor;
                    } else {
                        tokio::time::timeout(std::time::Duration::from_secs(1), ws_sender.send(text_monitor_unavailable())).await??;
                    }
                }
                Ok(InputEvent::TextInput { text }) if supports_external => {
                    let response = text_status(paste_text(&input_session, config.instance, text, text_override.clone()).await);
                    tokio::time::timeout(std::time::Duration::from_secs(1), ws_sender.send(response)).await??;
                }
                Ok(InputEvent::ExternalControl { request, enabled }) if supports_external => {
                    external_request = enabled.then_some(request);
                    let Some(ready) = input_session.lock_current().map(|mut state| {
                        if !enabled {
                            state.external.disable();
                        } else if state.external.devices.is_some() {
                            state.external.enabled = true;
                        }
                        state.external.enabled
                    }) else { break };
                    if ready {
                        tokio::time::timeout(std::time::Duration::from_secs(1),
                            ws_sender.send(external_status(request, true))).await??;
                    } else if enabled && external_setup.is_empty() {
                        let instance = config.instance;
                        let devices = input_session.devices.clone();
                        external_setup.spawn(ensure_external_devices(devices, instance));
                    }
                }
                Ok(InputEvent::Resolution { width, height, width_mm, height_mm, panel_fps }) => {
                    if settings_tx.is_none() || input_session.lock_current().is_none() {
                        continue;
                    }
                    info!(
                        "Tablet reports native resolution: {}x{} ({}x{} mm)",
                        width, height, width_mm, height_mm
                    );
                    if !(640..=8192).contains(&width) || !(480..=8192).contains(&height) {
                        warn!("Ignoring implausible resolution {}x{}", width, height);
                        continue;
                    }
                    let (width_mm, height_mm) =
                        if (50..=1000).contains(&width_mm) && (50..=1000).contains(&height_mm) {
                            (width_mm, height_mm)
                        } else {
                            (crate::edid::DEFAULT_WIDTH_MM, crate::edid::DEFAULT_HEIGHT_MM)
                        };
                    pending_resolution = Some(ReportedResolution {
                        width,
                        height,
                        width_mm,
                        height_mm,
                        panel_fps: panel_fps.filter(|&fps| fps >= crate::config::MIN_FPS)
                            .map(|fps| fps.min(crate::config::MAX_FPS)),
                    });
                }
                Ok(event) => {
                    dispatch_event(event, &input_session, &settings_tx, &mode_tx, &latency).await;
                }
                Err(e) => {
                    warn!("Invalid input: {} - {}", e, text);
                }
            },
            Ok(Message::Close(_)) | Err(_) => break,
            Ok(Message::Ping(data)) => {
                let _ = ws_sender.send(Message::Pong(data)).await;
            }
            _ => {}
        }
    }

    Ok(())
}

/// Counts of pen actions received, logged periodically. Hover in particular is
/// easy to lose somewhere between the tablet's view hierarchy and here, and
/// without a count there is no way to tell "not sent" from "sent but ignored".
static PEN_ACTIONS: std::sync::Mutex<[u32; 8]> = std::sync::Mutex::new([0; 8]);
static PEN_LOG_AT: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);

fn note_pen_action(action: u8) {
    if let Ok(mut c) = PEN_ACTIONS.lock() {
        c[(action as usize).min(7)] += 1;
    }
    let Ok(mut last) = PEN_LOG_AT.lock() else { return };
    let now = std::time::Instant::now();
    match *last {
        Some(t) if t.elapsed().as_secs() < 3 => return,
        _ => *last = Some(now),
    }
    if let Ok(mut c) = PEN_ACTIONS.lock() {
        if c.iter().any(|&n| n > 0) {
            info!(
                "Pen events: down={} up={} move={} hover={} hover_exit={} btn_down={} btn_up={}",
                c[0], c[1], c[2], c[3], c[4], c[5], c[6]
            );
            *c = [0; 8];
        }
    }
}

/// Only the first wheel message of an anchored gesture needs a native X11 call.
/// Await it so later wheel samples cannot overtake it.
async fn dispatch_event(
    event: InputEvent,
    session: &InputSession,
    settings_tx: &Option<watch::Sender<EncoderSettings>>,
    mode_tx: &watch::Sender<bool>,
    latency: &crate::latency::LatencyTracker,
) {
    if let InputEvent::Scroll { dx, dy, start: true, anchor: Some(anchor) } = event {
        if crate::x11::active() {
            let devices = session.devices.clone();
            let generation = session.generation;
            let position = tokio::task::spawn_blocking(move || {
                let Ok(mut state) = devices.lock() else { return };
                if state.session_generation != generation { return; }
                let result = state.mapped_output.as_deref()
                    .context("No mapped display for scrolling")
                    .and_then(|output| crate::x11::point_at_scroll_anchor(output, anchor.x, anchor.y));
                state.scroll_blocked = result.is_err();
                if let Err(error) = result {
                    tracing::debug!("Could not position scroll on the tablet display: {error:#}");
                }
                state.scroll(dx, dy);
            }).await;
            if let Err(error) = position { warn!("Tablet scroll positioning failed: {error}"); }
            return;
        }
    }
    handle_event(event, session, settings_tx, mode_tx, latency);
}

fn handle_event(
    event: InputEvent,
    input_session: &InputSession,
    settings_tx: &Option<watch::Sender<EncoderSettings>>,
    mode_tx: &watch::Sender<bool>,
    latency: &crate::latency::LatencyTracker,
) {
    let Some(mut guard) = input_session.lock_current() else { return };
    match event {
        InputEvent::Touch {
            x,
            y,
            pressure,
            action,
            slot,
        } => {
            let abs_x = (x * COORD_MAX as f64) as i32;
            let abs_y = (y * COORD_MAX as f64) as i32;
            let abs_pressure = (pressure * 4096.0) as i32;
            let slot = slot.min(15);
            let bit = 1u16 << slot;
            let other_contacts = guard.active_slots & !bit != 0;

            let ok = if let Some(ref mut dev) = guard.touch {
                match dev.inject_touch(abs_x, abs_y, abs_pressure, action, slot, other_contacts) {
                    Ok(_) => true,
                    Err(e) => { warn!("Failed to inject touch: {}", e); false }
                }
            } else {
                match action {
                    0 => info!("Touch DOWN at ({}, {})", abs_x, abs_y),
                    1 => info!("Touch UP   at ({}, {})", abs_x, abs_y),
                    _ => {}
                }
                false
            };
            if ok {
                match action {
                    0 => guard.active_slots |= bit,
                    1 => guard.active_slots &= !bit,
                    _ => {}
                }
            }
        }
        InputEvent::Pen {
            x,
            y,
            pressure,
            tilt_x,
            tilt_y,
            eraser,
            action,
        } => {
            let abs_x = (x * COORD_MAX as f64) as i32;
            let abs_y = (y * COORD_MAX as f64) as i32;
            note_pen_action(action);
            let abs_pressure = (pressure * 4096.0) as i32;
            // Already degrees, as the tablet computes them. This used to
            // multiply by 180/π on the assumption they were radians, which
            // squashed a pen laid flat at 90° down to 57°.
            let tilt_x_deg = (tilt_x.round() as i32).clamp(-90, 90);
            let tilt_y_deg = (tilt_y.round() as i32).clamp(-90, 90);

            let ok = if let Some(ref mut dev) = guard.pen {
                match dev.inject_pen(abs_x, abs_y, abs_pressure, tilt_x_deg, tilt_y_deg, action, eraser) {
                    Ok(_) => true,
                    Err(e) => { warn!("Failed to inject pen: {}", e); false }
                }
            } else {
                match action {
                    0 => info!("Pen DOWN at ({}, {}), eraser={}, tilt=({:.1},{:.1})", abs_x, abs_y, eraser, tilt_x, tilt_y),
                    1 => info!("Pen UP   at ({}, {})", abs_x, abs_y),
                    _ => {}
                }
                false
            };
            if ok {
                // Lift included: its position is the last the pen was seen at.
                if matches!(action, 0..=3) {
                    guard.last_pen_pos = (abs_x, abs_y);
                }
                // Leaving proximity hides the tablet cursor, so hand the
                // position to the plain pointer and let an ordinary cursor
                // stay where the pen last was.
                if action == 4 {
                    let (px, py) = guard.last_pen_pos;
                    let (px, py) = match guard.pointer_area {
                        Some((ox, oy, ow, oh)) => {
                            let u = px as f64 / COORD_MAX as f64;
                            let v = py as f64 / COORD_MAX as f64;
                            (
                                ((ox + u * ow) * COORD_MAX as f64) as i32,
                                ((oy + v * oh) * COORD_MAX as f64) as i32,
                            )
                        }
                        None => (px, py),
                    };
                    if let Some(ref mut dev) = guard.pointer {
                        let _ = dev.emit(EV_ABS, ABS_X, px.clamp(0, COORD_MAX));
                        let _ = dev.emit(EV_ABS, ABS_Y, py.clamp(0, COORD_MAX));
                        let _ = dev.syn();
                    }
                }
                match action {
                    0 | 3 => guard.pen_proximity = true,
                    1 | 4 => guard.pen_proximity = false,
                    5 => guard.pen_button = true,
                    6 => guard.pen_button = false,
                    _ => {}
                }
            }
        }
        InputEvent::Rendered { seq, decode_us, surface_us, release_us, presented } => {
            drop(guard);
            if presented == Some(false) {
                latency.on_decoded(seq);
            } else {
                latency.on_rendered(seq, decode_us, surface_us, release_us);
            }
        }
        InputEvent::Config {
            bitrate,
            fps,
            fps_choice,
            encoder,
        } => {
            drop(guard);
            let Some(tx) = settings_tx else {
                warn!("Received config from tablet but live settings are disabled");
                return;
            };
            let bitrate = bitrate.map(|requested| {
                // Clamped to the same ceiling the config file uses: an
                // unclamped value here would be persisted and poison every
                // later run, which is exactly how installs ended up pinned at
                // 200 Mbps with seconds of queueing delay.
                let clamped = requested.clamp(
                    crate::config::MIN_BITRATE_KBPS,
                    crate::config::MAX_BITRATE_KBPS,
                );
                if clamped != requested {
                    warn!("Tablet asked for {} kbps — clamped to {}", requested, clamped);
                }
                clamped
            });
            if let Some(updated) = EncoderSettings::update(tx, |settings| {
                if let Some(bitrate) = bitrate.filter(|&bitrate| bitrate != settings.bitrate) {
                    settings.bitrate = bitrate;
                    settings.requested_bitrate.record(bitrate);
                }
                let fps = fps_choice.map(crate::config::sanitize_fps)
                    .or_else(|| fps.map(|fps| fps.clamp(crate::config::MIN_FPS, crate::config::MAX_FPS)));
                if let Some(fps) = fps.filter(|&fps| !settings.fps_global_auto && fps != settings.fps_choice) {
                    settings.fps_choice = fps;
                    settings.requested_fps.record(fps);
                }
                if let Some(encoder) = encoder.filter(|encoder| {
                    !settings.tablet_hevc_vaapi && crate::capture::Codec::from_encoder(encoder) == settings.codec()
                }) {
                    settings.encoder = encoder;
                    settings.tablet_software_avc = false;
                }
            }) {
                info!(
                    "Tablet pushed settings: encoder={} {}kbps @{}fps",
                    updated.effective_encoder(), updated.bitrate, updated.fps
                );
            }
        }

        // The connection handles authentication and asynchronous resolution reads.
        InputEvent::Auth { .. } | InputEvent::Resolution { .. } | InputEvent::ExternalControl { .. }
        | InputEvent::MirrorInput { .. } | InputEvent::DisplayStandby { .. } | InputEvent::MirrorNext | InputEvent::MirrorMonitors
        | InputEvent::MirrorSelect { .. } | InputEvent::MirrorVideoPaused { .. } | InputEvent::MirrorVideoReady { .. }
        | InputEvent::PreviewDecoderOutput { .. }
        | InputEvent::TextInput { .. } | InputEvent::TextMonitors | InputEvent::TextMonitorSelect { .. } => {}

        InputEvent::ExternalEvent { event } => {
            if let Err(error) = guard.external.handle(event) {
                warn!("Failed to inject external input: {error:#}");
            }
        }

        InputEvent::Rel { dx, dy } => {
            // Keep the fraction: slow movements are often well under one
            // pixel per sample and would otherwise never move at all.
            let fx = guard.rel_rest.0 + dx;
            let fy = guard.rel_rest.1 + dy;
            let (ix, iy) = (fx.trunc(), fy.trunc());
            guard.rel_rest = (fx - ix, fy - iy);
            if let Some(dev) = guard.mouse() {
                if let Err(e) = dev.move_by(ix as i32, iy as i32) {
                    warn!("Failed to move the touchpad pointer: {}", e);
                }
            }
        }
        InputEvent::Button { button, down } => {
            let bit = match button { 1 => 2u8, 2 => 4, _ => 1 };
            if let Some(dev) = guard.mouse() {
                if dev.press(button, down).is_ok() {
                    if down { guard.mouse_buttons |= bit } else { guard.mouse_buttons &= !bit }
                }
            }
        }
        InputEvent::Scroll { dx, dy, start, .. } => {
            if start { guard.scroll_blocked = false; }
            guard.scroll(dx, dy);
        }

        InputEvent::Mode { pen_only } => {
            // Only publish a real change. A watch send always wakes every
            // follower, so re-sending the current mode would tear the virtual
            // display down and back up for nothing.
            if *mode_tx.borrow() == pen_only {
                return;
            }
            let _ = mode_tx.send(pen_only);
            drop(guard);
            info!(
                "Tablet switched to {}",
                if pen_only { "pen-only mode" } else { "second-screen mode" }
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_override_follows_one_confirmed_mirror_source_generation() {
        let mut monitors = MirrorMonitors::default();
        let source = MirrorSourceId::Tablet("source".into());
        let other = MirrorSourceId::X11Output("DP-3-2".into());
        let outputs = [(source.clone(), 3), (other.clone(), 4)];
        assert!(monitors.update(outputs.clone().into(), Some(&outputs[0])));
        let text_override = (monitors.generation, "DP-3-1".to_string());
        assert_eq!(monitors.text_override(Some(&text_override)).as_deref(), Some("DP-3-1"));
        assert!(monitors.update(outputs.clone().into(), None));
        let renumbered = [(source, 1), (other, 3)];
        assert!(monitors.update(renumbered.clone().into(), Some(&renumbered[0])));
        assert_eq!(monitors.text_override(Some(&text_override)).as_deref(), Some("DP-3-1"));
        let replacement = [(MirrorSourceId::Tablet("replacement".into()), 1)];
        assert!(monitors.update(replacement.clone().into(), Some(&replacement[0])));
        assert_eq!(monitors.text_override(Some(&text_override)), None);
        assert!(monitors.update(renumbered.clone().into(), Some(&renumbered[0])));
        assert_eq!(monitors.text_override(Some(&text_override)), None);
    }

    #[test]
    fn paste_emits_and_releases_the_desktop_shortcut() {
        use external::PasteShortcut;
        let (keyboard, keyboard_path) = device_over_file("paste-keyboard");
        let (mouse, mouse_path) = device_over_file("paste-mouse");
        let mut devices = external::ExternalInput::over_files(keyboard, mouse);
        devices.paste(PasteShortcut::Standard).unwrap();
        devices.paste(PasteShortcut::Terminal).unwrap();
        let actual: Vec<_> = frames(&keyboard_path).into_iter().flatten().collect();
        drop(devices);
        std::fs::remove_file(keyboard_path).unwrap();
        std::fs::remove_file(mouse_path).unwrap();
        assert_eq!(actual, [
            (EV_KEY, 29, 1), (EV_KEY, 47, 1), (EV_KEY, 47, 0), (EV_KEY, 29, 0),
            (EV_KEY, 29, 1), (EV_KEY, 42, 1), (EV_KEY, 47, 1), (EV_KEY, 47, 0),
            (EV_KEY, 42, 0), (EV_KEY, 29, 0),
        ]);
    }

    #[tokio::test]
    async fn mirror_greeting_uses_committed_codec_for_each_control_connection() {
        use crate::capture::Codec;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (stop, shutdown) = watch::channel(false);
        let (codec, codec_rx) = watch::channel(None);
        let config = MirrorInputConfig {
            token: "a".repeat(64),
            input_token: "b".repeat(64),
            codec: codec_rx,
            instance: 3,
            speaker_token: "c".repeat(64),
            speaker_route: watch::channel(SpeakerRoute::Unspecified).1,
            target: watch::channel(None).1,
            selection: Arc::default(),
            monitors: watch::channel(MirrorMonitors::default()).1,
            wake: Arc::default(),
            video_switch: Arc::default(),
            latency: crate::latency::LatencyTracker::for_mirror(3),
        };
        let device_slot = InputDeviceSlot::new(config.instance);
        let server = tokio::spawn(serve_mirror(listener, config.clone(), shutdown, device_slot, Admission::default()));
        for (token, privileged, expected) in [(config.token, false, Codec::Hevc),
            (config.input_token, true, Codec::H264)] {
            codec.send_replace(None);
            let (mut client, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
            client.send(Message::Text(serde_json::json!({"type":"auth", "token":token}).to_string()))
                .await.unwrap();
            assert!(tokio::time::timeout(std::time::Duration::from_millis(20), client.next()).await.is_err());
            codec.send_replace(Some(expected));
            let message = tokio::time::timeout(std::time::Duration::from_secs(2), client.next())
                .await.unwrap().unwrap().unwrap();
            let greeting: serde_json::Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
            assert_eq!(greeting["codec"], expected.name());
            assert_eq!(greeting["mirror_control"].as_bool() == Some(true), privileged);
            client.close(None).await.unwrap();
        }
        stop.send_replace(true);
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn legacy_mirror_token_can_view_but_only_its_own_control_token_can_switch() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (stop, shutdown) = watch::channel(false);
        let (_target, target) = watch::channel(None);
        let wake = Arc::new(tokio::sync::Notify::new());
        let selection = Arc::new(Mutex::new(None));
        let first = MirrorSourceId::Tablet("first".into());
        let third = MirrorSourceId::X11Output("DP-3-1".into());
        let original = [(first.clone(), 1), (third.clone(), 3)];
        let mut initial = MirrorMonitors::default();
        initial.update(original.clone().into(), Some(&original[1]));
        let (monitor_state, monitors) = watch::channel(initial);
        let config = MirrorInputConfig {
            token: "a".repeat(64),
            input_token: "b".repeat(64),
            codec: watch::channel(Some(crate::capture::Codec::H264)).1,
            instance: 3,
            speaker_token: "c".repeat(64),
            speaker_route: watch::channel(SpeakerRoute::Unspecified).1,
            target,
            selection: selection.clone(),
            monitors,
            wake: wake.clone(),
            video_switch: Arc::default(),
            latency: crate::latency::LatencyTracker::for_mirror(3),
        };
        let device_slot = InputDeviceSlot::new(config.instance);
        let server = tokio::spawn(serve_mirror(listener, config.clone(), shutdown, device_slot, Admission::default()));
        for (token, privileged) in [(config.token.as_str(), false), (config.input_token.as_str(), true)] {
            let (mut ws, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
            ws.send(Message::Text(serde_json::json!({"type": "auth", "token": token}).to_string()))
                .await.unwrap();
            let reply = ws.next().await.unwrap().unwrap();
            let hello: serde_json::Value = serde_json::from_str(reply.to_text().unwrap()).unwrap();
            assert_eq!(hello["mirror"], true);
            assert_eq!(hello["mirror_control"].as_bool().unwrap_or(false), privileged);
            assert_eq!(hello["mirror_monitor_picker"].as_bool().unwrap_or(false), privileged);
            if privileged {
                ws.send(Message::Text(r#"{"type":"mirror_select","monitor":1}"#.into())).await.unwrap();
                let message = ws.next().await.unwrap().unwrap();
                let rejected: serde_json::Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
                assert_eq!(rejected["status"], "mirror_monitor_unavailable");
                assert_eq!(*selection.lock().unwrap(), None);
            }
            ws.send(Message::Text(r#"{"type":"mirror_monitors"}"#.into())).await.unwrap();
            ws.send(Message::Text(r#"{"type":"mirror_select","monitor":2}"#.into())).await.unwrap();
            if privileged {
                let message = ws.next().await.unwrap().unwrap();
                let listed: serde_json::Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
                assert_eq!(listed, serde_json::json!({"status":"mirror_monitors","monitors":[1,3],"selected":3}));
                let message = ws.next().await.unwrap().unwrap();
                let rejected: serde_json::Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
                assert_eq!(rejected["status"], "mirror_monitor_unavailable");
                assert_eq!(*selection.lock().unwrap(), None);
                ws.send(Message::Text(r#"{"type":"mirror_monitors"}"#.into())).await.unwrap();
                let _ = ws.next().await.unwrap().unwrap();
                let changed = [(third.clone(), 1), (first.clone(), 2)];
                monitor_state.send_modify(|state| {
                    state.update(changed.clone().into(), Some(&changed[0]));
                });
            } else {
                assert!(tokio::time::timeout(std::time::Duration::from_millis(100), ws.next()).await.is_err());
            }
            ws.send(Message::Text(r#"{"type":"mirror_select","monitor":1}"#.into())).await.unwrap();
            if privileged {
                tokio::time::timeout(std::time::Duration::from_secs(1), wake.notified()).await.unwrap();
                assert_eq!(selection.lock().unwrap().take(), Some(MirrorSelection::Source(first.clone())));
            }
            ws.send(Message::Text(r#"{"type":"mirror_next"}"#.into())).await.unwrap();
            if privileged {
                tokio::time::timeout(std::time::Duration::from_secs(1), wake.notified()).await.unwrap();
                assert_eq!(selection.lock().unwrap().take(), Some(MirrorSelection::Next));
            }
            ws.close(None).await.unwrap();
            if !privileged {
                assert!(tokio::time::timeout(std::time::Duration::from_millis(100), wake.notified()).await.is_err());
                assert_eq!(*selection.lock().unwrap(), None);
            }
        }
        stop.send(true).unwrap();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn only_the_current_privileged_mirror_socket_owns_role_epoch_and_pan_credit() {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let (stop, shutdown) = watch::channel(false);
            let (_codec, codec) = watch::channel(Some(crate::capture::Codec::H264));
            let (_route, speaker_route) = watch::channel(SpeakerRoute::BluetoothPan);
            let (_target, target) = watch::channel(None);
            let (_monitors, monitors) = watch::channel(MirrorMonitors::default());
            let latency = crate::latency::LatencyTracker::for_mirror(0);
            let config = MirrorInputConfig {
                token: "a".repeat(64), input_token: "b".repeat(64), speaker_token: "c".repeat(64),
                codec, instance: 0, speaker_route, target, monitors, selection: Arc::default(),
                wake: Arc::default(), video_switch: Arc::default(), latency: latency.clone(),
            };
            let slot = InputDeviceSlot::new(config.instance);
            let server = tokio::spawn(serve_mirror(listener, config.clone(), shutdown, slot.clone(), Admission::default()));
            let connect = async |token: &str, epoch: &str, privileged: bool| {
                let (mut client, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
                client.send(Message::Text(serde_json::json!({
                    "type": "auth", "token": token, "role_epoch": epoch, "mirror_video_restart": true,
                }).to_string())).await.unwrap();
                let hello = client.next().await.unwrap().unwrap();
                let hello: serde_json::Value = serde_json::from_str(hello.to_text().unwrap()).unwrap();
                assert_eq!(hello["mirror_control"].as_bool().unwrap_or(false), privileged);
                assert_eq!(hello["preview_decoder_output"].as_bool().unwrap_or(false), privileged);
                if privileged {
                    // This reply can only arrive after control registration.
                    client.send(Message::Text(r#"{"type":"mirror_monitors"}"#.into())).await.unwrap();
                    assert!(client.next().await.unwrap().unwrap().is_text());
                }
                client
            };
            let ack = |seq| Message::Text(serde_json::json!({"type":"rendered", "seq":seq}).to_string());
            let decoder_output = |seq| Message::Text(serde_json::json!({
                "type": "preview_decoder_output", "seq": seq,
            }).to_string());
            let first_epoch = "01".repeat(16);
            let next_epoch = "02".repeat(16);
            let mut legacy = connect(&config.token, &first_epoch, false).await;
            assert!(slot.role_epoch().is_none());
            assert!(!latency.begin_constrained_preview().has_bounded_bootstrap());

            let mut old = connect(&config.input_token, &first_epoch, true).await;
            let previous = slot.role_epoch().unwrap();
            assert_eq!(previous.nonce(), first_epoch);
            assert!(previous.replacement().is_none());
            assert_eq!(previous.next_poll_serial().unwrap(), 1);
            assert_eq!(slot.role_epoch().unwrap().next_poll_serial().unwrap(), 2);
            let initial = latency.begin_constrained_preview();
            old.send(ack(initial.frame_sequence_for_preview(std::time::Instant::now(), 1024))).await.unwrap();
            old.send(Message::Text(r#"{"type":"mirror_monitors"}"#.into())).await.unwrap();
            assert!(old.next().await.unwrap().unwrap().is_text());
            assert!(latency.begin_constrained_preview().has_bounded_bootstrap());

            let mut current = connect(&config.input_token, &next_epoch, true).await;
            assert!(!previous.current());
            assert!(previous.next_poll_serial().is_err());
            let current_lease = slot.role_epoch().unwrap();
            assert_eq!(current_lease.nonce(), next_epoch);
            assert_eq!(previous.replacement().unwrap().nonce(), next_epoch);
            assert_eq!(current_lease.next_poll_serial().unwrap(), 1);
            let preview = latency.begin_constrained_preview();
            let seq = preview.frame_sequence_for_preview(std::time::Instant::now(), 1024);
            assert!(!preview.has_bounded_bootstrap());
            old.send(decoder_output(seq)).await.unwrap();
            assert!(!matches!(old.next().await, Some(Ok(message)) if !message.is_close()));
            assert!(!latency.begin_constrained_preview().has_bounded_bootstrap());

            current.send(decoder_output(seq)).await.unwrap();
            current.send(Message::Text(r#"{"type":"mirror_monitors"}"#.into())).await.unwrap();
            assert!(current.next().await.unwrap().unwrap().is_text());
            assert!(latency.begin_constrained_preview().has_bounded_bootstrap());
            assert_eq!(slot.role_epoch().unwrap().nonce(), next_epoch);
            legacy.close(None).await.unwrap();
            current.close(None).await.unwrap();
            stop.send_replace(true);
            server.await.unwrap().unwrap();
        }).await.expect("mirror sessions must register and acknowledge promptly");
    }

    #[tokio::test]
    async fn changing_mirror_speaker_route_closes_the_old_handshake() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/media/speaker", listener.local_addr().unwrap());
        let (stop, shutdown) = watch::channel(false);
        let (_target_sender, target) = watch::channel(None);
        let (route, speaker_route) = watch::channel(SpeakerRoute::BluetoothPan);
        let config = MirrorInputConfig {
            token: "a".repeat(64),
            input_token: "b".repeat(64),
            speaker_token: "c".repeat(64),
            speaker_route,
            instance: 3,
            codec: watch::channel(Some(crate::capture::Codec::H264)).1,
            target,
            selection: Arc::default(),
            monitors: watch::channel(MirrorMonitors::default()).1,
            wake: Arc::default(),
            video_switch: Arc::default(),
            latency: crate::latency::LatencyTracker::for_mirror(3),
        };
        let device_slot = InputDeviceSlot::new(config.instance);
        let server = tokio::spawn(serve_mirror(listener, config, shutdown, device_slot, Admission::default()));
        let hello = Message::Text(serde_json::json!({"type": "hello", "nonce": "a".repeat(64),
                                                    "speaker_opus": true, "speaker_chunks": true}).to_string());
        let (mut old, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        old.send(hello.clone()).await.unwrap();
        assert!(old.next().await.unwrap().unwrap().is_text());
        route.send_replace(SpeakerRoute::ConfirmedNetwork);
        let closed = tokio::time::timeout(std::time::Duration::from_secs(1), old.next()).await.unwrap();
        assert!(!matches!(closed, Some(Ok(_))));

        let (mut current, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        current.send(hello).await.unwrap();
        let response = current.next().await.unwrap().unwrap();
        let challenge: serde_json::Value = serde_json::from_str(response.to_text().unwrap()).unwrap();
        assert_eq!(challenge["status"], "challenge");
        assert_eq!(challenge["speaker_chunks"], true);
        assert!(challenge.get("speaker_opus").is_none());
        assert!(challenge.get("speaker_buffer_ms").is_none());

        // Network and fallback both negotiate PCM. The ready buffering hints
        // still differ, so this transition must retire the old handshake too.
        route.send_replace(SpeakerRoute::Unspecified);
        let closed = tokio::time::timeout(std::time::Duration::from_secs(1), current.next()).await.unwrap();
        assert!(!matches!(closed, Some(Ok(_))));
        stop.send_replace(true);
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn mirror_acknowledgements_keep_flowing_during_input_mapping() {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let (target, target_rx) = watch::channel(Some(MirrorTarget::X11Output("first".into())));
            let video_switch = Arc::new(MirrorVideoSwitch::default());
            let latency = crate::latency::LatencyTracker::for_mirror(3);
            let config = MirrorInputConfig {
                token: "a".repeat(64), input_token: "b".repeat(64), speaker_token: "c".repeat(64),
                speaker_route: watch::channel(SpeakerRoute::Unspecified).1, instance: 3, codec: watch::channel(Some(crate::capture::Codec::H264)).1,
                target: target_rx, selection: Arc::default(), monitors: watch::channel(MirrorMonitors::default()).1,
                wake: Arc::default(), video_switch: video_switch.clone(), latency: latency.clone(),
            };
            let devices = Arc::new(Mutex::new(InjectDevices::new(&DeviceIdentity::for_instance(3))));
            let owned_devices = devices.clone();
            let (started, mut assignments) = tokio::sync::mpsc::channel(2);
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                handle_mirror_input(ws, config, owned_devices, Arc::default(), true, true, None,
                    |request| {
                        let started = started.clone();
                        async move {
                            let MirrorTarget::X11Output(output) = request.target else { unreachable!() };
                            let (release, resumed) = tokio::sync::oneshot::channel::<()>();
                            let (finish, finished) = tokio::sync::oneshot::channel::<()>();
                            started.send((output.clone(), release, finished)).await.unwrap();
                            resumed.await.unwrap();
                            finish.send(()).unwrap();
                            Ok(Some(output))
                        }
                    }, Admission::default()).await
            });
            let (mut client, _) = tokio_tungstenite::connect_async(url).await.unwrap();
            client.send(Message::Text(r#"{"type":"mirror_input","enabled":true}"#.into())).await.unwrap();
            let (output, release_first, finished) = assignments.recv().await.unwrap();
            assert_eq!(output, "first");

            let preview = latency.begin_mirror_preview();
            let now = std::time::Instant::now;
            let first = preview.frame_sequence_for_preview(now(), 1024);
            latency.on_rendered(first, 0, None, None);
            let pending = preview.frame_sequence_for_preview(now(), 1024);
            let credit = preview.wait_for_preview_room(1024, 1, 1024);
            tokio::pin!(credit);
            assert!(futures_util::poll!(&mut credit).is_pending());
            client.send(Message::Text(serde_json::json!({
                "type": "rendered", "seq": pending,
            }).to_string())).await.unwrap();
            credit.await;

            let switch = tokio::spawn(async move { video_switch.restart(std::time::Duration::from_secs(2)).await });
            let restart = client.next().await.unwrap().unwrap();
            let message: serde_json::Value = serde_json::from_str(restart.to_text().unwrap()).unwrap();
            assert_eq!(message["status"], "mirror_video_restart");
            client.send(Message::Text(serde_json::json!({
                "type": "mirror_video_ready", "request": message["request"], "ready": true,
            }).to_string())).await.unwrap();
            assert!(switch.await.unwrap());
            assert!(devices.lock().unwrap().mapped_output.is_none());

            target.send_replace(Some(MirrorTarget::X11Output("second".into())));
            release_first.send(()).unwrap();
            finished.await.unwrap();
            let (output, release_second, finished) = assignments.recv().await.unwrap();
            assert_eq!(output, "second");
            assert!(devices.lock().unwrap().mapped_output.is_none());
            release_second.send(()).unwrap();
            finished.await.unwrap();
            client.send(Message::Text(r#"{"type":"mirror_monitors"}"#.into())).await.unwrap();
            assert!(client.next().await.unwrap().unwrap().is_text());
            assert_eq!(devices.lock().unwrap().mapped_output.as_deref(), Some("second"));

            target.send_replace(Some(MirrorTarget::X11Output("third".into())));
            let (output, release_third, finished) = assignments.recv().await.unwrap();
            assert_eq!(output, "third");
            client.send(Message::Text(r#"{"type":"mirror_input","enabled":false}"#.into())).await.unwrap();
            client.send(Message::Text(r#"{"type":"mirror_monitors"}"#.into())).await.unwrap();
            assert!(client.next().await.unwrap().unwrap().is_text());
            release_third.send(()).unwrap();
            finished.await.unwrap();
            client.send(Message::Text(r#"{"type":"mirror_monitors"}"#.into())).await.unwrap();
            assert!(client.next().await.unwrap().unwrap().is_text());
            assert!(devices.lock().unwrap().mapped_output.is_none());
            client.close(None).await.unwrap();
            server.await.unwrap().unwrap();
        }).await.expect("mirror controls must respond while mapping is blocked");
    }

    #[tokio::test]
    async fn disconnected_mirror_does_not_wait_behind_a_native_mapping() {
        let ident = DeviceIdentity::for_instance(3);
        let session = InputSession::claim(Arc::new(Mutex::new(InjectDevices::new(&ident)))).unwrap();
        let (enabled, mode) = watch::channel(true);
        let target = MirrorTarget::X11Output("test".into());
        let (_target, target_rx) = watch::channel(Some(target.clone()));
        let serial = Arc::new(tokio::sync::Mutex::new(()));
        let earlier_mapping = serial.lock().await;
        let updates = MappingUpdates {
            mode, target: MappingTarget::Mirror(target_rx), require_all: true,
            owner: Some(MappingOwner { devices: session.devices.clone(), generation: session.generation }),
        };
        let queued = apply_mirror_mapping(MirrorMappingRequest { updates, target, ident, serial: serial.clone() });
        tokio::pin!(queued);
        assert!(futures_util::poll!(&mut queued).is_pending());
        drop(enabled);
        assert!(matches!(futures_util::poll!(&mut queued), std::task::Poll::Ready(Ok(None))));
        drop(earlier_mapping);
    }

    #[tokio::test]
    async fn warm_mirror_switch_binds_both_acks_to_one_control_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (stop, shutdown) = watch::channel(false);
        let (_target_sender, target) = watch::channel(None);
        let video_switch = Arc::new(MirrorVideoSwitch::default());
        let config = MirrorInputConfig {
            token: "a".repeat(64),
            input_token: "b".repeat(64),
            speaker_token: "c".repeat(64),
            speaker_route: watch::channel(SpeakerRoute::Unspecified).1,
            instance: 3,
            codec: watch::channel(Some(crate::capture::Codec::H264)).1,
            target,
            selection: Arc::default(),
            monitors: watch::channel(MirrorMonitors::default()).1,
            wake: Arc::default(),
            video_switch: video_switch.clone(),
            latency: crate::latency::LatencyTracker::for_mirror(3),
        };
        let device_slot = InputDeviceSlot::new(config.instance);
        let server = tokio::spawn(serve_mirror(listener, config.clone(), shutdown, device_slot, Admission::default()));
        let (mut observer, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        observer.send(Message::Text(serde_json::json!({
            "type": "auth", "token": config.token, "mirror_video_pause": true,
        }).to_string())).await.unwrap();
        assert!(observer.next().await.unwrap().unwrap().is_text());
        assert!(!video_switch.available());
        drop(observer);
        let (mut legacy, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        legacy.send(Message::Text(serde_json::json!({
            "type": "auth", "token": config.input_token, "mirror_video_restart": true,
        }).to_string())).await.unwrap();
        assert!(legacy.next().await.unwrap().unwrap().is_text());
        assert!(!video_switch.available());
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while !video_switch.can_restart() {
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        let switch = video_switch.clone();
        let mut restarted = tokio::spawn(async move { switch.restart(std::time::Duration::from_secs(2)).await });
        let message = legacy.next().await.unwrap().unwrap();
        let request: serde_json::Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
        assert_eq!(request["status"], "mirror_video_restart");
        let id = request["request"].as_u64().unwrap();
        legacy.send(Message::Text(serde_json::json!({
            "type": "mirror_video_paused", "request": id, "ready": true,
        }).to_string())).await.unwrap();
        assert!(tokio::time::timeout(std::time::Duration::from_millis(50), &mut restarted).await.is_err());
        legacy.send(Message::Text(serde_json::json!({
            "type": "mirror_video_ready", "request": id, "ready": true,
        }).to_string())).await.unwrap();
        assert!(restarted.await.unwrap());
        drop(legacy);
        let (mut client, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        client.send(Message::Text(serde_json::json!({
            "type": "auth", "token": config.input_token, "mirror_video_pause": true,
        }).to_string())).await.unwrap();
        assert!(client.next().await.unwrap().unwrap().is_text());
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while !video_switch.available() {
                tokio::task::yield_now().await;
            }
        }).await.unwrap();

        for ready in [true, false] {
            let switch = video_switch.clone();
            let mut result = tokio::spawn(async move { switch.pause(std::time::Duration::from_secs(2)).await });
            let message = client.next().await.unwrap().unwrap();
            let request: serde_json::Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
            assert_eq!(request["status"], "mirror_video_pause");
            let id = request["request"].as_u64().unwrap();
            client.send(Message::Text(serde_json::json!({
                "type": "mirror_video_paused", "request": id + 1, "ready": true,
            }).to_string())).await.unwrap();
            client.send(Message::Text(serde_json::json!({
                "type": "mirror_video_ready", "request": id, "ready": true,
            }).to_string())).await.unwrap();
            assert!(tokio::time::timeout(std::time::Duration::from_millis(50), &mut result).await.is_err());
            client.send(Message::Text(serde_json::json!({
                "type": "mirror_video_paused", "request": id, "ready": ready,
            }).to_string())).await.unwrap();
            let paused = result.await.unwrap();
            assert_eq!(paused.is_some(), ready);
            let Some(paused) = paused else { continue };
            let mut resumed = tokio::spawn(async move { paused.resume(std::time::Duration::from_secs(3)).await });
            let message = client.next().await.unwrap().unwrap();
            let request: serde_json::Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
            assert_eq!(request, serde_json::json!({"status":"mirror_video_resume","request":id}));
            client.send(Message::Text(serde_json::json!({
                "type": "mirror_video_paused", "request": id, "ready": true,
            }).to_string())).await.unwrap();
            assert!(tokio::time::timeout(std::time::Duration::from_millis(50), &mut resumed).await.is_err());
            client.send(Message::Text(serde_json::json!({
                "type": "mirror_video_ready", "request": id, "ready": true,
            }).to_string())).await.unwrap();
            assert!(resumed.await.unwrap());
        }
        let switch = video_switch.clone();
        let result = tokio::spawn(async move { switch.pause(std::time::Duration::from_secs(2)).await });
        let message = client.next().await.unwrap().unwrap();
        let request: serde_json::Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
        client.send(Message::Text(serde_json::json!({
            "type": "mirror_video_paused", "request": request["request"], "ready": true,
        }).to_string())).await.unwrap();
        let paused = result.await.unwrap().unwrap();
        // Authenticate a replacement while the former socket is still open.
        let (mut replacement, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
        replacement.send(Message::Text(serde_json::json!({
            "type": "auth", "token": config.input_token, "mirror_video_pause": true,
        }).to_string())).await.unwrap();
        assert!(replacement.next().await.unwrap().unwrap().is_text());
        assert!(!paused.resume(std::time::Duration::from_millis(300)).await);
        assert!(tokio::time::timeout(std::time::Duration::from_millis(100), replacement.next()).await.is_err());
        drop(client);
        stop.send(true).unwrap();
        server.await.unwrap().unwrap();
    }
    use std::sync::atomic::{AtomicBool, Ordering};

    /// The event frames (split at SYN_REPORT) a device wrote into `path`.
    fn frames(path: &std::path::Path) -> Vec<Vec<(u16, u16, i32)>> {
        let bytes = std::fs::read(path).unwrap();
        let (mut all, mut frame) = (Vec::new(), Vec::new());
        for ev in bytes.chunks_exact(std::mem::size_of::<LinuxInputEvent>()) {
            let kind = u16::from_ne_bytes(ev[16..18].try_into().unwrap());
            let code = u16::from_ne_bytes(ev[18..20].try_into().unwrap());
            let value = i32::from_ne_bytes(ev[20..24].try_into().unwrap());
            if kind == EV_SYN {
                all.push(std::mem::take(&mut frame));
            } else {
                frame.push((kind, code, value));
            }
        }
        all
    }

    fn device_over_file(name: &str) -> (UInputDevice, std::path::PathBuf) {
        let path = std::env::temp_dir().join(format!("uscreen-{}-{}", name, std::process::id()));
        let file = OpenOptions::new().create(true).truncate(true).write(true).open(&path).unwrap();
        (UInputDevice { file }, path)
    }

    #[tokio::test]
    async fn external_input_releases_only_the_authorized_session() {
        use serde_json::{json, Value};
        use std::time::Duration;
        type Client = WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

        async fn send(client: &mut Client, data: Value) {
            client.send(Message::Text(data.to_string())).await.unwrap();
        }

        async fn control(client: &mut Client, request: i32, enabled: bool) {
            send(client, json!({"type":"external_control", "request":request, "enabled":enabled})).await;
            if enabled {
                let response = client.next().await.unwrap().unwrap();
                assert_eq!(serde_json::from_str::<Value>(response.to_text().unwrap()).unwrap(),
                    json!({"status":"external_input", "request":request, "ready":true}));
            }
        }

        async fn barrier(client: &mut Client) {
            client.send(Message::Ping(vec![7])).await.unwrap();
            assert_eq!(client.next().await.unwrap().unwrap(), Message::Pong(vec![7]));
        }

        let (keyboard, keyboard_path) = device_over_file("forwarded-keyboard");
        let (mouse, mouse_path) = device_over_file("forwarded-mouse");
        let devices = Arc::new(Mutex::new(InjectDevices {
            external: external::ExternalInput::over_files(keyboard, mouse),
            ..Default::default()
        }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("ws://{}", listener.local_addr().unwrap());
        let connect = |token: &'static str| {
            let endpoint = endpoint.clone();
            let listener = &listener;
            let devices = devices.clone();
            async move {
                let accept = async {
                    let (tcp, _) = listener.accept().await.unwrap();
                    let (socket, kind) = accept_connection(tcp).await.unwrap();
                    assert!(kind.is_none());
                    tokio::spawn(handle_connection(
                        socket, InputConfig { token: Some("credential".into()), ..Default::default() },
                        None, watch::channel(false).0, crate::latency::LatencyTracker::new(0),
                        devices, watch::channel(()).0, Admission::default(),
                    ))
                };
                let (connection, handler) = tokio::join!(tokio_tungstenite::connect_async(endpoint), accept);
                let (mut client, _) = connection.unwrap();
                send(&mut client, json!({"type":"auth","token":token})).await;
                let response = client.next().await.unwrap().unwrap();
                if token == "credential" {
                    let greeting: Value = serde_json::from_str(response.to_text().unwrap()).unwrap();
                    assert_eq!(greeting["external_input"], true);
                } else {
                    assert!(response.is_close());
                }
                (client, handler)
            }
        };

        let key = |code| json!({"type":"external_event","event":{"kind":"key","code":code,"down":true}});
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            let (_denied, denied_handler) = connect("wrong").await;
            denied_handler.await.unwrap().unwrap();

            let (mut first, first_handler) = connect("credential").await;
            send(&mut first, key(30)).await;
            barrier(&mut first).await;
            assert!(frames(&keyboard_path).is_empty());
            control(&mut first, 1, true).await;
            send(&mut first, key(42)).await;
            send(&mut first, key(42)).await;
            send(&mut first, key(99)).await; // SysRq
            send(&mut first, key(116)).await; // Power
            send(&mut first, json!({"type":"external_event","event":{
                "kind":"mouse","dx":2.0,"dy":-1.0,"horizontal":1.0,"vertical":-1.0,"buttons":9,
            }})).await;
            control(&mut first, 2, false).await;
            send(&mut first, key(30)).await;
            barrier(&mut first).await;
            assert_eq!(frames(&keyboard_path), vec![vec![(EV_KEY, 42, 1)], vec![(EV_KEY, 42, 0)]]);
            assert_eq!(frames(&mouse_path), vec![
                vec![(EV_KEY, BTN_LEFT, 1), (EV_KEY, BTN_LEFT + 3, 1)],
                vec![(EV_REL, REL_X, 2), (EV_REL, REL_Y, -1)],
                vec![(EV_REL, REL_WHEEL_HI_RES, -120), (EV_REL, REL_WHEEL, -1),
                     (EV_REL, REL_HWHEEL_HI_RES, 120), (EV_REL, REL_HWHEEL, 1)],
                vec![(EV_KEY, BTN_LEFT, 0), (EV_KEY, BTN_LEFT + 3, 0)],
            ]);
            control(&mut first, 3, true).await;
            send(&mut first, key(30)).await;
            barrier(&mut first).await;

            let (mut second, second_handler) = connect("credential").await;
            control(&mut second, 4, true).await;
            send(&mut second, key(48)).await;
            barrier(&mut second).await;
            send(&mut first, key(46)).await;
            first.close(None).await.unwrap();
            first_handler.await.unwrap().unwrap();
            assert_eq!(frames(&keyboard_path).last(), Some(&vec![(EV_KEY, 48, 1)]));
            second.close(None).await.unwrap();
            second_handler.await.unwrap().unwrap();
            assert_eq!(frames(&keyboard_path)[2..], [
                vec![(EV_KEY, 30, 1)], vec![(EV_KEY, 30, 0)],
                vec![(EV_KEY, 48, 1)], vec![(EV_KEY, 48, 0)],
            ]);
        }).await;
        let _ = std::fs::remove_file(keyboard_path);
        let _ = std::fs::remove_file(mouse_path);
        result.expect("external input sessions finished");
    }

    #[tokio::test]
    async fn late_close_cannot_release_the_replacement_tablets_touch() {
        use std::time::Duration;

        let (touch, path) = device_over_file("input-handoff");
        let devices = Arc::new(std::sync::Mutex::new(InjectDevices {
            touch: Some(touch),
            ..Default::default()
        }));
        let (mode_tx, _) = watch::channel(false);
        let config = InputConfig { token: Some("test-token".into()), ..Default::default() };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("ws://{}", listener.local_addr().unwrap());
        let connect = |credential: &'static str| {
            let endpoint = endpoint.clone();
            let listener = &listener;
            let config = config.clone();
            let mode_tx = mode_tx.clone();
            let devices = devices.clone();
            async move {
                let accept = async {
                    let (socket, _) = listener.accept().await.unwrap();
                    let (ws, kind) = accept_connection(socket).await.unwrap();
                    assert!(kind.is_none());
                    tokio::spawn(handle_connection(
                        ws, config, None, mode_tx, crate::latency::LatencyTracker::new(0),
                        devices, watch::channel(()).0, Admission::default(),
                    ))
                };
                let (client, handler) = tokio::join!(tokio_tungstenite::connect_async(endpoint), accept);
                let (mut client, _) = client.unwrap();
                let auth = serde_json::json!({"type": "auth", "token": credential});
                client.send(Message::Text(auth.to_string())).await.unwrap();
                let reply = client.next().await.unwrap().unwrap();
                if credential == "test-token" {
                    let greeting: serde_json::Value = serde_json::from_str(reply.to_text().unwrap()).unwrap();
                    assert_eq!(greeting["status"], "connected");
                } else {
                    assert!(reply.is_close());
                }
                (client, handler)
            }
        };

        let result = tokio::time::timeout(Duration::from_secs(4), async {
            let (mut old, old_handler) = connect("test-token").await;
            let down = |slot| Message::Text(serde_json::json!({
                "type": "touch", "x": 0.25, "y": 0.5, "pressure": 0.8, "action": 0, "slot": slot
            }).to_string());
            old.send(down(1)).await.unwrap();
            old.send(Message::Ping(vec![1])).await.unwrap();
            assert_eq!(old.next().await.unwrap().unwrap(), Message::Pong(vec![1]));

            let (mut replacement, replacement_handler) = connect("test-token").await;
            replacement.send(down(2)).await.unwrap();
            replacement.send(Message::Ping(vec![2])).await.unwrap();
            assert_eq!(replacement.next().await.unwrap().unwrap(), Message::Pong(vec![2]));
            let (_, rejected_handler) = connect("bad-token!").await;
            rejected_handler.await.unwrap().unwrap();

            // This packet arrived after the replacement took control.
            old.send(down(3)).await.unwrap();
            old.send(Message::Close(None)).await.unwrap();
            old_handler.await.unwrap().unwrap();
            assert_eq!(devices.lock().unwrap().active_slots, 1 << 2,
                       "late close must preserve the replacement's active touch");

            replacement.send(Message::Close(None)).await.unwrap();
            replacement_handler.await.unwrap().unwrap();
            assert_eq!(devices.lock().unwrap().active_slots, 0);
            let slot_events: Vec<_> = frames(&path).into_iter()
                .flat_map(|frame| frame.into_iter().filter(|&(kind, code, _)| {
                    kind == EV_ABS && (code == ABS_MT_SLOT || code == ABS_MT_TRACKING_ID)
                }))
                .map(|(_, code, value)| (code, value))
                .collect();
            assert_eq!(slot_events, vec![
                (ABS_MT_SLOT, 1), (ABS_MT_TRACKING_ID, 1),
                (ABS_MT_SLOT, 1), (ABS_MT_TRACKING_ID, -1),
                (ABS_MT_SLOT, 2), (ABS_MT_TRACKING_ID, 2),
                (ABS_MT_SLOT, 2), (ABS_MT_TRACKING_ID, -1),
            ]);
        }).await;
        let _ = std::fs::remove_file(path);
        result.expect("input handoff completed");
    }

    #[test]
    fn lifting_one_finger_releases_only_its_touch_slot() {
        let (touch, path) = device_over_file("multitouch-release");
        let devices = Arc::new(Mutex::new(InjectDevices { touch: Some(touch), ..Default::default() }));
        let session = InputSession::claim(devices.clone()).unwrap();
        let (mode, _) = watch::channel(false);
        let latency = crate::latency::LatencyTracker::new(0);
        for (action, slot) in [(0, 1), (0, 5), (1, 1), (2, 5), (1, 5)] {
            handle_event(InputEvent::Touch { x: 0.5, y: 0.5, pressure: 0.7, action, slot },
                &session, &None, &mode, &latency);
        }
        let reports = frames(&path);
        assert_eq!(devices.lock().unwrap().active_slots, 0);
        std::fs::remove_file(path).unwrap();
        assert!(reports[0].contains(&(EV_KEY, BTN_TOUCH, 1)));
        assert_eq!(reports[2], [(EV_ABS, ABS_MT_SLOT, 1), (EV_ABS, ABS_MT_TRACKING_ID, -1)]);
        assert!(!reports[1..4].iter().flatten().any(|event| event.0 == EV_KEY));
        assert!(reports[4].contains(&(EV_KEY, BTN_TOUCH, 0)));
        assert!(reports[4].contains(&(EV_KEY, BTN_TOOL_FINGER, 0)));
    }

    #[test]
    fn motion_reports_keep_all_axes_in_order() {
        let (mut dev, path) = device_over_file("motionframes");
        dev.inject_touch(100, 200, 900, 2, 3, false).unwrap();
        dev.inject_pen(110, 210, 0, 4, -5, 2, false).unwrap();
        dev.inject_pen(120, 220, 999, 7, -8, 3, true).unwrap();
        dev.move_by(3, -2).unwrap();
        dev.move_by(0, 8).unwrap();
        dev.move_by(-7, 0).unwrap();
        dev.move_by(0, 0).unwrap();
        let f = frames(&path);
        let _ = std::fs::remove_file(&path);
        assert_eq!(f, vec![
            vec![(EV_ABS, ABS_MT_SLOT, 3), (EV_ABS, ABS_MT_POSITION_X, 100),
                (EV_ABS, ABS_MT_POSITION_Y, 200), (EV_ABS, ABS_MT_PRESSURE, 900),
                (EV_ABS, ABS_X, 100), (EV_ABS, ABS_Y, 200), (EV_ABS, ABS_PRESSURE, 900)],
            vec![(EV_ABS, ABS_X, 110), (EV_ABS, ABS_Y, 210),
                (EV_ABS, ABS_PRESSURE, 1), (EV_ABS, ABS_TILT_X, 4), (EV_ABS, ABS_TILT_Y, -5)],
            vec![(EV_KEY, BTN_TOOL_RUBBER, 1), (EV_ABS, ABS_X, 120), (EV_ABS, ABS_Y, 220),
                (EV_ABS, ABS_PRESSURE, 0), (EV_ABS, ABS_TILT_X, 7), (EV_ABS, ABS_TILT_Y, -8)],
            vec![(EV_REL, REL_X, 3), (EV_REL, REL_Y, -2)],
            vec![(EV_REL, REL_Y, 8)],
            vec![(EV_REL, REL_X, -7)],
        ]);
    }

    #[test]
    fn pen_lift_sends_its_position_before_leaving_proximity() {
        let (mut dev, path) = device_over_file("penlift");
        dev.inject_pen(100, 200, 900, 5, -5, 0, false).unwrap(); // down: 2 frames
        dev.inject_pen(150, 250, 900, 5, -5, 2, false).unwrap(); // move
        dev.inject_pen(111, 222, 0, 7, -7, 1, false).unwrap(); // up
        let f = frames(&path);
        let _ = std::fs::remove_file(&path);
        assert_eq!(f.len(), 5, "down is two frames, move one, up two");
        let tip_up = &f[3];
        assert!(tip_up.contains(&(EV_ABS, ABS_X, 111)) && tip_up.contains(&(EV_ABS, ABS_Y, 222)));
        assert!(tip_up.contains(&(EV_ABS, ABS_TILT_X, 7)));
        assert!(tip_up.contains(&(EV_KEY, BTN_TOUCH, 0)));
        assert!(
            !tip_up.contains(&(EV_KEY, BTN_TOOL_PEN, 0)),
            "the tool must still be in proximity while the last sample goes out"
        );
        assert_eq!(f[4], vec![(EV_KEY, BTN_TOOL_PEN, 0)], "proximity out in its own frame");
    }

    #[test]
    fn the_greeting_carries_the_computers_stream_settings_when_it_has_them() {
        let with = InputResponse {
            status: "connected".into(),
            width: 2800,
            height: 1752,
            codec: "h264".into(),
            pen_only: false,
            media: true,
            media_speaker: true,
            external_input: true,
            text_input: true,
            text_monitor_picker: true,
            display_standby: false,
            fps: Some(90),
            fps_choice: Some(0),
            fps_global_auto: Some(false),
            bitrate_kbps: Some(30000),
        };
        let v: serde_json::Value = serde_json::from_str(&serde_json::to_string(&with).unwrap()).unwrap();
        assert_eq!(v["fps"], 90);
        assert_eq!(v["bitrate_kbps"], 30000);
        assert_eq!(v["media_speaker"], true);
        assert_eq!(v["external_input"], true);
        // An older tablet app, or a session without settings, sees no new keys.
        let without = InputResponse { fps: None, bitrate_kbps: None, fps_choice: None, fps_global_auto: None, ..with };
        let v: serde_json::Value = serde_json::from_str(&serde_json::to_string(&without).unwrap()).unwrap();
        assert!(v.get("fps").is_none() && v.get("bitrate_kbps").is_none());
    }

    #[test]
    fn display_standby_consent_expires_on_opt_out_and_control_replacement() {
        let slot = InputDeviceSlot::new(0);
        assert!(slot.display_standby_consent().is_none());
        let first = InputSession::claim(slot.0.clone()).unwrap();
        first.set_display_standby(true);
        let consent = slot.display_standby_consent().unwrap();
        assert!(consent.is_current());
        first.set_display_standby(false);
        assert!(!consent.is_current());
        first.set_display_standby(true);
        let replacement = InputSession::claim(slot.0.clone()).unwrap();
        assert!(!consent.is_current());
        replacement.set_display_standby(true);
        drop(first);
        assert!(slot.display_standby_consent().is_some());
        drop(replacement);
        assert!(slot.display_standby_consent().is_none());
    }

    #[test]
    fn overlapping_control_updates_preserve_both_requested_values() {
        let (settings_tx, mut settings_rx) = watch::channel(EncoderSettings {
            encoder: "h264_vaapi".into(),
            tablet_software_avc: false,
            tablet_hevc_vaapi: false,
            fps: 30,
            fps_choice: 30,
            fps_global_auto: false,
            panel_fps: None,
            bitrate: 10_000,
            width: 1920,
            height: 1200,
            quality: 23,
            width_mm: 173,
            height_mm: 108,
            stream_scale: 1,
            requested_fps: Default::default(),
            requested_bitrate: Default::default(),
        });
        let settings = Some(settings_tx);
        let (mode, _) = watch::channel(false);
        let latency = crate::latency::LatencyTracker::new(0);
        let devices = Arc::new(Mutex::new(InjectDevices::default()));
        let session = Arc::new(InputSession::claim(devices).unwrap());

        let intercepted = Arc::new(AtomicBool::new(false));
        let subscriber = tracing_subscriber::fmt()
            .with_writer({
                let (session, settings, mode, latency, intercepted) = (
                    session.clone(), settings.clone(), mode.clone(), latency.clone(), intercepted.clone()
                );
                move || {
                    // Apply the second partial update while the first handler
                    // is publishing its change log.
                    if !intercepted.swap(true, Ordering::SeqCst) {
                        std::thread::scope(|scope| {
                            scope.spawn(|| {
                                handle_event(
                                    InputEvent::Config { bitrate: Some(16_000), fps: None, fps_choice: None, encoder: None },
                                    &session, &settings, &mode, &latency,
                                );
                            });
                        });
                    }
                    std::io::sink()
                }
            })
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            handle_event(
                InputEvent::Config { bitrate: None, fps: Some(60), fps_choice: None, encoder: None },
                &session, &settings, &mode, &latency,
            );
        });
        assert!(intercepted.load(Ordering::SeqCst));
        let applied = settings_rx.borrow_and_update().clone();
        assert_eq!((applied.fps, applied.bitrate), (60, 16_000));
        assert_eq!(applied.requested_fps.value, Some(60));
        assert_eq!(applied.requested_bitrate.value, Some(16_000));

        handle_event(
            InputEvent::Config { bitrate: Some(16_000), fps: Some(60), fps_choice: None, encoder: None },
            &session, &settings, &mode, &latency,
        );
        assert!(!settings_rx.has_changed().unwrap(), "unchanged settings woke the encoder");
    }

    #[test]
    fn a_touching_pen_never_reports_zero_pressure() {
        let (mut dev, path) = device_over_file("lightpress");
        dev.inject_pen(100, 200, 0, 0, 0, 0, false).unwrap(); // light tap down, pressure 0
        dev.inject_pen(101, 201, 0, 0, 0, 2, false).unwrap(); // contact move, pressure 0
        dev.inject_pen(102, 202, 9000, 0, 0, 2, false).unwrap(); // above the axis maximum
        dev.inject_pen(103, 203, 0, 0, 0, 3, false).unwrap(); // hover
        dev.inject_pen(103, 203, 0, 0, 0, 1, false).unwrap(); // lift
        let f = frames(&path);
        let _ = std::fs::remove_file(&path);
        let pressure = |frame: &Vec<(u16, u16, i32)>| {
            frame.iter().find(|e| e.0 == EV_ABS && e.1 == ABS_PRESSURE).map(|e| e.2)
        };
        assert_eq!(pressure(&f[1]), Some(1), "tip-down frame");
        assert_eq!(pressure(&f[2]), Some(1), "contact move");
        assert_eq!(pressure(&f[3]), Some(PEN_PRESSURE_MAX), "clamped to the axis range");
        assert_eq!(pressure(&f[4]), Some(0), "hover stays at zero");
        assert_eq!(pressure(&f[5]), Some(0), "the lift stays at zero");
    }

    #[test]
    fn touchpad_motion_and_clicks_become_mouse_events() {
        let (mut dev, path) = device_over_file("mouse");
        dev.move_by(5, -3).unwrap();
        dev.move_by(0, 0).unwrap(); // nothing to say, no frame
        dev.press(0, true).unwrap();
        dev.press(0, false).unwrap();
        dev.press(1, true).unwrap();
        let f = frames(&path);
        let _ = std::fs::remove_file(&path);
        assert_eq!(f.len(), 4);
        assert_eq!(f[0], vec![(EV_REL, REL_X, 5), (EV_REL, REL_Y, -3)]);
        assert_eq!(f[1], vec![(EV_KEY, BTN_LEFT, 1)]);
        assert_eq!(f[2], vec![(EV_KEY, BTN_LEFT, 0)]);
        assert_eq!(f[3], vec![(EV_KEY, BTN_RIGHT, 1)]);
    }

    #[test]
    fn scroll_sends_hi_res_units_and_whole_notches_from_the_remainder() {
        let (mut dev, path) = device_over_file("scroll");
        let mut rest = (0, 0);
        dev.scroll_by(0, 90, &mut rest).unwrap(); // not a notch yet
        dev.scroll_by(0, 90, &mut rest).unwrap(); // 180 total: one notch, 60 left
        dev.scroll_by(-240, 0, &mut rest).unwrap(); // two notches left
        dev.scroll_by(125, -185, &mut rest).unwrap();
        dev.scroll_by(0, 0, &mut rest).unwrap();
        let f = frames(&path);
        let _ = std::fs::remove_file(&path);
        assert_eq!(f.len(), 4);
        assert_eq!(f[0], vec![(EV_REL, REL_WHEEL_HI_RES, 90)]);
        assert_eq!(f[1], vec![(EV_REL, REL_WHEEL_HI_RES, 90), (EV_REL, REL_WHEEL, 1)]);
        assert_eq!(f[2], vec![(EV_REL, REL_HWHEEL_HI_RES, -240), (EV_REL, REL_HWHEEL, -2)]);
        assert_eq!(f[3], vec![
            (EV_REL, REL_WHEEL_HI_RES, -185), (EV_REL, REL_WHEEL, -1),
            (EV_REL, REL_HWHEEL_HI_RES, 125), (EV_REL, REL_HWHEEL, 1),
        ]);
        assert_eq!(rest, (5, -5));
    }

    #[test]
    fn touchpad_messages_parse() {
        let rel: InputEvent = serde_json::from_str(r#"{"type":"rel","dx":1.5,"dy":-2}"#).unwrap();
        assert!(matches!(rel, InputEvent::Rel { dx, dy } if dx == 1.5 && dy == -2.0));
        let b: InputEvent = serde_json::from_str(r#"{"type":"button","button":1,"down":true}"#).unwrap();
        assert!(matches!(b, InputEvent::Button { button: 1, down: true }));
        let sc: InputEvent = serde_json::from_str(r#"{"type":"scroll","dx":0,"dy":12}"#).unwrap();
        assert!(matches!(sc, InputEvent::Scroll { dy, start: false, anchor: None, .. } if dy == 12.0));
        let sc: InputEvent = serde_json::from_str(
            r#"{"type":"scroll","dx":0,"dy":12,"start":true,"anchor":{"x":0.2,"y":0.8}}"#,
        ).unwrap();
        assert!(matches!(sc, InputEvent::Scroll { start: true, anchor: Some(ScrollAnchor { x, y }), .. }
            if x == 0.2 && y == 0.8));
    }

    #[test]
    fn eraser_lift_leaves_proximity_with_the_eraser_tool() {
        let (mut dev, path) = device_over_file("eraserlift");
        dev.inject_pen(10, 20, 500, 0, 0, 0, true).unwrap();
        dev.inject_pen(10, 20, 0, 0, 0, 1, true).unwrap();
        let f = frames(&path);
        let _ = std::fs::remove_file(&path);
        assert_eq!(f.last().unwrap(), &vec![(EV_KEY, BTN_TOOL_RUBBER, 0)]);
    }
}
