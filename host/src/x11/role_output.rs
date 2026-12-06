//! A single EVDI output change committed by the authorized tablet actor.
use super::{
    CAPTURE_HELPERS, LAYOUT_CHANGE, LAYOUT_CLOSING, Output, Target, helper_start_tick, is_ours,
    restart_layout::{Frame, XServer, current_server, identity, resize},
};
use anyhow::{Context, Result, ensure};
use std::{collections::BTreeMap, fmt, sync::atomic::Ordering, time::Duration};
use x11rb::{
    connection::Connection,
    protocol::{
        Event,
        randr::{self, ConnectionExt as _, NotifyMask, Rotation},
        xproto::{AtomEnum, ConnectionExt as _, Window},
    },
    rust_connection::RustConnection,
    x11_utils::Serialize as _,
};

pub(crate) enum RoleOutputChange {
    Prime { crtc: u32, mode: u32, x: i16, y: i16 },
    Disable,
}

#[derive(Eq, PartialEq)]
struct CaptureOwner {
    card: u32,
    pid: u32,
    start: u64,
    connector: String,
    edid: Vec<u8>,
}

impl CaptureOwner {
    fn read(card: u32) -> Result<Self> {
        let helpers = CAPTURE_HELPERS.lock().unwrap();
        let &(_, pid, start) = helpers.iter().find(|&(current, _, _)| *current == card)
            .context("No EVDI helper for the role's DRM card")?;
        Self::read_helper(card, pid, start, std::process::id())
    }

    fn read_helper(card: u32, pid: u32, start: u64, parent: u32) -> Result<Self> {
        ensure!(helper_start_tick(pid, parent) == Some(start), "EVDI helper changed");
        let mut connectors = crate::vdisplay::evdi_connectors().into_iter()
            .filter(|connector| connector.card == card);
        let connector = connectors.next().context("Role connector disappeared")?;
        ensure!(
            connectors.next().is_none() && connector.connected && connector.edid.len() >= 128,
            "The role needs one connected EVDI connector with an EDID"
        );
        Ok(Self { card, pid, start, connector: connector.name, edid: connector.edid })
    }

    fn verify(&self) -> Result<()> {
        ensure!(*self == Self::read(self.card)?, "EVDI role custody changed");
        Ok(())
    }
}

pub(crate) async fn disable_capture_in_parent(card: u32) -> Result<()> {
    let helper = CAPTURE_HELPERS.lock().unwrap().iter().find(|&&(found, _, _)| found == card).copied();
    let Some(helper) = helper else { return Ok(()) };
    // The normal disconnect may tear the helper down as soon as this
    // returns. Keep the dedicated RandR connection bounded and cancel it
    // with the capture task. Disable changes one CRTC and never resizes.
    let output = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::process::Command::new("/proc/self/exe")
            .arg("x11-disable-capture").arg(serde_json::to_string(&helper)?)
            .kill_on_drop(true).output(),
    ).await.context("Timed out disabling the owned X11 output")??;
    ensure!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr).trim());
    if !output.stdout.is_empty() {
        tracing::info!("Disabled X11 output {}", String::from_utf8_lossy(&output.stdout).trim());
    }
    Ok(())
}

pub(crate) fn disable_capture_in_child(helper: &str) -> Result<()> {
    let (card, pid, start) = serde_json::from_str(helper)?;
    let parent = unsafe { libc::getppid() } as u32;
    let Ok(owner) = CaptureOwner::read_helper(card, pid, start, parent) else { return Ok(()) };
    let target = Target { name: owner.connector.clone(), edid: owner.edid.clone() };
    let (conn, screen) = x11rb::connect(None)?;
    if let Some(name) = disable_owned_target(&conn, screen, &target, || {
        ensure!(unsafe { libc::getppid() } as u32 == parent, "The capture parent exited");
        ensure!(owner == CaptureOwner::read_helper(card, pid, start, parent)?, "EVDI capture ownership changed");
        Ok(())
    })? {
        println!("{name}");
    }
    Ok(())
}

fn disable_owned_target(
    conn: &RustConnection,
    screen: usize,
    target: &Target,
    verify_owner: impl FnMut() -> Result<()>,
) -> Result<Option<String>> {
    let root = conn.setup().roots[screen].root;
    let scene = Scene::read(conn, root, None)?;
    let Some((id, output)) = scene.owned_output(target) else { return Ok(None) };
    if output.crtc == x11rb::NONE {
        return Ok(None);
    }
    let name = output.name.clone();
    let prepared = Prepared::from_scene(conn, screen, scene, id, RoleOutputChange::Disable)?;
    prepared.commit(conn, screen, verify_owner, || Ok(()))?;
    Ok(Some(name))
}

pub(crate) struct PreparedRoleOutput {
    owner: OutputOwner,
    change: Prepared,
}

enum OutputOwner {
    Capture(CaptureOwner),
    #[cfg(test)]
    PrivateFixture(Box<dyn Fn() -> Result<()> + Send>),
}

impl OutputOwner {
    fn verify(&self) -> Result<()> {
        match self {
            Self::Capture(owner) => owner.verify(),
            #[cfg(test)]
            Self::PrivateFixture(verify) => verify(),
        }
    }
}

/// At least one RandR setting could not be restored. The actor can identify
/// this outcome without losing the underlying apply or checkpoint error.
#[derive(Debug)]
pub(crate) struct RoleOutputRollbackError(Vec<String>);

impl fmt::Display for RoleOutputRollbackError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "Role output rollback failed ({})", self.0.join(", "))
    }
}

impl std::error::Error for RoleOutputRollbackError {}

pub(crate) async fn prepare_role_output(
    card: u32,
    output: u32,
    change: RoleOutputChange,
) -> Result<PreparedRoleOutput> {
    ensure!(super::active() && !LAYOUT_CLOSING.load(Ordering::Acquire), "X11 layout is closing");
    // Read-only preparation keeps the layout lock and X server available.
    // The actor waits for this single preflight before offering another one.
    tokio::task::spawn_blocking(move || {
        let owner = CaptureOwner::read(card)?;
        let (conn, screen) = x11rb::connect(None)?;
        let target = Target { name: owner.connector.clone(), edid: owner.edid.clone() };
        let change = Prepared::new(&conn, screen, &target, output, change)?;
        owner.verify()?;
        Ok(PreparedRoleOutput { owner: OutputOwner::Capture(owner), change })
    }).await?
}

/// Plan a change using the exact EVDI helper's connector and the current
/// RandR inventory. None disables only that target; a requested mode needs
/// a compatible idle CRTC. Place a new output beyond the current framebuffer
/// so neither existing coordinates nor primary selection need to change.
#[allow(dead_code)] // Consumed by the admitted role actor.
pub(crate) async fn plan_role_output(card: u32, mode: Option<(u16, u16)>) -> Result<PreparedRoleOutput> {
    ensure!(super::active() && !LAYOUT_CLOSING.load(Ordering::Acquire), "X11 layout is closing");
    tokio::task::spawn_blocking(move || {
        let owner = CaptureOwner::read(card)?;
        let (conn, screen) = x11rb::connect(None)?;
        let target = Target { name: owner.connector.clone(), edid: owner.edid.clone() };
        let change = Prepared::plan(&conn, screen, &target, mode)?;
        owner.verify()?;
        Ok(PreparedRoleOutput { owner: OutputOwner::Capture(owner), change })
    }).await?
}

impl PreparedRoleOutput {
    pub(crate) fn disables_output(&self) -> bool {
        self.change.wanted.mode == x11rb::NONE
    }

    /// The actor retains admission, the exact capture lease and its pending
    /// route. Finalize synchronously after RandR checks and before releasing
    /// the grab. The closure must not make requests on another X connection.
    pub(crate) fn commit<T>(self, finalize: impl FnOnce() -> Result<T>) -> Result<T> {
        let _layout = LAYOUT_CHANGE.try_lock().context("An X11 layout change is in progress")?;
        ensure!(!LAYOUT_CLOSING.load(Ordering::Acquire), "X11 layout is closing");
        let (conn, screen) = x11rb::connect(None)?;
        self.change.commit(&conn, screen, || {
            ensure!(!LAYOUT_CLOSING.load(Ordering::Acquire), "X11 layout is closing");
            self.owner.verify()
        }, finalize)
    }

    /// Activate only the staged CRTC so its encoder can produce a real frame.
    /// The actor retains admission. X itself must remain available while the
    /// actor waits for the selected renderer and rechecks its ADB owner.
    pub(crate) fn prime(self) -> Result<PrimedRoleOutput> {
        ensure!(!self.disables_output(), "Only the extended role needs a tentative CRTC");
        let layout = LAYOUT_CHANGE.try_lock().context("An X11 layout change is in progress")?;
        let (conn, screen) = x11rb::connect(None)?;
        let (root, mut density) = self.change.frame_watch(&conn, screen)?;
        conn.grab_server()?.check()?;
        let stage = self.change.apply(&conn, root, &mut density, &mut || self.verify_owner(), Ok);
        let release = release_grab(&conn);
        let primed = PrimedRoleOutput { output: Some(self), conn, root, density, stage: stage?, _layout: layout };
        release.context("Release the role's X11 grab before waiting for the encoder")?;
        Ok(primed)
    }

    fn verify_owner(&self) -> Result<()> {
        ensure!(!LAYOUT_CLOSING.load(Ordering::Acquire), "X11 layout is closing");
        self.owner.verify()
    }
}

pub(crate) struct PrimedRoleOutput {
    output: Option<PreparedRoleOutput>,
    conn: RustConnection,
    root: Window,
    density: Option<FrameWatch>,
    stage: Scene,
    _layout: tokio::sync::MutexGuard<'static, ()>,
}

impl PrimedRoleOutput {
    pub(crate) fn commit<T>(mut self, finalize: impl FnOnce() -> Result<T>) -> Result<T> {
        with_grab(&self.conn, || {
            let output = self.output.take().context("The staged role output was already resolved")?;
            let result = (|| {
                ensure!(Scene::read(&self.conn, self.root, Some(output.change.crtc))? == self.stage,
                    "The RandR layout changed while waiting for the role renderer");
                if let Some(watch) = &mut self.density {
                    ensure!(watch.current(&self.conn, self.root)? == output.change.frame,
                        "The RandR framebuffer density changed while waiting for the role renderer");
                }
                output.verify_owner()?;
                finalize()
            })();
            result.map_err(|error| match output.change.rollback(&self.conn, self.root, &mut self.density, true) {
                Ok(()) => error,
                Err(rollback) => error.context(rollback),
            })
        })
    }

    pub(crate) fn rollback(mut self) -> Result<()> {
        self.discard()
    }

    fn discard(&mut self) -> Result<()> {
        let Some(output) = self.output.take() else { return Ok(()) };
        with_grab(&self.conn, || {
            Ok(output.change.rollback(&self.conn, self.root, &mut self.density, true)?)
        })
    }
}

impl Drop for PrimedRoleOutput {
    fn drop(&mut self) {
        if let Err(error) = self.discard() {
            tracing::error!(%error, "Could not roll back the cancelled role's RandR output");
        }
    }
}

fn release_grab(conn: &RustConnection) -> Result<()> {
    Ok(conn.ungrab_server()?.check()?)
}

fn with_grab<T>(conn: &RustConnection, operation: impl FnOnce() -> Result<T>) -> Result<T> {
    conn.grab_server()?.check()?;
    let result = operation();
    if let Err(error) = release_grab(conn) {
        tracing::warn!(%error, "Could not explicitly release the role's X11 grab");
    }
    result
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct CrtcConfig {
    x: i16,
    y: i16,
    mode: u32,
    rotation: Rotation,
    outputs: Vec<u32>,
}

impl CrtcConfig {
    fn off() -> Self {
        Self { x: 0, y: 0, mode: x11rb::NONE, rotation: Rotation::ROTATE0, outputs: Vec::new() }
    }

    fn apply(&self, conn: &RustConnection, crtc: u32, time: u32) -> Result<()> {
        let reply = conn.randr_set_crtc_config(crtc, x11rb::CURRENT_TIME, time,
            self.x, self.y, self.mode, self.rotation, &self.outputs)?.reply()?;
        ensure!(reply.status == randr::SetConfig::SUCCESS,
            "RandR refused role CRTC {crtc:#x} ({:?})", reply.status);
        Ok(())
    }
}

#[derive(Debug, Eq, PartialEq)]
struct CrtcState {
    config: CrtcConfig,
    size: (u16, u16),
    transform: Vec<u8>,
    panning: Option<[u8; 36]>,
    ordinary: bool,
}

#[derive(Debug, Eq, PartialEq)]
struct OutputState {
    crtc: u32,
    edid: Vec<u8>,
    capabilities: Vec<u8>,
    modes: Vec<u32>,
    crtcs: Vec<u32>,
    name: String,
    connected: bool,
}

#[derive(Debug, Eq, PartialEq)]
struct Scene {
    pixels: (u16, u16),
    primary: u32,
    time: (u32, u32),
    outputs: BTreeMap<u32, OutputState>,
    crtcs: BTreeMap<u32, CrtcState>,
    modes: BTreeMap<u32, [u8; 32]>,
}

fn setup_frame(screen: &x11rb::protocol::xproto::Screen) -> Frame {
    Frame {
        width: screen.width_in_pixels,
        height: screen.height_in_pixels,
        mm_width: screen.width_in_millimeters.into(),
        mm_height: screen.height_in_millimeters.into(),
    }
}

struct FrameWatch(Frame);

impl FrameWatch {
    fn subscribe(conn: &RustConnection, root: Window, server: &XServer) -> Result<Self> {
        conn.randr_select_input(root, NotifyMask::SCREEN_CHANGE)?.check()?;
        // RandR GetScreenInfo can describe the primary output's mode and
        // panel size. The connection setup has the actual root dimensions.
        // Subscribe first so changes after this witness cannot go unnoticed.
        let (witness, screen) = x11rb::connect(None)?;
        ensure!(current_server(&witness, screen)? == *server, "The X11 framebuffer witness changed servers");
        Ok(Self(setup_frame(&witness.setup().roots[screen])))
    }

    fn current(&mut self, conn: &RustConnection, root: Window) -> Result<Frame> {
        // Once the server is grabbed, this reply orders earlier notifications.
        let geometry = conn.get_geometry(root)?.reply()?;
        while let Some(event) = conn.poll_for_event()? {
            let Event::RandrScreenChangeNotify(change) = event else { continue };
            if change.root != root || change.request_window != root || change.response_type & 0x80 != 0 {
                continue;
            }
            let mut frame = Frame { width: change.width, height: change.height,
                mm_width: change.mwidth.into(), mm_height: change.mheight.into() };
            let quarter_turn = Rotation::ROTATE90 | Rotation::ROTATE270;
            if u16::from(change.rotation & quarter_turn) != 0 {
                std::mem::swap(&mut frame.width, &mut frame.height);
                std::mem::swap(&mut frame.mm_width, &mut frame.mm_height);
            }
            self.0 = frame;
        }
        ensure!((geometry.width, geometry.height) == (self.0.width, self.0.height)
            && self.0.mm_width > 0 && self.0.mm_height > 0, "Could not verify the current RandR framebuffer density");
        Ok(self.0)
    }
}

impl Scene {
    fn owned_output(&self, target: &Target) -> Option<(u32, &OutputState)> {
        if target.edid.len() < 128 {
            return None;
        }
        let mut matches = self.outputs.iter().filter(|(_, out)| out.connected && out.edid == target.edid);
        let (&id, out) = matches.next()?;
        let connected = Output {
            name: out.name.clone(), edid: out.edid.clone(), connected: true,
            geometry: None, primary: false,
        };
        (matches.next().is_none() && self.primary != id && is_ours(&connected, std::slice::from_ref(target)))
            .then_some((id, out))
    }

    fn read(conn: &RustConnection, root: Window, idle_crtc: Option<u32>) -> Result<Self> {
        let geometry = conn.get_geometry(root)?.reply()?;
        let resources = conn.randr_get_screen_resources_current(root)?.reply()?;
        let stamp = resources.config_timestamp;
        let edid = conn.intern_atom(true, b"EDID")?.reply()?.atom;
        ensure!(edid != x11rb::NONE, "Missing RandR EDID atom");
        let primary = conn.randr_get_output_primary(root)?.reply()?.output;
        let mut outputs = BTreeMap::new();
        for id in resources.outputs {
            let mut info = conn.randr_get_output_info(id, stamp)?.reply()?;
            ensure!(info.status == randr::SetConfig::SUCCESS, "RandR output changed during sampling");
            let connected = info.connection == randr::Connection::CONNECTED;
            let mut bytes = Vec::new();
            if connected {
                let property = conn.randr_get_output_property(
                    id, edid, AtomEnum::INTEGER, 0, 256, false, false,
                )?.reply()?;
                if property.format == 8 && property.bytes_after == 0 { bytes = property.data; }
            }
            let crtc = info.crtc;
            info.sequence = 0;
            info.timestamp = 0;
            info.crtc = x11rb::NONE;
            outputs.insert(id, OutputState {
                crtc, edid: bytes, capabilities: info.serialize(), modes: info.modes,
                crtcs: info.crtcs, name: String::from_utf8(info.name)?, connected,
            });
        }
        let mut crtcs = BTreeMap::new();
        for id in resources.crtcs {
            if Some(id) != idle_crtc && !outputs.values().any(|out| out.crtc == id) { continue; }
            let info = conn.randr_get_crtc_info(id, stamp)?.reply()?;
            ensure!(info.status == randr::SetConfig::SUCCESS, "RandR CRTC changed during sampling");
            let mut transform = conn.randr_get_crtc_transform(id)?.reply()?;
            transform.sequence = 0;
            let mut ordinary = !transform.has_transforms || (
                identity(transform.current_transform) && identity(transform.pending_transform)
                && transform.current_params.is_empty() && transform.pending_params.is_empty()
            );
            let panning = if info.mode == x11rb::NONE {
                None
            } else {
                let mut panning = conn.randr_get_panning(id)?.reply()?;
                ensure!(panning.status == randr::SetConfig::SUCCESS, "RandR panning state changed");
                ordinary &= panning.width == 0 && panning.height == 0;
                panning.sequence = 0;
                panning.timestamp = 0;
                Some(panning.serialize())
            };
            let (config, size) = if info.mode == x11rb::NONE && info.outputs.is_empty() {
                (CrtcConfig::off(), (0, 0))
            } else {
                (CrtcConfig { x: info.x, y: info.y, mode: info.mode, rotation: info.rotation, outputs: info.outputs },
                    (info.width, info.height))
            };
            crtcs.insert(id, CrtcState {
                config, size, transform: transform.serialize(), panning, ordinary,
            });
        }
        let now = conn.randr_get_screen_resources_current(root)?.reply()?;
        ensure!(
            (now.timestamp, now.config_timestamp) == (resources.timestamp, stamp),
            "RandR configuration changed during sampling"
        );
        Ok(Self {
            pixels: (geometry.width, geometry.height), primary, time: (resources.timestamp, stamp),
            outputs, crtcs, modes: resources.modes.into_iter().map(|mode| (mode.id, mode.serialize())).collect(),
        })
    }

    fn verify_applied(
        &self, after: &Self, output: u32, crtc: u32, wanted: &CrtcConfig, frame: Frame,
    ) -> Result<()> {
        let wanted_assignment = if wanted.mode == x11rb::NONE { x11rb::NONE } else { crtc };
        ensure!(after.pixels == (frame.width, frame.height), "Unexpected RandR framebuffer size");
        ensure!(self.primary == after.primary && self.modes == after.modes, "RandR modes or primary changed");
        ensure!(self.outputs.len() == after.outputs.len() && self.crtcs.len() == after.crtcs.len(),
            "The RandR output count changed");
        for (&id, before) in &self.outputs {
            let after = after.outputs.get(&id).context("A RandR output disappeared")?;
            if id == output {
                ensure!(after.crtc == wanted_assignment && after.capabilities == before.capabilities
                    && after.edid == before.edid, "The target RandR output changed unexpectedly");
            } else {
                ensure!(after == before, "Peer RandR output {id:#x} changed");
            }
        }
        for (&id, before) in &self.crtcs {
            let after = after.crtcs.get(&id).context("A RandR CRTC disappeared")?;
            if id == crtc {
                ensure!(after.config == *wanted && after.ordinary && after.transform == before.transform,
                    "The target RandR CRTC did not keep its expected mode and transform");
            } else {
                ensure!(after == before, "Peer RandR CRTC {id:#x} changed");
            }
        }
        Ok(())
    }
}

struct Prepared {
    server: XServer,
    scene: Scene,
    output: u32,
    crtc: u32,
    original: Frame,
    frame: Frame,
    wanted: CrtcConfig,
}

impl Prepared {
    fn plan(
        conn: &RustConnection, screen: usize, target: &Target, mode: Option<(u16, u16)>,
    ) -> Result<Self> {
        let root = conn.setup().roots[screen].root;
        let observed = Scene::read(conn, root, None)?;
        let (id, output) = observed.owned_output(target).context("No unique owned EVDI target")?;
        let Some((width, height)) = mode else {
            return Self::from_scene(conn, screen, observed, id, RoleOutputChange::Disable);
        };
        ensure!(output.crtc == x11rb::NONE, "The role target already has an active CRTC");
        let mode = output.modes.iter().copied().find(|mode| {
            observed.modes.get(mode).is_some_and(|wire| {
                u16::from_ne_bytes(wire[4..6].try_into().unwrap()) == width
                    && u16::from_ne_bytes(wire[6..8].try_into().unwrap()) == height
            })
        }).context("The role target has no advertised mode of the requested size")?;
        let x = i16::try_from(observed.pixels.0).context("No space beside the current framebuffer")?;
        for crtc in output.crtcs.iter().copied().filter(|id| !observed.crtcs.contains_key(id)) {
            let current = Scene::read(conn, root, Some(crtc))?;
            ensure!(current.time == observed.time && current.pixels == observed.pixels && current.outputs == observed.outputs,
                "The RandR layout changed while selecting the role CRTC");
            let idle = current.crtcs.get(&crtc).context("The role target CRTC disappeared")?;
            if idle.ordinary && idle.config == CrtcConfig::off() {
                return Self::from_scene(conn, screen, current, id, RoleOutputChange::Prime { crtc, mode, x, y: 0 });
            }
        }
        anyhow::bail!("The role target has no unused compatible CRTC")
    }

    fn new(
        conn: &RustConnection, screen: usize, target: &Target, output: u32, change: RoleOutputChange,
    ) -> Result<Self> {
        let root = conn.setup().roots[screen].root;
        let scene = Scene::read(conn, root, match change {
            RoleOutputChange::Prime { crtc, .. } => Some(crtc),
            RoleOutputChange::Disable => None,
        })?;
        ensure!(scene.owned_output(target).is_some_and(|(id, _)| id == output),
            "The fixed RandR output is not the unique, non-primary EVDI target");
        Self::from_scene(conn, screen, scene, output, change)
    }

    fn from_scene(
        conn: &RustConnection, screen: usize, scene: Scene, output: u32, change: RoleOutputChange,
    ) -> Result<Self> {
        let server = current_server(conn, screen)?;
        let screen = &conn.setup().roots[screen];
        let out = &scene.outputs[&output];
        let original = setup_frame(screen);
        ensure!(scene.pixels == (original.width, original.height)
            && original.mm_width > 0 && original.mm_height > 0, "RandR framebuffer changed during preparation");
        let (crtc, wanted, extent) = match change {
            RoleOutputChange::Prime { crtc, mode, x, y } => {
                let idle = scene.crtcs.get(&crtc).context("Target CRTC is absent")?;
                ensure!(
                    out.crtc == x11rb::NONE && idle.config == CrtcConfig::off() && idle.ordinary
                        && out.crtcs.contains(&crtc) && out.modes.contains(&mode) && x >= 0 && y >= 0,
                    "Role priming requires a compatible, idle CRTC and a nonnegative position"
                );
                let mode_bytes = scene.modes.get(&mode).context("Target mode disappeared")?;
                let width = u16::from_ne_bytes(mode_bytes[4..6].try_into()?);
                let height = u16::from_ne_bytes(mode_bytes[6..8].try_into()?);
                let right = (x as u16).checked_add(width).context("Target width overflow")?;
                let bottom = (y as u16).checked_add(height).context("Target height overflow")?;
                (crtc, CrtcConfig { x, y, mode, rotation: Rotation::ROTATE0, outputs: vec![output] },
                    (original.width.max(right), original.height.max(bottom)))
            }
            RoleOutputChange::Disable => {
                let active = scene.crtcs.get(&out.crtc).context("Target CRTC is not active")?;
                ensure!(
                    active.config.outputs == [output] && active.config.mode != x11rb::NONE && active.ordinary
                        && scene.outputs.values().any(|other| other.crtc != x11rb::NONE && other.crtc != out.crtc),
                    "Role change cannot disable a cloned, transformed or last output"
                );
                (out.crtc, CrtcConfig::off(), (original.width, original.height))
            }
        };
        let scale = |mm, from: u16, to: u16| (mm * u32::from(to) + u32::from(from) / 2) / u32::from(from);
        let frame = Frame { width: extent.0, height: extent.1,
            mm_width: scale(original.mm_width, original.width, extent.0),
            mm_height: scale(original.mm_height, original.height, extent.1) };
        let range = conn.randr_get_screen_size_range(screen.root)?.reply()?;
        ensure!(frame.width <= range.max_width && frame.height <= range.max_height
            && u16::try_from(frame.mm_width).is_ok() && u16::try_from(frame.mm_height).is_ok(),
            "Target is outside the RandR framebuffer range");
        Ok(Self { server, scene, output, crtc, original, frame, wanted })
    }

    fn commit<T>(
        self, conn: &RustConnection, screen: usize,
        verify_owner: impl FnMut() -> Result<()>, finalize: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let (root, density) = self.frame_watch(conn, screen)?;
        self.commit_grabbed(conn, root, density, verify_owner, finalize)
    }

    fn frame_watch(&self, conn: &RustConnection, screen: usize) -> Result<(Window, Option<FrameWatch>)> {
        ensure!(current_server(conn, screen)? == self.server, "The X11 server changed");
        let screen = &conn.setup().roots[screen];
        let root = screen.root;
        ensure!(setup_frame(screen) == self.original, "The X11 framebuffer changed after role preparation");
        let density = (self.original != self.frame)
            .then(|| FrameWatch::subscribe(conn, root, &self.server)).transpose()?;
        Ok((root, density))
    }

    fn commit_grabbed<T>(
        self, conn: &RustConnection, root: Window, mut density: Option<FrameWatch>,
        mut verify_owner: impl FnMut() -> Result<()>, finalize: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        with_grab(conn, || self.apply(conn, root, &mut density, &mut verify_owner, |_| finalize()))
    }

    fn apply<T>(
        &self, conn: &RustConnection, root: Window, density: &mut Option<FrameWatch>,
        verify_owner: &mut impl FnMut() -> Result<()>, finalize: impl FnOnce(Scene) -> Result<T>,
    ) -> Result<T> {
        ensure!(Scene::read(conn, root, Some(self.crtc))? == self.scene,
            "The RandR layout changed after role preparation");
        verify_owner()?;
        if let Some(watch) = density.as_mut() {
            ensure!(watch.current(conn, root)? == self.original,
                "The RandR framebuffer density changed before role growth");
        }
        let mut crtc_attempted = false;
        let result = (|| {
            let stamp = if let Some(watch) = density.as_mut() {
                resize(conn, root, self.frame)?;
                ensure!(watch.current(conn, root)? == self.frame,
                    "Could not verify the grown RandR framebuffer density");
                let grown = Scene::read(conn, root, Some(self.crtc))?;
                self.scene.verify_applied(
                    &grown, self.output, self.crtc, &self.scene.crtcs[&self.crtc].config, self.frame,
                ).context("The RandR layout changed during framebuffer growth")?;
                verify_owner()?;
                grown.time.1
            } else {
                self.scene.time.1
            };
            crtc_attempted = true;
            self.wanted.apply(conn, self.crtc, stamp)?;
            let after = Scene::read(conn, root, Some(self.crtc))?;
            self.scene.verify_applied(&after, self.output, self.crtc, &self.wanted, self.frame)?;
            verify_owner()?;
            if let Some(watch) = density.as_mut() {
                ensure!(watch.current(conn, root)? == self.frame,
                    "The RandR framebuffer density changed during role growth");
            }
            finalize(after)
        })();
        result.map_err(|error| match self.rollback(conn, root, density, crtc_attempted) {
            Ok(()) => error,
            Err(rollback) => error.context(rollback),
        })
    }

    fn rollback(
        &self, conn: &RustConnection, root: Window, density: &mut Option<FrameWatch>, crtc_attempted: bool,
    ) -> std::result::Result<(), RoleOutputRollbackError> {
        let mut failures = Vec::new();
        if crtc_attempted {
            if let Err(rollback) = self.restore_crtc(conn, root) {
                failures.push(format!("CRTC: {rollback:#}"));
            }
        }
        if let Some(watch) = density.as_mut() {
            if let Err(rollback) = self.restore_frame(conn, root, watch) {
                failures.push(format!("framebuffer: {rollback:#}"));
            }
        }
        if failures.is_empty() { Ok(()) } else { Err(RoleOutputRollbackError(failures)) }
    }

    fn restore_crtc(&self, conn: &RustConnection, root: Window) -> Result<()> {
        let now = Scene::read(conn, root, Some(self.crtc))?;
        let out = now.outputs.get(&self.output).context("The rollback output disappeared")?;
        let crtc = now.crtcs.get(&self.crtc).context("The rollback CRTC disappeared")?;
        let original = &self.scene.crtcs[&self.crtc].config;
        if crtc.config == *original { return Ok(()) }
        let target = &self.scene.outputs[&self.output];
        ensure!(out.edid == target.edid && out.capabilities == target.capabilities
            && crtc.config == self.wanted && now.primary != self.output
            && now.modes.get(&original.mode) == self.scene.modes.get(&original.mode),
            "The RandR target changed during rollback");
        original.apply(conn, self.crtc, now.time.1)?;
        let after = Scene::read(conn, root, Some(self.crtc))?;
        ensure!(after.crtcs.get(&self.crtc) == self.scene.crtcs.get(&self.crtc),
            "The target CRTC did not regain its previous configuration");
        Ok(())
    }

    fn restore_frame(&self, conn: &RustConnection, root: Window, watch: &mut FrameWatch) -> Result<()> {
        let current = watch.current(conn, root)?;
        if current != self.original {
            ensure!(current == self.frame,
                "The framebuffer changed outside the role transaction");
            let now = Scene::read(conn, root, Some(self.crtc))?;
            self.scene.verify_applied(&now, self.output, self.crtc, &self.scene.crtcs[&self.crtc].config, self.frame)
                .context("The RandR layout changed during framebuffer rollback")?;
            resize(conn, root, self.original)?;
            ensure!(watch.current(conn, root)? == self.original,
                "The framebuffer did not regain its previous size and density");
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests;
