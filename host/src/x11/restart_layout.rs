//! A single X11-session-local layout transfer for an explicit systemd restart.
use super::{cinnamon, Output, Target};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{io::{Read, Write}, os::{fd::AsRawFd, unix::fs::{MetadataExt, OpenOptionsExt}},
    path::{Path, PathBuf}, time::Duration};
use x11rb::{connection::Connection, protocol::{
    randr::{self, ConnectionExt as _, Rotation}, render::Transform,
    xproto::{AtomEnum, ConnectionExt as _, Window},
}, rust_connection::RustConnection, x11_utils::Serialize as _};

const MAX_SNAPSHOT_BYTES: u64 = 65536;
const CLAIM_LIFETIME_MS: u64 = 30_000;
const RESTORE_LIFETIME_MS: u64 = 45_000;
const SYSTEMD: &str = "org.freedesktop.systemd1";
const UNIT: &str = "/org/freedesktop/systemd1/unit/uscreen_2eservice";

#[derive(Deserialize, Serialize)]
pub(super) struct Job {
    manager: String,
    bus: String,
    id: u32,
    invocation: String,
}

fn invocation() -> Option<String> {
    let value = std::env::var("INVOCATION_ID").ok()?;
    (value.len() == 32 && value.bytes().all(|byte| byte.is_ascii_hexdigit())).then_some(value)
}

async fn query_job(phase: &str, invocation: String) -> Result<Option<Job>> {
    let conn = zbus::Connection::session().await?;
    let bus = zbus::fdo::DBusProxy::new(&conn).await?;
    let manager = bus.get_name_owner(SYSTEMD.try_into()?).await?.to_string();
    let unit = zbus::Proxy::new(&conn, manager.as_str(), UNIT, "org.freedesktop.systemd1.Unit").await?;
    let current_invocation: Vec<u8> = unit.get_property("InvocationID").await?;
    let current_invocation: String = current_invocation.iter().map(|byte| format!("{byte:02x}")).collect();
    let (id, path): (u32, zbus::zvariant::OwnedObjectPath) = unit.get_property("Job").await?;
    if id == 0 || current_invocation != invocation {
        return Ok(None);
    }
    let job = zbus::Proxy::new(&conn, manager.clone(), path, "org.freedesktop.systemd1.Job").await?;
    let kind: String = job.get_property("JobType").await?;
    let state: String = job.get_property("State").await?;
    let bus = bus.get_id().await?.to_string();
    Ok((kind == phase && state == "running").then_some(Job { manager, bus, id, invocation }))
}

pub(super) async fn systemd_job(phase: &str) -> Option<Job> {
    if !super::active() || !cinnamon::active() {
        return None;
    }
    tokio::time::timeout(Duration::from_millis(250), query_job(phase, invocation()?))
        .await.ok()?.ok().flatten()
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Frame {
    pub width: u16,
    pub height: u16,
    pub mm_width: u32,
    pub mm_height: u32,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
struct Signature {
    id: u32,
    name: String,
    edid: Vec<u8>,
    mode: [u8; 32],
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
struct Placement {
    signature: Signature,
    x: i16,
    y: i16,
    size: (u16, u16),
}

#[derive(Deserialize, Serialize)]
struct Snapshot {
    stopped: Job,
    claimed: Option<String>,
    server: XServer,
    expires_ms: u64,
    config_sha: [u8; 32],
    #[serde(default)]
    purpose: SnapshotPurpose,
    frame: Frame,
    primary: u32,
    placements: Vec<Placement>,
    virtual_ids: Vec<u32>,
    #[serde(default)]
    hinted_ids: Vec<u32>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
enum SnapshotPurpose {
    #[default]
    SavedLayout,
    PlacementHint,
}

impl Snapshot {
    fn expired(&self, now: u64) -> bool {
        let lifetime = if self.claimed.is_some() { RESTORE_LIFETIME_MS } else { CLAIM_LIFETIME_MS };
        now >= self.expires_ms || self.expires_ms - now > lifetime
    }

    fn fingerprint(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(serde_json::to_vec(self)?).into())
    }

    fn claim(&mut self, job: Job, now: u64) -> bool {
        if self.claimed.is_some() || self.stopped.id != job.id || self.stopped.manager != job.manager
            || self.stopped.bus != job.bus || self.stopped.invocation == job.invocation
            || self.expired(now)
        {
            return false;
        }
        self.claimed = Some(job.invocation);
        // The same invocation gets one bounded window for its displays to return.
        self.expires_ms = now + RESTORE_LIFETIME_MS;
        true
    }
    fn matches_saved_layout(&self, xml: &[u8]) -> bool {
        let checksum: [u8; 32] = Sha256::digest(xml).into();
        if self.config_sha != checksum { return false; }
        let Some(store) = std::str::from_utf8(xml).ok().and_then(cinnamon::parse_saved_layout) else { return false };
        let outputs: Vec<_> = self.placements.iter().map(|placement| placement.as_output(self.primary)).collect();
        let virtual_ids: Vec<_> = outputs.iter().zip(&self.placements).filter(|(output, _)| cinnamon::is_tablet_output(output))
            .map(|(_, placement)| placement.signature.id).collect();
        virtual_ids == self.virtual_ids && cinnamon::matches_complete_layout(&store, &outputs)
    }
}

fn monotonic_ms() -> Result<u64> {
    let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    if unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut time) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(u64::try_from(time.tv_sec)? * 1000 + u64::try_from(time.tv_nsec)? / 1_000_000)
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct XServer { pub(super) pid: i32, start_tick: u64, root: Window }

pub(super) fn current_server(conn: &RustConnection, screen: usize) -> Result<XServer> {
    let mut credentials = libc::ucred { pid: 0, uid: 0, gid: 0 };
    let mut len = std::mem::size_of_val(&credentials) as libc::socklen_t;
    let status = unsafe { libc::getsockopt(conn.stream().as_raw_fd(), libc::SOL_SOCKET, libc::SO_PEERCRED,
        (&mut credentials as *mut libc::ucred).cast(), &mut len) };
    ensure!(status == 0 && len as usize == std::mem::size_of_val(&credentials) && credentials.pid > 0,
        "Expected a local X11 server socket");
    let stat = std::fs::read_to_string(format!("/proc/{}/stat", credentials.pid))?;
    let start_tick = stat.rsplit_once(") ").and_then(|(_, fields)| fields.split_whitespace().nth(19))
        .and_then(|tick| tick.parse().ok()).context("Could not bind the X11 server's process lifetime")?;
    Ok(XServer { pid: credentials.pid, start_tick, root: conn.setup().roots[screen].root })
}

fn snapshot_path() -> Result<PathBuf> {
    ensure!(std::env::var_os("XDG_RUNTIME_DIR").is_some(), "No user runtime directory");
    let directory = crate::runtime::runtime_dir();
    let metadata = std::fs::symlink_metadata(&directory)?;
    ensure!(metadata.is_dir() && metadata.uid() == unsafe { libc::geteuid() } && metadata.mode() & 0o077 == 0,
        "Cinnamon restart snapshots require a private runtime directory");
    Ok(directory.join("cinnamon-restart-layout.json"))
}

fn load_snapshot(path: &Path) -> Result<Option<Snapshot>> {
    let file = match std::fs::OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let metadata = file.metadata()?;
    ensure!(metadata.is_file() && metadata.uid() == unsafe { libc::geteuid() }
        && metadata.mode() & 0o077 == 0, "Cinnamon restart snapshot is not private");
    let mut data = Vec::new();
    file.take(MAX_SNAPSHOT_BYTES + 1).read_to_end(&mut data)?;
    ensure!(data.len() as u64 <= MAX_SNAPSHOT_BYTES, "Oversize Cinnamon restart snapshot");
    let snapshot: Snapshot = serde_json::from_slice(&data)?;
    if snapshot.expired(monotonic_ms()?) {
        std::fs::remove_file(path)?;
        // The restore child uses stdout for its permit protocol.
        eprintln!("Cinnamon restart layout snapshot expired");
        return Ok(None);
    }
    Ok(Some(snapshot))
}

pub(super) fn claimed_snapshot() -> Result<Option<[u8; 32]>> {
    let Some(invocation) = invocation() else { return Ok(None) };
    let Some(snapshot) = load_snapshot(&snapshot_path()?)? else { return Ok(None) };
    if snapshot.claimed.as_ref() != Some(&invocation) { return Ok(None) }
    // Include the complete claim and its original boottime expiry. A retry
    // cannot adopt a replacement snapshot or inherit a later lifetime.
    Ok(Some(snapshot.fingerprint()?))
}

pub(super) fn claimed_hint_for(name: &str, edid: &[u8]) -> Result<Option<[u8; 32]>> {
    let Some(invocation) = invocation() else { return Ok(None) };
    let Some(snapshot) = load_snapshot(&snapshot_path()?)? else { return Ok(None) };
    if snapshot.purpose != SnapshotPurpose::PlacementHint
        || snapshot.claimed.as_ref() != Some(&invocation)
        || snapshot.expired(monotonic_ms()?)
        || !snapshot_xml_unchanged(&snapshot)
        || !snapshot.placements.iter().any(|placement| {
            snapshot.virtual_ids.contains(&placement.signature.id)
                && !snapshot.hinted_ids.contains(&placement.signature.id)
                && placement.signature.name == name
                && placement.signature.edid == edid
        })
    {
        return Ok(None);
    }
    Ok(Some(snapshot.fingerprint()?))
}

fn consume_claim(path: &Path, expected: [u8; 32]) -> Result<bool> {
    if claimed_snapshot()? != Some(expected) { return Ok(false) }
    std::fs::remove_file(path)?;
    Ok(true)
}

fn save_snapshot(path: &Path, snapshot: &Snapshot) -> Result<()> {
    let data = serde_json::to_vec(snapshot)?;
    ensure!(data.len() as u64 <= MAX_SNAPSHOT_BYTES, "Too many outputs for a Cinnamon restart snapshot");
    let mut file = tempfile::NamedTempFile::new_in(path.parent().expect("runtime directory"))?;
    file.write_all(&data)?;
    file.persist(path)?;
    Ok(())
}

pub(super) struct BeforeStop {
    job: Job,
    xml: Vec<u8>,
}

impl BeforeStop {
    pub(super) fn read(job: &str) -> Result<Self> {
        let job: Job = serde_json::from_str(job)?;
        ensure!(invocation().as_deref() == Some(job.invocation.as_str()), "Invocation changed before the X11 snapshot");
        let xml = cinnamon::saved_layout_bytes().context("No Cinnamon layout file")?;
        Ok(Self { job, xml })
    }

    pub(super) fn capture(self, conn: &RustConnection, screen: usize, virtual_names: &[&str]) -> Result<()> {
        let (_, scene) = scene(conn, screen)?;
        let placements: Vec<_> = scene.outputs.into_iter().map(|(placement, _)| placement).collect();
        let virtual_ids = placements.iter().filter(|out| virtual_names.contains(&out.signature.name.as_str()))
            .map(|out| out.signature.id).collect();
        let mut snapshot = Snapshot {
            stopped: self.job, claimed: None, server: current_server(conn, screen)?,
            expires_ms: monotonic_ms()? + CLAIM_LIFETIME_MS, config_sha: Sha256::digest(&self.xml).into(),
            purpose: SnapshotPurpose::SavedLayout, frame: scene.frame, primary: scene.primary,
            placements, virtual_ids, hinted_ids: Vec::new(),
        };
        if !snapshot.matches_saved_layout(&self.xml) {
            ensure!(!snapshot.virtual_ids.is_empty()
                && std::str::from_utf8(&self.xml).ok().and_then(cinnamon::parse_saved_layout).is_some(),
                "No verified Cinnamon layout or safe placement hint to retain across restart");
            snapshot.purpose = SnapshotPurpose::PlacementHint;
        }
        save_snapshot(&snapshot_path()?, &snapshot)
    }
}

pub(super) fn claim(job: Job) -> Result<()> {
    ensure!(invocation().as_deref() == Some(job.invocation.as_str()), "Invocation changed before the X11 claim");
    let path = snapshot_path()?;
    if let Some(mut snapshot) = load_snapshot(&path)? {
        // Xorg may still be busy with hotplug during ExecStartPre. The
        // restore child verifies the recorded X server before seeking a permit.
        if snapshot.claim(job, monotonic_ms()?) {
            save_snapshot(&path, &snapshot)?;
        }
    }
    Ok(())
}

impl Placement {
    fn as_output(&self, primary: u32) -> Output {
        Output { name: self.signature.name.clone(), edid: self.signature.edid.clone(), connected: true,
            primary: self.signature.id == primary,
            geometry: Some((self.size.0.into(), self.size.1.into(), self.x.into(), self.y.into())) }
    }
}

#[derive(Eq, PartialEq)]
struct Scene {
    frame: Frame,
    primary: u32,
    outputs: Vec<(Placement, u32)>,
}

pub(super) fn identity(t: Transform) -> bool {
    [t.matrix11, t.matrix12, t.matrix13, t.matrix21, t.matrix22, t.matrix23, t.matrix31, t.matrix32, t.matrix33]
        == [65536, 0, 0, 0, 65536, 0, 0, 0, 65536]
}

pub(super) fn check_saved_layout() -> Result<usize> {
    let (conn, screen) = x11rb::connect(None)?;
    current_server(&conn, screen)?;
    let (_, scene) = scene(&conn, screen)?;
    let xml = cinnamon::saved_layout_bytes().context("No saved Cinnamon layout for the current desktop")?;
    let store = cinnamon::parse_saved_layout(std::str::from_utf8(&xml)?)
        .context("Invalid saved Cinnamon monitor layout")?;
    let outputs: Vec<_> = scene.outputs.iter().map(|(placement, _)| placement.as_output(scene.primary)).collect();
    ensure!(cinnamon::matches_complete_layout(&store, &outputs),
        "Active X11 outputs do not match one saved Cinnamon layout");
    Ok(outputs.len())
}

fn scene(conn: &impl Connection, screen: usize) -> Result<(Window, Scene)> {
    let screen = &conn.setup().roots[screen];
    let root = screen.root;
    let geometry = conn.get_geometry(root)?.reply()?;
    ensure!((geometry.width, geometry.height) == (screen.width_in_pixels, screen.height_in_pixels),
        "X11 screen changed before sampling its physical size");
    let frame = Frame { width: geometry.width, height: geometry.height,
        mm_width: screen.width_in_millimeters.into(), mm_height: screen.height_in_millimeters.into() };
    ensure!(frame.mm_width > 0 && frame.mm_height > 0, "X11 screen has no physical dimensions");
    let resources = conn.randr_get_screen_resources_current(root)?.reply()?;
    let primary = conn.randr_get_output_primary(root)?.reply()?.output;
    let edid = conn.intern_atom(true, b"EDID")?.reply()?.atom;
    let mut outputs = Vec::new();
    for id in resources.outputs {
        let info = conn.randr_get_output_info(id, resources.config_timestamp)?.reply()?;
        if info.crtc == x11rb::NONE {
            continue;
        }
        ensure!(info.connection == randr::Connection::CONNECTED,
            "X11 output {} is {:?} with an active RandR CRTC", String::from_utf8_lossy(&info.name), info.connection);
        let crtc = conn.randr_get_crtc_info(info.crtc, resources.config_timestamp)?.reply()?;
        ensure!(crtc.status == randr::SetConfig::SUCCESS
            && crtc.outputs == [id] && crtc.rotation == Rotation::ROTATE0,
            "Unsupported cloned or rotated X11 output in the Cinnamon restart layout");
        let transform = conn.randr_get_crtc_transform(info.crtc)?.reply()?;
        ensure!(!transform.has_transforms || (identity(transform.current_transform)
            && identity(transform.pending_transform) && transform.current_params.is_empty()
            && transform.pending_params.is_empty()), "A transformed output is active");
        let panning = conn.randr_get_panning(info.crtc)?.reply()?;
        ensure!(panning.status == randr::SetConfig::SUCCESS && panning.width == 0 && panning.height == 0,
            "Could not verify an unpanned output");
        let mode = resources.modes.iter().find(|mode| mode.id == crtc.mode).context("Missing active mode")?;
        let property = conn.randr_get_output_property(id, edid, AtomEnum::INTEGER, 0, 256, false, false)?.reply()?;
        ensure!(property.format == 8 && property.bytes_after == 0 && property.data.len() >= 128,
            "Missing exact EDID for the Cinnamon restart layout");
        let signature = Signature { id, name: String::from_utf8(info.name)?, edid: property.data, mode: mode.serialize() };
        outputs.push((Placement { signature, x: crtc.x, y: crtc.y, size: (mode.width, mode.height) }, info.crtc));
    }
    Ok((root, Scene { frame, primary, outputs }))
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Outcome { Done, Pending, Changed }

// For ordinary X11 connector names this is Muffin's strverscmp order. Reject
// other names rather than guessing how its fallback assigned their positions.
fn connector_order(name: &str) -> Option<(&str, Vec<u32>)> {
    let (prefix, suffix) = name.split_at(name.find(|c: char| c.is_ascii_digit())?);
    let valid_prefix = prefix.trim_end_matches('-').split('-').all(|part| {
        !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_alphabetic())
    });
    if !valid_prefix || prefix.ends_with("--") { return None }
    let numbers = suffix.split('-').map(|part| {
        (!part.is_empty() && (part.len() == 1 || !part.starts_with('0'))
            && part.bytes().all(|byte| byte.is_ascii_digit())).then(|| part.parse().ok()).flatten()
    }).collect::<Option<_>>()?;
    Some((prefix, numbers))
}

fn assess(snapshot: &Snapshot, scene: &Scene, owned: impl Fn(&Placement) -> bool) -> Outcome {
    if snapshot.primary != scene.primary || scene.outputs.iter().any(|(output, _)| {
        !snapshot.placements.iter().any(|before| before.signature == output.signature && before.size == output.size)
    }) || snapshot.placements.iter().filter(|out| !snapshot.virtual_ids.contains(&out.signature.id))
        .any(|out| !scene.outputs.iter().any(|(active, _)| active.signature == out.signature))
    {
        return Outcome::Changed;
    }
    if scene.outputs.len() != snapshot.placements.len() || scene.outputs.iter().any(|(active, _)| {
        snapshot.virtual_ids.contains(&active.signature.id) && !owned(active)
    }) {
        return Outcome::Pending;
    }
    // The restart can leave one translated physical arrangement or Cinnamon's
    // linear fallback with the original primary at the origin.
    let physical: Vec<_> = scene.outputs.iter().map(|(out, _)| out)
        .filter(|out| !snapshot.virtual_ids.contains(&out.signature.id)).collect();
    let mut shifts = physical.iter().map(|out| {
        let before = snapshot.placements.iter().find(|before| before.signature == out.signature).unwrap();
        (i32::from(out.x) - i32::from(before.x), i32::from(out.y) - i32::from(before.y))
    });
    let translated = shifts.next().is_some_and(|first| shifts.all(|shift| shift == first));
    if translated { return Outcome::Done }
    let Some(mut sorted): Option<Vec<_>> = physical.into_iter().map(|out| {
        Some(((out.signature.id != scene.primary, connector_order(&out.signature.name)?), out))
    }).collect() else { return Outcome::Changed };
    let Some(((_, (prefix, _)), _)) = sorted.first() else { return Outcome::Changed };
    if sorted.iter().any(|((_, (other, _)), _)| other != prefix) { return Outcome::Changed }
    sorted.sort_by(|(left, _), (right, _)| left.cmp(right));
    let mut virtuals: Vec<_> = scene.outputs.iter().map(|(out, _)| out)
        .filter(|out| snapshot.virtual_ids.contains(&out.signature.id)).collect();
    virtuals.sort_by_key(|out| out.x);
    let mut end = 0;
    let linear = sorted.first().is_some_and(|(_, out)| out.signature.id == scene.primary)
        && sorted.into_iter().map(|(_, out)| out).chain(virtuals).all(|out| {
            let matched = out.y == 0 && i32::from(out.x) == end;
            end += i32::from(out.size.0);
            matched
        });
    if linear { Outcome::Done } else { Outcome::Changed }
}

fn assess_owned(snapshot: &Snapshot, scene: &Scene, targets: &[Target]) -> Outcome {
    assess(snapshot, scene, |placement| targets.iter().any(|target| {
        target.edid == placement.signature.edid
            && super::is_ours(&placement.as_output(scene.primary), std::slice::from_ref(target))
    }))
}

pub(super) fn restore(expected: [u8; 32], mut targets: impl FnMut() -> Result<Vec<Target>>, authorize: impl FnOnce() -> Result<()>) -> Result<Outcome> {
    let Some(invocation) = invocation() else { return Ok(Outcome::Changed) };
    let path = snapshot_path()?;
    let Some(snapshot) = load_snapshot(&path)? else { return Ok(Outcome::Changed) };
    if snapshot.claimed.as_ref() != Some(&invocation) || snapshot.fingerprint()? != expected {
        return Ok(Outcome::Changed);
    }
    if snapshot.purpose == SnapshotPurpose::PlacementHint {
        // A hint is consumed only by the first activation of its exact owned
        // output. It never grants the saved-layout restore child permission.
        return Ok(Outcome::Changed);
    }
    if !cinnamon::saved_layout_bytes().is_some_and(|xml| snapshot.matches_saved_layout(&xml)) {
        consume_claim(&path, expected)?;
        return Ok(Outcome::Changed);
    }
    let (conn, screen) = x11rb::connect(None)?;
    if current_server(&conn, screen)? != snapshot.server {
        consume_claim(&path, expected)?;
        return Ok(Outcome::Changed);
    }
    conn.grab_server()?.check()?;
    let (_, prepared) = scene(&conn, screen)?;
    let outcome = assess_owned(&snapshot, &prepared, &targets()?);
    if claimed_snapshot()? != Some(expected) { return Ok(Outcome::Changed) }
    if outcome == Outcome::Pending { return Ok(outcome) }
    if outcome == Outcome::Done {
        authorize()?;
        // A killed or denied preparation must leave the claim available.
        // After the permit, consume only the same unexpired snapshot.
        if !consume_claim(&path, expected)? { return Ok(Outcome::Changed) }
        // The server grab prevents other X11 clients from changing the
        // configuration, but kernel hotplug, the saved profile and helper
        // processes can still change while the daemon sends its permit.
        let (root, current) = scene(&conn, screen)?;
        if !cinnamon::saved_layout_bytes().is_some_and(|xml| snapshot.matches_saved_layout(&xml))
            || assess_owned(&snapshot, &current, &targets()?) != Outcome::Done
            || snapshot.expired(monotonic_ms()?)
        {
            return Ok(Outcome::Changed);
        }
        resize_and_move(&conn, root, &snapshot, &current)?;
    } else {
        consume_claim(&path, expected)?;
    }
    conn.ungrab_server()?.check()?;
    Ok(outcome)
}

fn hint_scene_matches(snapshot: &Snapshot, scene: &Scene, owned: &[Target]) -> bool {
    if scene.primary != snapshot.primary || scene.outputs.len() > snapshot.placements.len() {
        return false;
    }
    for (active, _) in &scene.outputs {
        if !snapshot.placements.iter().any(|before| before.signature == active.signature
            && before.size == active.size && before.x == active.x && before.y == active.y) {
            return false;
        }
        if snapshot.virtual_ids.contains(&active.signature.id) {
            let output = active.as_output(snapshot.primary);
            if !owned.iter().any(|target| target.edid == active.signature.edid
                && super::is_ours(&output, std::slice::from_ref(target)))
            {
                return false;
            }
        }
    }
    snapshot.placements.iter().filter(|before| !snapshot.virtual_ids.contains(&before.signature.id))
        .all(|before| scene.outputs.iter().any(|(active, _)| active == before))
}

fn overlaps(a: &Placement, x: i16, y: i16, size: (u16, u16)) -> bool {
    let (ax, ay) = (i32::from(a.x), i32::from(a.y));
    let (x, y) = (i32::from(x), i32::from(y));
    ax < x + i32::from(size.0) && ax + i32::from(a.size.0) > x
        && ay < y + i32::from(size.1) && ay + i32::from(a.size.1) > y
}

fn snapshot_xml_unchanged(snapshot: &Snapshot) -> bool {
    cinnamon::saved_layout_bytes().is_some_and(|xml| <[u8; 32]>::from(Sha256::digest(xml)) == snapshot.config_sha)
}

/// Activate one previously visible owned output at its captured position,
/// only while its restart claim and every still-active anchor remain exact.
pub(super) fn try_activate_hint(
    target: &Target,
    owned: &[Target],
    expected: [u8; 32],
    mut verify_owner: impl FnMut() -> Result<()>,
    authorize: impl FnOnce() -> Result<()>,
) -> Result<bool> {
    let Some(invocation) = invocation() else { return Ok(false) };
    let path = snapshot_path()?;
    let Some(mut snapshot) = load_snapshot(&path)? else { return Ok(false) };
    if snapshot.purpose != SnapshotPurpose::PlacementHint
        || snapshot.claimed.as_ref() != Some(&invocation)
        || snapshot.fingerprint()? != expected
        || !snapshot_xml_unchanged(&snapshot)
        || snapshot.expired(monotonic_ms()?)
    {
        return Ok(false);
    }
    let Some(before) = snapshot.placements.iter().find(|placement| {
        snapshot.virtual_ids.contains(&placement.signature.id)
            && placement.signature.edid == target.edid
            && super::is_ours(&placement.as_output(snapshot.primary), std::slice::from_ref(target))
    }).cloned() else { return Ok(false) };
    if snapshot.hinted_ids.contains(&before.signature.id)
        || !owned.iter().any(|owner| owner.edid == target.edid
            && super::is_ours(&before.as_output(snapshot.primary), std::slice::from_ref(owner)))
    {
        return Ok(false);
    }
    let x = before.x;
    let y = before.y;
    let size = before.size;
    if x < 0 || y < 0
        || i32::from(x) + i32::from(size.0) > i32::from(snapshot.frame.width)
        || i32::from(y) + i32::from(size.1) > i32::from(snapshot.frame.height)
        || snapshot.placements.iter().any(|other| other.signature.id != before.signature.id
            && overlaps(other, x, y, size))
    {
        return Ok(false);
    }
    verify_owner()?;
    let (conn, screen) = x11rb::connect(None)?;
    if current_server(&conn, screen)? != snapshot.server {
        return Ok(false);
    }
    if claimed_snapshot()? != Some(snapshot.fingerprint()?) {
        return Ok(false);
    }
    conn.grab_server()?.check()?;
    let result = (|| {
        if !snapshot_xml_unchanged(&snapshot) || snapshot.expired(monotonic_ms()?) {
            return Ok(false);
        }
        let (root, current) = scene(&conn, screen)?;
        if !hint_scene_matches(&snapshot, &current, owned)
            || i32::from(current.frame.width) < i32::from(x) + i32::from(size.0)
            || i32::from(current.frame.height) < i32::from(y) + i32::from(size.1)
        {
            return Ok(false);
        }
        let resources = conn.randr_get_screen_resources_current(root)?.reply()?;
        let output_id = before.signature.id;
        let info = conn.randr_get_output_info(output_id, resources.config_timestamp)?.reply()?;
        let edid_atom = conn.intern_atom(true, b"EDID")?.reply()?.atom;
        if edid_atom == x11rb::NONE || info.connection != randr::Connection::CONNECTED
            || info.crtc != x11rb::NONE || String::from_utf8_lossy(&info.name) != before.signature.name
        {
            return Ok(false);
        }
        let property = conn.randr_get_output_property(output_id, edid_atom, AtomEnum::INTEGER,
            0, 256, false, false)?.reply()?;
        if property.format != 8 || property.bytes_after != 0 || property.data != target.edid {
            return Ok(false);
        }
        let Some(mode) = resources.modes.iter().find(|mode| mode.serialize() == before.signature.mode
            && (mode.width, mode.height) == size && info.modes.contains(&mode.id)) else {
            return Ok(false);
        };
        let mode_id = mode.id;
        let mut selected = None;
        for crtc in info.crtcs.iter().copied() {
            let state = conn.randr_get_crtc_info(crtc, resources.config_timestamp)?.reply()?;
            if state.status != randr::SetConfig::SUCCESS || state.mode != x11rb::NONE
                || !state.outputs.is_empty() || state.rotation != Rotation::ROTATE0
            {
                continue;
            }
            let transform = conn.randr_get_crtc_transform(crtc)?.reply()?;
            if transform.has_transforms && (!identity(transform.current_transform)
                || !identity(transform.pending_transform) || !transform.current_params.is_empty()
                || !transform.pending_params.is_empty())
            {
                continue;
            }
            selected = Some(crtc);
            break;
        }
        let Some(crtc) = selected else { return Ok(false) };
        authorize()?;
        snapshot.hinted_ids.push(output_id);
        save_snapshot(&path, &snapshot)?;
        let consumed = snapshot.fingerprint()?;
        if claimed_snapshot()? != Some(consumed) || !snapshot_xml_unchanged(&snapshot)
            || snapshot.expired(monotonic_ms()?) || current_server(&conn, screen)? != snapshot.server
        {
            return Ok(false);
        }
        verify_owner()?;
        let (_, rechecked) = scene(&conn, screen)?;
        let latest = conn.randr_get_screen_resources_current(root)?.reply()?;
        if rechecked != current || latest.config_timestamp != resources.config_timestamp
            || latest.timestamp != resources.timestamp
        {
            return Ok(false);
        }
        let latest_info = conn.randr_get_output_info(output_id, latest.config_timestamp)?.reply()?;
        if latest_info.connection != randr::Connection::CONNECTED || latest_info.crtc != x11rb::NONE
            || latest_info.name != info.name || !latest_info.crtcs.contains(&crtc)
            || !latest_info.modes.contains(&mode_id)
        {
            return Ok(false);
        }
        let latest_property = conn.randr_get_output_property(output_id, edid_atom, AtomEnum::INTEGER,
            0, 256, false, false)?.reply()?;
        let latest_mode = latest.modes.iter().find(|mode| mode.id == mode_id);
        if latest_property.format != 8 || latest_property.bytes_after != 0
            || latest_property.data != target.edid
            || !latest_mode.is_some_and(|mode| mode.serialize() == before.signature.mode
                && (mode.width, mode.height) == size)
            || claimed_snapshot()? != Some(consumed) || !snapshot_xml_unchanged(&snapshot)
            || snapshot.expired(monotonic_ms()?) || current_server(&conn, screen)? != snapshot.server
        {
            return Ok(false);
        }
        verify_owner()?;
        let applied = conn.randr_set_crtc_config(crtc, x11rb::CURRENT_TIME, latest.config_timestamp,
            x, y, mode_id, Rotation::ROTATE0, &[output_id])?.reply()?;
        if applied.status != randr::SetConfig::SUCCESS {
            return Ok(false);
        }
        let verified = (|| -> Result<[bool; 7]> {
            let after = scene(&conn, screen)?.1;
            let target_after = after.outputs.iter().find(|(placement, found_crtc)| {
                placement.signature.id == output_id && *found_crtc == crtc
            });
            let peers_unchanged = current.outputs.iter().all(|old| after.outputs.contains(old));
            let target_matches = target_after.is_some_and(|(placement, _)| {
                    placement.signature == before.signature && placement.x == x && placement.y == y
                        && placement.size == size
                });
            let config_matches = snapshot_xml_unchanged(&snapshot) && !snapshot.expired(monotonic_ms()?);
            let owner_matches = current_server(&conn, screen)? == snapshot.server && verify_owner().is_ok();
            Ok([after.frame == current.frame, after.primary == current.primary,
                after.outputs.len() == current.outputs.len() + 1, peers_unchanged,
                target_matches, config_matches, owner_matches])
        })();
        if verified.as_ref().is_ok_and(|checks| checks.iter().all(|check| *check)) {
            return Ok(true);
        }
        let current_resources = conn.randr_get_screen_resources_current(root)?.reply()?;
        let target_state = conn.randr_get_output_info(output_id, current_resources.config_timestamp)?.reply()?;
        if target_state.crtc == crtc {
            let crtc_state = conn.randr_get_crtc_info(crtc, current_resources.config_timestamp)?.reply()?;
            ensure!(crtc_state.status == randr::SetConfig::SUCCESS && crtc_state.mode == mode_id
                && crtc_state.x == x && crtc_state.y == y && crtc_state.rotation == Rotation::ROTATE0
                && crtc_state.outputs == [output_id],
                "Failed hint verification {verified:?}; expected CRTC {crtc:#x}, mode {mode_id:#x}, position ({x}, {y}), rotation ROTATE0, outputs [{output_id:#x}]; actual CRTC {:#x} status {:?}, mode {:#x}, position ({}, {}), rotation {:?}, outputs {:?}",
                target_state.crtc, crtc_state.status, crtc_state.mode, crtc_state.x, crtc_state.y,
                crtc_state.rotation, crtc_state.outputs);
            let rollback = conn.randr_set_crtc_config(crtc, x11rb::CURRENT_TIME,
                current_resources.config_timestamp, 0, 0, x11rb::NONE,
                Rotation::ROTATE0, &[])?.reply()?;
            ensure!(rollback.status == randr::SetConfig::SUCCESS,
                "Could not return a failed hint activation to the inactive CRTC state");
        }
        if let Err(error) = verified {
            return Err(error);
        }
        Ok(false)
    })();
    let released = (|| -> Result<()> { conn.ungrab_server()?.check()?; Ok(()) })();
    match (result, released) {
        (Ok(true), Err(error)) => {
            tracing::warn!(%error, "The X11 server grab release failed after a verified placement hint");
            Ok(true)
        }
        (Ok(false), Err(error)) => Err(error),
        (Err(error), Err(release)) => Err(error.context(release)),
        (result, Ok(())) => result,
    }
}

pub(super) fn resize(conn: &impl Connection, root: Window, frame: Frame) -> Result<()> {
    conn.randr_set_screen_size(root, frame.width, frame.height, frame.mm_width, frame.mm_height)?.check()?;
    Ok(())
}

fn move_output(conn: &impl Connection, root: Window, crtc: u32, placement: &Placement) -> Result<()> {
    let time = conn.randr_get_screen_resources_current(root)?.reply()?.config_timestamp;
    let mode = u32::from_ne_bytes(placement.signature.mode[..4].try_into().unwrap());
    let reply = conn.randr_set_crtc_config(crtc, x11rb::CURRENT_TIME, time, placement.x, placement.y,
        mode, Rotation::ROTATE0, &[placement.signature.id])?.reply()?;
    ensure!(reply.status == randr::SetConfig::SUCCESS, "Could not position {}", placement.signature.name);
    Ok(())
}

fn resize_and_move(conn: &impl Connection, root: Window, snapshot: &Snapshot, scene: &Scene) -> Result<()> {
    let placements: Vec<_> = scene.outputs.iter().filter_map(|(old, crtc)| {
        let new = snapshot.placements.iter().find(|wanted| wanted.signature == old.signature).unwrap();
        ((new.x, new.y) != (old.x, old.y)).then_some((old, new, *crtc))
    }).collect();
    if placements.is_empty() && snapshot.frame == scene.frame { return Ok(()) }
    let interim = Frame { width: snapshot.frame.width.max(scene.frame.width),
        height: snapshot.frame.height.max(scene.frame.height), ..scene.frame };
    let range = conn.randr_get_screen_size_range(root)?.reply()?;
    ensure!(interim.width <= range.max_width && interim.height <= range.max_height
        && snapshot.frame.width >= range.min_width && snapshot.frame.height >= range.min_height
        && snapshot.frame.mm_width > 0 && snapshot.frame.mm_height > 0
        && snapshot.placements.iter().all(|out| out.x >= 0 && out.y >= 0
            && i32::from(out.x) + i32::from(out.size.0) <= i32::from(snapshot.frame.width)
            && i32::from(out.y) + i32::from(out.size.1) <= i32::from(snapshot.frame.height)),
        "Cinnamon restart layout is outside the RandR screen");
    apply_positions(&placements, (scene.frame, interim, snapshot.frame),
        |crtc, placement| move_output(conn, root, crtc, placement), |frame| resize(conn, root, frame))
}

fn apply_positions(
    placements: &[(&Placement, &Placement, u32)], (original, interim, wanted): (Frame, Frame, Frame),
    mut move_to: impl FnMut(u32, &Placement) -> Result<()>, mut resize_to: impl FnMut(Frame) -> Result<()>,
) -> Result<()> {
    let mut attempted = 0;
    let apply = (|| {
        if interim != original { resize_to(interim)? }
        for (_, new, crtc) in placements {
            attempted += 1;
            move_to(*crtc, new)?;
        }
        if wanted != interim { resize_to(wanted)? }
        Ok(())
    })();
    if let Err(error) = apply {
        let mut rollback_errors = Vec::new();
        for (old, _, crtc) in placements[..attempted].iter().rev() {
            if let Err(error) = move_to(*crtc, old) {
                rollback_errors.push(format!("{}: {error:#}", old.signature.name));
            }
        }
        if let Err(error) = resize_to(original) {
            rollback_errors.push(format!("framebuffer: {error:#}"));
        }
        if !rollback_errors.is_empty() {
            anyhow::bail!("Cinnamon restart restore failed: {error:#}; rollback failures: {}", rollback_errors.join(", "));
        }
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn private_xorg() -> Result<(RustConnection, usize)> {
        let expected: i32 = std::env::var("USCREEN_PRIVATE_ROLE_XORG_PID")?.parse()?;
        let (conn, screen) = x11rb::connect(None)?;
        ensure!(current_server(&conn, screen)?.pid == expected, "Refusing a non-fixture Xorg server");
        Ok((conn, screen))
    }

    fn set_edid(conn: &RustConnection, output: u32, edid: &[u8]) -> Result<()> {
        use x11rb::protocol::xproto::PropMode;
        let atom = conn.intern_atom(false, b"EDID")?.reply()?.atom;
        conn.randr_change_output_property(output, atom, AtomEnum::INTEGER.into(), 8,
            PropMode::REPLACE, edid.len().try_into()?, edid)?.check()?;
        Ok(())
    }

    fn r198_saved_xml() -> String {
        fn monitor(name: &str, vendor: &str, product: &str, serial: &str,
            x: i32, width: u16, height: u16) -> String {
            format!("<logicalmonitor><x>{x}</x><y>0</y><scale>1</scale><monitor><monitorspec>\
                <connector>{name}</connector><vendor>{vendor}</vendor><product>{product}</product>\
                <serial>{serial}</serial></monitorspec><mode><width>{width}</width><height>{height}</height>\
                <rate>60</rate></mode></monitor></logicalmonitor>")
        }
        // Same R198 geometry failure: target has a saved position at 12800,
        // while the physical anchors are saved in the opposite order.
        format!("<monitors version=\"2\"><configuration>{}{}{}{}</configuration></monitors>",
            monitor("DUMMY2", "LKV", "Desk monitor", "0x00000010", 0, 1920, 1080),
            monitor("DUMMY1", "LKV", "Desk monitor", "0x00000010", 1920, 1920, 1080),
            monitor("DUMMY0", "LKV", "Desk monitor", "0x00000010", 3840, 1920, 1080),
            monitor("DUMMY3", "USC", "UScreen", "0x00000006", 12800, 1024, 600))
    }

    fn job(id: u32, owner: &str, invocation: &str) -> Job {
        Job { id, manager: owner.into(), bus: "test-bus".into(), invocation: invocation.into() }
    }

    fn placement(id: u32, x: i16, y: i16) -> Placement {
        let height = if id <= 3 { 1080 } else { 1200 };
        let name = match id { 1 => "DP-3-1".into(), 2 => "DP-3-2".into(), 3 => "DP-1-3".into(), _ => format!("DVI-I-{id}") };
        Placement { signature: Signature { id, name, edid: vec![id as u8; 128], mode: [7; 32] },
            x, y, size: (1920, height) }
    }

    fn stopped() -> Snapshot {
        Snapshot {
            stopped: job(42, ":1.0", "old"), claimed: None, config_sha: [0; 32],
            purpose: SnapshotPurpose::SavedLayout,
            server: XServer { pid: 100, start_tick: 10, root: 23 }, expires_ms: 30_010,
            frame: Frame { width: 7680, height: 2400, mm_width: 2032, mm_height: 635 }, primary: 2,
            placements: [(1, 1920, 1200), (2, 3840, 1200), (3, 5760, 1200),
                (4, 834, 0), (5, 2754, 0), (6, 4674, 0), (7, 0, 1200)].into_iter()
                .map(|(id, x, y)| placement(id, x, y)).collect(),
            virtual_ids: vec![4, 5, 6, 7],
            hinted_ids: Vec::new(),
        }
    }

    #[test]
    fn only_a_new_invocation_of_the_same_manager_restart_claims() {
        let mut snapshot = stopped();
        assert!(!snapshot.claim(job(43, ":1.0", "new"), 10)); // Separate stop and start.
        assert!(!snapshot.claim(job(42, ":1.1", "new"), 10)); // Restarted manager.
        let mut different_bus = job(42, ":1.0", "new");
        different_bus.bus = "other-bus".into();
        assert!(!snapshot.claim(different_bus, 10));
        assert!(!snapshot.claim(job(42, ":1.0", "old"), 10));
        assert!(!snapshot.expired(10));
        assert!(snapshot.expired(9));
        assert!(!stopped().claim(job(42, ":1.0", "new"), 30_010));

        assert!(snapshot.claim(job(42, ":1.0", "new"), 30_009));
        let digest = snapshot.fingerprint().unwrap();
        assert!(!snapshot.claim(job(42, ":1.0", "new"), 31_000));
        assert!(!snapshot.claim(job(42, ":1.0", "later"), 31_000));
        assert_eq!(snapshot.fingerprint().unwrap(), digest);
        assert!(!snapshot.expired(75_008));
        assert!(snapshot.expired(75_009));
    }

    #[test]
    #[ignore = "requires an explicitly bound private Dummy Xorg with the R198 DUMMY0-DUMMY3 scene"]
    fn stale_saved_profile_uses_one_owned_inactive_output_hint() -> Result<()> {
        use std::{fs, process::Command};

        let (conn, screen) = private_xorg()?;
        let config_home = std::env::var("XDG_CONFIG_HOME")?;
        let xml = r198_saved_xml();
        fs::create_dir_all(&config_home)?;
        fs::write(Path::new(&config_home).join("cinnamon-monitors.xml"), &xml)?;
        std::env::set_var("XDG_CURRENT_DESKTOP", "Cinnamon");

        let mut physical = crate::edid::make_edid(1920, 1080, 60);
        physical[8..10].copy_from_slice(&[0x31, 0x76]); // LKV
        physical[12..16].copy_from_slice(&16_u32.to_le_bytes());
        physical[95..108].copy_from_slice(b"Desk monitor\n");
        let tablet = crate::edid::make_edid_sized(1024, 600, 60, 261, 152, 5);
        let root = conn.setup().roots[screen].root;
        let resources = conn.randr_get_screen_resources_current(root)?.reply()?;
        let mut target_id = None;
        for id in resources.outputs {
            let info = conn.randr_get_output_info(id, resources.config_timestamp)?.reply()?;
            let name = String::from_utf8_lossy(&info.name);
            let edid = match name.as_ref() {
                "DUMMY0" | "DUMMY1" | "DUMMY2" => physical.as_slice(),
                "DUMMY3" => {
                    target_id = Some(id);
                    tablet.as_slice()
                }
                _ => continue,
            };
            set_edid(&conn, id, edid)?;
        }
        let target_id = target_id.context("The private fixture did not create DUMMY3")?;
        let run_xrandr = |args: &[&str]| -> Result<()> {
            let status = Command::new("xrandr").args(args).status()?;
            ensure!(status.success(), "Private xrandr scene command failed: {args:?}");
            Ok(())
        };
        // Avoid the private DDX choosing its static `r198-target` alias when
        // setting the captured mode back. Keep the saved 60 Hz geometry.
        run_xrandr(&["--current", "--newmode", "r198-hint-target", "48.961",
            "1024", "1064", "1168", "1312", "600", "601", "604", "622", "+HSync", "+VSync"])?;
        run_xrandr(&["--current", "--addmode", "DUMMY3", "r198-hint-target"])?;
        run_xrandr(&["--current", "--fb", "14720x1200", "--output", "DUMMY3",
            "--mode", "r198-hint-target", "--pos", "12800x0"])?;
        let before = scene(&conn, screen)?.1;
        ensure!(before.frame.width == 14720 && before.frame.height == 1200,
            "The private fixture does not match the R198 framebuffer");
        ensure!(before.outputs.iter().any(|(output, _)| output.signature.id == target_id
            && (output.x, output.y, output.size) == (12800, 0, (1024, 600))),
            "DUMMY3 did not start at the captured R198 target position");
        let saved = cinnamon::parse_saved_layout(&xml).context("Invalid stale fixture layout")?;
        let inactive_target = before.outputs.iter().find(|(output, _)| output.signature.id == target_id)
            .context("No DUMMY3 scene output")?.0.as_output(before.primary);
        let inactive_target = Output { geometry: None, ..inactive_target };
        let active_outputs: Vec<_> = before.outputs.iter().map(|(output, _)| output.as_output(before.primary)).collect();
        ensure!(cinnamon::saved_position(&saved, &active_outputs, &inactive_target).is_none(),
            "The intentionally mismatched saved physical ordering projected a target position");

        let stopped_invocation = "00000000000000000000000000000001";
        let started_invocation = "00000000000000000000000000000002";
        let manager = "fixture-systemd-manager";
        std::env::set_var("INVOCATION_ID", stopped_invocation);
        let stopped_job = job(42, manager, stopped_invocation);
        let before_stop = BeforeStop::read(&serde_json::to_string(&stopped_job)?)?;
        conn.grab_server()?.check()?;
        let captured = before_stop.capture(&conn, screen, &["DUMMY3"]);
        let released = conn.ungrab_server()?.check();
        captured?;
        released?;
        let path = snapshot_path()?;
        let captured: Snapshot = serde_json::from_slice(&fs::read(&path)?)?;
        ensure!(captured.purpose == SnapshotPurpose::PlacementHint
            && captured.virtual_ids == [target_id]
            && captured.placements.iter().any(|p| p.signature.id == target_id && p.x == 12800 && p.y == 0),
            "A stale saved profile did not create an exact hint-only snapshot");

        run_xrandr(&["--current", "--fb", "14720x1200", "--output", "DUMMY3", "--off"])?;
        let disabled = scene(&conn, screen)?.1;
        ensure!(disabled.outputs.iter().all(|(output, _)| output.signature.id != target_id),
            "The fixture did not disable DUMMY3");

        // Red control: existing edge placement puts target at x=5760.
        run_xrandr(&["--current", "--fb", "14720x1200", "--output", "DUMMY3",
            "--mode", "r198-hint-target", "--right-of", "DUMMY2"])?;
        let fallback = scene(&conn, screen)?.1;
        ensure!(fallback.outputs.iter().any(|(output, _)| output.signature.id == target_id
            && (output.x, output.y) == (5760, 0)),
            "The private scene did not reproduce the x=5760 edge-placement failure");
        run_xrandr(&["--current", "--fb", "14720x1200", "--output", "DUMMY3", "--off"])?;

        std::env::set_var("INVOCATION_ID", started_invocation);
        claim(job(42, manager, started_invocation))?;
        let digest = claimed_snapshot()?.context("The private fixture did not claim the same restart")?;
        ensure!(restore(digest, || Ok(Vec::new()), || anyhow::bail!("hint must not request restore authorization"))?
            == Outcome::Changed && claimed_snapshot()?.is_some(),
            "Hint-only state was consumed by the ordinary restore child");

        let target = Target { name: "DUMMY3".into(), edid: tablet.clone() };
        let owned = vec![Target { name: "DUMMY3".into(), edid: tablet }];
        ensure!(try_activate_hint(&target, &owned, digest, || anyhow::bail!("helper owner changed"), || Ok(())).is_err(),
            "A lost helper owner was accepted");
        ensure!(scene(&conn, screen)?.1.outputs.iter().all(|(output, _)| output.signature.id != target_id),
            "An owner failure changed the private RandR scene");

        let changed_scene = scene(&conn, screen)?.1;
        ensure!(try_activate_hint(&target, &owned, digest, || Ok(()), || Ok(()))?,
            "The exact captured hint was not applied to DUMMY3");
        let after = scene(&conn, screen)?.1;
        ensure!(after.frame == changed_scene.frame && after.primary == changed_scene.primary,
            "Hint activation changed the framebuffer or primary output");
        for old in &changed_scene.outputs {
            ensure!(after.outputs.contains(old), "Hint activation changed an active anchor or peer CRTC");
        }
        ensure!(after.outputs.iter().any(|(output, crtc)| output.signature.id == target_id
            && (*crtc != x11rb::NONE) && (output.x, output.y, output.size) == (12800, 0, (1024, 600))),
            "DUMMY3 did not return to its captured R198 position and mode");

        run_xrandr(&["--current", "--fb", "14720x1200", "--output", "DUMMY3", "--off"])?;
        ensure!(!try_activate_hint(&target, &owned, digest, || Ok(()), || Ok(()))?,
            "The same target hint was applied more than once");
        fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn r169_primary_first_permutation_requires_every_original_output_and_helper() {
        let snapshot = stopped();
        let mut scene = Scene {
            frame: Frame { width: 13440, height: 1200, mm_width: 3556, mm_height: 318 }, primary: 2,
            outputs: [(1, 3840), (2, 0), (3, 1920), (4, 11520), (5, 9600), (6, 7680), (7, 5760)]
                .into_iter().map(|(id, x)| (placement(id, x, 0), id + 16)).collect(),
        };
        let restored = assess(&snapshot, &scene, |_| true);
        assert_eq!(restored, Outcome::Done);
        assert_eq!(assess(&snapshot, &scene, |out| out.signature.id != 7), Outcome::Pending);
        let last = scene.outputs.pop().unwrap();
        assert_eq!(assess(&snapshot, &scene, |_| true), Outcome::Pending);
        scene.outputs.push(last);

        scene.outputs[0].0.signature.mode[17] = 8; // Same mode dimensions, changed timing.
        assert_eq!(assess(&snapshot, &scene, |_| true), Outcome::Changed);
        scene.outputs[0].0.signature.mode[17] = 7;
        scene.outputs[0].0.signature.edid[3] = 8;
        assert_eq!(assess(&snapshot, &scene, |_| true), Outcome::Changed);
        scene.outputs[0].0.signature.edid[3] = 1;
        scene.primary = 1;
        assert_eq!(assess(&snapshot, &scene, |_| true), Outcome::Changed);
        scene.primary = 2;
        scene.outputs[0].0.y = 120; // A distinct physical arrangement.
        assert_eq!(assess(&snapshot, &scene, |_| true), Outcome::Changed);
        scene.outputs[0].0.y = 0;
        scene.outputs[0].0.x = 1920;
        scene.outputs[2].0.x = 3840;
        assert_eq!(assess(&snapshot, &scene, |_| true), Outcome::Changed);
    }

    #[test]
    fn rollback_continues_after_an_earlier_crtc_rollback_error() {
        let first = placement(1, 0, 0);
        let second = placement(2, 1920, 0);
        let new_first = placement(1, 0, 1200);
        let new_second = placement(2, 1920, 1200);
        let original = Frame { width: 3840, height: 1080, mm_width: 1016, mm_height: 285 };
        let resized = Frame { height: 2400, ..original };
        let calls = std::cell::RefCell::new(Vec::new());
        let error = apply_positions(&[(&first, &new_first, 1), (&second, &new_second, 2)],
            (original, resized, resized), |crtc, out| {
                calls.borrow_mut().push((crtc, out.y as u16));
                ensure!(crtc != 2, "injected second CRTC failure");
                Ok(())
            }, |frame| {
                calls.borrow_mut().push((0, frame.height));
                Ok(())
            }).unwrap_err();
        assert!(error.to_string().contains("rollback failures: DP-3-2"));
        assert_eq!(calls.into_inner(), [(0, 2400), (1, 1200), (2, 1200), (2, 0), (1, 0), (0, 1080)]);
    }
}
