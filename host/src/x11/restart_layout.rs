//! A single X11-session-local layout transfer for an explicit systemd restart.
use super::{cinnamon, Output, Target};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Duration;
use x11rb::{connection::Connection, protocol::{
    randr::{self, ConnectionExt as _, Rotation}, render::Transform,
    xproto::{AtomEnum, ConnectionExt as _, PropMode, Window},
}, wrapper::ConnectionExt as _, x11_utils::Serialize as _};

const PROPERTY: &[u8] = b"_USCREEN_CINNAMON_RESTART_LAYOUT_V1";
const PROPERTY_WORDS: u32 = 16384;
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

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
struct Frame {
    width: u16,
    height: u16,
    mm_width: u32,
    mm_height: u32,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
struct Signature {
    id: u32,
    name: String,
    edid: Vec<u8>,
    mode: [u8; 32],
}

#[derive(Deserialize, Serialize)]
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
    config_sha: [u8; 32],
    frame: Frame,
    primary: u32,
    placements: Vec<Placement>,
    virtual_ids: Vec<u32>,
}

impl Snapshot {
    fn claim(&mut self, job: Job) -> bool {
        if self.claimed.is_some() || self.stopped.id != job.id || self.stopped.manager != job.manager
            || self.stopped.bus != job.bus || self.stopped.invocation == job.invocation
        {
            return false;
        }
        self.claimed = Some(job.invocation);
        true
    }
}

fn snapshot_property(conn: &impl Connection, root: Window, atom: u32) -> Result<Option<Snapshot>> {
    let reply = conn.get_property(false, root, atom, AtomEnum::STRING, 0, PROPERTY_WORDS)?.reply()?;
    if reply.type_ == x11rb::NONE {
        return Ok(None);
    }
    ensure!(reply.format == 8 && reply.bytes_after == 0, "Invalid Cinnamon restart snapshot property");
    Ok(Some(serde_json::from_slice(&reply.value)?))
}

fn set_property(conn: &impl Connection, root: Window, atom: u32, snapshot: &Snapshot) -> Result<()> {
    let data = serde_json::to_vec(snapshot)?;
    ensure!(data.len() <= PROPERTY_WORDS as usize * 4, "Too many outputs for a Cinnamon restart snapshot");
    conn.change_property8(PropMode::REPLACE, root, atom, AtomEnum::STRING, &data)?.check()?;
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

    pub(super) fn capture(self, conn: &impl Connection, screen: usize, virtual_names: &[&str]) -> Result<()> {
        let (root, scene) = scene(conn, screen)?;
        let xml = std::str::from_utf8(&self.xml)?;
        let store = cinnamon::parse_saved_layout(xml).context("No valid Cinnamon v2 layout")?;
        let outputs: Vec<_> = scene.outputs.iter().map(|(output, _)| output.as_output(scene.primary)).collect();
        let slots = cinnamon::active_tablet_slots(&outputs);
        let positions = cinnamon::exact_positions(&store, &outputs, |_| false, &slots)
            .context("No exact saved Cinnamon layout for the active outputs")?;
        ensure!(positions.len() == virtual_names.len() && positions.iter().all(|(output, geometry)| {
            output.geometry == Some(*geometry) && virtual_names.contains(&output.name.as_str())
        }), "Active outputs do not match one saved Cinnamon placement");
        let placements: Vec<_> = scene.outputs.into_iter().map(|(placement, _)| placement).collect();
        let virtual_ids = placements.iter().filter(|out| virtual_names.contains(&out.signature.name.as_str()))
            .map(|out| out.signature.id).collect();
        let snapshot = Snapshot {
            stopped: self.job, claimed: None, config_sha: Sha256::digest(&self.xml).into(),
            frame: scene.frame, primary: scene.primary, placements, virtual_ids,
        };
        let atom = conn.intern_atom(false, PROPERTY)?.reply()?.atom;
        set_property(conn, root, atom, &snapshot)
    }
}

pub(super) fn claim(job: Job) -> Result<()> {
    ensure!(invocation().as_deref() == Some(job.invocation.as_str()), "Invocation changed before the X11 claim");
    let (conn, screen) = x11rb::connect(None)?;
    let root = conn.setup().roots[screen].root;
    let atom = conn.intern_atom(true, PROPERTY)?.reply()?.atom;
    if atom == x11rb::NONE {
        return Ok(());
    }
    conn.grab_server()?.check()?;
    if let Some(mut snapshot) = snapshot_property(&conn, root, atom)? {
        if snapshot.claim(job) {
            set_property(&conn, root, atom, &snapshot)?;
        }
    }
    conn.ungrab_server()?.check()?;
    Ok(())
}

impl Placement {
    fn as_output(&self, primary: u32) -> Output {
        Output { name: self.signature.name.clone(), edid: self.signature.edid.clone(), connected: true,
            primary: self.signature.id == primary,
            geometry: Some((self.size.0.into(), self.size.1.into(), self.x.into(), self.y.into())) }
    }
}

struct Scene {
    frame: Frame,
    primary: u32,
    outputs: Vec<(Placement, u32)>,
}

fn identity(t: Transform) -> bool {
    [t.matrix11, t.matrix12, t.matrix13, t.matrix21, t.matrix22, t.matrix23, t.matrix31, t.matrix32, t.matrix33]
        == [65536, 0, 0, 0, 65536, 0, 0, 0, 65536]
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
        let crtc = conn.randr_get_crtc_info(info.crtc, resources.config_timestamp)?.reply()?;
        ensure!(info.connection == randr::Connection::CONNECTED && crtc.status == randr::SetConfig::SUCCESS
            && crtc.outputs == [id] && crtc.rotation == Rotation::ROTATE0,
            "Unsupported connected, cloned or rotated output in the Cinnamon restart layout");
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
    let mut physical: Vec<_> = scene.outputs.iter().map(|(out, _)| out)
        .filter(|out| !snapshot.virtual_ids.contains(&out.signature.id)).collect();
    let mut shifts = physical.iter().map(|out| {
        let before = snapshot.placements.iter().find(|before| before.signature == out.signature).unwrap();
        (i32::from(out.x) - i32::from(before.x), i32::from(out.y) - i32::from(before.y))
    });
    let translated = shifts.next().is_some_and(|first| shifts.all(|shift| shift == first));
    physical.sort_by_key(|out| out.x);
    let mut end = 0;
    let linear = physical.first().is_some_and(|out| out.signature.id == scene.primary)
        && physical.iter().all(|out| {
            let matched = out.y == 0 && i32::from(out.x) == end;
            end += i32::from(out.size.0);
            matched
        });
    if translated || linear { Outcome::Done } else { Outcome::Changed }
}

pub(super) fn restore(targets: &[Target]) -> Result<Outcome> {
    let Some(invocation) = invocation() else { return Ok(Outcome::Changed) };
    let Some(xml) = cinnamon::saved_layout_bytes() else { return Ok(Outcome::Changed) };
    let (conn, screen) = x11rb::connect(None)?;
    let root = conn.setup().roots[screen].root;
    let atom = conn.intern_atom(true, PROPERTY)?.reply()?.atom;
    if atom == x11rb::NONE { return Ok(Outcome::Changed) }
    conn.grab_server()?.check()?;
    let Some(snapshot) = snapshot_property(&conn, root, atom)? else { return Ok(Outcome::Changed) };
    if snapshot.claimed.as_ref() != Some(&invocation) { return Ok(Outcome::Changed) }
    let config_sha: [u8; 32] = Sha256::digest(xml).into();
    if snapshot.config_sha != config_sha {
        conn.delete_property(root, atom)?.check()?;
        return Ok(Outcome::Changed);
    }
    let (_, scene) = scene(&conn, screen)?;
    let outcome = assess(&snapshot, &scene, |placement| targets.iter().any(|target| {
        target.edid == placement.signature.edid
            && super::is_ours(&placement.as_output(scene.primary), std::slice::from_ref(target))
    }));
    if outcome == Outcome::Pending { return Ok(outcome) }
    // Claim consumption and the revalidated layout change share this grab.
    conn.delete_property(root, atom)?.check()?;
    if outcome == Outcome::Done {
        resize_and_move(&conn, root, &snapshot, &scene)?;
    }
    conn.ungrab_server()?.check()?;
    Ok(outcome)
}

fn resize(conn: &impl Connection, root: Window, frame: Frame) -> Result<()> {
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
    if interim != scene.frame { resize(conn, root, interim)? }
    let mut moved = 0;
    let apply = (|| {
        for (_, new, crtc) in &placements {
            move_output(conn, root, *crtc, new)?;
            moved += 1;
        }
        if snapshot.frame != interim { resize(conn, root, snapshot.frame)? }
        Ok(())
    })();
    if let Err(error) = apply {
        let rollback = (|| -> Result<()> {
            for (old, _, crtc) in placements[..moved].iter().rev() {
                move_output(conn, root, *crtc, old)?;
            }
            if interim != scene.frame { resize(conn, root, scene.frame)? }
            Ok(())
        })();
        rollback.with_context(|| format!("Restoring the pre-attempt position failed after: {error:#}"))?;
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(id: u32, owner: &str, invocation: &str) -> Job {
        Job { id, manager: owner.into(), bus: "test-bus".into(), invocation: invocation.into() }
    }

    fn placement(id: u32, x: i16, y: i16) -> Placement {
        let height = if id <= 3 { 1080 } else { 1200 };
        Placement { signature: Signature { id, name: format!("output-{id}"), edid: vec![id as u8; 128], mode: [7; 32] },
            x, y, size: (1920, height) }
    }

    fn stopped() -> Snapshot {
        Snapshot {
            stopped: job(42, ":1.0", "old"), claimed: None, config_sha: [0; 32],
            frame: Frame { width: 7680, height: 2400, mm_width: 2032, mm_height: 635 }, primary: 2,
            placements: [(1, 1920, 1200), (2, 3840, 1200), (3, 5760, 1200),
                (4, 834, 0), (5, 2754, 0), (6, 4674, 0), (7, 0, 1200)].into_iter()
                .map(|(id, x, y)| placement(id, x, y)).collect(),
            virtual_ids: vec![4, 5, 6, 7],
        }
    }

    #[test]
    fn only_a_new_invocation_of_the_same_manager_restart_claims() {
        let mut snapshot = stopped();
        assert!(!snapshot.claim(job(43, ":1.0", "new"))); // Separate stop and start.
        assert!(!snapshot.claim(job(42, ":1.1", "new"))); // Restarted manager.
        let mut different_bus = job(42, ":1.0", "new");
        different_bus.bus = "other-bus".into();
        assert!(!snapshot.claim(different_bus));
        assert!(!snapshot.claim(job(42, ":1.0", "old")));
        assert!(snapshot.claim(job(42, ":1.0", "new")));
        assert!(!snapshot.claim(job(42, ":1.0", "later")));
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
    }
}
