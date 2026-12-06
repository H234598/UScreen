use super::*;
use crate::{capture::CaptureManager, vdisplay::EvdiConnector};
use std::{cell::Cell, process::Command};
use x11rb::protocol::xproto::PropMode;

fn fixture() -> Result<(RustConnection, usize)> {
    let expected: i32 = std::env::var("USCREEN_PRIVATE_ROLE_XORG_PID")
        .context("This test requires the private Dummy Xorg fixture")?.parse()?;
    let (conn, screen) = x11rb::connect(None)?;
    ensure!(current_server(&conn, screen)?.pid == expected, "Refusing a non-fixture Xorg server");
    Ok((conn, screen))
}

fn output_edid(conn: &RustConnection, output: u32, index: u8) -> Result<Vec<u8>> {
    let edid = conn.intern_atom(false, b"EDID")?.reply()?.atom;
    let mut bytes = vec![0u8; 128];
    bytes[..8].copy_from_slice(&[0, 255, 255, 255, 255, 255, 255, 0]);
    bytes[12] = index + 1;
    bytes[127] = 0u8.wrapping_sub(index + 1).wrapping_add(6);
    conn.randr_change_output_property(output, edid, AtomEnum::INTEGER.into(), 8,
        PropMode::REPLACE, bytes.len().try_into()?, &bytes)?.check()?;
    Ok(bytes)
}

fn set_edid(conn: &RustConnection, output: u32, bytes: &[u8]) -> Result<()> {
    let edid = conn.intern_atom(false, b"EDID")?.reply()?.atom;
    conn.randr_change_output_property(output, edid, AtomEnum::INTEGER.into(), 8,
        PropMode::REPLACE, bytes.len().try_into()?, bytes)?.check()?;
    Ok(())
}

fn assert_same(before: &Scene, after: &Scene) {
    assert_eq!(before.pixels, after.pixels);
    assert_eq!(before.primary, after.primary);
    assert_eq!(before.outputs, after.outputs);
    assert_eq!(before.crtcs, after.crtcs);
    assert_eq!(before.modes, after.modes);
}

#[tokio::test]
#[ignore = "requires an explicitly bound private Dummy Xorg and Cinnamon fixture"]
async fn normal_capture_disable_keeps_other_tablet_slots() -> Result<()> {
    let (conn, screen) = fixture()?;
    let root = conn.setup().roots[screen].root;
    ensure!(super::super::active(), "The fixture must exercise the usual X11 dispatch");
    let peers: usize = std::env::var("USCREEN_PRIVATE_ROLE_XORG_PEERS")?.parse()?;
    let method = std::env::var("USCREEN_PRIVATE_CAPTURE_DISABLE_METHOD")?;
    let resources = conn.randr_get_screen_resources_current(root)?.reply()?;
    for (index, output) in resources.outputs.into_iter().enumerate() {
        output_edid(&conn, output, index.try_into()?)?;
    }

    let initial = Scene::read(&conn, root, None)?;
    assert_eq!(initial.crtcs.len(), peers + 1);
    let target_name = format!("DUMMY{peers}");
    let (&id, output) = initial.outputs.iter().find(|(_, out)| out.name == target_name)
        .context("Missing fixture target")?;
    let (&peer_id, peer) = initial.outputs.iter().find(|(_, out)| out.name == "DUMMY3")
        .context("Missing separate tablet slot")?;
    let crtc = output.crtc;
    assert_eq!(initial.crtcs[&crtc].config.x, 0);
    let target = Target { name: target_name, edid: output.edid.clone() };
    let connectors = || vec![
        EvdiConnector { card: 41, name: target.name.clone(), edid: target.edid.clone(), connected: true },
        EvdiConnector { card: 42, name: peer.name.clone(), edid: peer.edid.clone(), connected: true },
    ];
    let run_native = async |card| -> Result<()> {
        assert_eq!(card, 41);
        disable_owned_target(&conn, screen, &target, || Ok(()))?;
        Ok(())
    };

    if method == "xrandr" {
        // Run the previous backend through the very same CaptureManager
        // dispatch with a valid root density. No reset or user config involved.
        CaptureManager::disable_evdi_display_with(Some(41), connectors(), async |card| {
            assert_eq!(card, 41);
            let result = Command::new("xrandr")
                .args(["--current", "--output", &target.name, "--off"]).status()?;
            ensure!(result.success(), "The legacy xrandr removal did not run");
            Ok(())
        }).await;
        let after = Scene::read(&conn, root, Some(crtc))?;
        assert_eq!(after.outputs[&id].crtc, x11rb::NONE);
        assert_ne!(after.crtcs[&peer.crtc], initial.crtcs[&peer.crtc]);
        println!("RED: legacy normal removal moved another tablet slot");
        return Ok(());
    }
    ensure!(method == "native", "Unknown private fixture method");

    CaptureManager::disable_evdi_display_with(Some(99), connectors(), async |_| {
        panic!("An unknown card reached the X11 backend")
    }).await;
    LAYOUT_CLOSING.store(true, Ordering::Release);
    CaptureManager::disable_evdi_display_with(Some(41), connectors(), async |_| {
        panic!("Shutdown reached the capture-only X11 backend")
    }).await;
    LAYOUT_CLOSING.store(false, Ordering::Release);
    assert_same(&initial, &Scene::read(&conn, root, Some(crtc))?);

    // Neither the same EDID on two connected outputs nor a missing exact
    // EDID can authorize the CRTC update.
    set_edid(&conn, peer_id, &target.edid)?;
    let ambiguous = Scene::read(&conn, root, Some(crtc))?;
    CaptureManager::disable_evdi_display_with(Some(41), connectors(), run_native).await;
    assert_same(&ambiguous, &Scene::read(&conn, root, Some(crtc))?);
    set_edid(&conn, peer_id, &peer.edid)?;
    set_edid(&conn, id, &peer.edid)?;
    let absent = Scene::read(&conn, root, Some(crtc))?;
    CaptureManager::disable_evdi_display_with(Some(41), connectors(), run_native).await;
    assert_same(&absent, &Scene::read(&conn, root, Some(crtc))?);
    set_edid(&conn, id, &target.edid)?;

    CaptureManager::disable_evdi_display_with(Some(41), connectors(), run_native).await;
    let after = Scene::read(&conn, root, Some(crtc))?;
    let frame = setup_frame(&conn.setup().roots[screen]);
    initial.verify_applied(&after, id, crtc, &CrtcConfig::off(), frame)?;
    CaptureManager::disable_evdi_display_with(Some(41), connectors(), run_native).await;
    assert_same(&after, &Scene::read(&conn, root, Some(crtc))?);
    println!("GREEN: normal capture removal disabled one output and preserved all {peers} peers");
    println!("Unknown card, ambiguous/missing EDID, already disabled and shutdown made no changes");
    Ok(())
}

pub(crate) struct NativeRoleFixture {
    target: Target,
    output: u32,
    crtc: u32,
    mode: u32,
}

pub(crate) struct NativeRoleScene {
    frame: Frame,
    scene: Scene,
}

impl NativeRoleScene {
    pub(crate) fn assert_same(&self, expected: &Self) {
        assert_eq!(self.frame, expected.frame);
        assert_same(&self.scene, &expected.scene);
    }
}

impl NativeRoleFixture {
    pub(crate) fn start() -> Result<Self> {
        let (conn, screen) = fixture()?;
        let root = conn.setup().roots[screen].root;
        let peers: usize = std::env::var("USCREEN_PRIVATE_ROLE_XORG_PEERS")?.parse()?;
        let name = format!("DUMMY{peers}");
        let resources = conn.randr_get_screen_resources_current(root)?.reply()?;
        for (index, output) in resources.outputs.into_iter().enumerate() {
            output_edid(&conn, output, index.try_into()?)?;
        }
        let initial = Scene::read(&conn, root, None)?;
        assert_eq!(initial.crtcs.len(), peers + 1);
        let (&output, state) = initial.outputs.iter().find(|(_, state)| state.name == name)
            .context("No fixture role output")?;
        let crtc = state.crtc;
        let mode = initial.crtcs.get(&crtc).context("Fixture output needs an active CRTC")?.config.mode;
        let fixture = Self { target: Target { name, edid: state.edid.clone() }, output, crtc, mode };
        // Establish the mirror-only physical baseline before the actor starts.
        fixture.prepare(false, || Ok(()))?.commit(|| Ok(()))?;
        Ok(fixture)
    }

    pub(crate) fn prepare(
        &self, extended: bool, verify: impl Fn() -> Result<()> + Send + 'static,
    ) -> Result<PreparedRoleOutput> {
        let (conn, screen) = fixture()?;
        let change = if extended {
            RoleOutputChange::Prime {
                crtc: self.crtc, mode: self.mode,
                x: conn.setup().roots[screen].width_in_pixels.try_into()?, y: 0,
            }
        } else {
            RoleOutputChange::Disable
        };
        Ok(PreparedRoleOutput {
            owner: OutputOwner::PrivateFixture(Box::new(verify)),
            change: Prepared::new(&conn, screen, &self.target, self.output, change)?,
        })
    }

    pub(crate) fn snapshot(&self) -> Result<NativeRoleScene> {
        let (conn, screen) = fixture()?;
        let screen = &conn.setup().roots[screen];
        Ok(NativeRoleScene {
            frame: setup_frame(screen),
            scene: Scene::read(&conn, screen.root, Some(self.crtc))?,
        })
    }

    pub(crate) fn assert_transition(&self, before: &NativeRoleScene, after: &NativeRoleScene, extended: bool) {
        let wanted = if extended {
            assert!(after.frame.width > before.frame.width);
            CrtcConfig { x: before.frame.width.try_into().unwrap(), y: 0,
                mode: self.mode, rotation: Rotation::ROTATE0, outputs: vec![self.output] }
        } else {
            assert_eq!(after.frame, before.frame);
            CrtcConfig::off()
        };
        before.scene.verify_applied(&after.scene, self.output, self.crtc, &wanted, after.frame).unwrap();
    }
}

#[test]
#[ignore = "requires an explicitly bound private Dummy Xorg server"]
fn planned_role_change_uses_only_an_idle_compatible_crtc() -> Result<()> {
    let fixture = NativeRoleFixture::start()?;
    let (conn, screen) = super::tests::fixture()?;
    let root = conn.setup().roots[screen].root;
    let idle = Scene::read(&conn, root, None)?;
    let mode = idle.modes.get(&fixture.mode).context("No advertised fixture mode")?;
    let size = (u16::from_ne_bytes(mode[4..6].try_into()?), u16::from_ne_bytes(mode[6..8].try_into()?));
    assert!(Prepared::plan(&conn, screen, &fixture.target, Some((1, 1))).is_err());
    assert_same(&idle, &Scene::read(&conn, root, None)?);

    let on = Prepared::plan(&conn, screen, &fixture.target, Some(size)).context("Plan native extension")?;
    let crtc = on.crtc;
    let frame = on.frame;
    let before = Scene::read(&conn, root, Some(crtc))?;
    assert_eq!(on.output, fixture.output);
    assert_eq!(before.crtcs[&crtc].config, CrtcConfig::off());
    let wanted = on.wanted.clone();
    assert_eq!((wanted.x, wanted.y), (idle.pixels.0 as i16, 0));
    on.commit(&conn, screen, || Ok(()), || Ok(()))?;
    let enabled = Scene::read(&conn, root, Some(crtc))?;
    before.verify_applied(&enabled, fixture.output, crtc, &wanted, frame)?;
    assert!(Prepared::plan(&conn, screen, &fixture.target, Some(size)).is_err());

    // The setup dimensions are the X11 connection's opening snapshot, used
    // deliberately by the density guard. Use the same fresh connection as a
    // separate production role request after a framebuffer size change.
    let (conn, screen) = super::tests::fixture()?;
    let off = Prepared::plan(&conn, screen, &fixture.target, None).context("Plan return to mirror")?;
    off.commit(&conn, screen, || Ok(()), || Ok(()))?;
    enabled.verify_applied(&Scene::read(&conn, root, Some(crtc))?, fixture.output, crtc, &CrtcConfig::off(), frame)?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an explicitly bound private Dummy Xorg server"]
async fn tentative_extension_releases_x_and_rolls_back_after_cancel_or_owner_loss() -> Result<()> {
    use std::sync::{Arc, atomic::AtomicBool};

    let fixture = NativeRoleFixture::start()?;
    let before = fixture.snapshot()?;
    let started = fixture.prepare(true, || Ok(()))?.prime()?;
    let elapsed = tokio::time::timeout(std::time::Duration::from_millis(10), async move {
        std::future::pending::<()>().await;
        drop(started);
    }).await;
    assert!(elapsed.is_err());
    fixture.snapshot()?.assert_same(&before);

    let current = Arc::new(AtomicBool::new(true));
    let verify = {
        let current = current.clone();
        move || {
            ensure!(current.load(Ordering::Acquire), "Fixture target lost its owner");
            Ok(())
        }
    };
    let staged = fixture.prepare(true, verify)?.prime()?;
    // A second client reads the active CRTC before the commit. It would
    // block here if the priming connection retained the X server grab.
    fixture.assert_transition(&before, &fixture.snapshot()?, true);
    assert!(LAYOUT_CHANGE.try_lock().is_err());
    current.store(false, Ordering::Release);
    let error = staged.commit::<()>(|| panic!("A stale output reached the role checkpoint")).unwrap_err();
    assert_eq!(error.to_string(), "Fixture target lost its owner");
    fixture.snapshot()?.assert_same(&before);

    let staged = fixture.prepare(true, || Ok(()))?.prime()?;
    let (conn, screen) = super::tests::fixture()?;
    let root = conn.setup().roots[screen].root;
    let primed = Scene::read(&conn, root, Some(fixture.crtc))?;
    let peer = *primed.crtcs.keys().find(|&&id| id != fixture.crtc).context("No fixture peer")?;
    let mut moved = primed.crtcs[&peer].config.clone();
    moved.x += 1;
    moved.apply(&conn, peer, primed.time.1)?;
    let drifted = Scene::read(&conn, root, Some(fixture.crtc))?;
    let error = staged.commit::<()>(|| panic!("A changed scene reached the role checkpoint")).unwrap_err();
    assert!(error.downcast_ref::<RoleOutputRollbackError>().is_some());
    assert_eq!(error.root_cause().to_string(), "The RandR layout changed while waiting for the role renderer");
    let rolled = Scene::read(&conn, root, Some(fixture.crtc))?;
    assert_eq!(rolled.crtcs[&peer].config, moved);
    assert_eq!(rolled.crtcs[&fixture.crtc].config, CrtcConfig::off());
    assert_eq!(rolled.pixels, drifted.pixels);
    primed.crtcs[&peer].config.apply(&conn, peer, rolled.time.1)?;
    resize(&conn, root, before.frame)?;
    fixture.snapshot()?.assert_same(&before);

    let staged = fixture.prepare(true, || Ok(()))?.prime()?;
    staged.rollback()?;
    fixture.snapshot()?.assert_same(&before);
    Ok(())
}

#[test]
#[ignore = "requires an explicitly bound private Dummy Xorg server"]
fn targeted_role_change_preserves_six_or_eight_peers() -> Result<()> {
    let (conn, screen) = fixture()?;
    let root = conn.setup().roots[screen].root;
    let peer_count: usize = std::env::var("USCREEN_PRIVATE_ROLE_XORG_PEERS")?.parse()?;
    let resources = conn.randr_get_screen_resources_current(root)?.reply()?;
    let target_output = resources.outputs.iter().copied().find(|&id| {
        conn.randr_get_output_info(id, resources.config_timestamp).unwrap().reply().unwrap().name
            == format!("DUMMY{peer_count}").as_bytes()
    }).context("No fixture target output")?;
    for (index, output) in resources.outputs.into_iter().enumerate() {
        output_edid(&conn, output, index.try_into()?)?;
    }

    let initial = Scene::read(&conn, root, None)?;
    assert_eq!(initial.crtcs.len(), peer_count + 1);
    let origin = &initial.outputs[&target_output];
    let crtc = origin.crtc;
    assert_ne!(crtc, x11rb::NONE);
    let target = Target { name: origin.name.clone(), edid: origin.edid.clone() };
    let config = &initial.crtcs[&crtc].config;
    let prime = |x, y| RoleOutputChange::Prime { crtc, mode: config.mode, x, y };
    let prepare = |change| -> Result<Prepared> {
        let (conn, screen) = fixture()?;
        Prepared::new(&conn, screen, &target, target_output, change)
    };
    let commit = |prepared: Prepared| -> Result<()> {
        let (conn, screen) = fixture()?;
        prepared.commit(&conn, screen, || Ok(()), || Ok(()))
    };

    let staged = prepare(RoleOutputChange::Disable)?;
    drop(staged);
    assert_same(&initial, &Scene::read(&conn, root, Some(crtc))?);

    // Both failures happen before the role's finalizer. A late owner failure
    // also rolls back the single CRTC which was tentatively disabled.
    for reject_at in [1, 2] {
        let checks = Cell::new(0);
        let staged = prepare(RoleOutputChange::Disable)?;
        let error = staged.commit(&conn, screen, || {
            checks.set(checks.get() + 1);
            ensure!(checks.get() != reject_at, "Fixture owner was replaced");
            Ok(())
        }, || -> Result<()> { panic!("Wrong capture owner reached role finalization") }).unwrap_err();
        assert_eq!(error.to_string(), "Fixture owner was replaced");
        assert_eq!(checks.get(), reject_at);
        assert_same(&initial, &Scene::read(&conn, root, Some(crtc))?);
    }

    let stale = prepare(RoleOutputChange::Disable)?;
    output_edid(&conn, target_output, 99)?;
    let replaced = Scene::read(&conn, root, Some(crtc))?;
    assert!(stale.commit(&conn, screen, || Ok(()),
        || -> Result<()> { panic!("Changed EDID reached role finalization") }).is_err());
    assert_same(&replaced, &Scene::read(&conn, root, Some(crtc))?);
    let atom = conn.intern_atom(true, b"EDID")?.reply()?.atom;
    conn.randr_change_output_property(target_output, atom, AtomEnum::INTEGER.into(), 8,
        PropMode::REPLACE, target.edid.len().try_into()?, &target.edid)?.check()?;

    let prepared = prepare(RoleOutputChange::Disable)?;
    let original_frame = setup_frame(&conn.setup().roots[screen]);
    resize(&conn, root, Frame { mm_width: original_frame.mm_width + 1, ..original_frame })?;
    let (fresh, fresh_screen) = fixture()?;
    let error = prepared.commit(&fresh, fresh_screen, || Ok(()),
        || -> Result<()> { panic!("Changed display density reached role finalization") }).unwrap_err();
    assert_eq!(error.to_string(), "The X11 framebuffer changed after role preparation");
    resize(&conn, root, original_frame)?;
    let wrong = *initial.outputs.keys().find(|&&id| id != target_output).unwrap();
    let (fresh, fresh_screen) = fixture()?;
    assert!(Prepared::new(&fresh, fresh_screen, &target, wrong, RoleOutputChange::Disable).is_err());

    commit(prepare(RoleOutputChange::Disable)?)?;
    let disabled = Scene::read(&conn, root, Some(crtc))?;
    assert_eq!(disabled.crtcs.values().filter(|c| c.config.mode != x11rb::NONE).count(), peer_count);
    assert_eq!(disabled.pixels, initial.pixels);
    for (&id, state) in initial.crtcs.iter().filter(|(id, _)| **id != crtc) {
        assert_eq!(&disabled.crtcs[&id], state, "Disable moved peer CRTC {id:#x}");
    }

    let stale = prepare(prime(config.x, config.y))?;
    let &peer_crtc = initial.crtcs.keys().find(|&&id| id != crtc).unwrap();
    let mut user_config = initial.crtcs[&peer_crtc].config.clone();
    user_config.x += 5;
    user_config.apply(&conn, peer_crtc, disabled.time.1)?;
    let moved = Scene::read(&conn, root, Some(crtc))?;
    assert!(stale.commit(&conn, screen, || Ok(()),
        || -> Result<()> { panic!("User layout edit reached role finalization") }).is_err());
    assert_same(&moved, &Scene::read(&conn, root, Some(crtc))?);
    initial.crtcs[&peer_crtc].config.apply(&conn, peer_crtc, moved.time.1)?;

    let try_grow = || prime(initial.pixels.0.try_into().unwrap(), config.y);
    let density_race = prepare(try_grow())?;
    let (commit_conn, commit_screen) = fixture()?;
    let original_frame = setup_frame(&commit_conn.setup().roots[commit_screen]);
    let changed_frame = Frame { mm_width: original_frame.mm_width + 1, ..original_frame };
    let watcher = FrameWatch::subscribe(&commit_conn, root, &density_race.server)?;
    let before = Scene::read(&conn, root, Some(crtc))?;
    // The setup and our refreshed witness are both stale by the time the
    // server is grabbed. Xorg keeps the same configuration timestamp.
    resize(&conn, root, changed_frame)?;
    let dpi_only = Scene::read(&conn, root, Some(crtc))?;
    assert_eq!(before.time, dpi_only.time);
    assert_same(&before, &dpi_only);
    let error = density_race.commit_grabbed::<()>(&commit_conn, root, Some(watcher), || Ok(()),
        || panic!("DPI-only race reached the role finalizer")).unwrap_err();
    assert_eq!(error.to_string(), "The RandR framebuffer density changed before role growth");
    let (witness, witness_screen) = fixture()?;
    assert_eq!(setup_frame(&witness.setup().roots[witness_screen]), changed_frame);
    assert_same(&before, &Scene::read(&conn, root, Some(crtc))?);
    resize(&conn, root, original_frame)?;
    println!("DPI race: changed_stamp=false finalizer_reached=false unchanged user's new density");

    let attempted = prepare(try_grow())?;
    let (commit_conn, commit_screen) = fixture()?;
    let error = attempted.commit::<()>(&commit_conn, commit_screen, || Ok(()),
        || anyhow::bail!("Fixture checkpoint refused")).unwrap_err();
    assert_eq!(error.to_string(), "Fixture checkpoint refused");
    assert_same(&disabled, &Scene::read(&conn, root, Some(crtc))?);
    let (restored, restored_screen) = fixture()?;
    assert_eq!(setup_frame(&restored.setup().roots[restored_screen]), setup_frame(&conn.setup().roots[screen]));

    let attempted = prepare(try_grow())?;
    let differently_scaled = Frame { mm_width: attempted.frame.mm_width + 1, ..attempted.frame };
    let (commit_conn, commit_screen) = fixture()?;
    // Model an Xorg density change after growth. Keep it through the
    // rejected checkpoint instead of rolling back with a stale density.
    let error = attempted.commit::<()>(&commit_conn, commit_screen, || Ok(()), || {
        resize(&commit_conn, root, differently_scaled)?;
        anyhow::bail!("Fixture checkpoint refused after DPI drift")
    }).unwrap_err();
    assert!(error.downcast_ref::<RoleOutputRollbackError>().is_some());
    assert_eq!(error.root_cause().to_string(), "Fixture checkpoint refused after DPI drift");
    let (witness, witness_screen) = fixture()?;
    assert_eq!(setup_frame(&witness.setup().roots[witness_screen]), differently_scaled);
    assert_eq!(Scene::read(&conn, root, Some(crtc))?.outputs[&target_output].crtc, x11rb::NONE);
    resize(&conn, root, original_frame)?;
    assert_same(&disabled, &Scene::read(&conn, root, Some(crtc))?);
    println!("Rejected rollback overwrite of contemporaneous framebuffer density");

    commit(prepare(prime(config.x, config.y))?)?;
    assert_same(&initial, &Scene::read(&conn, root, Some(crtc))?);

    // Simulate a connector replacement inside the grab. The transaction
    // must not roll back onto the new output, and must keep the original
    // checkpoint error available to the actor's recovery path.
    let staged = prepare(RoleOutputChange::Disable)?;
    let rollback = staged.commit::<()>(&conn, screen, || Ok(()), || {
        output_edid(&conn, target_output, 100)?;
        anyhow::bail!("Fixture checkpoint refused after simulated hotplug")
    }).unwrap_err();
    assert!(rollback.downcast_ref::<RoleOutputRollbackError>().is_some());
    assert_eq!(rollback.root_cause().to_string(), "Fixture checkpoint refused after simulated hotplug");
    let replaced = Scene::read(&conn, root, Some(crtc))?;
    assert_eq!(replaced.outputs[&target_output].crtc, x11rb::NONE);
    for (&id, state) in initial.crtcs.iter().filter(|(id, _)| **id != crtc) {
        assert_eq!(&replaced.crtcs[&id], state, "Rollback moved peer CRTC {id:#x}");
    }
    conn.randr_change_output_property(target_output, atom, AtomEnum::INTEGER.into(), 8,
        PropMode::REPLACE, target.edid.len().try_into()?, &target.edid)?.check()?;
    commit(prepare(prime(config.x, config.y))?)?;
    assert_same(&initial, &Scene::read(&conn, root, Some(crtc))?);

    println!("{peer_count} untouched peers: target removed, reattached and restored after checkpoint refusal");
    println!("Rejected replaced owner before/after apply, changed EDID, density, wrong XID and stale topology");
    println!("Indeterminate physical rollback is typed and preserves its checkpoint cause");

    // Negative control for the old target-only CLI command. Leftmost
    // remaining output sits at x=834, so xrandr normalizes the entire canvas.
    let cli = Command::new("xrandr").args(["--output", &target.name, "--off"]).status()?;
    ensure!(cli.success(), "Fixture xrandr negative control failed");
    let shifted = Scene::read(&conn, root, Some(crtc))?;
    assert!(shifted.crtcs.iter().any(|(id, out)| *id != crtc && out != &initial.crtcs[id]));
    println!("Old xrandr path moved at least one of the {peer_count} peers");
    let (grown_conn, grown_screen) = fixture()?;
    let edge = prime(shifted.pixels.0.try_into()?, 0);
    let staged = Prepared::new(&grown_conn, grown_screen, &target, target_output, edge)?;
    let frame = staged.frame;
    staged.commit(&grown_conn, grown_screen, || Ok(()), || Ok(()))?;
    let (witness, screen) = fixture()?;
    assert_eq!(setup_frame(&witness.setup().roots[screen]), frame);
    assert!(frame.width > shifted.pixels.0);
    println!("Minimal framebuffer growth to {}x{} preserved all {peer_count} peers", frame.width, frame.height);
    Ok(())
}
