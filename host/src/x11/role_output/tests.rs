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
    let mut bytes = vec![0u8; 128];
    bytes[..8].copy_from_slice(&[0, 255, 255, 255, 255, 255, 255, 0]);
    bytes[12] = index + 1;
    bytes[127] = 0u8.wrapping_sub(index + 1).wrapping_add(6);
    set_edid(conn, output, &bytes)?;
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
    let attempted = prepare(try_grow())?;
    let (commit_conn, commit_screen) = fixture()?;
    let error = attempted.commit::<()>(&commit_conn, commit_screen, || Ok(()),
        || anyhow::bail!("Fixture checkpoint refused")).unwrap_err();
    assert_eq!(error.to_string(), "Fixture checkpoint refused");
    assert_same(&disabled, &Scene::read(&conn, root, Some(crtc))?);
    let (restored, restored_screen) = fixture()?;
    assert_eq!(setup_frame(&restored.setup().roots[restored_screen]), setup_frame(&conn.setup().roots[screen]));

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
