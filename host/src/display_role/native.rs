//! Prepare the actual slot and renderer without publishing them to the tablet.
use super::{Preparation, RoleDestination, RoleTransition};
use crate::{DirectListeners, ExtraSession, ExtraSessionTemplate, MirrorControl, apply_tablet_profile,
    prepare_extra_session, role_relay::{RoleRelay, RoleTargets}, x11};
use anyhow::{Context, Result, ensure};
use std::time::Instant;
use tokio::sync::watch;

pub(super) struct PreparedNativeRole {
    // Drop the tentative RandR CRTC before stopping the EVDI capture owner.
    pub(super) transition: RoleTransition,
    pub(super) extended: Option<ExtraSession>,
    pub(super) capture: Option<crate::capture::RoleCaptureLease>,
}

pub(super) async fn extend(
    template: &ExtraSessionTemplate,
    role_relay: &RoleRelay,
    mirror: &MirrorControl,
    hardware: &str,
    alias: &str,
    reserved_slot: Option<u32>,
) -> Result<Preparation<PreparedNativeRole>> {
    let Some(slot) = reserved_slot else { return Ok(Preparation::NoSlot) };
    if !x11::active() || *template.mode_tx.borrow() || *template.shutdown_rx.borrow() {
        return Ok(Preparation::Unavailable);
    }
    // The ADB owner reserves the slot while polling and rechecks the
    // assignment on commit. This is a separate guard on actual resources.
    ensure!((1..template.slot_count).contains(&slot) && !template.assigned_tablets.borrow().contains(&slot),
        "The requested extended role slot is not free");
    let guard = template.admission.enter().await.context("The display role owner was paused")?;
    let mut prepared = prepare_extra_session(template, slot, hardware, None)
        .context("The reserved role slot has no EVDI capture")?;
    apply_tablet_profile(alias, hardware, &prepared.settings, &template.cli_rates);
    let bounds = {
        let settings = prepared.settings.borrow();
        (u16::try_from(settings.width)?, u16::try_from(settings.height)?)
    };
    let listeners = DirectListeners::bind(template.video_port + 2 * slot as u16,
        template.input_port + 2 * slot as u16).await?;
    let (_capture_active, present) = watch::channel(true);
    let capture = prepared.capture.stage_role_capture(template.shutdown_rx.clone(),
        present, prepared.settings.subscribe()).await?;
    let card = capture.current()?.card;
    let session = prepared.start_staged(listeners, mirror.role_credentials(hardware), &guard)?;
    let backend = session.role_backend.as_ref().context("The staged role lost its backend")?;
    let output = x11::role_output::plan_role_output(card, Some(bounds)).await?;
    let pair = role_relay.prepare(role_relay.revision(), backend.targets.clone()).await?;
    let renderer = backend.probe().await?;
    let activated = Instant::now();
    let output = output.prime()?;
    let video = renderer.ready_after(activated).await?;
    capture.current()?;
    Ok(Preparation::Ready(PreparedNativeRole {
        transition: RoleTransition { pair, output: RoleDestination::Extended { output, slot, video },
            _admission: guard },
        extended: Some(session),
        capture: Some(capture),
    }))
}

/// Prepare the teardown of exactly the previously published extended slot.
/// The ADB owner must supply the already selected and verified mirror backend,
/// rather than infer a destination from an advertised port number.
pub(super) async fn mirror(
    template: &ExtraSessionTemplate,
    role_relay: &RoleRelay,
    session: &ExtraSession,
    target: Option<&RoleTargets>,
) -> Result<Preparation<PreparedNativeRole>> {
    let Some(target) = target else { return Ok(Preparation::Unavailable) };
    if !x11::active() || *template.mode_tx.borrow() || *template.shutdown_rx.borrow() {
        return Ok(Preparation::Unavailable);
    }
    let Some(card) = *session.card.borrow() else { return Ok(Preparation::Unavailable) };
    let guard = template.admission.enter().await.context("The display role owner was paused")?;
    let output = x11::role_output::plan_role_output(card, None).await?;
    let pair = role_relay.prepare(role_relay.revision(), target.clone()).await?;
    Ok(Preparation::Ready(PreparedNativeRole {
        transition: RoleTransition { pair, output: RoleDestination::Mirror(output), _admission: guard },
        extended: None,
        capture: None,
    }))
}
