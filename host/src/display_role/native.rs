//! Prepare the actual slot and renderer without publishing them to the tablet.
use super::{PollReceipt, Preparation, Role, RoleDestination, RoleTransition};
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

pub(super) struct StagedExtended {
    // Error or cancellation restores the target before its helper is dropped.
    pub(super) output: x11::role_output::PrimedRoleOutput,
    pub(super) session: ExtraSession,
    pub(super) capture: crate::capture::RoleCaptureLease,
    pub(super) video: crate::stream::ReadyRoleVideo,
    pub(super) admission: tokio::sync::OwnedRwLockReadGuard<()>,
}

pub(super) struct NativeActor<'a> {
    pub(super) template: &'a ExtraSessionTemplate,
    pub(super) mirror: &'a MirrorControl,
    pub(super) relay: &'a mut RoleRelay,
    pub(super) hardware: &'a str,
    pub(super) alias: &'a str,
    pub(super) free_slot: Option<u32>,
    pub(super) active: Option<&'a ExtraSession>,
    pub(super) mirror_target: Option<&'a RoleTargets>,
    pub(super) verify_destination: &'a (dyn Fn(Role) -> Result<()> + Sync),
}

/// Return an actual publication to the routing owner. Unchanged and rejected
/// requests get a terminal checkpoint, never a backend or layout mutation.
pub(super) struct PublishedNativeRole {
    pub(super) role: Role,
    pub(super) started: Option<ExtraSession>,
    pub(super) renderer: Option<crate::stream::ReadyRoleVideo>,
}

pub(super) async fn apply(
    receipt: PollReceipt<'_>,
    actor: &mut NativeActor<'_>,
) -> Result<Option<PublishedNativeRole>> {
    enum Draft {
        Same,
        Change(Role, PreparedNativeRole),
    }

    let (active, _) = receipt.record.committed_role()?;
    let mut published = None;
    let prepared = if let Some(requested) = receipt.pending_role()? {
        Some(tokio::time::timeout_at(receipt.deadline, async {
            if active == requested {
                return Ok::<_, anyhow::Error>(Preparation::Ready(Draft::Same));
            }
            let prepared = match requested {
                Role::Extended => extend(actor.template, actor.relay, actor.mirror, actor.hardware,
                    actor.alias, actor.free_slot).await?,
                Role::Mirror => {
                    let Some(session) = actor.active else { return Ok(Preparation::Unavailable) };
                    mirror(actor.template, actor.relay, session, actor.mirror_target).await?
                }
            };
            Ok(match prepared {
                Preparation::Ready(change) => Preparation::Ready(Draft::Change(requested, change)),
                Preparation::NoSlot => Preparation::NoSlot,
                Preparation::Unavailable => Preparation::Unavailable,
            })
        }).await.context("Display role preparation expired")??)
    } else {
        None
    };
    receipt.resolve(prepared, |draft, commit| {
        let Some(Draft::Change(role, prepared)) = draft else {
            let slot = commit.active_slot();
            return commit.stage(slot)?.commit();
        };
        let PreparedNativeRole { transition, extended, capture } = prepared;
        let verify = || {
            ensure!(!*actor.template.admission.subscribe().borrow() && !*actor.template.mode_tx.borrow()
                && !*actor.template.shutdown_rx.borrow(), "The admitted role transaction is no longer active");
            if let Some(capture) = &capture { capture.current()?; }
            (actor.verify_destination)(role)
        };
        let publish = || commit.commit_route(actor.relay, transition, verify);
        let renderer = match (&capture, extended.as_ref()) {
            (Some(lease), Some(session)) => lease.commit_and_promote(session.instance, publish)?,
            (None, None) => publish()?,
            _ => anyhow::bail!("The prepared role lost its exact capture custody"),
        };
        published = Some(PublishedNativeRole { role, started: extended, renderer });
        Ok(())
    }).await?;
    Ok(published)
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
    let staged = stage_extended(template, mirror, hardware, alias, slot, || Ok(())).await?;
    let backend = staged.session.role_backend.as_ref().context("The staged role lost its backend")?;
    let pair = role_relay.prepare(role_relay.revision(), backend.targets.clone()).await?;
    let StagedExtended { output, session, capture, video, admission } = staged;
    Ok(Preparation::Ready(PreparedNativeRole {
        transition: RoleTransition { pair, output: RoleDestination::Extended { output, slot, video },
            _admission: admission },
        extended: Some(session),
        capture: Some(capture),
    }))
}

pub(super) async fn stage_extended(
    template: &ExtraSessionTemplate,
    mirror: &MirrorControl,
    hardware: &str,
    alias: &str,
    slot: u32,
    verify_owner: impl Fn() -> Result<()>,
) -> Result<StagedExtended> {
    ensure!(x11::active() && !*template.mode_tx.borrow() && !*template.shutdown_rx.borrow(),
        "The native role outputs are unavailable");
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
    verify_owner()?;
    let (_capture_active, present) = watch::channel(true);
    let capture = prepared.capture.stage_role_capture(template.shutdown_rx.clone(),
        present, prepared.settings.subscribe()).await?;
    let card = capture.current()?.card;
    let session = prepared.start_staged(listeners, mirror.role_credentials(hardware), &guard)?;
    let backend = session.role_backend.as_ref().context("The staged role lost its backend")?;
    let output = x11::role_output::plan_role_output(card, Some(bounds)).await?;
    let renderer = backend.probe().await?;
    verify_owner()?;
    let activated = Instant::now();
    let output = output.prime()?;
    let video = renderer.ready_after(activated).await?;
    capture.current()?;
    Ok(StagedExtended { output, session, capture, video, admission: guard })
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
