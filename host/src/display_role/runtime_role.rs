//! Exclusive per-device routing state. The ADB monitor supplies the
//! selected transport and the host's already authorized mirror source.
use super::{Owner, PersistedRole, Reply, Role, Ticket, durable, enrollment, native, poll, runtime_ingress};
use crate::{ExtraSession, ExtraSessionTemplate, MirrorControl, adb_server, config, input,
    role_relay::{RolePorts, RoleRelay, RoleTargets}, stream::ReadyRoleVideo};
use anyhow::{Context, Result, ensure};
use tokio::{sync::watch, time::{Instant, timeout_at}};

pub(crate) struct RuntimeRole {
    record: PersistedRole,
    // Drop the transport ingress before its current backend.
    relay: Option<RoleRelay>,
    extended: Option<ExtraSession>,
    renderer: Option<ReadyRoleVideo>,
}

pub(crate) struct RouteTick<'a> {
    pub(crate) template: &'a ExtraSessionTemplate,
    pub(crate) mirror: &'a MirrorControl,
    pub(crate) selected: watch::Receiver<Option<Owner>>,
    pub(crate) tracked: adb_server::TrackedDevices,
    pub(crate) alias: &'a str,
    pub(crate) free_slot: Option<u32>,
    pub(crate) mirror_target: Option<&'a RoleTargets>,
    pub(crate) verify_destination: &'a (dyn Fn(Role) -> Result<()> + Sync),
}

impl RuntimeRole {
    pub(crate) fn load(hardware: &str, package: &str, cfg: &config::FileConfig) -> Result<Option<Self>> {
        if !super::granted(cfg, hardware) {
            return Ok(None);
        }
        let path = config::config_path();
        let Some(authority) = enrollment::load_key(&path, hardware, package)? else { return Ok(None) };
        let Some(record) = PersistedRole::load_config(authority)? else { return Ok(None) };
        Ok(Some(Self { record, relay: None, extended: None, renderer: None }))
    }

    pub(crate) fn committed(&self) -> Result<(Role, Option<u32>)> {
        self.record.committed_role()
    }

    pub(crate) fn ingress(&self) -> Option<RolePorts> {
        self.relay.as_ref().map(RoleRelay::ports)
    }

    pub(crate) fn extended(&self) -> Option<&ExtraSession> {
        self.extended.as_ref()
    }

    pub(crate) fn active(&self) -> bool {
        self.relay.is_some() || self.extended.is_some()
    }

    /// Reopen an already committed extended slot without sharing the direct
    /// daemon token. The monitor must reserve the persisted slot first.
    async fn reopen_extended(&self, tick: &RouteTick<'_>, owner: &Ticket, deadline: Instant) -> Result<native::StagedExtended> {
        durable::verify_grant(&self.record)?;
        let (role, Some(slot)) = self.committed()? else { anyhow::bail!("No committed extended role slot") };
        ensure!(role == Role::Extended && tick.free_slot == Some(slot) && self.extended.is_none()
            && self.relay.is_none(), "The reserved slot does not match the committed extended role");
        native::stage_extended(tick.template, tick.mirror, &self.record.authority.hardware,
            tick.alias, slot, || {
                owner.check(&self.record.authority, std::path::Path::new("/sys/bus/usb/devices"), deadline)?;
                (tick.verify_destination)(Role::Extended)
            }).await
    }

    pub(crate) async fn reopen(
        &mut self, tick: &RouteTick<'_>, handoff: u64, deadline: Instant,
    ) -> Result<()> {
        durable::verify_grant(&self.record)?;
        // A signed checkpoint reply proves this Android user/package still
        // has the durable key. Without a control epoch it authorizes no
        // role request, only reopening the already-committed backend.
        let receipt = poll(&mut self.record, tick.selected.clone(), tick.tracked.clone(), None, deadline).await?;
        ensure!(receipt.reply != Reply::NoAcknowledgement, "The selected Android user did not authenticate the role reopen");
        let owner = receipt.ticket;

        let (role, slot) = self.committed()?;
        (tick.verify_destination)(role)?;
        let mut started = None;
        if role == Role::Extended && self.extended.is_none() {
            started = Some(timeout_at(deadline, self.reopen_extended(tick, &owner, deadline)).await
                .context("Opening the durable extended slot timed out")??);
        }
        let session = self.extended.as_ref().or(started.as_ref().map(|started| &started.session));
        let (target, control_slot) = match (role, slot, session) {
            (Role::Mirror, None, None) => (tick.mirror_target.context("No verified mirror destination for role reopen")?.clone(),
                &tick.mirror.device_slot),
            (Role::Extended, Some(slot), Some(session)) if session.instance == slot => (
                session.role_backend.as_ref().context("Role reopen needs device-scoped direct listeners")?.targets.clone(),
                tick.template.input_slots.get(slot as usize).context("The committed role input slot is absent")?,
            ),
            _ => anyhow::bail!("The live route does not match the durable display role and slot"),
        };
        let current = || -> Result<()> {
            durable::verify_grant(&self.record)?;
            owner.check(&self.record.authority, std::path::Path::new("/sys/bus/usb/devices"), deadline)?;
            (tick.verify_destination)(role)
        };
        current()?;
        let ingress = runtime_ingress::reopen(tick.template, &self.record.authority, tick.selected.clone(),
            tick.tracked.clone(), target, tick.mirror.role_credentials(&self.record.authority.hardware),
            control_slot, handoff, deadline).await?;
        if let Err(error) = current().and_then(|_| ingress.check(deadline)) {
            return Err(ingress.reject(error).await);
        }
        if let Some(native::StagedExtended { output, session, capture, video, admission }) = started {
            let committed = capture.commit_and_promote(session.instance, || {
                output.commit(|| {
                    ensure!(tick.template.admission.permits(&admission) && video.current(),
                        "The reopened role renderer lost its backend owner");
                    ingress.check(deadline)?;
                    current()
                })
            });
            if let Err(error) = committed {
                return Err(ingress.reject(error).await);
            }
            self.renderer = Some(video);
            self.extended = Some(session);
        }
        self.relay = Some(ingress.publish());
        Ok(())
    }

    /// Advance exactly one authenticated request. Topology changes enter
    /// through the existing tentative native transaction and durable actor.
    pub(crate) async fn step(&mut self, tick: RouteTick<'_>, deadline: Instant) -> Result<()> {
        durable::verify_grant(&self.record)?;
        let (current, _) = self.record.committed_role()?;
        let relay = self.relay.as_mut().context("The role ingress has not been confirmed")?;
        let control = match (current, self.extended.as_ref()) {
            (Role::Mirror, None) => tick.mirror.device_slot.role_epoch(),
            (Role::Extended, Some(session)) => tick.template.input_slots.get(session.instance as usize)
                .and_then(input::InputDeviceSlot::role_epoch),
            _ => anyhow::bail!("The current role lost its backend owner"),
        };
        let Some(control) = control.filter(|lease| relay.owns_control(lease)) else { return Ok(()) };
        let hardware = self.record.authority.hardware.clone();
        let activated = poll(&mut self.record, tick.selected, tick.tracked, Some(control), deadline).await?;
        // The current role has an authorized controller again. It no longer
        // needs the preceding staged renderer held through reconnect.
        self.renderer.take();
        let mut actor = native::NativeActor {
            template: tick.template, mirror: tick.mirror, relay, hardware: &hardware, alias: tick.alias,
            free_slot: tick.free_slot, active: self.extended.as_ref(), mirror_target: tick.mirror_target,
            verify_destination: tick.verify_destination,
        };
        if let Some(next) = native::apply(activated, &mut actor).await? {
            debug_assert_eq!(next.started.is_some(), next.role == Role::Extended);
            self.renderer = next.renderer;
            let retired = std::mem::replace(&mut self.extended, next.started);
            if let Some(retired) = retired { retired.stop().await; }
        }
        Ok(())
    }

    /// Call when the grant is revoked or the selected hardware leaves its
    /// transport grace period. This changes neither other slots nor sources.
    pub(crate) async fn withdraw(mut self) {
        self.detach().await;
    }

    pub(crate) async fn detach(&mut self) {
        if let Some(relay) = self.relay.take() { relay.stop().await; }
        self.renderer.take();
        if let Some(session) = self.extended.take() { session.stop().await; }
    }
}
