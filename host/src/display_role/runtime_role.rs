//! Exclusive per-device routing state. The ADB monitor supplies the
//! selected transport and the host's already authorized mirror source.
use super::{Owner, PersistedRole, Role, durable, enrollment, native, poll, runtime_ingress};
use crate::{DirectListeners, ExtraSession, ExtraSessionTemplate, MirrorControl, adb_server, config, input,
    role_relay::{RolePorts, RoleRelay, RoleTargets}, stream::ReadyRoleVideo};
use anyhow::{Context, Result, ensure};
use tokio::{sync::watch, time::Instant};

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

    /// Reopen an already committed extended slot without sharing the direct
    /// daemon token. The monitor must reserve the persisted slot first.
    pub(crate) async fn reopen_extended(&self, tick: &RouteTick<'_>) -> Result<ExtraSession> {
        durable::verify_grant(&self.record)?;
        let (role, Some(slot)) = self.committed()? else { anyhow::bail!("No committed extended role slot") };
        ensure!(role == Role::Extended && tick.free_slot == Some(slot) && self.extended.is_none()
            && self.relay.is_none(), "The reserved slot does not match the committed extended role");
        let template = tick.template;
        let guard = template.admission.enter().await.context("The role reopen was paused")?;
        (tick.verify_destination)(Role::Extended)?;
        let prepared = crate::prepare_extra_session(template, slot, &self.record.authority.hardware, None)
            .context("The committed extended slot is no longer available")?;
        crate::apply_tablet_profile(tick.alias, &self.record.authority.hardware, &prepared.settings, &template.cli_rates);
        let listeners = DirectListeners::bind(template.video_port + 2 * slot as u16,
            template.input_port + 2 * slot as u16).await?;
        prepared.start_with_role_listeners(listeners, tick.mirror.role_credentials(&self.record.authority.hardware), &guard)
    }

    /// Begin from the durable role, including after daemon reopen. Only
    /// adopt a legacy connection when its route and credentials match the
    /// same role backend. No ADB request is exposed before this succeeds.
    pub(crate) async fn attach(
        &mut self, tick: &RouteTick<'_>, session: Option<ExtraSession>,
        legacy_forward: RolePorts, handoff: u64, deadline: Instant,
    ) -> Result<()> {
        ensure!(self.relay.is_none() && self.extended.is_none(), "This tablet's role relay is already owned");
        durable::verify_grant(&self.record)?;
        let role = self.record.committed_role()?;
        (tick.verify_destination)(role.0)?;
        let (target, control) = match (role, session.as_ref()) {
            ((Role::Mirror, None), None) => (
                tick.mirror_target.context("No verified mirror destination for role ingress")?.clone(),
                tick.mirror.device_slot.role_epoch(),
            ),
            ((Role::Extended, Some(slot)), Some(session)) if session.instance == slot
                && session.hardware == self.record.authority.hardware => (
                session.role_backend.as_ref().context("Role reopen needs device-scoped direct listeners")?.targets.clone(),
                tick.template.input_slots.get(slot as usize).and_then(input::InputDeviceSlot::role_epoch),
            ),
            _ => anyhow::bail!("The live route does not match the durable display role and slot"),
        };
        let control = control.context("The durable role has no current authorized control owner")?;
        let relay = runtime_ingress::attach(tick.template, &self.record.authority, tick.selected.clone(),
            tick.tracked.clone(), control, legacy_forward, target,
            tick.mirror.role_credentials(&self.record.authority.hardware), handoff, deadline).await?;
        // The helper checked the replacement control epoch and exact native
        // ADB pair. No force-stop or assumed role acknowledgement is needed.
        self.extended = session;
        self.relay = Some(relay);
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
        let Some(control) = control else { return Ok(()) };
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
        if let Some(relay) = self.relay.take() { relay.stop().await; }
        self.renderer.take();
        if let Some(session) = self.extended.take() { session.stop().await; }
    }
}
