//! Exclusive per-device routing state. The ADB monitor supplies the
//! selected transport and the host's already authorized mirror source.
use super::{Owner, PersistedRole, Role, durable, enrollment, native, poll, runtime_ingress};
use crate::{ExtraSession, ExtraSessionTemplate, MirrorControl, adb_server, config, input,
    role_relay::{RolePorts, RoleRelay, RoleTargets}, stream::ReadyRoleVideo};
use anyhow::{Context, Result, ensure};
use tokio::{sync::watch, time::Instant};

pub(super) struct RuntimeRole {
    record: PersistedRole,
    // Drop the transport ingress before its current backend.
    relay: Option<RoleRelay>,
    extended: Option<ExtraSession>,
    renderer: Option<ReadyRoleVideo>,
}

pub(super) struct RouteTick<'a> {
    pub(super) template: &'a ExtraSessionTemplate,
    pub(super) mirror: &'a MirrorControl,
    pub(super) selected: watch::Receiver<Option<Owner>>,
    pub(super) tracked: adb_server::TrackedDevices,
    pub(super) alias: &'a str,
    pub(super) free_slot: Option<u32>,
    pub(super) mirror_target: Option<&'a RoleTargets>,
    pub(super) verify_destination: &'a (dyn Fn(Role) -> Result<()> + Sync),
}

impl RuntimeRole {
    pub(super) fn load(hardware: &str, package: &str, cfg: &config::FileConfig) -> Result<Option<Self>> {
        if !super::granted(cfg, hardware) {
            return Ok(None);
        }
        let path = config::config_path();
        let Some(authority) = enrollment::load_key(&path, hardware, package)? else { return Ok(None) };
        let Some(record) = PersistedRole::load_config(authority)? else { return Ok(None) };
        Ok(Some(Self { record, relay: None, extended: None, renderer: None }))
    }

    pub(super) fn committed(&self) -> Result<(Role, Option<u32>)> {
        self.record.committed_role()
    }

    pub(super) fn has_ingress(&self) -> bool {
        self.relay.is_some()
    }

    pub(super) fn extended(&self) -> Option<&ExtraSession> {
        self.extended.as_ref()
    }

    /// Begin from the durable role, including after daemon reopen. Only
    /// adopt a legacy connection when its route and credentials match the
    /// same role backend. No ADB request is exposed before this succeeds.
    pub(super) async fn attach(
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
    pub(super) async fn step(&mut self, tick: RouteTick<'_>, deadline: Instant) -> Result<()> {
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
    pub(super) async fn withdraw(mut self) {
        if let Some(relay) = self.relay.take() { relay.stop().await; }
        self.renderer.take();
        if let Some(session) = self.extended.take() { session.stop().await; }
    }
}
