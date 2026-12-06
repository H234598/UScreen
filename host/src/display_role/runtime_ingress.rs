//! Move an already authenticated device to its stable pair once. Subsequent
//! mode changes are host-local RoleRelay publications, not ADB handoffs.
use super::{Authority, Owner, Ticket};
use crate::{DirectListeners, ExtraSessionTemplate, RoleBackendCredentials, adb_endpoint, adb_server,
    bind_mirror_listener, input, reverse_ports, reverse_present, role_relay::{RolePorts, RoleRelay, RoleTargets}};
use anyhow::{Context, Result, ensure};
use std::{path::Path, time::Duration};
use tokio::{sync::watch, time::{Instant, timeout_at}};

const REBOUND: &[u8] = b"USCREEN_ROLE_REBOUND\n";

struct PendingIngress {
    relay: RoleRelay,
    ticket: Ticket,
    hardware: String,
    old: RolePorts,
    _admission: tokio::sync::OwnedRwLockReadGuard<()>,
}

impl PendingIngress {
    async fn rollback(&self) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(3);
        let sysfs = Path::new("/sys/bus/usb/devices");
        let still_selected = || self.ticket.check_transport(&self.hardware, sysfs, deadline);
        // The retiring relay remains alive until the exact old pair is
        // restored or the old server/device can no longer be safely used.
        if still_selected().is_ok() {
            timeout_at(deadline, rebind(&self.ticket, self.old, still_selected)).await
                .context("Restoring the previous ADB pair timed out")??;
        }
        Ok(())
    }
}

struct RestoreIngress(Option<PendingIngress>);

impl Drop for RestoreIngress {
    fn drop(&mut self) {
        // Cancellation after a reverse write must not merely close the new
        // listener. Retain the same fence and both generations while restoring.
        if let Some(pending) = self.0.take() {
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move {
                    if let Err(error) = pending.rollback().await {
                        tracing::warn!("Could not restore a cancelled role ingress: {error:#}");
                    }
                });
            }
        }
    }
}

async fn listed(ticket: &Ticket, expected: RolePorts) -> Result<()> {
    let rows = adb_server::reverse_listing(&ticket.owner.alias, ticket.owner.transport_id).await?
        .context("ADB lacks the role reverse listing selector")?;
    ensure!(reverse_present(&rows, expected.video, expected.control), "The selected tablet's role forwards do not match");
    Ok(())
}

async fn rebind(ticket: &Ticket, ports: RolePorts, check: impl FnOnce() -> Result<()>) -> Result<()> {
    let changed = adb_server::rebind_reverse_pair_fenced(
        ticket.tracked.address(), &ticket.owner.alias, ticket.owner.transport_id,
        reverse_ports(ports.video, ports.control), check,
    ).await?;
    ensure!(changed, "ADB lacks the role reverse selector");
    listed(ticket, ports).await
}

pub(super) async fn attach(
    template: &ExtraSessionTemplate,
    authority: &Authority,
    selected: watch::Receiver<Option<Owner>>,
    tracked: adb_server::TrackedDevices,
    control: input::RoleControlLease,
    old: RolePorts,
    target: RoleTargets,
    credentials: RoleBackendCredentials,
    handoff: u64,
    deadline: Instant,
) -> Result<RoleRelay> {
    ensure!(adb_server::managed_default(), "Display role ingress requires managed local ADB");
    ensure!(credentials.belongs_to(&authority.hardware) && handoff > 0 && handoff <= i64::MAX as u64,
        "The role ingress has no device-scoped reconnect credentials");
    let admission = timeout_at(deadline, template.admission.enter()).await
        .context("The role ingress was not admitted in time")?.context("The role ingress is paused")?;
    let mut ticket = Ticket::open(selected, tracked)?;
    ticket.control = Some(control);
    ensure!(ticket.tracked.address() == adb_endpoint::DEFAULT_ADDRESS, "The role ingress lost managed ADB");
    let sysfs = Path::new("/sys/bus/usb/devices");
    let check = || ticket.check(authority, sysfs, deadline);
    check()?;

    let relay = timeout_at(deadline, async {
        listed(&ticket, old).await?;
        check()?;
        let video = bind_mirror_listener(template.video_port, template.input_port, template.slot_count).await?;
        let input = bind_mirror_listener(template.video_port, template.input_port, template.slot_count).await?;
        RoleRelay::start(DirectListeners { video, input }, target, template.shutdown_rx.clone()).await
    }).await.context("Preparing the role ingress timed out")??;

    let mut pending = RestoreIngress(Some(PendingIngress { relay, ticket, hardware: authority.hardware.clone(),
        old, _admission: admission }));
    let staged = pending.0.as_ref().unwrap();
    let ticket = &staged.ticket;
    let check = || ticket.check(authority, sysfs, deadline);
    let transport_current = || ticket.check_transport(&authority.hardware, sysfs, deadline);
    let result = timeout_at(deadline, async {
        rebind(ticket, staged.relay.ports(), check).await?;
        let socket = adb_server::select_transport(ticket.tracked.address(),
            &ticket.owner.alias, ticket.owner.transport_id).await?
            .context("ADB cannot select the role ingress owner")?;
        check()?;
        // The current credential authorizes onNewIntent to reconnect existing
        // sockets. Same Activity and keys, no force-stop or argv disclosure.
        let command = format!("if [ \"$(getprop ro.serialno)\" = '{}' ] && am start --user {} -n {}/com.uscreen.MainActivity --es token {} --es control_token {} --el transport_handoff {handoff} >/dev/null 2>&1; then printf 'USCREEN_ROLE_REBOUND\\n'; fi",
            authority.hardware, authority.android_user, authority.package, credentials.video, credentials.input);
        let response = adb_server::selected_shell(socket, &command, 128).await?;
        ensure!(response == REBOUND, "The selected tablet did not accept the reconnect intent");
        // Shell acknowledgement is not proof of the new application session.
        // The new connection must reach the routed control backend and claim
        // its authenticated role epoch before the ADB owner adopts this pair.
        let previous = ticket.control.as_ref().context("No previous authorized control session")?;
        let fresh = loop {
            transport_current()?;
            if staged.relay.control_admissions() > 0 {
                if let Some(next) = previous.replacement() { break next; }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        transport_current()?;
        listed(ticket, staged.relay.ports()).await?;
        ensure!(fresh.current(), "The reopened role control session was replaced");
        transport_current()
    }).await.context("The role ingress did not reopen in time").and_then(|result| result);
    if let Err(error) = result {
        let restored = pending.0.as_ref().unwrap().rollback().await;
        let _ = pending.0.take();
        if let Err(rollback) = restored {
            return Err(error.context(format!("Could not restore the previous ADB pair: {rollback:#}")));
        }
        return Err(error);
    }
    Ok(pending.0.take().unwrap().relay)
}
