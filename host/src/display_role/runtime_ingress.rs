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
    old: Option<RolePorts>,
    _admission: tokio::sync::OwnedRwLockReadGuard<()>,
    fresh: Option<input::RoleControlLease>,
}

impl PendingIngress {
    async fn rollback(&self) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(3);
        let sysfs = Path::new("/sys/bus/usb/devices");
        let still_selected = || self.ticket.check_transport(&self.hardware, sysfs, deadline);
        // The retiring relay remains alive until the exact old pair is
        // restored or the old server/device can no longer be safely used.
        if still_selected().is_ok() {
            timeout_at(deadline, async {
                if let Some(old) = self.old {
                    let rows = adb_server::reverse_listing(&self.ticket.owner.alias, self.ticket.owner.transport_id)
                        .await?.context("ADB cannot describe the current role reverse pair")?;
                    let current = previous_role_ports(&rows).context("The staged role reverse pair is no longer identifiable")?
                        .context("The staged role reverse pair disappeared")?;
                    let staged = self.relay.ports();
                    ensure!(rollback_owns_pair(old, staged, current), "Another owner replaced a role forward");
                    if current != old {
                        rebind(&self.ticket, old, still_selected).await?;
                    }
                } else {
                    let ports = self.relay.ports();
                    adb_server::remove_role_reverse_if_ours(self.ticket.tracked.address(),
                        &self.ticket.owner.alias, self.ticket.owner.transport_id,
                        reverse_ports(ports.video, ports.control), still_selected).await?;
                }
                Ok::<_, anyhow::Error>(())
            }).await.context("Restoring the previous ADB pair timed out")??;
        }
        Ok(())
    }
}

fn rollback_owns_pair(old: RolePorts, staged: RolePorts, current: RolePorts) -> bool {
    (current.video == old.video || current.video == staged.video)
        && (current.control == old.control || current.control == staged.control)
}

pub(super) struct RestoreIngress(Option<PendingIngress>);

impl RestoreIngress {
    pub(super) fn check(&self, deadline: Instant) -> Result<()> {
        let pending = self.0.as_ref().context("Role ingress custody was released")?;
        pending.ticket.check_transport(&pending.hardware, Path::new("/sys/bus/usb/devices"), deadline)?;
        ensure!(pending.fresh.as_ref().is_some_and(|lease| pending.relay.owns_control(lease)),
            "The reopened role control owner changed");
        Ok(())
    }

    pub(super) fn publish(mut self) -> RoleRelay {
        self.0.take().expect("Only a prepared ingress can be published").relay
    }

    pub(super) async fn reject(mut self, error: anyhow::Error) -> anyhow::Error {
        let restored = self.0.as_ref().expect("Only a prepared ingress can be rejected").rollback().await;
        self.0.take();
        match restored {
            Ok(()) => error,
            Err(rollback) => error.context(format!("Could not restore the previous ADB pair: {rollback:#}")),
        }
    }
}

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

/// Cold reopen is authorized by the tablet's signed role checkpoint in the
/// owning actor, before this call creates a new scoped control connection.
#[allow(clippy::too_many_arguments)]
pub(super) async fn reopen(
    template: &ExtraSessionTemplate,
    authority: &Authority,
    selected: watch::Receiver<Option<Owner>>,
    tracked: adb_server::TrackedDevices,
    target: RoleTargets,
    credentials: RoleBackendCredentials,
    slot: &input::InputDeviceSlot,
    handoff: u64,
    deadline: Instant,
) -> Result<RestoreIngress> {
    ensure!(adb_server::managed_default(), "Display role ingress requires managed local ADB");
    ensure!(credentials.belongs_to(&authority.hardware) && handoff > 0 && handoff <= i64::MAX as u64,
        "The role ingress has no device-scoped reconnect credentials");
    let admission = timeout_at(deadline, template.admission.enter()).await
        .context("The role ingress was not admitted in time")?.context("The role ingress is paused")?;
    let prior_slot = slot.role_epoch();
    let ticket = Ticket::open(selected, tracked)?;
    ensure!(ticket.tracked.address() == adb_endpoint::DEFAULT_ADDRESS, "The role ingress lost managed ADB");
    let sysfs = Path::new("/sys/bus/usb/devices");
    let check = || ticket.check(authority, sysfs, deadline);
    check()?;

    let (relay, old) = timeout_at(deadline, async {
        let rows = adb_server::reverse_listing(&ticket.owner.alias, ticket.owner.transport_id).await?
            .context("ADB cannot describe the previous role forwards")?;
        let old = previous_role_ports(&rows)?;
        check()?;
        let video = bind_mirror_listener(template.video_port, template.input_port, template.slot_count).await?;
        let input = bind_mirror_listener(template.video_port, template.input_port, template.slot_count).await?;
        let relay = RoleRelay::start(DirectListeners { video, input }, target, template.shutdown_rx.clone()).await?;
        Ok::<_, anyhow::Error>((relay, old))
    }).await.context("Preparing the role ingress timed out")??;

    let mut pending = RestoreIngress(Some(PendingIngress { relay, ticket, hardware: authority.hardware.clone(),
        old, _admission: admission, fresh: None }));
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
        let command = format!("if [ \"$(getprop ro.serialno)\" = '{}' ]; then am broadcast --user {} -n {}/com.uscreen.MediaSessionReceiver -a com.uscreen.MEDIA_SESSION --es secret {} >/dev/null 2>&1; if am start --user {} -n {}/com.uscreen.MainActivity --es token {} --es control_token {} --el transport_handoff {handoff} >/dev/null 2>&1; then printf 'USCREEN_ROLE_REBOUND\\n'; fi; fi",
            authority.hardware, authority.android_user, authority.package, credentials.media,
            authority.android_user, authority.package, credentials.video, credentials.input);
        let response = adb_server::selected_shell(socket, &command, 128).await?;
        ensure!(response == REBOUND, "The selected tablet did not accept the reconnect intent");
        // Shell acknowledgement is not proof of the new application session.
        // The new connection must reach the routed control backend and claim
        // its authenticated role epoch before the ADB owner adopts this pair.
        let fresh = loop {
            transport_current()?;
            let next = if let Some(previous) = prior_slot.as_ref() {
                previous.replacement()
            } else {
                slot.role_epoch()
            };
            if let Some(next) = next.filter(|lease| staged.relay.owns_control(lease)) {
                break next;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        transport_current()?;
        listed(ticket, staged.relay.ports()).await?;
        ensure!(staged.relay.owns_control(&fresh), "The reopened role control session was replaced");
        transport_current()?;
        Ok::<_, anyhow::Error>(fresh)
    }).await.context("The role ingress did not reopen in time").and_then(|result| result);
    match result {
        Ok(fresh) => {
            pending.0.as_mut().unwrap().fresh = Some(fresh);
            Ok(pending)
        }
        Err(error) => Err(pending.reject(error).await),
    }
}

fn previous_role_ports(rows: &str) -> Result<Option<RolePorts>> {
    let port = |local: &str| -> Result<Option<u16>> {
        let mut entries = rows.lines().filter_map(|row| {
            let mut fields = row.split_whitespace().rev();
            let target = fields.next()?;
            (fields.next() == Some(local) && fields.next().is_some()).then_some(target)
        });
        let selected = entries.next();
        ensure!(entries.next().is_none(), "Ambiguous previous role forwarding");
        selected.map(|target| {
            let port = target.strip_prefix("tcp:").context("Non-TCP previous role forwarding")?.parse::<u16>()?;
            ensure!(port != 0, "Invalid role forwarding port");
            Ok(port)
        }).transpose()
    };
    match (port("tcp:8890")?, port("tcp:8891")?) {
        (None, None) => Ok(None),
        (Some(video), Some(control)) if video != control => Ok(Some(RolePorts { video, control })),
        _ => anyhow::bail!("The previous role forward pair is incomplete"),
    }
}

#[cfg(test)]
#[test]
fn rollback_only_reclaims_lanes_from_its_own_staging_attempt() {
    let old = RolePorts { video: 23400, control: 23401 };
    let staged = RolePorts { video: 23500, control: 23501 };
    assert!(rollback_owns_pair(old, staged, old));
    assert!(rollback_owns_pair(old, staged, staged));
    assert!(rollback_owns_pair(old, staged, RolePorts { video: staged.video, control: old.control }));
    assert!(!rollback_owns_pair(old, staged, RolePorts { video: staged.video, control: 23601 }));
}
