//! ADB/DUMP v2 for host-provisioned mirror hardware. The ADB actor will own
//! key/checkpoint persistence and layout commits, after testing both roles.
use super::{adb_endpoint, adb_server, config, input, is_fake_serial, is_network_serial, ready_adb_device,
    runtime, usb_slot_presence, AdbDevice};
use anyhow::{bail, ensure, Context, Result};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{net::SocketAddr, path::Path};
use tokio::{sync::watch, time::{timeout_at, Instant}};

mod durable;
mod enrollment;
mod native;
mod runtime_ingress;
pub(super) mod runtime_role;
pub(super) use durable::RoleCommit;
pub(super) use enrollment::enroll;

const DOMAIN: &str = "uscreen-role-dump-v2";
const COMPONENT: &str = "com.uscreen.MediaSessionReceiver";
const POLL: &str = "com.uscreen.DISPLAY_ROLE_POLL_V2";
const MAX_REPLY: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Role {
    Mirror,
    Extended,
}

impl Role {
    fn wire(self) -> &'static str {
        match self {
            Self::Mirror => "mirror",
            Self::Extended => "extended",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        match value {
            "mirror" => Ok(Self::Mirror),
            "extended" => Ok(Self::Extended),
            _ => bail!("Unknown display role"),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Outcome {
    Confirmed,
    NoSlot,
    Changed,
    Unavailable,
}

impl Outcome {
    fn wire(self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::NoSlot => "no_slot",
            Self::Changed => "changed",
            Self::Unavailable => "unavailable",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        match value {
            "confirmed" => Ok(Self::Confirmed), "no_slot" => Ok(Self::NoSlot),
            "changed" => Ok(Self::Changed), "unavailable" => Ok(Self::Unavailable),
            _ => bail!("Unknown display role outcome"),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Choice {
    id: String,
    role: Role,
}

impl Choice {
    fn parse(id: &str, role: &str) -> Result<Self> {
        ensure!(lower_hex(id, 32), "Invalid display role request ID");
        Ok(Self { id: id.into(), role: Role::parse(role)? })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Checkpoint {
    revision: u64,
    effective: Role,
    terminal: Option<(Outcome, Choice)>,
}

impl Checkpoint {
    pub(super) fn initial(effective: Role) -> Self {
        Self { revision: 0, effective, terminal: None }
    }

    pub(super) fn parse(wire: &str) -> Result<Self> {
        let [version, effective, outcome, id, desired] = fields::<5>(wire)?;
        let revision = revision(version)?;
        let effective = Role::parse(effective)?;
        if outcome == "capability" {
            ensure!((id, desired) == ("none", "none"), "Invalid display role capability checkpoint");
            return Ok(Self { revision, effective, terminal: None });
        }
        let outcome = Outcome::parse(outcome)?;
        let choice = Choice::parse(id, desired)?;
        ensure!(outcome != Outcome::Confirmed || choice.role == effective,
            "Invalid terminal display role checkpoint");
        Ok(Self { revision, effective, terminal: Some((outcome, choice)) })
    }

    /// The caller persists this checkpoint before offering it to Android.
    pub(super) fn resolve(&self, request: &Request, outcome: Outcome) -> Result<Self> {
        ensure!(request.base_revision <= self.revision
            && (request.base_revision == self.revision || outcome == Outcome::Changed),
            "A stale display role choice requires a changed result");
        ensure!(!self.answered(&request.choice), "Display role choice already answered");
        let revision = self.revision + 1;
        ensure!(revision <= i64::MAX as u64, "Display role revision exhausted");
        let effective = if outcome == Outcome::Confirmed { request.choice.role } else { self.effective };
        Ok(Self { revision, effective, terminal: Some((outcome, request.choice.clone())) })
    }

    pub(super) fn wire(&self) -> String {
        let (outcome, id, desired) = match &self.terminal {
            Some((outcome, choice)) => (outcome.wire(), choice.id.as_str(), choice.role.wire()),
            None => ("capability", "none", "none"),
        };
        format!("{}:{}:{outcome}:{id}:{desired}", self.revision, self.effective.wire())
    }

    fn answered(&self, choice: &Choice) -> bool {
        self.terminal.as_ref().is_some_and(|(_, answered)| answered.id == choice.id)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct Request {
    choice: Choice,
    base_revision: u64,
}

impl Request {
    pub(super) fn role(&self) -> Role {
        self.choice.role
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Reply {
    NoAcknowledgement,
    Acknowledged,
    Current(Request),
    Stale(Request),
}

/// Durable per-hardware, package and Android-user credentials from the host
/// owner. The poll never transmits this key.
pub(super) struct Authority {
    hardware: String,
    package: String,
    android_user: u32,
    binding: String,
    secret: String,
}

impl Authority {
    pub(super) fn new(hardware: &str, package: &str, android_user: u32, binding: &str, secret: &str) -> Result<Self> {
        ensure!(valid_hardware(hardware), "Invalid display role hardware identity");
        ensure!(package.len() <= 255 && package.contains('.') && package.split('.').all(|segment| {
            segment.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
                && segment.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        }), "Invalid display role Android package");
        ensure!(android_user <= i32::MAX as u32 && lower_hex(binding, 32) && lower_hex(secret, 64),
            "Invalid display role binding");
        Ok(Self { hardware: hardware.into(), package: package.into(), android_user,
            binding: binding.into(), secret: secret.into() })
    }

    fn proof(&self, domain: &str, fields: &str) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(self.secret.as_bytes()).expect("HMAC accepts any key length");
        mac.update(format!("{DOMAIN}:{domain}:{fields}").as_bytes());
        mac.finalize().into_bytes().iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn poll_command(&self, challenge: &str, checkpoint: &Checkpoint) -> String {
        self.poll_command_for(challenge, checkpoint, None)
    }

    fn poll_command_for(&self, challenge: &str, checkpoint: &Checkpoint, lease: Option<(&str, u64)>) -> String {
        let component = format!("{}/{COMPONENT}", self.package);
        let wire = checkpoint.wire();
        let (proof, lease_args) = match lease {
            Some((epoch, serial)) => (self.proof("checkpoint_lease", &format!("{}:{challenge}:{epoch}:{serial}:{wire}", self.binding)),
                format!(" --es role_epoch {epoch} --es poll_serial {serial}")),
            None => (self.proof("checkpoint", &format!("{}:{challenge}:{wire}", self.binding)), String::new()),
        };
        // The property guard and the broadcast run on the selected shell.
        // All interpolated values have bounded, shell-safe wire alphabets.
        format!("if [ \"$(getprop ro.serialno)\" = '{}' ]; then am broadcast --user {} \
            -n {component} -a {POLL} --es binding_id {} --es challenge {challenge} \
            --es checkpoint {wire} --es proof {proof}{lease_args}; fi",
            self.hardware, self.android_user, self.binding)
    }

    fn poll_reply(&self, challenge: &str, checkpoint: &Checkpoint, output: &[u8]) -> Result<Reply> {
        self.poll_reply_for(challenge, checkpoint, None, output)
    }

    fn poll_reply_for(&self, challenge: &str, checkpoint: &Checkpoint, lease: Option<(&str, u64)>, output: &[u8]) -> Result<Reply> {
        let Some(wire) = completed_broadcast(output)? else { return Ok(Reply::NoAcknowledgement) };
        let (body, proof) = wire.rsplit_once(':').context("Missing display role proof")?;
        let (prefix, transcript) = body.split_once(':').context("Missing display role transcript")?;
        let [binding, nonce, accepted, id, desired, base] = fields::<6>(transcript)?;
        let expected = match lease {
            Some((epoch, serial)) => self.proof("request_lease", &format!("{binding}:{nonce}:{epoch}:{serial}:{accepted}:{id}:{desired}:{base}")),
            None => self.proof("request", transcript),
        };
        ensure!(prefix == "USCREEN_ROLE_POLL_V2" && lower_hex(proof, 64) && runtime::token_matches(&expected, proof),
            "Invalid display role proof");
        ensure!(binding == self.binding && nonce == challenge && revision(accepted)? == checkpoint.revision,
            "Unbound display role checkpoint reply");
        if (id, desired, base) == ("none", "none", "none") {
            return Ok(Reply::Acknowledged);
        }
        let request = Request { choice: Choice::parse(id, desired)?, base_revision: revision(base)? };
        ensure!(request.base_revision <= checkpoint.revision && !checkpoint.answered(&request.choice),
            "Inconsistent display role request");
        Ok(if request.base_revision == checkpoint.revision {
            Reply::Current(request)
        } else {
            Reply::Stale(request)
        })
    }
}

fn valid_hardware(hardware: &str) -> bool {
    !hardware.is_empty() && hardware.len() <= 128
        && hardware.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
        && !is_fake_serial(hardware)
}

pub(super) fn granted(config: &config::FileConfig, hardware: &str) -> bool {
    config.require_token && config.tablets.get(hardware).is_some_and(|profile| {
        profile.apk_role_managed == Some(true) && profile.mirror_source.is_some()
    })
}

pub(super) fn permits_slot(config: &config::FileConfig, hardware: &str, slot: u32) -> bool {
    !config.tablets.iter().any(|(id, tablet)| id != hardware && tablet.display_slot == Some(slot))
}

fn fields<const N: usize>(wire: &str) -> Result<[&str; N]> {
    let mut fields = wire.split(':');
    let result = std::array::from_fn(|_| fields.next());
    ensure!(fields.next().is_none() && result.iter().all(Option::is_some), "Invalid display role field count");
    Ok(result.map(Option::unwrap))
}

fn lower_hex(value: &str, len: usize) -> bool {
    value.len() == len && value.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn revision(wire: &str) -> Result<u64> {
    let value = wire.parse::<u64>().context("Invalid display role revision")?;
    ensure!(value <= i64::MAX as u64 && value.to_string() == wire, "Noncanonical display role revision");
    Ok(value)
}

fn completed_broadcast(output: &[u8]) -> Result<Option<&str>> {
    ensure!(output.len() <= MAX_REPLY && output.ends_with(b"\n"), "Incomplete display role broadcast");
    let output = std::str::from_utf8(output).context("Invalid display role broadcast encoding")?;
    let output = output.strip_prefix("Broadcasting: ").map_or(output, |header| {
        header.split_once('\n').map_or("", |(_, result)| result)
    });
    let mut lines = output.lines();
    let line = lines.next().context("Missing display role broadcast result")?;
    ensure!(lines.next().is_none(), "Ambiguous display role broadcast result");
    if line == "Broadcast completed: result=0" {
        return Ok(None);
    }
    line.strip_prefix("Broadcast completed: result=1, data=\"")
        .and_then(|line| line.strip_suffix('"')).map(Some).context("Unexpected display role broadcast result")
}

/// Publication belongs to the selected-owner actor, not to the ADB listing
/// reader. That lets an unchanged ready alias lose custody during a handoff.
#[derive(Clone)]
pub(super) struct Owner {
    hardware: String,
    alias: String,
    transport_id: u64,
    generation: u64,
    usb_path: Option<String>,
}

impl Owner {
    pub(super) fn from_profile(cfg: &config::FileConfig, hardware: &str, device: &AdbDevice, generation: u64) -> Option<Self> {
        if !granted(cfg, hardware)
            || is_fake_serial(&device.serial) || is_fake_serial(hardware)
        {
            return None;
        }
        let usb_path = if is_network_serial(&device.serial) {
            if device.has_usb_path { return None }
            None
        } else {
            if device.serial != hardware { return None }
            Some(device.usb_path.clone()?)
        };
        Some(Self { hardware: hardware.into(), alias: device.serial.clone(),
            transport_id: device.transport_id.filter(|&id| id > 0)?, generation, usb_path })
    }

    fn matches_listing(&self, rows: &[u8]) -> bool {
        let Ok(rows) = std::str::from_utf8(rows) else { return false };
        if rows.lines().any(|row| usb_slot_presence::denied_usb_serial(row) == Some(self.alias.as_str())) {
            return false;
        }
        let mut candidates = rows.lines().filter_map(|row| Some((row, ready_adb_device(row)?)))
            .filter(|(_, device)| device.serial == self.alias || device.transport_id == Some(self.transport_id));
        candidates.next().is_some_and(|(row, device)| device.serial == self.alias
            && row.split_whitespace().filter(|field| field.starts_with("transport_id:")).count() == 1
            && device.transport_id == Some(self.transport_id) && device.usb_path == self.usb_path
            && device.has_usb_path == self.usb_path.is_some())
            && candidates.next().is_none()
    }
}

struct Ticket {
    owner: Owner,
    selected: watch::Receiver<Option<Owner>>,
    tracked: adb_server::TrackLease,
    control: Option<input::RoleControlLease>,
}

impl Ticket {
    fn open(mut selected: watch::Receiver<Option<Owner>>, tracked: adb_server::TrackedDevices) -> Result<Self> {
        let owner = selected.borrow_and_update().clone().context("No selected display role owner")?;
        let tracked = tracked.lease(owner.generation, |rows| owner.matches_listing(rows))
            .context("No current ADB track lease for display role owner")?;
        Ok(Self { owner, selected, tracked, control: None })
    }

    fn check(&self, authority: &Authority, sysfs: &Path, deadline: Instant) -> Result<()> {
        self.check_transport(&authority.hardware, sysfs, deadline)?;
        ensure!(self.control.as_ref().is_none_or(input::RoleControlLease::current),
            "Display role owner changed");
        Ok(())
    }

    fn check_transport(&self, hardware: &str, sysfs: &Path, deadline: Instant) -> Result<()> {
        ensure!(Instant::now() < deadline, "Display role exchange expired");
        ensure!(hardware == self.owner.hardware && self.selected.has_changed().ok() == Some(false)
            && self.tracked.current(),
            "Display role owner changed");
        if let Some(path) = self.owner.usb_path.as_deref() {
            ensure!(usb_slot_presence::role_usb_present(sysfs, path, hardware),
                "Display role USB owner is not physically authorized");
        }
        Ok(())
    }
}

/// Decoded from the actor's durable authority and checkpoint record. This
/// module neither provisions a key nor creates a fallback checkpoint.
pub(super) struct PersistedRole {
    authority: Authority,
    checkpoint: Checkpoint,
    profile: durable::Profile,
}

impl PersistedRole {
    #[allow(dead_code)] // The actor is still kept out of the running daemon.
    pub(super) fn load_config(authority: Authority) -> Result<Option<Self>> {
        durable::load(authority, config::config_path())
    }

    /// Reconcile this role and slot before admitting any listener on reopen.
    pub(super) fn committed_role(&self) -> Result<(Role, Option<u32>)> {
        self.profile.ready()?;
        Ok((self.checkpoint.effective, self.active_slot()))
    }

    fn active_slot(&self) -> Option<u32> {
        if self.checkpoint.effective == Role::Extended { self.profile.preferred_slot() } else { None }
    }
}

pub(super) struct PollReceipt<'a> {
    record: &'a mut PersistedRole,
    ticket: Ticket,
    reply: Reply,
    sysfs: &'a Path,
    deadline: Instant,
}

pub(super) enum Preparation<T> {
    Ready(T),
    NoSlot,
    Unavailable,
}

struct RoleTransition {
    pair: super::role_relay::PreparedPair,
    output: RoleDestination,
    _admission: tokio::sync::OwnedRwLockReadGuard<()>,
}

enum RoleDestination {
    Mirror(super::x11::role_output::PreparedRoleOutput),
    Extended {
        output: super::x11::role_output::PrimedRoleOutput,
        slot: u32,
        video: super::stream::ReadyRoleVideo,
    },
}

impl RoleCommit<'_> {
    /// Keep the admitted backend generation through durable commit and pair
    /// publication. The readiness check must not open another X connection.
    fn commit_route(
        self,
        relay: &mut super::role_relay::RoleRelay,
        prepared: RoleTransition,
        verify_backends: impl Fn() -> Result<()>,
    ) -> Result<Option<super::stream::ReadyRoleVideo>> {
        verify_backends()?;
        Ok(match prepared.output {
            RoleDestination::Mirror(output) => {
                ensure!(output.disables_output(), "The mirror role requires a prepared CRTC disable");
                let durable = self.stage(None)?;
                relay.publish_if_current(prepared.pair, || output.commit(|| {
                    verify_backends()?;
                    durable.commit()
                }))?;
                None
            }
            RoleDestination::Extended { output, slot, video } => {
                let port = prepared.pair.destination_video_port();
                ensure!(video.proves(port), "The staged role encoder no longer owns the selected video route");
                let durable = self.stage(Some(slot))?;
                relay.publish_if_current(prepared.pair, || output.commit(|| {
                    verify_backends()?;
                    ensure!(video.proves(port), "The staged role encoder no longer owns the selected video route");
                    durable.commit()
                }))?;
                // Keep the witness while the actor hands the active stream
                // to the tablet. Dropping the sole viewer at publication
                // would make VAAPI request a new encoder on the next join.
                Some(video)
            }
        })
    }
}

impl PollReceipt<'_> {
    #[cfg(test)]
    fn inspect(self, inspect: impl FnOnce(&Reply, &Checkpoint) -> Result<()>) -> Result<()> {
        self.ticket.check(&self.record.authority, self.sysfs, self.deadline)?;
        inspect(&self.reply, &self.record.checkpoint)
    }

    fn pending_role(&self) -> Result<Option<Role>> {
        self.ticket.check(&self.record.authority, self.sysfs, self.deadline)?;
        Ok(match (&self.ticket.control, &self.reply) {
            (Some(_), Reply::Current(request)) => Some(request.role()),
            _ => None,
        })
    }

    #[cfg(test)]
    pub(super) async fn apply<A, T>(self, actor: &mut A,
        prepare: impl AsyncFnOnce(&mut A, Role) -> Result<Preparation<T>>,
        commit: impl FnOnce(&mut A, Option<T>, RoleCommit<'_>) -> Result<()>) -> Result<bool> {
        let prepared = match self.pending_role()? {
            Some(role) => Some(timeout_at(self.deadline, prepare(actor, role)).await
                .context("Display role preparation expired")??),
            None => None,
        };
        self.resolve(prepared, |prepared, checkpoint| commit(actor, prepared, checkpoint)).await
    }

    /// Keep the authenticated request and its checkpoint borrow through the
    /// final owner check. Until then preparation holds tentative resources.
    async fn resolve<T>(self, prepared: Option<Preparation<T>>,
        commit: impl FnOnce(Option<T>, RoleCommit<'_>) -> Result<()>) -> Result<bool> {
        let record = self.record;
        let ticket = self.ticket;
        let deadline = self.deadline;
        let sysfs = self.sysfs;
        let reply = self.reply;
        ticket.check(&record.authority, sysfs, deadline)?;
        if ticket.control.is_none() {
            return Ok(false); // Legacy DUMP can synchronize status only.
        }
        let (request, prepared, outcome) = match &reply {
            Reply::Current(request) => {
                let prepared = prepared.context("The current display role request was not prepared")?;
                let (prepared, outcome) = match prepared {
                    Preparation::Ready(value) => (Some(value), Outcome::Confirmed),
                    Preparation::NoSlot => (None, Outcome::NoSlot),
                    Preparation::Unavailable => (None, Outcome::Unavailable),
                };
                (request, prepared, outcome)
            }
            Reply::Stale(request) => (request, None, Outcome::Changed),
            _ => return Ok(false),
        };
        let challenge = runtime::random_hex()?;
        let rechecked = exchange(ticket.tracked.address(), record, &ticket, &challenge[..32], sysfs, deadline).await?;
        ensure!(rechecked == reply, "Display role request changed during preparation");
        let next = record.checkpoint.resolve(request, outcome)?;
        let current = || ticket.check(&record.authority, sysfs, deadline);
        current()?;
        commit(prepared, RoleCommit::new(record, &next, &current))?;
        record.profile.adopt(&next)?;
        record.checkpoint = next;
        Ok(true)
    }
}

#[allow(dead_code)] // The role transaction is still kept out of the running daemon.
pub(super) async fn poll<'a>(
    record: &'a mut PersistedRole, selected: watch::Receiver<Option<Owner>>,
    tracked: adb_server::TrackedDevices, control: Option<input::RoleControlLease>, deadline: Instant,
) -> Result<PollReceipt<'a>> {
    ensure!(adb_server::managed_default(), "Display role poll requires managed local ADB");
    let random = runtime::random_hex()?;
    let mut ticket = Ticket::open(selected, tracked)?;
    ticket.control = control;
    poll_on(adb_endpoint::DEFAULT_ADDRESS, record, ticket, &random[..32],
        Path::new("/sys/bus/usb/devices"), deadline).await
}

async fn poll_on<'a>(
    address: SocketAddr, record: &'a mut PersistedRole, ticket: Ticket,
    challenge: &str, sysfs: &'a Path, deadline: Instant,
) -> Result<PollReceipt<'a>> {
    let reply = exchange(address, record, &ticket, challenge, sysfs, deadline).await?;
    Ok(PollReceipt { record, ticket, reply, sysfs, deadline })
}

async fn exchange(address: SocketAddr, record: &PersistedRole, ticket: &Ticket,
    challenge: &str, sysfs: &Path, deadline: Instant) -> Result<Reply> {
    ensure!(address.ip().is_loopback(), "Display role poll requires a local ADB endpoint");
    ensure!(address == ticket.tracked.address(), "Display role poll does not match the tracked ADB endpoint");
    ensure!(lower_hex(challenge, 32), "Invalid display role challenge");
    record.profile.ready()?;
    durable::verify_grant(record)?;
    let authority = &record.authority;
    ticket.check(authority, sysfs, deadline)?;
    timeout_at(deadline, async {
        let owner = &ticket.owner;
        let socket = adb_server::select_transport(address, &owner.alias, owner.transport_id)
            .await?.context("ADB lacks the display role transport selector")?;
        ticket.check(authority, sysfs, deadline)?;
        let lease = if let Some(control) = &ticket.control {
            Some((control.nonce(), control.next_poll_serial()?))
        } else {
            None
        };
        let script = authority.poll_command_for(challenge, &record.checkpoint, lease);
        let output = adb_server::selected_shell(socket, &script, MAX_REPLY).await?;
        let reply = authority.poll_reply_for(challenge, &record.checkpoint, lease, &output)?;
        ticket.check(authority, sysfs, deadline)?;
        Ok::<_, anyhow::Error>(reply)
    }).await.context("Display role shell deadline elapsed")?
}

#[cfg(test)]
mod tests;
