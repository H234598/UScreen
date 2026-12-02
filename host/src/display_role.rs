//! ADB/DUMP v2 for host-provisioned mirror hardware. The ADB actor will own
//! key/checkpoint persistence and layout commits, after testing both roles.
use super::{adb_server, config, is_fake_serial, is_network_serial, ready_adb_device,
    runtime, usb_slot_presence, AdbDevice};
use anyhow::{bail, ensure, Context, Result};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{path::Path, process::Stdio};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::watch,
    time::{timeout_at, Instant},
};

const DOMAIN: &str = "uscreen-role-dump-v2";
const COMPONENT: &str = "com.uscreen.MediaSessionReceiver";
const PROVISION: &str = "com.uscreen.DISPLAY_ROLE_PROVISION_V2";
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
    Provisioned,
    Acknowledged,
    Current(Request),
    Stale(Request),
}

#[derive(Clone, Copy)]
pub(super) enum Operation<'a> {
    Provision,
    Poll(&'a Checkpoint),
}

/// Durable per-hardware, package and Android-user credentials from the host
/// owner. Never derive Debug or pass the role key in the local process argv.
pub(super) struct Authority {
    hardware: String,
    package: String,
    android_user: u32,
    binding: String,
    secret: String,
}

impl Authority {
    pub(super) fn new(hardware: &str, package: &str, android_user: u32, binding: &str, secret: &str) -> Result<Self> {
        ensure!(!hardware.is_empty() && hardware.len() <= 128
            && hardware.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
            && !is_fake_serial(hardware), "Invalid display role hardware identity");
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

    fn command(&self, challenge: &str, operation: Operation<'_>) -> String {
        let component = format!("{}/{COMPONENT}", self.package);
        let arguments = match operation {
            Operation::Provision => format!("-a {PROVISION} --es secret {}", self.secret),
            Operation::Poll(checkpoint) => {
                let wire = checkpoint.wire();
                let proof = self.proof("checkpoint", &format!("{}:{challenge}:{wire}", self.binding));
                format!("-a {POLL} --es checkpoint {wire} --es proof {proof}")
            }
        };
        format!("am broadcast --user {} -n {component} {arguments} --es binding_id {} --es challenge {challenge}\nexit $?\n",
            self.android_user, self.binding)
    }

    fn reply(&self, challenge: &str, operation: Operation<'_>, output: &[u8]) -> Result<Reply> {
        let Some(wire) = completed_broadcast(output)? else { return Ok(Reply::NoAcknowledgement) };
        let (body, proof) = wire.rsplit_once(':').context("Missing display role proof")?;
        let (prefix, transcript) = body.split_once(':').context("Missing display role transcript")?;
        let (expected, domain) = match operation {
            Operation::Provision => ("USCREEN_ROLE_PROVISION_V2", "provisioned"),
            Operation::Poll(_) => ("USCREEN_ROLE_POLL_V2", "request"),
        };
        ensure!(prefix == expected && lower_hex(proof, 64)
            && runtime::token_matches(&self.proof(domain, transcript), proof), "Invalid display role proof");
        let Operation::Poll(checkpoint) = operation else {
            let [binding, nonce] = fields::<2>(transcript)?;
            ensure!(binding == self.binding && nonce == challenge, "Unbound display role provisioning reply");
            return Ok(Reply::Provisioned);
        };
        let [binding, nonce, accepted, id, desired, base] = fields::<6>(transcript)?;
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
        if !cfg.require_token || cfg.tablets.get(hardware)?.mirror_source.is_none()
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
    tracked: adb_server::TrackedDevices,
}

impl Ticket {
    fn open(mut selected: watch::Receiver<Option<Owner>>, tracked: adb_server::TrackedDevices) -> Result<Self> {
        let owner = selected.borrow_and_update().clone().context("No selected display role owner")?;
        Ok(Self { owner, selected, tracked })
    }

    fn check(&self, authority: &Authority, operation: Operation<'_>, sysfs: &Path, deadline: Instant) -> Result<()> {
        ensure!(Instant::now() < deadline, "Display role exchange expired");
        ensure!(authority.hardware == self.owner.hardware && self.selected.has_changed().ok() == Some(false)
            && self.tracked.matches(self.owner.generation, |rows| self.owner.matches_listing(rows)),
            "Display role owner changed");
        if let Some(path) = self.owner.usb_path.as_deref() {
            ensure!(usb_slot_presence::role_usb_present(sysfs, path, &authority.hardware),
                "Display role USB owner is not physically authorized");
        } else {
            ensure!(!matches!(operation, Operation::Provision), "Display role provisioning requires authorized USB");
        }
        Ok(())
    }
}

/// Use only the verified managed client. The codec is not activated from the
/// normal daemon until the role actor can commit and roll back both roles.
/// One mutable authority record per hardware keeps its exchanges serial.
pub(super) async fn execute(
    authority: &mut Authority, selected: watch::Receiver<Option<Owner>>,
    tracked: adb_server::TrackedDevices, operation: Operation<'_>, deadline: Instant,
) -> Result<Reply> {
    let ticket = Ticket::open(selected, tracked)?;
    let command = adb_server::verified_role_shell(ticket.owner.transport_id).context("No verified managed ADB client")?;
    let random = runtime::random_hex()?;
    exchange(command, &ticket, authority, operation, &random[..32], Path::new("/sys/bus/usb/devices"), deadline).await
}

async fn exchange(mut command: Command, ticket: &Ticket, authority: &Authority, operation: Operation<'_>,
    challenge: &str, sysfs: &Path, deadline: Instant) -> Result<Reply> {
    ensure!(lower_hex(challenge, 32), "Invalid display role challenge");
    ticket.check(authority, operation, sysfs, deadline)?;
    let mut child = command.stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).kill_on_drop(true).spawn()?;
    let mut stdin = child.stdin.take().expect("piped role shell input");
    let mut stdout = BufReader::new(child.stdout.take().expect("piped role shell output"));
    let result = timeout_at(deadline, async {
        let marker = format!("USCREEN_ROLE_OWNER_V2:{challenge}:");
        let mut identify = format!("printf '%s' '{marker}'; getprop ro.serialno\n");
        if matches!(operation, Operation::Provision) {
            identify.push_str("am get-current-user\n");
        }
        stdin.write_all(identify.as_bytes()).await?;
        let mut identity = String::new();
        (&mut stdout).take(256).read_line(&mut identity).await?;
        ensure!(matches!(identity.split_once('\n'), Some((line, "")) if
            line.strip_suffix('\r').unwrap_or(line) == format!("{marker}{}", authority.hardware)),
            "Selected ADB shell does not own this display role");
        if matches!(operation, Operation::Provision) {
            let mut user = String::new();
            (&mut stdout).take(32).read_line(&mut user).await?;
            ensure!(matches!(user.split_once('\n'), Some((line, "")) if
                line.strip_suffix('\r').unwrap_or(line) == authority.android_user.to_string()),
                "Selected Android user does not own this display role");
        }
        ticket.check(authority, operation, sysfs, deadline)?;
        // The key/MAC enters the proven shell on its stdin, never argv.
        stdin.write_all(authority.command(challenge, operation).as_bytes()).await?;
        drop(stdin);
        let mut output = Vec::new();
        stdout.take(MAX_REPLY as u64 + 1).read_to_end(&mut output).await?;
        ensure!(output.len() <= MAX_REPLY, "Oversize display role broadcast result");
        ensure!(child.wait().await?.success(), "Display role shell failed");
        let reply = authority.reply(challenge, operation, &output)?;
        ticket.check(authority, operation, sysfs, deadline)?;
        Ok(reply)
    }).await;
    if !matches!(&result, Ok(Ok(_))) {
        let _ = child.kill().await;
    }
    result.context("Display role shell deadline elapsed")?
}

#[cfg(test)]
mod tests;
