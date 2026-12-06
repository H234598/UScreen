//! Commit and reopen the actor's role in the same profile that owns its slot.
use super::{Authority, Checkpoint, Outcome, PersistedRole, Role};
use crate::{config::FileConfig, config_store::ConfigStore};
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Mutex,
};
use tempfile::NamedTempFile;

const PROFILE_KEY: &str = "apk_role_record";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DiskRecord {
    package: String,
    android_user: u32,
    binding: String,
    // The enrollment supplies the existing key. It never enters the shared
    // GUI configuration or the TOML diagnostics.
    key_sha256: [u8; 32],
    checkpoint: String,
}

enum Publication {
    Idle,
    Published(Checkpoint, Option<u32>),
    Reopen,
}

pub(super) struct Profile {
    path: PathBuf,
    preferred_slot: Option<u32>,
    publication: Mutex<Publication>,
}

impl Profile {
    pub(super) fn ready(&self) -> Result<()> {
        let publication = self.publication.lock().map_err(|_| anyhow::anyhow!("Display role profile lock failed"))?;
        ensure!(matches!(*publication, Publication::Idle), "Reopen the durable display role before polling");
        Ok(())
    }

    pub(super) fn preferred_slot(&self) -> Option<u32> {
        self.preferred_slot
    }

    pub(super) fn adopt(&mut self, next: &Checkpoint) -> Result<()> {
        let publication = self.publication.get_mut().map_err(|_| anyhow::anyhow!("Display role profile lock failed"))?;
        let Publication::Published(checkpoint, slot) = publication else { bail!("The display role did not durably commit") };
        ensure!(checkpoint == next, "Reopen the unexpected durable display role revision");
        self.preferred_slot = *slot;
        *publication = Publication::Idle;
        Ok(())
    }
}

pub(super) fn read_private(path: &Path) -> Result<Vec<u8>> {
    let mut file = OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW).open(path)?;
    let metadata = file.metadata()?;
    // geteuid has no pointer or side effects.
    ensure!(metadata.is_file() && metadata.uid() == unsafe { libc::geteuid() } && metadata.mode() & 0o077 == 0,
        "The display role profile must be a private regular file");
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

pub(super) fn decode(bytes: &[u8]) -> Result<FileConfig> {
    toml::from_str(std::str::from_utf8(bytes)?).map_err(|_| anyhow::anyhow!("Cannot parse the display role profile"))
}

fn record_of(config: &FileConfig, authority: &Authority) -> Result<Option<(DiskRecord, Checkpoint, Option<u32>)>> {
    if !super::granted(config, &authority.hardware) {
        return Ok(None);
    }
    let profile = &config.tablets[&authority.hardware];
    let Some(value) = profile.extra.get(PROFILE_KEY) else { return Ok(None) };
    let record: DiskRecord = value.clone().try_into().map_err(|_| anyhow::anyhow!("Invalid display role record"))?;
    let fingerprint: [u8; 32] = Sha256::digest(authority.secret.as_bytes()).into();
    ensure!(record.package == authority.package && record.android_user == authority.android_user
        && record.binding == authority.binding && record.key_sha256 == fingerprint,
        "Display role enrollment changed");
    let checkpoint = Checkpoint::parse(&record.checkpoint)?;
    ensure!(checkpoint.effective != Role::Extended || profile.display_slot.is_some(),
        "The durable extended role has no display slot");
    Ok(Some((record, checkpoint, profile.display_slot)))
}

pub(super) fn has_record(config: &FileConfig, hardware: &str) -> bool {
    config.tablets.get(hardware).is_some_and(|tablet| tablet.extra.contains_key(PROFILE_KEY))
}

pub(super) fn check_enrollment(config: &FileConfig, authority: &Authority) -> Result<()> {
    ensure!(super::granted(config, &authority.hardware), "The display role grant is disabled");
    if has_record(config, &authority.hardware) {
        record_of(config, authority)?.context("The existing display role enrollment does not match")?;
    }
    Ok(())
}

pub(super) fn verify_grant(record: &PersistedRole) -> Result<()> {
    let cfg = decode(&read_private(&record.profile.path)?)?;
    record_of(&cfg, &record.authority)?.context("The display role grant was revoked")?;
    Ok(())
}

pub(super) fn record_enrollment(config: &mut FileConfig, authority: &Authority, checkpoint: Checkpoint) -> Result<bool> {
    check_enrollment(config, authority)?;
    if has_record(config, &authority.hardware) {
        return Ok(false); // Idempotent USB recovery never resets an active checkpoint.
    }
    let tablet = config.tablets.get_mut(&authority.hardware).context("The enrolled tablet profile disappeared")?;
    tablet.extra.insert(PROFILE_KEY.into(), toml::Value::try_from(DiskRecord {
        package: authority.package.clone(),
        android_user: authority.android_user,
        binding: authority.binding.clone(),
        key_sha256: Sha256::digest(authority.secret.as_bytes()).into(),
        checkpoint: checkpoint.wire(),
    })?);
    Ok(true)
}

pub(super) fn load(authority: Authority, path: PathBuf) -> Result<Option<PersistedRole>> {
    let _store = ConfigStore::lock(path.clone()).context("Lock display role profile")?;
    let bytes = match read_private(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.downcast_ref::<io::Error>().is_some_and(|e| e.kind() == io::ErrorKind::NotFound) => return Ok(None),
        Err(error) => return Err(error),
    };
    let Some((_, checkpoint, preferred_slot)) = record_of(&decode(&bytes)?, &authority)? else { return Ok(None) };
    // After an interrupted publication, make the recovered name durable
    // before allowing it to drive slot selection or sign another poll.
    File::open(path.parent().context("Display role has no profile directory")?)?.sync_all()?;
    Ok(Some(PersistedRole { authority, checkpoint, profile: Profile { path, preferred_slot, publication: Mutex::new(Publication::Idle) } }))
}

pub(crate) struct RoleCommit<'a> {
    record: &'a PersistedRole,
    next: &'a Checkpoint,
    current: &'a dyn Fn() -> Result<()>,
}

impl<'a> RoleCommit<'a> {
    pub(super) fn new(record: &'a PersistedRole, next: &'a Checkpoint, current: &'a dyn Fn() -> Result<()>) -> Self {
        Self { record, next, current }
    }

    pub(crate) fn checkpoint(&self) -> &Checkpoint {
        self.next
    }

    pub(crate) fn active_slot(&self) -> Option<u32> {
        self.record.active_slot()
    }

    /// Stage the config file and its rollback while holding the existing writer
    /// lock, before the actor takes the X11 grab or publishes the relay pair.
    pub(crate) fn stage(self, slot: Option<u32>) -> Result<PreparedRoleCommit<'a>> {
        (self.current)()?;
        self.record.profile.ready()?;
        let before = &self.record.checkpoint;
        let terminal = self.next.terminal.as_ref().context("A display role commit requires a terminal result")?;
        ensure!(self.next.revision == before.revision + 1, "Invalid durable display role revision");
        ensure!(slot.is_some() == (self.next.effective == Role::Extended), "Display role and assigned slot disagree");
        if terminal.0 != Outcome::Confirmed {
            ensure!(self.next.effective == before.effective && slot == self.active_slot(),
                "A failed display role choice cannot change the active slot or role");
        }

        let path = &self.record.profile.path;
        let store = ConfigStore::try_lock(path.clone()).context("Lock display role profile")?;
        let old = read_private(path)?;
        let mut config = decode(&old)?;
        let (mut role, checkpoint, old_preference) = record_of(&config, &self.record.authority)?
            .context("The display role profile is no longer enrolled")?;
        ensure!(&checkpoint == before && old_preference == self.record.profile.preferred_slot(),
            "The durable display role or preferred slot changed");
        let hardware = &self.record.authority.hardware;
        if let Some(slot) = slot {
            ensure!(!config.tablets.iter().any(|(id, tablet)| id != hardware && tablet.display_slot == Some(slot)),
                "The display slot is reserved by another tablet profile");
        }
        let tablet = config.tablets.get_mut(hardware).context("The tablet profile disappeared")?;
        if slot.is_some() {
            tablet.display_slot = slot;
        }
        role.checkpoint = self.next.wire();
        tablet.extra.insert(PROFILE_KEY.into(), toml::Value::try_from(role)?);
        let next = toml::to_string_pretty(&config)?;
        let directory = File::open(path.parent().context("Display role has no profile directory")?)?;
        let prepared = store.stage(next.as_bytes())?;
        let rollback = store.stage(&old)?;
        (self.current)()?;
        let preferred_slot = slot.or(old_preference);
        Ok(PreparedRoleCommit { scope: self, _store: store, old, prepared, rollback, directory, preferred_slot })
    }
}

pub(crate) struct PreparedRoleCommit<'a> {
    scope: RoleCommit<'a>,
    _store: ConfigStore,
    old: Vec<u8>,
    prepared: NamedTempFile,
    rollback: NamedTempFile,
    directory: File,
    preferred_slot: Option<u32>,
}

impl PreparedRoleCommit<'_> {
    /// Pass this as the native CRTC finalizer, inside the relay's publish CAS.
    pub(crate) fn commit(self) -> Result<()> {
        self.commit_with(File::sync_all)
    }

    fn commit_with(self, mut sync_directory: impl FnMut(&File) -> io::Result<()>) -> Result<()> {
        let path = &self.scope.record.profile.path;
        let mut publication = self.scope.record.profile.publication.lock()
            .map_err(|_| anyhow::anyhow!("Display role profile lock failed"))?;
        ensure!(matches!(*publication, Publication::Idle), "Reopen the durable display role before committing");
        ensure!(read_private(path)? == self.old, "Display role profile was replaced while staging");
        (self.scope.current)()?;
        self.prepared.persist(path).map_err(|error| error.error).context("Replace display role profile")?;
        *publication = Publication::Reopen;
        if let Err(failure) = sync_directory(&self.directory) {
            let restored = self.rollback.persist(path).map_err(|error| error.error)
                .and_then(|_| sync_directory(&self.directory));
            if let Err(rollback) = restored {
                bail!("Display role profile durability is uncertain: {failure}; rollback failed: {rollback}");
            }
            *publication = Publication::Idle;
            return Err(failure).context("Display role profile sync failed; previous profile restored");
        }
        *publication = Publication::Published(self.scope.next.clone(), self.preferred_slot);
        Ok(())
    }
}

#[cfg(test)]
pub(super) fn fixture(authority: Authority, config: &mut FileConfig, path: PathBuf) -> Result<PersistedRole> {
    let tablet = config.tablets.entry(authority.hardware.clone()).or_default();
    tablet.extra.insert(PROFILE_KEY.into(), toml::Value::try_from(DiskRecord {
        package: authority.package.clone(),
        android_user: authority.android_user,
        binding: authority.binding.clone(),
        key_sha256: Sha256::digest(authority.secret.as_bytes()).into(),
        checkpoint: Checkpoint::initial(Role::Mirror).wire(),
    })?);
    ConfigStore::lock(path.clone())?.publish(toml::to_string_pretty(config)?.as_bytes())?;
    load(authority, path)?.context("Fixture display role was not enrolled")
}

#[cfg(test)]
mod tests;
