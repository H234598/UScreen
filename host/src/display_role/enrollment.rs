//! Owner-approved provisioning. The raw Role key remains outside config.toml.
use super::{Authority, Checkpoint, Role, Ticket, completed_broadcast, lower_hex};
use crate::{adb_endpoint, adb_server, config, config_store::ConfigStore, runtime};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{fs::{self, DirBuilder, File, OpenOptions}, io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt}, path::{Path, PathBuf},
    time::Duration};
use tokio::{sync::watch, time::{Instant, timeout_at}};

const PROVISION: &str = "com.uscreen.DISPLAY_ROLE_PROVISION_V2";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Key {
    package: String,
    android_user: u32,
    binding: String,
    secret: String,
}

impl Key {
    fn authority(&self, hardware: &str) -> Result<Authority> {
        Authority::new(hardware, &self.package, self.android_user, &self.binding, &self.secret)
    }
}

fn key_path(profile: &Path, hardware: &str) -> Result<PathBuf> {
    ensure!(super::valid_hardware(hardware), "Invalid display role hardware identity");
    let dir = profile.parent().context("Role profile has no directory")?.join("role-keys");
    Ok(dir.join(format!("{hardware}.json")))
}

fn private_dir(path: &Path) -> Result<()> {
    match DirBuilder::new().mode(0o700).create(path) {
        Ok(()) => File::open(path.parent().context("Missing role key directory parent")?)?.sync_all()?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error).context("Create role key directory"),
    }
    let meta = fs::symlink_metadata(path)?;
    ensure!(meta.is_dir() && meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o077 == 0,
        "The role key directory must be private");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn role_key_survives_retry_and_never_appears_in_shared_profile() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let config_path = directory.path().join("config.toml");
        let location = key_path(&config_path, "Tablet_123")?;
        let mut cfg = config::FileConfig { require_token: true, ..Default::default() };
        let tablet = cfg.tablets.entry("Tablet_123".into()).or_default();
        tablet.apk_role_managed = Some(true);
        tablet.mirror_source = Some("Pad200".into());
        let key = prepare_key(&location, "Tablet_123", "com.uscreen", 0)?;
        assert_eq!(fs::metadata(&location)?.permissions().mode() & 0o777, 0o600);
        assert_eq!(fs::metadata(location.parent().unwrap())?.permissions().mode() & 0o777, 0o700);
        let retry = prepare_key(&location, "Tablet_123", "com.uscreen", 0)?;
        assert_eq!(retry.binding, key.binding);
        assert_eq!(retry.secret, key.secret);
        assert!(prepare_key(&location, "Tablet_123", "com.uscreen", 10).is_err());
        assert!(load_key(&config_path, "Tablet_123", "com.other").is_err());
        assert!(key_path(&config_path, "../tablet").is_err());
        assert!(super::super::durable::record_enrollment(&mut cfg, &key, Checkpoint::initial(Role::Mirror))?);
        let encoded = toml::to_string_pretty(&cfg)?;
        assert!(!encoded.contains(&key.secret));
        let store = ConfigStore::lock(config_path.clone())?;
        store.publish(encoded.as_bytes())?;
        drop(store);
        let reopened = super::super::durable::load(
            load_key(&config_path, "Tablet_123", "com.uscreen")?.unwrap(), config_path)?;
        assert_eq!(reopened.unwrap().committed_role()?, (Role::Mirror, None));
        fs::set_permissions(&location, fs::Permissions::from_mode(0o644))?;
        assert!(read_key(&location).is_err(), "do not consume a shared key");
        Ok(())
    }

    #[test]
    fn role_provisioning_acknowledgement_is_bound_to_the_key_and_challenge() -> Result<()> {
        let binding = "1".repeat(32);
        let challenge = "2".repeat(32);
        let key = Authority::new("USBtablet", "com.uscreen", 0, &binding, &"3".repeat(64))?;
        let digest = "5ed671ac82041a7fbd1898947f1563631e8ee6416d918cd5d271ac737b33addf";
        let reply = format!("Broadcast completed: result=1, data=\"USCREEN_ROLE_PROVISION_V2:{binding}:{challenge}:{digest}\"\n");
        verify_receipt(&key, &challenge, reply.as_bytes())?;
        assert!(verify_receipt(&key, &"a".repeat(32), reply.as_bytes()).is_err());
        let foreign = Authority::new("USBtablet", "com.uscreen", 0, &binding, &"d".repeat(64))?;
        assert!(verify_receipt(&foreign, &challenge, reply.as_bytes()).is_err());
        assert!(verify_receipt(&key, &challenge, b"Broadcast completed: result=0\n").is_err());
        Ok(())
    }

    #[test]
    fn sync_failure_after_enrollment_rename_restores_the_original_grant() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("config.toml");
        let old = b"# keep the previous profile bytes\nrequire_token = true\n[tablets.Tablet_123]\nmirror_source = \"Pad200\"\n";
        let store = ConfigStore::lock(path.clone())?;
        store.publish(old)?;
        let key = prepare_key(&key_path(&path, "Tablet_123")?, "Tablet_123", "com.uscreen", 0)?;
        let mut cfg = super::super::durable::decode(old)?;
        cfg.tablets.get_mut("Tablet_123").unwrap().apk_role_managed = Some(true);
        assert!(super::super::durable::record_enrollment(&mut cfg, &key, Checkpoint::initial(Role::Mirror))?);
        let next = toml::to_string_pretty(&cfg)?;

        let mut syncs = 0;
        let result = publish_enrollment(&store, &path, old, next.as_bytes(), || Ok(()), |dir| {
            syncs += 1;
            if syncs == 1 {
                assert_eq!(fs::read(&path)?, next.as_bytes(), "inject after the new profile is visible");
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
            assert_eq!(fs::read(&path)?, old, "restore before syncing the directory again");
            dir.sync_all()
        });
        assert!(result.is_err());
        assert_eq!(fs::read(&path)?, old, "a failed enrollment must not leave the new grant visible");
        assert_eq!(syncs, 2);
        drop(store);

        let retry = load_key(&path, "Tablet_123", "com.uscreen")?.context("The provisioned key was lost")?;
        assert_eq!(retry.binding, key.binding);
        assert_eq!(retry.secret, key.secret);
        assert!(super::super::durable::load(retry, path)?.is_none(), "the grant must also be inactive on reopen");
        Ok(())
    }
}

fn read_key(path: &Path) -> Result<Option<Key>> {
    let Some(parent) = path.parent() else { return Ok(None) };
    match fs::symlink_metadata(parent) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Ok(meta) => ensure!(meta.is_dir() && meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o077 == 0,
            "The role key directory must be private"),
        Err(error) => return Err(error).context("Inspect role key directory"),
    }
    let file = match OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW).open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("Open private role key"),
    };
    let meta = file.metadata()?;
    ensure!(meta.is_file() && meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o077 == 0, "The role key must be a private regular file");
    let mut bytes = Vec::new();
    file.take(4097).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= 4096, "The role key is oversized");
    serde_json::from_slice(&bytes).map(Some).map_err(|_| anyhow::anyhow!("Invalid private role key"))
}

fn prepare_key(path: &Path, hardware: &str, package: &str, android_user: u32) -> Result<Authority> {
    if let Some(key) = read_key(path)? {
        ensure!(key.package == package && key.android_user == android_user, "Role enrollment targets a different package or Android user");
        return key.authority(hardware);
    }
    let nonce = runtime::random_hex()?;
    let key = Key { package: package.into(), android_user, binding: nonce[..32].into(), secret: runtime::random_hex()? };
    let authority = key.authority(hardware)?;
    let parent = path.parent().context("Missing role key directory")?;
    private_dir(parent)?;
    let mut staged = tempfile::NamedTempFile::new_in(parent)?;
    serde_json::to_writer(&mut staged, &key).map_err(|_| anyhow::anyhow!("Encode private role key"))?;
    staged.flush()?;
    staged.as_file().sync_all()?;
    staged.persist_noclobber(path).map_err(|error| error.error).context("Publish private role key")?;
    File::open(parent)?.sync_all()?;
    Ok(authority)
}

pub(super) fn load_key(profile: &Path, hardware: &str, package: &str) -> Result<Option<Authority>> {
    let Some(key) = read_key(&key_path(profile, hardware)?)? else { return Ok(None) };
    ensure!(key.package == package, "Role enrollment belongs to a different package");
    Ok(Some(key.authority(hardware)?))
}

fn verify_receipt(authority: &Authority, challenge: &str, output: &[u8]) -> Result<()> {
    let reply = completed_broadcast(output)?.context("Android did not acknowledge role provisioning")?;
    let [prefix, binding, nonce, proof] = super::fields::<4>(reply)?;
    let expected = authority.proof("provisioned", &format!("{binding}:{nonce}"));
    ensure!(prefix == "USCREEN_ROLE_PROVISION_V2" && binding == authority.binding && nonce == challenge
        && lower_hex(proof, 64) && runtime::token_matches(&expected, proof), "Invalid Android role provisioning receipt");
    Ok(())
}

fn publish_enrollment(
    store: &ConfigStore, path: &Path, original: &[u8], next: &[u8],
    current: impl FnOnce() -> Result<()>, mut sync_directory: impl FnMut(&File) -> io::Result<()>,
) -> Result<()> {
    let directory = File::open(path.parent().context("Missing role profile directory")?)?;
    let staged = store.stage(next)?;
    // Keep the previous profile staged under the same writer lock until the
    // new directory entry is durable, as for ordinary role commits.
    let rollback = store.stage(original)?;
    ensure!(super::durable::read_private(path)? == original, "The role profile changed during enrollment");
    current()?;
    staged.persist(path).map_err(|error| error.error).context("Publish enrolled role profile")?;
    if let Err(failure) = sync_directory(&directory) {
        let restored = rollback.persist(path).map_err(|error| error.error)
            .and_then(|_| sync_directory(&directory));
        if let Err(rollback) = restored {
            anyhow::bail!("Role enrollment profile durability is uncertain: {failure}; rollback failed: {rollback}");
        }
        return Err(failure).context("Role enrollment profile sync failed; previous profile restored");
    }
    Ok(())
}

pub(crate) async fn enroll(hardware: &str, package: &str, android_user: u32) -> Result<()> {
    ensure!(adb_server::managed_default(), "Role enrollment requires managed local ADB");
    let path = config::config_path();
    let location = key_path(&path, hardware)?;
    let store = ConfigStore::try_lock(path.clone()).context("Lock display role profile for enrollment")?;
    let original = super::durable::read_private(&path)?;
    let mut cfg = super::durable::decode(&original)?;
    ensure!(cfg.require_token, "Display role enrollment requires host authentication");
    let profile = cfg.tablets.get_mut(hardware).filter(|profile| profile.mirror_source.is_some())
        .context("Display role enrollment requires an existing host mirror grant")?;
    // The local enrollment command is the explicit opt-in. Do not write it
    // until the physically selected tablet has authenticated the key receipt.
    let enabled = profile.apk_role_managed.replace(true) == Some(true);

    // No Wi-Fi alias or device-side serial alone is proof of physical USB.
    let mut events = adb_server::DeviceEvents::start();
    let generation = events.generation();
    let devices = crate::adb_devices(Some(&mut events)).await.context("Read USB tablets for role enrollment")?;
    let mut matching = devices.ready.iter().filter(|device| device.serial == hardware);
    let device = matching.next().context("The enrolled tablet is not connected over USB")?;
    ensure!(!devices.denied_usb.contains(hardware) && matching.next().is_none()
        && device.usb_path.is_some(), "Role enrollment requires one unambiguous USB transport");
    let owner = super::Owner::from_profile(&cfg, hardware, device, generation).context("Invalid role enrollment owner")?;
    let (_owner, selected) = watch::channel(Some(owner));
    let tracked = events.tracked();
    let deadline = Instant::now() + Duration::from_secs(5);
    let ticket = timeout_at(deadline, async {
        loop {
            if let Ok(ticket) = Ticket::open(selected.clone(), tracked.clone()) { return Ok(ticket); }
            ensure!(events.generation() == generation, "The ADB server changed during enrollment");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.context("No stable USB tracking subscription for role enrollment")??;
    if super::durable::has_record(&cfg, hardware) {
        ensure!(read_key(&location)?.is_some(), "The existing role key is missing");
    }
    let authority = prepare_key(&location, hardware, package, android_user)?;
    // Refuse to replace an existing role checkpoint or an unrelated key.
    super::durable::check_enrollment(&cfg, &authority)?;
    let sysfs = Path::new("/sys/bus/usb/devices");
    let challenge = runtime::random_hex()?;
    let challenge = &challenge[..32];
    ticket.check(&authority, sysfs, deadline)?;
    timeout_at(deadline, async {
        let socket = adb_server::select_transport(adb_endpoint::DEFAULT_ADDRESS, hardware, ticket.owner.transport_id)
            .await?.context("ADB lacks the role enrollment transport selector")?;
        ticket.check(&authority, sysfs, deadline)?;
        let component = format!("{}/{}", authority.package, super::COMPONENT);
        // The key appears on the already selected USB ADB socket only, never
        // in local adb argv, logs, the display session or shared TOML.
        let script = format!("if [ \"$(getprop ro.serialno)\" = '{}' ]; then am broadcast --user {} -n {component} -a {PROVISION} --es binding_id {} --es challenge {challenge} --es secret {}; fi",
            authority.hardware, authority.android_user, authority.binding, authority.secret);
        let reply = adb_server::selected_shell(socket, &script, super::MAX_REPLY).await?;
        verify_receipt(&authority, challenge, &reply)?;
        ticket.check(&authority, sysfs, deadline)
    }).await.context("Role provisioning did not finish on the selected USB tablet")??;

    ensure!(super::durable::read_private(&path)? == original, "The role profile changed during enrollment");
    let recorded = super::durable::record_enrollment(&mut cfg, &authority, Checkpoint::initial(Role::Mirror))?;
    if recorded || !enabled {
        publish_enrollment(&store, &path, &original, toml::to_string_pretty(&cfg)?.as_bytes(),
            || ticket.check(&authority, sysfs, deadline), File::sync_all)?;
    }
    Ok(())
}
