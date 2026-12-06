use super::*;
use super::super::{Choice, Request, tests::{authority, profile, BINDING, CHALLENGE, ID, KEY}};
use std::{fs, process::Command};

#[test]
fn removing_the_mirror_grant_revokes_the_persisted_role() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("config.toml");
    let hardware = authority().hardware;
    let mut cfg = profile();
    cfg.tablets.get_mut(&hardware).unwrap().mirror_source = Some("Pad200".into());
    fixture(authority(), &mut cfg, path.clone())?;
    cfg.tablets.get_mut(&hardware).unwrap().mirror_source = None;
    ConfigStore::lock(path.clone())?.publish(toml::to_string_pretty(&cfg)?.as_bytes())?;
    assert!(load(authority(), path)?.is_none(), "role authority must not outlive mirror permission");
    Ok(())
}

fn resolve(record: &PersistedRole, outcome: Outcome) -> Checkpoint {
    let request = Request { choice: Choice::parse(ID, "extended").unwrap(), base_revision: 0 };
    record.checkpoint.resolve(&request, outcome).unwrap()
}

#[test]
fn rollback_after_rename_restores_the_original_private_profile() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("config.toml");
    let record = fixture(authority(), &mut profile(), path.clone())?;
    let before = fs::read(&path)?;
    let next = resolve(&record, Outcome::Confirmed);
    let staged = RoleCommit::new(&record, &next, &|| Ok(())).stage(Some(2))?;
    assert_eq!(fs::read(&path)?, before);
    let mut calls = 0;
    let result = staged.commit_with(|directory| {
        calls += 1;
        if calls == 1 {
            assert_ne!(fs::read(&path)?, before, "the failed sync must follow the actual rename");
            Err(io::Error::other("fixture parent sync failure"))
        } else {
            directory.sync_all()
        }
    });
    assert!(result.unwrap_err().to_string().contains("previous profile restored"));
    assert_eq!(calls, 2);
    assert_eq!(fs::read(&path)?, before);
    assert_eq!(record.committed_role()?, (Role::Mirror, None));
    assert_eq!(load(authority(), path)?.unwrap().checkpoint, record.checkpoint);
    Ok(())
}

#[test]
fn failed_profile_restore_requires_reopen_of_the_same_authority() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("config.toml");
    let record = fixture(authority(), &mut profile(), path.clone())?;
    let next = resolve(&record, Outcome::Confirmed);
    let staged = RoleCommit::new(&record, &next, &|| Ok(())).stage(Some(2))?;
    let rollback = staged.rollback.path().to_owned();
    let result = staged.commit_with(|_| {
        fs::remove_file(&rollback)?;
        Err(io::Error::other("fixture parent sync failure"))
    });
    assert!(result.unwrap_err().to_string().contains("durability is uncertain"));
    assert!(record.committed_role().is_err());
    let reopened = load(authority(), path)?.unwrap();
    assert_eq!(reopened.checkpoint, next);
    assert_eq!(reopened.committed_role()?, (Role::Extended, Some(2)));
    Ok(())
}

#[test]
fn role_and_terminal_reopen_use_the_existing_profile_slot_and_key_identity() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("config.toml");
    let mut config = profile();
    config.tablets.entry("SIBLING".into()).or_default().display_slot = Some(3);
    let mut record = fixture(authority(), &mut config, path.clone())?;
    let before = fs::read(&path)?;
    let next = resolve(&record, Outcome::Confirmed);
    let writer = ConfigStore::lock(path.clone())?;
    assert!(RoleCommit::new(&record, &next, &|| Ok(())).stage(Some(2)).is_err());
    drop(writer);
    assert!(RoleCommit::new(&record, &next, &|| Ok(())).stage(Some(3)).is_err());
    assert_eq!(fs::read(&path)?, before);
    {
        let writer = ConfigStore::lock(path.clone())?;
        let mut edited = decode(&before)?;
        edited.tablets.get_mut(&record.authority.hardware).unwrap().display_slot = Some(4);
        writer.publish(toml::to_string_pretty(&edited)?.as_bytes())?;
    }
    let error = RoleCommit::new(&record, &next, &|| Ok(())).stage(Some(2)).err().unwrap();
    assert!(error.to_string().contains("preferred slot changed"));
    ConfigStore::lock(path.clone())?.publish(&before)?;

    let terminal = resolve(&record, Outcome::NoSlot);
    assert!(RoleCommit::new(&record, &terminal, &|| Ok(())).stage(Some(2)).is_err());
    RoleCommit::new(&record, &terminal, &|| Ok(())).stage(None)?.commit()?;
    assert!(record.committed_role().is_err(), "actor must consume the exact receipt");
    record.profile.adopt(&terminal)?;
    let saved = fs::read(&path)?;
    assert!(!saved.windows(KEY.len()).any(|bytes| bytes == KEY.as_bytes()));
    assert_eq!(decode(&saved)?.tablets["SIBLING"].display_slot, Some(3));
    let reopened = load(authority(), path.clone())?.unwrap();
    assert_eq!(reopened.committed_role()?, (Role::Mirror, None));
    assert_eq!(reopened.checkpoint, terminal);
    let command = reopened.authority.poll_command(CHALLENGE, &reopened.checkpoint);
    assert!(command.contains(&format!("1:mirror:no_slot:{ID}:extended")));
    assert!(RoleCommit::new(&reopened, &terminal, &|| Ok(())).stage(None).is_err());
    assert_eq!(fs::read(&path)?, saved);
    for (package, user, key) in [
        ("com.uscreen", 11, KEY), ("com.uscreen.other", 10, KEY), ("com.uscreen", 10, &"cd".repeat(32)),
    ] {
        let other = Authority::new(&reopened.authority.hardware, package, user, BINDING, key)?;
        assert!(load(other, path.clone()).is_err());
    }
    Ok(())
}

#[test]
fn process_exit_reopens_only_the_canonical_checkpoint_and_slot() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("config.toml");
    let record = fixture(authority(), &mut profile(), path.clone())?;
    let next = resolve(&record, Outcome::Confirmed);
    for (boundary, expected) in [("staged", &record.checkpoint), ("committed", &next)] {
        let status = Command::new(std::env::current_exe()?)
            .args(["--exact", "display_role::durable::tests::profile_crash_child"])
            .env("USCREEN_TEST_ROLE_CRASH_PROFILE", &path)
            .env("USCREEN_TEST_ROLE_CRASH_BOUNDARY", boundary)
            .status()?;
        assert_eq!(status.code(), Some(73), "private writer must exit without destructors");
        let reopened = load(authority(), path.clone())?.unwrap();
        assert_eq!(&reopened.checkpoint, expected);
        assert_eq!(reopened.committed_role()?.1, (boundary == "committed").then_some(2));
    }
    Ok(())
}

#[test]
fn profile_crash_child() -> Result<()> {
    let Some(path) = std::env::var_os("USCREEN_TEST_ROLE_CRASH_PROFILE") else { return Ok(()) };
    let record = load(authority(), path.into())?.unwrap();
    let next = resolve(&record, Outcome::Confirmed);
    let staged = RoleCommit::new(&record, &next, &|| Ok(())).stage(Some(2))?;
    if std::env::var("USCREEN_TEST_ROLE_CRASH_BOUNDARY")? == "committed" {
        staged.commit()?;
    }
    std::process::exit(73)
}
