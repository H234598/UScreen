use super::*;
use std::{fs, time::Duration};

const KEY: &str = "abababababababababababababababababababababababababababababababab";
const BINDING: &str = "01010101010101010101010101010101";
const CHALLENGE: &str = "02020202020202020202020202020202";
const ID: &str = "03030303030303030303030303030303";
const USB: &str = "TABLET device usb:5-2.3 transport_id:17\n";
const NET: &str = "192.0.2.7:1234 device transport_id:18\n";
const HARDWARE: &str = "TABLET";

fn authority() -> Authority {
    Authority::new(HARDWARE, "com.uscreen", 10, BINDING, KEY).unwrap()
}

fn output(wire: &str) -> String {
    format!("Broadcasting: Intent {{}}\r\nBroadcast completed: result=1, data=\"{wire}\"\r\n")
}

fn signed_poll(authority: &Authority, transcript: &str) -> String {
    output(&format!("USCREEN_ROLE_POLL_V2:{transcript}:{}", authority.proof("request", transcript)))
}

#[test]
fn matches_all_five_pinned_android_vectors() {
    let owner = authority();
    let cap = Checkpoint::initial(Role::Mirror);
    let request = format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:0");
    let request_mac = "2ecca9e7b15ec5c0a3ec009713ecbea3990b6084124c53b3cf815b008f58679d";
    let reply = || output(&format!("USCREEN_ROLE_POLL_V2:{request}:{request_mac}"));
    let Reply::Current(choice) = owner.reply(CHALLENGE, Operation::Poll(&cap), reply().as_bytes()).unwrap()
        else { panic!("expected authenticated Android choice"); };
    assert_eq!(choice.role(), Role::Extended);
    assert_eq!(cap.wire(), "0:mirror:capability:none:none");
    assert!(owner.command(CHALLENGE, Operation::Poll(&cap)).contains(
        "--es proof 0a6bf9796465f3d8200e41df2262f650672d5e224003b16694a8a7b566106db7"));
    let committed = cap.resolve(&choice, Outcome::Confirmed).unwrap();
    assert!(owner.command(CHALLENGE, Operation::Poll(&committed)).contains(
        "--es proof d2b53446662a4251e97364f523a7e0bf011d4a245e90fe9652b60a4bcf8049a9"));
    let clear = output(&format!("USCREEN_ROLE_POLL_V2:{BINDING}:{CHALLENGE}:1:none:none:none:fd4ccc75289464538154dabb6afe38ed0802a467458d12d6621e1c52ecaf250b"));
    assert_eq!(owner.reply(CHALLENGE, Operation::Poll(&committed), clear.as_bytes()).unwrap(), Reply::Acknowledged);
    let bootstrap = output(&format!("USCREEN_ROLE_PROVISION_V2:{BINDING}:{CHALLENGE}:8b4090dfd406ef5de7bdf8133d17c638606567caf2f8753f9e8655a21abe605c"));
    assert_eq!(owner.reply(CHALLENGE, Operation::Provision, bootstrap.as_bytes()).unwrap(), Reply::Provisioned);
}

#[test]
fn strict_shell_result_and_proofs_reject_replays_and_confusion() {
    let owner = authority();
    let cap = Checkpoint::initial(Role::Mirror);
    let op = Operation::Poll(&cap);
    let current = format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:0");
    let reply = signed_poll(&owner, &current);
    let other_challenge = "04040404040404040404040404040404";
    assert_eq!(owner.reply(CHALLENGE, op, b"Broadcast completed: result=0\n").unwrap(), Reply::NoAcknowledgement);
    assert!(owner.reply(other_challenge, op, reply.as_bytes()).is_err());
    assert!(owner.reply(CHALLENGE, Operation::Provision, reply.as_bytes()).is_err());
    for wrong in [
        format!("{ID}:{CHALLENGE}:0:{ID}:extended:0"),
        format!("{BINDING}:{CHALLENGE}:00:{ID}:extended:0"),
        format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:1"),
        format!("{BINDING}:{CHALLENGE}:0:{ID}:pen:0"),
        format!("{BINDING}:{CHALLENGE}:0:none:none:0"),
        format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:0:extra"),
    ] {
        assert!(owner.reply(CHALLENGE, op, signed_poll(&owner, &wrong).as_bytes()).is_err());
    }
    let bad_domain = output(&format!("USCREEN_ROLE_POLL_V2:{current}:{}", owner.proof("checkpoint", &current)));
    assert!(owner.reply(CHALLENGE, op, bad_domain.as_bytes()).is_err());
    let other_key = Authority::new(HARDWARE, "com.uscreen", 10, BINDING, &"cd".repeat(32)).unwrap();
    assert!(other_key.reply(CHALLENGE, op, reply.as_bytes()).is_err());
    assert!(owner.reply(CHALLENGE, op, reply.repeat(2).as_bytes()).is_err());
    assert!(owner.reply(CHALLENGE, op, reply.trim_end().as_bytes()).is_err());
    assert!(owner.reply(CHALLENGE, op, &[b'a'; MAX_REPLY + 1]).is_err());
    assert!(Authority::new(HARDWARE, "com.uscreen invalid", 10, BINDING, KEY).is_err());
    assert!(Authority::new(HARDWARE, "com.uscreen", u32::MAX, BINDING, KEY).is_err());
}

#[test]
fn an_older_base_can_only_advance_a_terminal_changed_checkpoint() {
    let owner = authority();
    let cap = Checkpoint::initial(Role::Mirror);
    let first = Request { choice: Choice::parse(ID, "extended").unwrap(), base_revision: 0 };
    for outcome in [Outcome::NoSlot, Outcome::Changed, Outcome::Unavailable] {
        let checkpoint = cap.resolve(&first, outcome).unwrap();
        assert_eq!(checkpoint.revision, 1);
        assert_eq!(checkpoint.effective, Role::Mirror);
        assert_eq!(Checkpoint::parse(&checkpoint.wire()).unwrap(), checkpoint);
        assert!(checkpoint.resolve(&first, Outcome::Changed).is_err());
    }
    let previous = cap.resolve(&first, Outcome::Confirmed).unwrap();
    let second = "05050505050505050505050505050505";
    let stale = signed_poll(&owner, &format!("{BINDING}:{CHALLENGE}:1:{second}:mirror:0"));
    let Reply::Stale(stale) = owner.reply(CHALLENGE, Operation::Poll(&previous), stale.as_bytes()).unwrap()
        else { panic!("expected stale pending Android choice"); };
    assert!(previous.resolve(&stale, Outcome::Confirmed).is_err());
    assert_eq!(previous.resolve(&stale, Outcome::Changed).unwrap().wire(), format!("2:extended:changed:{second}:mirror"));
    let reissued = owner.command("04040404040404040404040404040404", Operation::Poll(&previous));
    assert!(reissued.contains(&previous.wire()));
    assert_ne!(reissued, owner.command(CHALLENGE, Operation::Poll(&previous)));
    assert!(Checkpoint::parse("9223372036854775808:mirror:capability:none:none").is_err());
    let maximum = Checkpoint::parse("9223372036854775807:mirror:capability:none:none").unwrap();
    assert!(maximum.resolve(&first, Outcome::Changed).is_err());
}

fn profile() -> config::FileConfig {
    let mut profile = config::FileConfig { require_token: true, ..Default::default() };
    profile.tablets.entry(HARDWARE.into()).or_default().mirror_source = Some("Desk".into());
    profile
}

fn selected(row: &str) -> Owner {
    Owner::from_profile(&profile(), HARDWARE, &ready_adb_device(row).unwrap(), 0).unwrap()
}

fn usb_fixture(root: &Path) {
    let device = root.join("5-2.3");
    let interface = device.join("5-2.3:1.0");
    fs::create_dir_all(&interface).unwrap();
    for (path, value) in [
        (device.join("serial"), "TABLET\n"), (device.join("authorized"), "1\n"),
        (interface.join("authorized"), "1\n"), (interface.join("bInterfaceClass"), "ff\n"),
        (interface.join("bInterfaceSubClass"), "42\n"), (interface.join("bInterfaceProtocol"), "01\n"),
    ] {
        fs::write(path, value).unwrap();
    }
}

// The fake only uses synthetic keys and forks no real ADB client.
fn shell(root: &Path, hardware: &str, user: Option<&str>, output: &str, gate: Option<&str>) -> Command {
    let mut command = Command::new("/bin/sh");
    command.arg("-c").arg(r#"
        IFS= read -r identify || exit 1
        case "$identify" in *"$FIXTURE_CHALLENGE"*'getprop ro.serialno') ;; *) exit 2 ;; esac
        printf '%s\n' "$$" > "$FIXTURE_PATH/started"
        wait_gate() {
            while [ ! -f "$FIXTURE_PATH/release" ]; do sleep 0.01; done
        }
        if [ "$FIXTURE_GATE" = 'before' ]; then wait_gate; fi
        printf 'USCREEN_ROLE_OWNER_V2:%s:%s\n' "$FIXTURE_CHALLENGE" "$FIXTURE_HARDWARE"
        if [ -n "$FIXTURE_USER" ]; then
            IFS= read -r command || exit 3
            [ "$command" = 'am get-current-user' ] || exit 4
            printf '%s\n' "$FIXTURE_USER"
        fi
        cat > "$FIXTURE_PATH/payload"
        if [ "$FIXTURE_GATE" = 'after' ]; then wait_gate; fi
        printf '%s' "$FIXTURE_REPLY"
    "#).env("FIXTURE_PATH", root).env("FIXTURE_CHALLENGE", CHALLENGE).env("FIXTURE_HARDWARE", hardware)
        .env("FIXTURE_USER", user.unwrap_or("")).env("FIXTURE_REPLY", output).env("FIXTURE_GATE", gate.unwrap_or(""));
    command
}

fn deadline() -> Instant { Instant::now() + Duration::from_secs(3) }

#[tokio::test]
async fn usb_bootstrap_checks_serial_current_user_and_physical_authorization_before_key() -> Result<()> {
    let owner = authority();
    let op = Operation::Provision;
    let bootstrap = output(&format!("USCREEN_ROLE_PROVISION_V2:{BINDING}:{CHALLENGE}:8b4090dfd406ef5de7bdf8133d17c638606567caf2f8753f9e8655a21abe605c"));
    for (hardware, android_user, usb_allowed) in [
        (HARDWARE, "10", true), ("REPLACEMENT", "10", true), (HARDWARE, "11", true), (HARDWARE, "10", false),
    ] {
        let root = tempfile::tempdir()?;
        usb_fixture(root.path());
        if !usb_allowed { fs::write(root.path().join("5-2.3/authorized"), "0\n")?; }
        let (_tx, owned) = watch::channel(Some(selected(USB)));
        let (tracked, _replace) = adb_server::TrackedDevices::fixture(USB.as_bytes());
        let ticket = Ticket::open(owned, tracked)?;
        let command = shell(root.path(), hardware, Some(android_user), &bootstrap, None);
        assert!(command.as_std().get_args().all(|arg| !arg.to_string_lossy().contains(KEY)));
        let result = exchange(command, &ticket, &owner, op, CHALLENGE, root.path(), deadline()).await;
        if (hardware, android_user, usb_allowed) == (HARDWARE, "10", true) {
            assert_eq!(result?, Reply::Provisioned);
            let payload = fs::read_to_string(root.path().join("payload"))?;
            assert!(payload.starts_with("am broadcast --user 10 -n com.uscreen/com.uscreen.MediaSessionReceiver "));
            assert!(payload.contains(&format!("--es secret {KEY}")));
        } else {
            assert!(result.is_err());
            // The mock may create an empty redirected file when the parent
            // closes stdin after rejecting the selected peer.
            assert!(fs::read(root.path().join("payload")).unwrap_or_default().is_empty());
        }
    }
    Ok(())
}

#[tokio::test]
async fn poll_uses_the_pinned_user_on_network_and_has_no_usb_bootstrap_fallback() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (_tx, owned) = watch::channel(Some(selected(NET)));
    let (tracked, _replace) = adb_server::TrackedDevices::fixture(NET.as_bytes());
    let ticket = Ticket::open(owned, tracked)?;
    let owner = authority();
    let cap = Checkpoint::initial(Role::Mirror);
    let output = signed_poll(&owner, &format!("{BINDING}:{CHALLENGE}:0:none:none:none"));
    let command = || shell(root.path(), HARDWARE, None, &output, None);
    assert!(exchange(command(), &ticket, &owner, Operation::Provision, CHALLENGE, root.path(), deadline()).await.is_err());
    assert!(!root.path().join("started").exists());
    assert_eq!(exchange(command(), &ticket, &owner, Operation::Poll(&cap), CHALLENGE, root.path(), deadline()).await?,
        Reply::Acknowledged);
    let payload = fs::read_to_string(root.path().join("payload"))?;
    assert!(payload.starts_with("am broadcast --user 10 -n com.uscreen/com.uscreen.MediaSessionReceiver "));
    assert!(payload.contains("--es checkpoint 0:mirror:capability:none:none") && !payload.contains(KEY));
    Ok(())
}

#[tokio::test]
async fn old_owner_reply_cannot_complete_after_owner_aba_server_epoch_or_expiry() -> Result<()> {
    let owner = authority();
    let cap = Checkpoint::initial(Role::Mirror);
    let op = Operation::Poll(&cap);
    let response = signed_poll(&owner, &format!("{BINDING}:{CHALLENGE}:0:none:none:none"));
    for (gate, expiry) in [("before", false), ("after", false), ("before", true)] {
        let root = tempfile::tempdir()?;
        let route = selected(NET);
        let (tx, selected) = watch::channel(Some(route.clone()));
        let (tracked, replace) = adb_server::TrackedDevices::fixture(NET.as_bytes());
        let ticket = Ticket::open(selected, tracked)?;
        let command = shell(root.path(), HARDWARE, None, &response, Some(gate));
        let bound = if expiry { Instant::now() } else { deadline() };
        let race = async {
            if expiry { return; }
            let expected = root.path().join(if gate == "before" { "started" } else { "payload" });
            let reached_boundary = || {
                if gate == "before" {
                    expected.exists()
                } else {
                    fs::read(&expected).is_ok_and(|bytes| bytes.ends_with(b"exit $?\n"))
                }
            };
            tokio::time::timeout_at(bound, async {
                while !reached_boundary() { tokio::time::sleep(Duration::from_millis(5)).await; }
            }).await.unwrap();
            if gate == "before" {
                tx.send_replace(None);
                tx.send_replace(Some(route));
            } else {
                replace(1, NET.as_bytes());
            }
            fs::write(root.path().join("release"), "").unwrap();
        };
        let (result, _) = tokio::join!(exchange(command, &ticket, &owner, op, CHALLENGE, root.path(), bound), race);
        assert!(result.is_err());
        if gate == "before" {
            assert!(fs::read(root.path().join("payload")).unwrap_or_default().is_empty());
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_expired_unacknowledged_exchange_reaps_the_selected_shell() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (_tx, owned) = watch::channel(Some(selected(NET)));
    let (tracked, _replace) = adb_server::TrackedDevices::fixture(NET.as_bytes());
    let ticket = Ticket::open(owned, tracked)?;
    let owner = authority();
    let cap = Checkpoint::initial(Role::Mirror);
    let response = signed_poll(&owner, &format!("{BINDING}:{CHALLENGE}:0:none:none:none"));
    let command = shell(root.path(), HARDWARE, None, &response, Some("after"));
    let result = exchange(command, &ticket, &owner, Operation::Poll(&cap), CHALLENGE,
        root.path(), deadline()).await;
    assert!(matches!(result, Err(error) if error.to_string() == "Display role shell deadline elapsed"));
    assert!(fs::read(root.path().join("payload"))?.ends_with(b"exit $?\n"));
    let pid = fs::read_to_string(root.path().join("started"))?;
    assert!(!Path::new("/proc").join(pid.trim()).exists());
    Ok(())
}

#[tokio::test]
async fn disabled_or_unselected_owner_has_no_shell() {
    let candidate = ready_adb_device(USB).unwrap();
    let mut unprovisioned = profile();
    unprovisioned.tablets.clear();
    assert!(Owner::from_profile(&unprovisioned, HARDWARE, &candidate, 0).is_none());
    let (tracked, _replace) = adb_server::TrackedDevices::fixture(USB.as_bytes());
    let (_tx, selected) = watch::channel(None);
    let mut owner = authority();
    let result = execute(&mut owner, selected, tracked, Operation::Provision, deadline()).await;
    assert!(matches!(result, Err(error) if error.to_string() == "No selected display role owner"));
}

#[test]
fn selected_owner_requires_one_ready_alias_and_one_transport_id() {
    let owner = selected(NET);
    assert!(owner.matches_listing(NET.as_bytes()));
    assert!(!owner.matches_listing(NET.repeat(2).as_bytes()));
    assert!(!owner.matches_listing(b"192.0.2.7:1234 device transport_id:18 transport_id:99\n"));
    let same_id_elsewhere = format!("{NET}192.0.2.9:4321 device transport_id:18\n");
    assert!(!owner.matches_listing(same_id_elsewhere.as_bytes()));
    let usb = selected(USB);
    assert!(!usb.matches_listing(format!("{USB}TABLET unauthorized transport_id:17\n").as_bytes()));
}
