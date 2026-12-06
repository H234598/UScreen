use super::*;
use std::{fs, time::Duration};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpSocket, TcpStream}};

pub(super) const KEY: &str = "abababababababababababababababababababababababababababababababab";
pub(super) const BINDING: &str = "01010101010101010101010101010101";
pub(super) const CHALLENGE: &str = "02020202020202020202020202020202";
pub(super) const ID: &str = "03030303030303030303030303030303";
const EPOCH: &str = "05050505050505050505050505050505";
const USB: &str = "TABLET device usb:5-2.3 transport_id:17\n";
const NET: &str = "192.0.2.7:1234 device transport_id:18\n";
const HARDWARE: &str = "TABLET";

pub(super) fn authority() -> Authority {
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
    let Reply::Current(choice) = owner.poll_reply(CHALLENGE, &cap, reply().as_bytes()).unwrap()
        else { panic!("expected authenticated Android choice"); };
    assert_eq!(choice.role(), Role::Extended);
    assert_eq!(cap.wire(), "0:mirror:capability:none:none");
    assert!(owner.poll_command(CHALLENGE, &cap).contains(
        "--es proof 0a6bf9796465f3d8200e41df2262f650672d5e224003b16694a8a7b566106db7"));
    let committed = cap.resolve(&choice, Outcome::Confirmed).unwrap();
    assert!(owner.poll_command(CHALLENGE, &committed).contains(
        "--es proof d2b53446662a4251e97364f523a7e0bf011d4a245e90fe9652b60a4bcf8049a9"));
    let clear = output(&format!("USCREEN_ROLE_POLL_V2:{BINDING}:{CHALLENGE}:1:none:none:none:fd4ccc75289464538154dabb6afe38ed0802a467458d12d6621e1c52ecaf250b"));
    assert_eq!(owner.poll_reply(CHALLENGE, &committed, clear.as_bytes()).unwrap(), Reply::Acknowledged);
    assert_eq!(owner.proof("provisioned", &format!("{BINDING}:{CHALLENGE}")),
        "8b4090dfd406ef5de7bdf8133d17c638606567caf2f8753f9e8655a21abe605c");
}

#[test]
fn strict_shell_result_and_proofs_reject_replays_and_confusion() {
    let owner = authority();
    let cap = Checkpoint::initial(Role::Mirror);
    let current = format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:0");
    let reply = signed_poll(&owner, &current);
    let other_challenge = "04040404040404040404040404040404";
    assert_eq!(owner.poll_reply(CHALLENGE, &cap, b"Broadcast completed: result=0\n").unwrap(), Reply::NoAcknowledgement);
    assert!(owner.poll_reply(other_challenge, &cap, reply.as_bytes()).is_err());
    let bootstrap = output(&format!("USCREEN_ROLE_PROVISION_V2:{BINDING}:{CHALLENGE}:{}",
        owner.proof("provisioned", &format!("{BINDING}:{CHALLENGE}"))));
    assert!(owner.poll_reply(CHALLENGE, &cap, bootstrap.as_bytes()).is_err());
    for wrong in [
        format!("{ID}:{CHALLENGE}:0:{ID}:extended:0"),
        format!("{BINDING}:{CHALLENGE}:00:{ID}:extended:0"),
        format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:1"),
        format!("{BINDING}:{CHALLENGE}:0:{ID}:pen:0"),
        format!("{BINDING}:{CHALLENGE}:0:none:none:0"),
        format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:0:extra"),
    ] {
        assert!(owner.poll_reply(CHALLENGE, &cap, signed_poll(&owner, &wrong).as_bytes()).is_err());
    }
    let bad_domain = output(&format!("USCREEN_ROLE_POLL_V2:{current}:{}", owner.proof("checkpoint", &current)));
    assert!(owner.poll_reply(CHALLENGE, &cap, bad_domain.as_bytes()).is_err());
    let other_key = Authority::new(HARDWARE, "com.uscreen", 10, BINDING, &"cd".repeat(32)).unwrap();
    assert!(other_key.poll_reply(CHALLENGE, &cap, reply.as_bytes()).is_err());
    assert!(owner.poll_reply(CHALLENGE, &cap, reply.repeat(2).as_bytes()).is_err());
    assert!(owner.poll_reply(CHALLENGE, &cap, reply.trim_end().as_bytes()).is_err());
    assert!(owner.poll_reply(CHALLENGE, &cap, &[b'a'; MAX_REPLY + 1]).is_err());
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
    let Reply::Stale(stale) = owner.poll_reply(CHALLENGE, &previous, stale.as_bytes()).unwrap()
        else { panic!("expected stale pending Android choice"); };
    assert!(previous.resolve(&stale, Outcome::Confirmed).is_err());
    assert_eq!(previous.resolve(&stale, Outcome::Changed).unwrap().wire(), format!("2:extended:changed:{second}:mirror"));
    let reissued = owner.poll_command("04040404040404040404040404040404", &previous);
    assert!(reissued.contains(&previous.wire()));
    assert_ne!(reissued, owner.poll_command(CHALLENGE, &previous));
    assert!(Checkpoint::parse("9223372036854775808:mirror:capability:none:none").is_err());
    let maximum = Checkpoint::parse("9223372036854775807:mirror:capability:none:none").unwrap();
    assert!(maximum.resolve(&first, Outcome::Changed).is_err());
}

pub(super) fn profile() -> config::FileConfig {
    let mut profile = config::FileConfig { require_token: true, ..Default::default() };
    let tablet = profile.tablets.entry(HARDWARE.into()).or_default();
    tablet.apk_role_managed = Some(true);
    tablet.mirror_source = Some("PAD".into());
    profile
}

fn selected(row: &str) -> Owner {
    Owner::from_profile(&profile(), HARDWARE, &ready_adb_device(row).unwrap(), 0).unwrap()
}

const NET_SELECTOR: &[u8] = b"host:tport:serial:192.0.2.7:1234";

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(3)
}

fn listen(address: SocketAddr) -> Result<TcpListener> {
    let socket = TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    Ok(socket.listen(8)?)
}

async fn frame(socket: &mut TcpStream) -> Result<Vec<u8>> {
    timeout_at(deadline(), async {
        let mut length = [0; 4];
        socket.read_exact(&mut length).await?;
        let length = usize::from_str_radix(std::str::from_utf8(&length)?, 16)?;
        let mut bytes = vec![0; length];
        socket.read_exact(&mut bytes).await?;
        Ok(bytes)
    }).await?
}

async fn write_frame(socket: &mut TcpStream, data: &[u8]) -> Result<()> {
    socket.write_all(format!("{:04X}", data.len()).as_bytes()).await?;
    socket.write_all(data).await?;
    Ok(())
}

struct Stub {
    address: SocketAddr,
    listener: Option<TcpListener>,
    subscription: TcpStream,
    tracked: adb_server::TrackedDevices,
    tracker: tokio::task::JoinHandle<Result<()>>,
}

impl Stub {
    async fn start(rows: &str) -> Result<Self> {
        let listener = listen("127.0.0.1:0".parse()?)?;
        let address = listener.local_addr()?;
        let (tracked, tracker) = adb_server::TrackedDevices::track_fixture(address);
        let (mut subscription, _) = timeout_at(deadline(), listener.accept()).await??;
        assert_eq!(frame(&mut subscription).await?, b"host:track-devices-l");
        subscription.write_all(b"OKAY").await?;
        write_frame(&mut subscription, rows.as_bytes()).await?;
        wait_rows(&tracked, rows).await?;
        Ok(Self { address, listener: Some(listener), subscription, tracked, tracker })
    }

    fn ticket(&self, selected: watch::Receiver<Option<Owner>>) -> Result<Ticket> {
        Ticket::open(selected, self.tracked.clone())
    }
}

impl Drop for Stub {
    fn drop(&mut self) {
        self.tracker.abort();
    }
}

async fn wait_rows(tracked: &adb_server::TrackedDevices, rows: &str) -> Result<()> {
    timeout_at(deadline(), async {
        while !tracked.matches(0, |seen| seen == rows.as_bytes()) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }).await?;
    Ok(())
}

struct TestRecord {
    _directory: tempfile::TempDir,
    path: std::path::PathBuf,
    record: PersistedRole,
}

impl std::ops::Deref for TestRecord {
    type Target = PersistedRole;
    fn deref(&self) -> &PersistedRole { &self.record }
}

impl std::ops::DerefMut for TestRecord {
    fn deref_mut(&mut self) -> &mut PersistedRole { &mut self.record }
}

fn record() -> Result<TestRecord> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("config.toml");
    let record = durable::fixture(authority(), &mut profile(), path.clone())?;
    Ok(TestRecord { _directory: directory, path, record })
}

async fn poll_socket(listener: &TcpListener, selector: &[u8], id: u64) -> Result<TcpStream> {
    let (mut socket, _) = timeout_at(deadline(), listener.accept()).await??;
    assert_eq!(frame(&mut socket).await?, selector);
    socket.write_all(b"OKAY").await?;
    socket.write_all(&id.to_ne_bytes()).await?;
    Ok(socket)
}

async fn shell_reply(listener: &TcpListener, selector: &[u8], id: u64, response: &str) -> Result<()> {
    let mut socket = poll_socket(listener, selector, id).await?;
    let request = frame(&mut socket).await?;
    let script = std::str::from_utf8(&request)?;
    assert!(script.starts_with("shell:if [ \"$(getprop ro.serialno)\" = 'TABLET' ]; then am broadcast --user 10 "));
    assert!(script.contains("-n com.uscreen/com.uscreen.MediaSessionReceiver -a com.uscreen.DISPLAY_ROLE_POLL_V2"));
    assert!(script.contains("--es checkpoint 0:mirror:capability:none:none"));
    assert!(!script.contains("get-current-user") && !script.contains("--es secret") && !script.contains("PROVISION"));
    socket.write_all(b"OKAY").await?;
    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await?;
    Ok(())
}

async fn role_shell(listener: &TcpListener, checkpoint: &str, pending: &str) -> Result<()> {
    let mut socket = poll_socket(listener, NET_SELECTOR, 18).await?;
    let request = frame(&mut socket).await?;
    let script = std::str::from_utf8(&request)?;
    let (signed, serial) = script.split_once(&format!("--es role_epoch {EPOCH} --es poll_serial "))
        .context("Missing signed role poll serial")?;
    let serial = super::revision(serial.strip_suffix("; fi").context("Unbounded role poll serial")?)?;
    assert!(serial > 0);
    let challenge = script.split_once("--es challenge ").unwrap().1.split_whitespace().next().unwrap();
    let expected = authority().proof("checkpoint_lease", &format!("{BINDING}:{challenge}:{EPOCH}:{serial}:{checkpoint}"));
    assert!(signed.ends_with(&format!("--es checkpoint {checkpoint} --es proof {expected} ")));
    let revision = checkpoint.split(':').next().unwrap();
    let fields = format!("{BINDING}:{challenge}:{EPOCH}:{serial}:{revision}:{pending}");
    let proof = authority().proof("request_lease", &fields);
    let response = output(&format!("USCREEN_ROLE_POLL_V2:{BINDING}:{challenge}:{revision}:{pending}:{proof}"));
    socket.write_all(b"OKAY").await?;
    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await?;
    Ok(())
}

#[test]
fn selected_owner_requires_one_ready_alias_and_one_transport_id() {
    let owner = selected(NET);
    assert!(owner.matches_listing(NET.as_bytes()));
    assert!(!owner.matches_listing(NET.repeat(2).as_bytes()));
    assert!(!owner.matches_listing(b"192.0.2.7:1234 device transport_id:18 transport_id:99\n"));
    assert!(!owner.matches_listing(format!("{NET}192.0.2.9:4321 device transport_id:18\n").as_bytes()));
    assert!(!selected(USB).matches_listing(format!("{USB}TABLET unauthorized transport_id:17\n").as_bytes()));
    let mut non_mirror = profile();
    non_mirror.tablets.clear();
    assert!(Owner::from_profile(&non_mirror, HARDWARE, &ready_adb_device(NET).unwrap(), 0).is_none());
}

#[test]
fn removing_the_mirror_grant_invalidates_the_selected_role_owner() -> Result<()> {
    let mut profile: config::FileConfig = toml::from_str(
        "require_token = true\n[tablets.TABLET]\napk_role_managed = true\nmirror_source = \"Desk\"\n",
    )?;
    let device = ready_adb_device(NET).unwrap();
    assert!(Owner::from_profile(&profile, HARDWARE, &device, 0).is_some());
    profile.tablets.get_mut(HARDWARE).unwrap().mirror_source = None;
    assert!(Owner::from_profile(&profile, HARDWARE, &device, 0).is_none());
    Ok(())
}

#[test]
fn a_legacy_mirror_profile_cannot_enable_apk_role_management() {
    let cfg: config::FileConfig = toml::from_str(
        "require_token = true\n[tablets.TABLET]\nmirror_source = \"Desk\"\n",
    ).unwrap();
    assert!(Owner::from_profile(&cfg, HARDWARE, &ready_adb_device(NET).unwrap(), 0).is_none());
}

#[tokio::test]
async fn native_poll_uses_one_selected_socket_and_the_pinned_numeric_user() -> Result<()> {
    let stub = Stub::start(NET).await?;
    let (_owner, selected) = watch::channel(Some(selected(NET)));
    let mut record = record()?;
    let ticket = stub.ticket(selected)?;
    let expected = signed_poll(&record.authority, &format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:0"));
    let (receipt, sent) = tokio::join!(
        poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
        shell_reply(stub.listener.as_ref().unwrap(), NET_SELECTOR, 18, &expected),
    );
    sent?;
    receipt?.inspect(|reply, checkpoint| {
        let Reply::Current(request) = reply else { bail!("Expected current role request") };
        assert_eq!(request.role(), Role::Extended);
        assert_eq!(checkpoint.resolve(request, Outcome::Confirmed)?.wire(), format!("1:extended:confirmed:{ID}:extended"));
        Ok(())
    })
}

#[tokio::test]
async fn revoked_mirror_grant_fences_a_live_role_poll_before_adb() -> Result<()> {
    let stub = Stub::start(NET).await?;
    let (_owner, selected) = watch::channel(Some(selected(NET)));
    let mut record = record()?;
    let ticket = stub.ticket(selected)?;
    let text = std::fs::read_to_string(&record.path)?;
    let mut cfg: config::FileConfig = toml::from_str(&text)?;
    cfg.tablets.get_mut(HARDWARE).unwrap().mirror_source = None;
    crate::config_store::ConfigStore::lock(record.path.clone())?
        .publish(toml::to_string_pretty(&cfg)?.as_bytes())?;
    let result = poll_on(stub.address, &mut record, ticket, CHALLENGE,
        Path::new("/nonexistent-test-sysfs"), deadline()).await;
    assert!(matches!(result, Err(error) if error.to_string() == "The display role grant was revoked"));
    let listener = stub.listener.as_ref().unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(20), listener.accept()).await.is_err());
    Ok(())
}

#[tokio::test]
async fn replacement_adb_server_cannot_use_an_id_reassigned_to_another_alias() -> Result<()> {
    let mut stub = Stub::start(NET).await?;
    let (_owner, selected) = watch::channel(Some(selected(NET)));
    let ticket = stub.ticket(selected)?;
    let mut record = record()?;

    // Keep the old track stream idle to model the observer lagging behind
    // the listener replacement. The new server has ID 18 on another alias.
    drop(stub.listener.take());
    let replacement = listen(stub.address)?;
    let reject_stale = async {
        let (mut socket, _) = timeout_at(deadline(), replacement.accept()).await??;
        let selector = frame(&mut socket).await?;
        assert_eq!(selector, NET_SELECTOR);
        socket.write_all(b"FAIL").await?;
        write_frame(&mut socket, b"requested alias absent; ID assigned elsewhere").await?;
        let mut unexpected = [0];
        assert_eq!(timeout_at(deadline(), socket.read(&mut unexpected)).await??, 0);
        Ok::<(), anyhow::Error>(())
    };
    let (receipt, checked) = tokio::join!(
        poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
        reject_stale,
    );
    checked?;
    assert!(receipt.is_err());
    Ok(())
}

#[tokio::test]
async fn closed_old_track_prevents_shell_even_if_replacement_reuses_alias_and_id() -> Result<()> {
    let mut stub = Stub::start(NET).await?;
    let (_owner, selected) = watch::channel(Some(selected(NET)));
    let ticket = stub.ticket(selected)?;
    let mut record = record()?;
    let address = stub.address;
    drop(stub.listener.take());
    let replacement = listen(address)?;
    let replace_while_selecting = async {
        let (mut socket, _) = timeout_at(deadline(), replacement.accept()).await??;
        assert_eq!(frame(&mut socket).await?, NET_SELECTOR);
        stub.subscription.shutdown().await?;
        socket.write_all(b"OKAY").await?;
        socket.write_all(&18u64.to_ne_bytes()).await?;
        let mut unexpected = [0];
        assert_eq!(timeout_at(deadline(), socket.read(&mut unexpected)).await??, 0);
        Ok::<(), anyhow::Error>(())
    };
    let (receipt, checked) = tokio::join!(
        poll_on(address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
        replace_while_selecting,
    );
    checked?;
    assert!(receipt.is_err());
    Ok(())
}

#[tokio::test]
async fn owner_and_track_aba_invalidate_even_an_authenticated_receipt_before_consuming() -> Result<()> {
    for boundary in ["track", "owner", "actor shutdown"] {
        let mut stub = Stub::start(NET).await?;
        let route = selected(NET);
        let (owner, selected) = watch::channel(Some(route.clone()));
        let mut record = record()?;
        let ticket = stub.ticket(selected)?;
        let expected = signed_poll(&record.authority, &format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:0"));
        let (receipt, sent) = tokio::join!(
            poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
            shell_reply(stub.listener.as_ref().unwrap(), NET_SELECTOR, 18, &expected),
        );
        sent?;
        let receipt = receipt?;
        match boundary {
            "owner" => {
                owner.send_replace(None);
                owner.send_replace(Some(route));
            }
            "actor shutdown" => drop(owner),
            _ => {
                write_frame(&mut stub.subscription, b"192.0.2.7:1234 offline transport_id:18\n").await?;
                wait_rows(&stub.tracked, "192.0.2.7:1234 offline transport_id:18\n").await?;
                write_frame(&mut stub.subscription, NET.as_bytes()).await?;
                wait_rows(&stub.tracked, NET).await?;
            }
        }
        assert!(receipt.inspect(|_, _| panic!("Stale owner reached consumer")).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn receipt_checks_physical_usb_presence_at_the_consumer_boundary() -> Result<()> {
    let fixture = tempfile::tempdir()?;
    let device = fixture.path().join("5-2.3");
    let interface = device.join("5-2.3:1.0");
    fs::create_dir_all(&interface)?;
    for (path, value) in [
        (device.join("serial"), "TABLET\n"), (device.join("authorized"), "1\n"),
        (interface.join("authorized"), "1\n"), (interface.join("bInterfaceClass"), "ff\n"),
        (interface.join("bInterfaceSubClass"), "42\n"), (interface.join("bInterfaceProtocol"), "01\n"),
    ] {
        fs::write(path, value)?;
    }
    let stub = Stub::start(USB).await?;
    let (_owner, selected) = watch::channel(Some(selected(USB)));
    let mut record = record()?;
    let ticket = stub.ticket(selected.clone())?;
    let expected = signed_poll(&record.authority, &format!("{BINDING}:{CHALLENGE}:0:none:none:none"));
    let (receipt, sent) = tokio::join!(
        poll_on(stub.address, &mut record, ticket, CHALLENGE, fixture.path(), deadline()),
        shell_reply(stub.listener.as_ref().unwrap(), b"host:tport:serial:TABLET", 17, &expected),
    );
    sent?;
    let receipt = receipt?;
    fs::write(device.join("authorized"), "0\n")?;
    assert!(receipt.inspect(|_, _| panic!("Deauthorized USB reached consumer")).is_err());

    let ticket = stub.ticket(selected)?;
    assert!(poll_on(stub.address, &mut record, ticket, CHALLENGE, fixture.path(), Instant::now()).await.is_err());
    Ok(())
}

#[tokio::test]
async fn expired_receipt_cannot_reach_the_consumer() -> Result<()> {
    let stub = Stub::start(NET).await?;
    let (_owner, selected) = watch::channel(Some(selected(NET)));
    let mut record = record()?;
    let ticket = stub.ticket(selected)?;
    let expected = signed_poll(&record.authority, &format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:0"));
    let (receipt, sent) = tokio::join!(
        poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
        shell_reply(stub.listener.as_ref().unwrap(), NET_SELECTOR, 18, &expected),
    );
    sent?;
    let receipt = receipt?;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(matches!(receipt.inspect(|_, _| panic!("Expired role receipt reached consumer")),
        Err(error) if error.to_string() == "Display role exchange expired"));
    Ok(())
}

#[tokio::test]
async fn role_commit_remains_fenced_after_preparing_under_an_old_owner() -> Result<()> {
    let stub = Stub::start(NET).await?;
    let route = selected(NET);
    let (owner, selected) = watch::channel(Some(route.clone()));
    let mut record = record()?;
    let mut ticket = stub.ticket(selected)?;
    let (slot, _control) = input::InputDeviceSlot::role_fixture(EPOCH)?;
    ticket.control = slot.role_epoch();
    let pending = format!("{ID}:extended:0");
    let (receipt, sent) = tokio::join!(
        poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
        role_shell(stub.listener.as_ref().unwrap(), "0:mirror:capability:none:none", &pending),
    );
    sent?;
    let result = receipt?.apply(&mut (), async |_, desired| {
        assert_eq!(desired, Role::Extended);
        tokio::task::yield_now().await;
        owner.send_replace(None);
        owner.send_replace(Some(route));
        Ok(Preparation::Ready(()))
    }, |_, _, _| panic!("A role prepared across an owner ABA reached commit")).await;
    assert!(result.unwrap_err().to_string().contains("owner changed"));
    assert_eq!(record.checkpoint.wire(), "0:mirror:capability:none:none");
    Ok(())
}

#[test]
fn pinned_lease_proofs_and_legacy_results_resolve_in_separate_domains() -> Result<()> {
    let owner = authority();
    let cap = Checkpoint::initial(Role::Mirror);
    let lease = Some((EPOCH, 7));
    let command = owner.poll_command_for(CHALLENGE, &cap, lease);
    assert!(command.ends_with("--es poll_serial 7; fi"));
    assert!(command.contains("--es proof 3e5c16cfece08c2447fe0eb9b013dd9214640e78eea0a88876d1805e3288c654"));
    let prefix = format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:0");
    let proof = "fd8c4fe51771764e002cb703d932dce21c508a472183245ea2461363d2b63371";
    let fresh = output(&format!("USCREEN_ROLE_POLL_V2:{prefix}:{proof}"));
    assert!(matches!(owner.poll_reply_for(CHALLENGE, &cap, lease, fresh.as_bytes())?, Reply::Current(_)));
    assert!(owner.poll_reply(CHALLENGE, &cap, fresh.as_bytes()).is_err());
    assert!(owner.poll_reply_for(CHALLENGE, &cap, Some((ID, 7)), fresh.as_bytes()).is_err());
    assert!(owner.poll_reply_for(CHALLENGE, &cap, Some((EPOCH, 8)), fresh.as_bytes()).is_err());
    let legacy = signed_poll(&owner, &prefix);
    assert!(owner.poll_reply_for(CHALLENGE, &cap, lease, legacy.as_bytes()).is_err());
    Ok(())
}

#[tokio::test]
async fn both_direction_commits_keep_the_same_tablet_managed() -> Result<()> {
    let stub = Stub::start(NET).await?;
    let listener = stub.listener.as_ref().unwrap();
    let mut record = record()?;
    let mut cfg = profile();
    cfg.tablets.get_mut(HARDWARE).unwrap().mirror_source = Some("Desk".into());
    let mut active = Role::Mirror;
    let mirror_id = "06060606060606060606060606060606";
    for (from, desired, id, revision, expected) in [
        (Role::Mirror, Role::Extended, ID, 0, "1:extended:confirmed:03030303030303030303030303030303:extended"),
        (Role::Extended, Role::Mirror, mirror_id, 1, "2:mirror:confirmed:06060606060606060606060606060606:mirror"),
    ] {
        let device = ready_adb_device(NET).unwrap();
        let route = Owner::from_profile(&cfg, HARDWARE, &device, 0).context("role lost management")?;
        let (_owner, selected) = watch::channel(Some(route));
        let mut ticket = stub.ticket(selected)?;
        let (slot, _control) = input::InputDeviceSlot::role_fixture(EPOCH)?;
        ticket.control = slot.role_epoch();
        let wire = record.checkpoint.wire();
        let pending = format!("{id}:{}:{revision}", desired.wire());
        let (receipt, sent) = tokio::join!(
            poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
            role_shell(listener, &wire, &pending),
        );
        sent?;
        let (committed, sent) = tokio::join!(
            receipt?.apply(&mut active, async |_, role| {
                tokio::task::yield_now().await;
                assert_eq!(role, desired);
                Ok(Preparation::Ready(role))
            }, |active, staged, checkpoint| {
                assert_eq!(staged, Some(desired));
                assert_eq!(checkpoint.checkpoint().wire(), expected);
                assert_eq!(*active, from);
                checkpoint.stage((desired == Role::Extended).then_some(1))?.commit()?;
                *active = desired;
                assert_eq!(cfg.tablets[HARDWARE].mirror_source.as_deref(), Some("Desk"));
                Ok(())
            }),
            role_shell(listener, &wire, &pending),
        );
        sent?;
        assert!(committed?);
        assert_eq!(record.checkpoint.wire(), expected);
        let reopened = durable::load(authority(), record.path.clone())?.context("Missing reopened role profile")?;
        assert_eq!(reopened.checkpoint.wire(), expected);
        assert_eq!(reopened.committed_role()?, (desired, (desired == Role::Extended).then_some(1)));
        assert!(Owner::from_profile(&cfg, HARDWARE, &device, 0).is_some());
    }
    Ok(())
}

#[tokio::test]
async fn successful_actor_callback_requires_a_durable_checkpoint() -> Result<()> {
    let stub = Stub::start(NET).await?;
    let listener = stub.listener.as_ref().unwrap();
    let mut record = record()?;
    let old = record.checkpoint.wire();
    let (_owner, selected) = watch::channel(Some(selected(NET)));
    let mut ticket = stub.ticket(selected)?;
    let (slot, _control) = input::InputDeviceSlot::role_fixture(EPOCH)?;
    ticket.control = slot.role_epoch();
    let pending = format!("{ID}:extended:0");
    let (receipt, sent) = tokio::join!(
        poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
        role_shell(listener, &old, &pending),
    );
    sent?;
    let mut actor = ();
    let (result, sent) = tokio::join!(
        receipt?.apply(&mut actor, async |_, _| Ok(Preparation::<()>::NoSlot),
            |_, _, _| Ok(())),
        role_shell(listener, &old, &pending),
    );
    sent?;
    assert!(result.is_err(), "Volatile actor success must not advance the role checkpoint");
    assert_eq!(record.checkpoint.wire(), old);
    Ok(())
}

#[tokio::test]
async fn unavailable_routes_keep_the_old_role_and_only_commit_terminal_status() -> Result<()> {
    let stub = Stub::start(NET).await?;
    let listener = stub.listener.as_ref().unwrap();
    let (_owner, selected) = watch::channel(Some(selected(NET)));
    let (slot, _control) = input::InputDeviceSlot::role_fixture(EPOCH)?;
    let pending = format!("{ID}:extended:0");
    for (status, preparation) in [("no_slot", Preparation::<()>::NoSlot), ("unavailable", Preparation::Unavailable)] {
        let mut record = record()?;
        let wire = record.checkpoint.wire();
        let mut ticket = stub.ticket(selected.clone())?;
        ticket.control = slot.role_epoch();
        let (receipt, sent) = tokio::join!(
            poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
            role_shell(listener, &wire, &pending),
        );
        sent?;
        let mut actor = ();
        let (committed, sent) = tokio::join!(
            receipt?.apply(&mut actor, async move |_, _| Ok(preparation), |_, staged, checkpoint| {
                assert!(staged.is_none());
                assert_eq!(checkpoint.checkpoint().wire(), format!("1:mirror:{status}:{ID}:extended"));
                checkpoint.stage(None)?.commit()
            }),
            role_shell(listener, &wire, &pending),
        );
        sent?;
        assert!(committed?);
        assert_eq!(record.checkpoint.effective, Role::Mirror);
    }
    Ok(())
}

#[tokio::test]
async fn legacy_request_cannot_start_preparation_or_commit() -> Result<()> {
    let stub = Stub::start(NET).await?;
    let (_owner, selected) = watch::channel(Some(selected(NET)));
    let ticket = stub.ticket(selected)?;
    let mut record = record()?;
    let expected = signed_poll(&record.authority, &format!("{BINDING}:{CHALLENGE}:0:{ID}:extended:0"));
    let (receipt, sent) = tokio::join!(
        poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
        shell_reply(stub.listener.as_ref().unwrap(), NET_SELECTOR, 18, &expected),
    );
    sent?;
    assert!(!receipt?.apply::<(), ()>(&mut (), async |_, _| { panic!("Legacy request reached prepare") },
        |_, _, _| panic!("Legacy request reached commit")).await?);
    assert_eq!(record.checkpoint.wire(), "0:mirror:capability:none:none");
    Ok(())
}

#[tokio::test]
async fn authenticated_actor_prepares_and_publishes_the_same_stable_pair() -> Result<()> {
    use crate::{admission::Admission, role_relay::{RoleRelay, RoleTargets}, DirectListeners};

    let stub = Stub::start(NET).await?;
    let listener = stub.listener.as_ref().unwrap();
    let mirror = DirectListeners::bind(0, 0).await?;
    let extended = DirectListeners::bind(0, 0).await?;
    let (_stop, shutdown) = watch::channel(false);
    let mut relay = RoleRelay::start(DirectListeners::bind(0, 0).await?,
        RoleTargets::from_listeners(&mirror.video, &mirror.input)?, shutdown).await?;
    let ports = relay.ports();
    let admission = Admission::default();
    let mut record = record()?;
    let profile_path = record.path.clone();

    async fn accept_probes(destination: &DirectListeners) -> Result<()> {
        let ((mut video, _), (mut control, _)) = timeout_at(deadline(), async {
            tokio::try_join!(destination.video.accept(), destination.input.accept())
        }).await??;
        assert_eq!(timeout_at(deadline(), video.read(&mut [0])).await??, 0);
        assert_eq!(timeout_at(deadline(), control.read(&mut [0])).await??, 0);
        Ok(())
    }

    // Both destinations retain the observed peer evidence for each visit.
    async fn pair_connected(relay_ports: crate::role_relay::RolePorts, destination: &DirectListeners) -> Result<()> {
        let (mut video, mut control) = tokio::try_join!(
            TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, relay_ports.video)),
            TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, relay_ports.control)),
        )?;
        video.write_u8(7).await?;
        control.write_u8(11).await?;
        let ((mut video, _), (mut control, _)) = timeout_at(deadline(), async {
            tokio::try_join!(destination.video.accept(), destination.input.accept())
        }).await??;
        assert_eq!(timeout_at(deadline(), video.read_u8()).await??, 7);
        assert_eq!(timeout_at(deadline(), control.read_u8()).await??, 11);
        Ok(())
    }
    accept_probes(&mirror).await?;
    pair_connected(ports, &mirror).await?;

    let (_owner, selected) = watch::channel(Some(selected(NET)));
    for (role, destination, id, revision, expected) in [
        (Role::Extended, &extended, ID, 0, "1:extended:confirmed:03030303030303030303030303030303:extended"),
        (Role::Mirror, &mirror, "06060606060606060606060606060606", 1, "2:mirror:confirmed:06060606060606060606060606060606:mirror"),
    ] {
        let wire = record.checkpoint.wire();
        let original_profile = fs::read(&profile_path)?;
        let pending = format!("{id}:{}:{revision}", role.wire());
        let mut ticket = stub.ticket(selected.clone())?;
        let (slot, _control) = input::InputDeviceSlot::role_fixture(EPOCH)?;
        ticket.control = slot.role_epoch();
        let (receipt, sent) = tokio::join!(
            poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
            role_shell(listener, &wire, &pending),
        );
        sent?;
        let before = relay.revision();
        let (committed, sent) = tokio::join!(
            receipt?.apply(&mut relay, async |relay, desired| {
                assert_eq!(role, desired);
                let admission = admission.enter().await.context("Role actor admission paused")?;
                let pair = relay.prepare(relay.revision(),
                    RoleTargets::from_listeners(&destination.video, &destination.input)?).await?;
                accept_probes(destination).await?;
                Ok(Preparation::Ready((pair, admission)))
            }, |relay, prepared, checkpoint| {
                let (pair, _admission) = prepared.context("No role pair prepared")?;
                assert_eq!(checkpoint.checkpoint().wire(), expected);
                let durable = checkpoint.stage((role == Role::Extended).then_some(1))?;
                relay.publish_if_current(pair, || {
                    assert_eq!(fs::read(&profile_path)?, original_profile);
                    durable.commit()
                })?;
                Ok(())
            }),
            role_shell(listener, &wire, &pending),
        );
        sent?;
        assert!(committed?);
        assert_ne!(relay.revision(), before);
        assert_eq!(relay.ports(), ports);
        let reopened = durable::load(authority(), profile_path.clone())?.context("Missing committed paired role")?;
        assert_eq!(reopened.checkpoint.wire(), expected);
        pair_connected(ports, destination).await?;
    }

    // The target accept task is gone after it has consumed both probes. The
    // prepared pair still owns the listener FDs, so connects alone succeed.
    let abandoned = DirectListeners::bind(0, 0).await?;
    let abandoned_address = abandoned.video.local_addr()?;
    let targets = RoleTargets::from_listeners(&abandoned.video, &abandoned.input)?;
    let (observed, probes) = tokio::sync::oneshot::channel();
    let backend = tokio::spawn(async move {
        let accepted = accept_probes(&abandoned).await;
        let _ = observed.send(accepted);
    });
    let wire = record.checkpoint.wire();
    let original_profile = fs::read(&profile_path)?;
    let desired = "07070707070707070707070707070707:extended:2";
    let mut ticket = stub.ticket(selected)?;
    let (slot, _control) = input::InputDeviceSlot::role_fixture(EPOCH)?;
    ticket.control = slot.role_epoch();
    let (receipt, sent) = tokio::join!(
        poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
        role_shell(listener, &wire, desired),
    );
    sent?;
    let before = relay.revision();
    let mut actor = (&mut relay, backend);
    let (committed, sent) = tokio::join!(
        receipt?.apply(&mut actor, async |(relay, backend), _| {
            let admission = admission.enter().await.context("Role actor admission paused")?;
            let pair = relay.prepare(relay.revision(), targets).await?;
            probes.await??;
            backend.await?;
            let _retired = TcpStream::connect(abandoned_address).await?;
            Ok(Preparation::Ready((pair, admission)))
        }, |(relay, backend), prepared, checkpoint| {
            let (pair, _admission) = prepared.context("No pair prepared")?;
            let durable = checkpoint.stage(Some(1))?;
            relay.publish_if_current(pair, || {
                ensure!(!backend.is_finished(), "Backend accept task ended");
                durable.commit()
            })?;
            Ok(())
        }),
        role_shell(listener, &wire, desired),
    );
    sent?;
    assert_eq!(committed.unwrap_err().to_string(), "Backend accept task ended");
    assert_eq!(record.checkpoint.wire(), wire);
    assert_eq!(fs::read(profile_path)?, original_profile);
    assert_eq!(relay.revision(), before);
    pair_connected(ports, &mirror).await?;
    Ok(())
}

#[cfg(not(feature = "inproc-encoder"))]
#[tokio::test]
#[ignore = "requires an explicitly bound private Dummy Xorg server"]
async fn authenticated_actor_commits_and_rolls_back_randr_route_and_profile() -> Result<()> {
    use crate::{admission::Admission, capture::{Codec, VideoPacket}, role_relay::{RolePorts, RoleRelay, RoleTargets},
        stream::{RoleVideoProbe, StreamConfig, StreamServer, VideoSessions},
        x11::role_output::tests::NativeRoleFixture, DirectListeners};
    use std::{cell::Cell, net::Ipv4Addr, sync::{Arc, atomic::AtomicBool}};
    use tokio::sync::broadcast;

    async fn serve(listener: &TcpListener, marker: u8) -> Result<()> {
        loop {
            let (mut socket, _) = listener.accept().await?;
            if socket.read_u8().await.is_ok() {
                socket.write_u8(marker).await?;
            }
        }
    }

    async fn verify(port: u16, marker: u8) -> Result<()> {
        let mut socket = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
        socket.write_u8(1).await?;
        assert_eq!(socket.read_u8().await?, marker);
        Ok(())
    }

    async fn verify_pair(ports: RolePorts, marker: u8) -> Result<()> {
        timeout_at(deadline(), async {
            tokio::try_join!(verify(ports.video, marker), verify(ports.control, marker + 1))
        }).await??;
        Ok(())
    }

    let stub = Stub::start(NET).await?;
    let listener = stub.listener.as_ref().unwrap();
    let layout = NativeRoleFixture::start()?;
    let mirror = DirectListeners::bind(0, 0).await?;
    let extended = DirectListeners::bind(0, 0).await?;
    let targets = |pair: &DirectListeners| RoleTargets::from_listeners(&pair.video, &pair.input);
    let mirror_targets = targets(&mirror)?;
    let extended_targets = targets(&extended)?;
    let ports = |pair: &DirectListeners| -> Result<_> { Ok(RolePorts {
        video: pair.video.local_addr()?.port(), control: pair.input.local_addr()?.port(),
    }) };
    let mirror_backend_ports = ports(&mirror)?;
    let extended_backend_ports = ports(&extended)?;
    let mut backends = tokio::task::JoinSet::new();
    let mirror_task = backends.spawn(async move { tokio::try_join!(serve(&mirror.video, 10), serve(&mirror.input, 11)) });
    let (_shutdown, shutdown) = watch::channel(false);
    let video_token = "a".repeat(64);
    let video_sessions = Arc::new(VideoSessions::default());
    let (rendered, video_rx) = broadcast::channel(8);
    let video_server = StreamServer::new(StreamConfig {
        video_port: extended_backend_ports.video, token: Some(video_token.clone()), ..Default::default()
    }, video_sessions.clone(), Arc::new(AtomicBool::new(false)));
    let stop_video = shutdown.clone();
    let extended_task = backends.spawn(async move {
        tokio::try_join!(video_server.run(video_rx, stop_video, Some(extended.video)), serve(&extended.input, 21))
    });
    let frame = || VideoPacket {
        codec: Codec::H264, raw_revision: None, data: bytes::Bytes::from_static(b"synthetic idr"),
        generation: video_sessions.generation(), is_idr: true, seq: 33, encoded_at: std::time::Instant::now(),
        codec_config: Some(bytes::Bytes::from_static(b"synthetic config")),
    };
    let mut relay = RoleRelay::start(DirectListeners::bind(0, 0).await?, mirror_targets.clone(), shutdown).await?;
    let ingress = relay.ports();
    verify_pair(ingress, 10).await?;

    let admission = Admission::default();
    let mut record = record()?;
    let profile = record.path.clone();
    let mut retained_video = None;

    for (role, id, revision, owner_changes) in [
        (Role::Extended, ID, 0, true),
        (Role::Extended, ID, 0, false),
        (Role::Mirror, "06060606060606060606060606060606", 1, false),
    ] {
        let (owner, selected) = watch::channel(Some(selected(NET)));
        let invalidate_owner = owner.clone();
        let wire = record.checkpoint.wire();
        let pending = format!("{id}:{}:{revision}", role.wire());
        let mut ticket = stub.ticket(selected)?;
        let (slot, _control) = input::InputDeviceSlot::role_fixture(EPOCH)?;
        ticket.control = slot.role_epoch();
        let before = layout.snapshot()?;
        let before_file = fs::read(&profile)?;
        let before_route = relay.revision();
        let (receipt, sent) = tokio::join!(
            poll_on(stub.address, &mut record, ticket, CHALLENGE, Path::new("/nonexistent-test-sysfs"), deadline()),
            role_shell(listener, &wire, &pending),
        );
        sent?;
        let extended = role == Role::Extended;
        let (destination, backend, task) = if extended {
            (&extended_targets, extended_backend_ports, &extended_task)
        } else {
            (&mirror_targets, mirror_backend_ports, &mirror_task)
        };
        let (committed, sent) = tokio::join!(
            receipt?.apply(&mut relay, async |relay, desired| {
                assert_eq!(desired, role);
                let admission = admission.enter().await.context("Role actor admission paused")?;
                let pair = relay.prepare(relay.revision(), destination.clone()).await?;
                let checks = Cell::new(0);
                let output = layout.prepare(extended, move || {
                    checks.set(checks.get() + 1);
                    // This growth makes three owner checks while priming.
                    // Lose the owner at the subsequent commit after ready.
                    if owner_changes && checks.get() == 4 {
                        invalidate_owner.send_replace(None);
                    }
                    Ok(())
                })?;
                let output = if extended {
                    verify(backend.control, 21).await?;
                    let probe = RoleVideoProbe::connect(backend.video, &video_token, rendered.subscribe(), video_sessions.clone()).await?;
                    let activated = std::time::Instant::now();
                    let output = output.prime()?;
                    // Separate native read verifies that the server grab is
                    // gone and the renderer can use the staged target mode.
                    layout.assert_transition(&before, &layout.snapshot()?, true);
                    video_sessions.wait_for_viewer().await;
                    video_sessions.publish_first_vaapi_idr(&rendered, frame());
                    RoleDestination::Extended { output, slot: 1, video: probe.ready_after(activated).await? }
                } else {
                    verify_pair(backend, 10).await?;
                    RoleDestination::Mirror(output)
                };
                Ok(Preparation::Ready(RoleTransition {
                    pair, output, _admission: admission,
                }))
            }, |relay, prepared, checkpoint| {
                retained_video = checkpoint.commit_route(relay, prepared.context("Physical role output was not staged")?, || {
                    ensure!(!task.is_finished(), "Fixture backend ended");
                    Ok(())
                })?;
                Ok(())
            }),
            role_shell(listener, &wire, &pending),
        );
        sent?;
        // Keep the original route owner alive in the two ordinary transitions.
        drop(owner);
        assert_eq!(relay.ports(), ingress);
        let after = layout.snapshot()?;
        let reopened = durable::load(authority(), profile.clone())?.context("Profile could not be reopened")?;
        if owner_changes {
            assert_eq!(committed.unwrap_err().to_string(), "Display role owner changed");
            assert_eq!(before_file, fs::read(&profile)?);
            assert_eq!(record.checkpoint.wire(), wire);
            assert_eq!(reopened.checkpoint.wire(), wire);
            assert_eq!(relay.revision(), before_route);
            after.assert_same(&before);
            video_sessions.close_generation();
        } else {
            assert!(committed?);
            assert_eq!(reopened.checkpoint.wire(), format!("{}:{}:confirmed:{id}:{}", revision + 1, role.wire(), role.wire()));
            assert_eq!(reopened.active_slot(), extended.then_some(1));
            assert_ne!(relay.revision(), before_route);
            layout.assert_transition(&before, &after, extended);
        }
        if extended && !owner_changes {
            assert!(retained_video.as_ref().is_some_and(|video| video.current()));
            verify(ingress.control, 21).await?;
            let probe = RoleVideoProbe::connect(ingress.video, &video_token, rendered.subscribe(), video_sessions.clone()).await?;
            let current = timeout_at(deadline(), async {
                tokio::select! {
                    proof = probe.ready_after(std::time::Instant::now()) => proof,
                    _ = video_sessions.restart_requested() => anyhow::bail!("The new role viewer required a cold encoder restart"),
                    _ = async {
                        loop {
                            video_sessions.publish_first_vaapi_idr(&rendered, frame());
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    } => unreachable!(),
                }
            }).await??;
            assert!(current.current());
            drop(retained_video.take());
        } else {
            verify_pair(ingress, 10).await?;
        }
    }
    relay.stop().await;
    backends.shutdown().await;
    Ok(())
}
