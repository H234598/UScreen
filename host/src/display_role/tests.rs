use super::*;
use std::{fs, time::Duration};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpSocket, TcpStream}};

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

fn profile() -> config::FileConfig {
    let mut profile = config::FileConfig { require_token: true, ..Default::default() };
    profile.tablets.entry(HARDWARE.into()).or_default().mirror_source = Some("Desk".into());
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

fn record() -> Result<PersistedRole> {
    PersistedRole::from_record(authority(), "0:mirror:capability:none:none")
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
    receipt?.consume(|reply, checkpoint| {
        let Reply::Current(request) = reply else { bail!("Expected current role request") };
        assert_eq!(request.role(), Role::Extended);
        assert_eq!(checkpoint.resolve(&request, Outcome::Confirmed)?.wire(), format!("1:extended:confirmed:{ID}:extended"));
        Ok(())
    })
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
        assert!(receipt.consume::<()>(|_, _| panic!("Stale owner reached consumer")).is_err());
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
    assert!(receipt.consume::<()>(|_, _| panic!("Deauthorized USB reached consumer")).is_err());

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
    assert!(matches!(receipt.consume::<()>(|_, _| panic!("Expired role receipt reached consumer")),
        Err(error) if error.to_string() == "Display role exchange expired"));
    Ok(())
}
