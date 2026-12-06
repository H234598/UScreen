use crate::adb_endpoint::{explicitly_configured, DEFAULT_ADDRESS};
use anyhow::{Context, Result};
use std::ffi::{CString, OsStr};
use std::fs::{self, File, Metadata};
use std::io::{ErrorKind, Read};
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::os::unix::{ffi::OsStrExt, fs::{MetadataExt, OpenOptionsExt}};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Command;
use tokio::sync::watch;
use tokio::task::JoinHandle;

const PROBE_TIMEOUT: Duration = Duration::from_millis(500);
const START_TIMEOUT: Duration = Duration::from_secs(8);
const TRACK_RETRY: Duration = Duration::from_secs(5);
const REVERSE_TIMEOUT: Duration = Duration::from_secs(2);
static MANAGED_EXECUTABLE: std::sync::Mutex<Option<PathBuf>> = std::sync::Mutex::new(None);

pub fn managed_default() -> bool {
    std::env::var_os("USCREEN_MANAGE_ADB").as_deref() == Some("1".as_ref())
        && !explicitly_configured()
}

pub fn command() -> Command {
    let managed = managed_default();
    let executable = managed.then(|| MANAGED_EXECUTABLE.lock().unwrap().clone()).flatten();
    let mut command = Command::new(executable.as_deref().unwrap_or_else(|| Path::new("adb")));
    if managed {
        // ADB treats numeric -H hosts as client-only endpoints. Even if the
        // server exits between the probe and this invocation, don't let this
        // client fork a replacement inside uscreen.service.
        command.env("ADB_SERVER_SOCKET", "tcp:127.0.0.1:5037");
    }
    command
}

#[derive(Default)]
pub struct ServerGuard {
    client: Option<VerifiedClient>,
}

struct VerifiedClient {
    candidate: ClientBinary,
    executable: PathBuf,
    protocol: u32,
}

impl ServerGuard {
    /// Return whether the listener was absent and had to be reestablished.
    pub async fn ensure(&mut self) -> Result<bool> {
        if !managed_default() {
            return Ok(false);
        }
        let expected = self.client_protocol().await?;
        if let Some(actual) = probe(DEFAULT_ADDRESS).await? {
            check_protocol(expected, actual)?;
            self.use_verified_executable();
            return Ok(false);
        }

        // A fresh exec check is cheap on this path and catches a missing
        // interpreter or library before opening a new server scope.
        self.client = None;
        let expected = self.client_protocol().await?;
        let executable = self.client.as_ref().map(|client| client.executable.as_os_str())
            .unwrap_or_else(|| OsStr::new("adb"));
        // Start the listener itself, so an external server winning the bind
        // race is left intact. The scope inherits ADB's environment and survives
        // the launcher and the UScreen service's control-group shutdown.
        tokio::time::timeout(START_TIMEOUT, async {
            let output = Command::new("systemd-run")
                .args(["--user", "--scope", "--quiet", "--", "sh", "-c",
                       "\"$1\" server nodaemon </dev/null >/dev/null 2>&1 &", "uscreen-adb"])
                .arg(executable)
                .kill_on_drop(true).output().await?;
            anyhow::ensure!(output.status.success(), "could not start ADB in a separate user scope: {}",
                           String::from_utf8_lossy(&output.stderr).trim());
            loop {
                if let Some(actual) = probe(DEFAULT_ADDRESS).await? {
                    return check_protocol(expected, actual);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }).await.context("starting ADB in a separate user scope timed out")??;
        self.use_verified_executable();
        Ok(true)
    }

    fn use_verified_executable(&self) {
        // Do not let a later exec failure silently fall through to a
        // different ADB somewhere else in PATH.
        *MANAGED_EXECUTABLE.lock().unwrap() = self.client.as_ref().map(|client| client.executable.clone());
    }

    async fn client_protocol(&mut self) -> Result<u32> {
        let executable = self.client.as_ref().map(|client| client.executable.clone());
        let (before, executable_identity) = tokio::task::spawn_blocking(move || {
            (client_binary(), executable.as_deref().and_then(file_identity))
        }).await?;
        if let Some(client) = &self.client {
            if before.as_ref() == Some(&client.candidate)
                && executable_identity.as_ref() == Some(&client.candidate.identity)
            {
                return Ok(client.protocol);
            }
        }
        self.client = None;
        let (version, installed) = query_client_version().await?;
        self.client = tokio::task::spawn_blocking(move || {
            let after = client_binary();
            anyhow::ensure!(before == after, "the ADB client changed while querying its version");
            Ok::<_, anyhow::Error>(after.zip(installed).and_then(|(candidate, executable)| {
                candidate.is_reported_executable(&executable)
                    .then_some(VerifiedClient { candidate, executable, protocol: version })
            }))
        }).await??;
        Ok(version)
    }
}

#[derive(PartialEq, Eq)]
struct ClientBinary {
    path: PathBuf,
    identity: FileIdentity,
}

#[derive(PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u64,
    size: u64,
    mode: u32,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl From<&Metadata> for FileIdentity {
    fn from(metadata: &Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            size: metadata.size(),
            mode: metadata.mode(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        }
    }
}

impl ClientBinary {
    fn is_reported_executable(&self, installed: &Path) -> bool {
        if !installed.is_absolute()
            || file_identity(installed).as_ref() != Some(&self.identity)
        {
            return false;
        }
        // Inspect the inode before opening it for reading, even if a PATH
        // entry was replaced with a FIFO or a device in the meantime.
        let Ok(handle) = File::options().read(true).custom_flags(libc::O_PATH).open(&self.path)
            else { return false };
        if !handle.metadata().is_ok_and(|metadata| self.identity == FileIdentity::from(&metadata)) {
            return false;
        }
        let Ok(mut file) = File::open(format!("/proc/self/fd/{}", handle.as_raw_fd())) else { return false };
        let mut magic = [0; 4];
        file.read_exact(&mut magic).is_ok() && &magic == b"\x7fELF"
    }
}

fn file_identity(path: &Path) -> Option<FileIdentity> {
    let metadata = fs::metadata(path).ok()?;
    metadata.is_file().then(|| FileIdentity::from(&metadata))
}

fn client_binary() -> Option<ClientBinary> {
    path_candidate(&std::env::var_os("PATH")?)
}

fn path_candidate(path: &OsStr) -> Option<ClientBinary> {
    for directory in std::env::split_paths(path) {
        let path = directory.join("adb");
        let metadata = match fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => continue,
            // Leave ambiguous PATH entries to the usual command lookup.
            _ => return None,
        };
        let name = CString::new(path.as_os_str().as_bytes()).ok()?;
        // The C string is valid for the duration of the read-only access check.
        if unsafe { libc::faccessat(libc::AT_FDCWD, name.as_ptr(), libc::X_OK, libc::AT_EACCESS) } != 0 {
            return None;
        }
        return Some(ClientBinary { path, identity: FileIdentity::from(&metadata) });
    }
    None
}

fn check_protocol(expected: u32, actual: u32) -> Result<()> {
    anyhow::ensure!(actual == expected,
                   "the running ADB server uses protocol {actual}, but the ADB client uses {expected}");
    Ok(())
}

async fn query_client_version() -> Result<(u32, Option<PathBuf>)> {
    let output = tokio::time::timeout(Duration::from_secs(2), Command::new("adb").arg("version")
        .kill_on_drop(true).output()).await.context("querying the ADB client version timed out")??;
    anyhow::ensure!(output.status.success(), "could not query the ADB client version");
    let text = std::str::from_utf8(&output.stdout)?;
    let version = text.lines().find_map(|line| line.strip_prefix("Android Debug Bridge version 1.0.")?.trim().parse().ok())
        .context("could not read the protocol version from adb version")?;
    let installed = text.lines().find_map(|line| line.strip_prefix("Installed as ").map(PathBuf::from));
    Ok((version, installed))
}

pub async fn device_listing() -> Result<Vec<u8>> {
    query(DEFAULT_ADDRESS, b"000Ehost:devices-l")
        .await?
        .context("the ADB server stopped before listing devices")
}

/// Read one tablet's reverse routes. None means the server lacks the
/// transport-selection extension, so the caller may use the legacy CLI.
pub async fn reverse_listing(serial: &str, transport_id: u64) -> Result<Option<String>> {
    let rows = query_reverse_listing(DEFAULT_ADDRESS, serial, transport_id).await?;
    Ok(rows.map(|rows| String::from_utf8_lossy(&rows).into_owned()))
}

async fn query_reverse_listing(address: SocketAddr, serial: &str, transport_id: u64) -> Result<Option<Vec<u8>>> {
    tokio::time::timeout(REVERSE_TIMEOUT, async {
        let Some(mut socket) = select_transport(address, serial, transport_id).await? else {
            return Ok(None);
        };
        send_request(&mut socket, b"0014reverse:list-forward").await?;
        Ok(Some(read_frame(&mut socket, REVERSE_TIMEOUT).await?))
    }).await.context("querying ADB reverse routes timed out")?
}

/// Bind both fixed ports after the Activity has stopped. False means both
/// selectors rejected the extension before any route could have changed.
pub async fn rebind_reverse_pair(serial: &str, transport_id: u64, ports: [(u16, u16); 2]) -> Result<bool> {
    rebind_reverse_pair_on(DEFAULT_ADDRESS, serial, transport_id, ports).await
}

async fn rebind_reverse_pair_on(address: SocketAddr, serial: &str, transport_id: u64,
    ports: [(u16, u16); 2]) -> Result<bool> {
    rebind_reverse_pair_fenced(address, serial, transport_id, ports, || Ok(())).await
}

/// Check retained device/route authority after opening both exact sockets
/// and before allowing either socket to mutate a reverse mapping.
pub(crate) async fn rebind_reverse_pair_fenced(
    address: SocketAddr, serial: &str, transport_id: u64, ports: [(u16, u16); 2],
    current: impl FnOnce() -> Result<()>,
) -> Result<bool> {
    tokio::time::timeout(REVERSE_TIMEOUT, async {
        let (video, control) = tokio::join!(
            select_transport(address, serial, transport_id),
            select_transport(address, serial, transport_id),
        );
        let (mut video, mut control) = match (video?, control?) {
            (Some(video), Some(control)) => (video, control),
            (None, None) => return Ok(false),
            _ => anyhow::bail!("ADB transport selection changed while opening reverse routes"),
        };
        current()?;
        // A failure on one port must not cancel the other command halfway
        // through. The caller treats either failure as an unconfirmed pair.
        let (video, control) = tokio::join!(set_reverse(&mut video, ports[0]), set_reverse(&mut control, ports[1]));
        video?;
        control?;
        Ok(true)
    }).await.context("setting the ADB reverse pair timed out")?
}

async fn set_reverse(socket: &mut TcpStream, (device, host): (u16, u16)) -> Result<()> {
    reverse_action(socket, format!("reverse:forward:tcp:{device};tcp:{host}"), device).await
}

async fn reverse_action(socket: &mut TcpStream, service: String, device: u16) -> Result<()> {
    let request = format!("{:04X}{service}", service.len());
    // The local ADB server acknowledges opening the service. Only adbd's
    // second status confirms that it bound the port on the tablet.
    send_request(socket, request.as_bytes()).await?;
    let mut status = [0; 4];
    socket.read_exact(&mut status).await?;
    if &status == b"FAIL" {
        let message = read_frame(socket, REVERSE_TIMEOUT).await?;
        anyhow::bail!("ADB reverse tcp:{device} failed: {}", String::from_utf8_lossy(&message));
    }
    anyhow::ensure!(&status == b"OKAY", "missing Android acknowledgement for reverse tcp:{device}");
    Ok(())
}

/// Roll back a cold role attach without touching a forwarding entry owned by
/// another process or a newly selected ADB transport.
pub(crate) async fn remove_role_reverse_if_ours(
    address: SocketAddr, serial: &str, transport_id: u64, ports: [(u16, u16); 2],
    current: impl Fn() -> Result<()>,
) -> Result<()> {
    let rows = query_reverse_listing(address, serial, transport_id).await?
        .context("ADB lacks the role reverse listing selector")?;
    let rows = std::str::from_utf8(&rows).context("Invalid ADB reverse listing")?;
    for (device, host) in ports {
        if !crate::reverse_maps(rows, device, host) { continue; }
        let Some(mut socket) = select_transport(address, serial, transport_id).await? else {
            anyhow::bail!("ADB cannot select the role reverse owner");
        };
        current()?;
        reverse_action(&mut socket, format!("reverse:killforward:tcp:{device}"), device).await?;
    }
    Ok(())
}

pub(crate) async fn select_transport(address: SocketAddr, serial: &str, transport_id: u64) -> Result<Option<TcpStream>> {
    let selector = format!("host:tport:serial:{serial}");
    let size = u16::try_from(selector.len()).context("ADB transport selector is too long")?;
    let request = format!("{size:04X}{selector}");
    let mut socket = tokio::time::timeout(PROBE_TIMEOUT, TcpStream::connect(address)).await??;
    socket.set_nodelay(true)?;
    let status = request_status(&mut socket, request.as_bytes()).await?;
    if &status == b"FAIL" {
        let message = read_frame(&mut socket, REVERSE_TIMEOUT).await?;
        if message == b"unknown host service" {
            return Ok(None);
        }
    }
    anyhow::ensure!(&status == b"OKAY", "ADB did not select the requested device");
    let mut selected = [0; 8];
    socket.read_exact(&mut selected).await?;
    // Pin both the serial and the ID on this socket. IDs are relative
    // to one ADB server and can be reused after it restarts.
    anyhow::ensure!(u64::from_ne_bytes(selected) == transport_id, "the ADB transport changed");
    Ok(Some(socket))
}

pub(crate) async fn selected_shell(mut socket: TcpStream, command: &str, max_reply: usize) -> Result<Vec<u8>> {
    // Explicit, noninteractive shell works with older adbd. The caller does
    // not put a private command into the host process arguments or logs.
    let service = format!("shell:{command}");
    let length = u16::try_from(service.len()).context("ADB shell request is too long")?;
    send_request(&mut socket, format!("{length:04X}{service}").as_bytes()).await?;
    let mut reply = Vec::new();
    socket.take(max_reply as u64 + 1).read_to_end(&mut reply).await?;
    anyhow::ensure!(reply.len() <= max_reply, "Oversize display role broadcast result");
    Ok(reply)
}

/// Wake device reconciliation when the managed ADB server publishes a change.
/// The main watcher still gets a fresh listing before making routing decisions.
pub struct DeviceEvents {
    changes: watch::Receiver<DeviceSnapshot>,
    last_listing: Option<Vec<u8>>,
    listed_generation: u64,
    task: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct DeviceSnapshot {
    rows: Option<Vec<u8>>,
    generation: u64,
    track_socket: Option<std::sync::Arc<TrackSocket>>,
}

#[derive(Clone)]
pub(crate) struct TrackedDevices(watch::Receiver<DeviceSnapshot>);

impl TrackedDevices {
    pub(crate) fn matches(&self, generation: u64, check: impl FnOnce(&[u8]) -> bool) -> bool {
        let snapshot = self.0.borrow();
        self.0.has_changed().is_ok() && snapshot.generation == generation
            && snapshot.rows.as_deref().is_some_and(check)
    }

    #[cfg(test)]
    pub(crate) fn fixture(rows: &[u8]) -> (Self, impl Fn(u64, &[u8])) {
        let (tx, rx) = watch::channel(DeviceSnapshot { rows: Some(rows.to_vec()), ..Default::default() });
        (Self(rx), move |generation, rows| {
            tx.send_replace(DeviceSnapshot { rows: Some(rows.to_vec()), generation, ..Default::default() });
        })
    }

    pub(crate) fn lease(&self, generation: u64, check: impl FnOnce(&[u8]) -> bool) -> Option<TrackLease> {
        let mut receiver = self.0.clone();
        let socket = {
            let snapshot = receiver.borrow_and_update();
            if snapshot.generation != generation || !snapshot.rows.as_deref().is_some_and(check) {
                return None;
            }
            snapshot.track_socket.clone()?
        };
        let lease = TrackLease { receiver, socket };
        lease.current().then_some(lease)
    }

    #[cfg(test)]
    pub(crate) fn track_fixture(address: SocketAddr) -> (Self, JoinHandle<Result<()>>) {
        let (tx, rx) = watch::channel(DeviceSnapshot::default());
        (Self(rx), tokio::spawn(async move { track_devices(address, &tx).await }))
    }
}

struct TrackSocket {
    address: SocketAddr,
    fd: std::os::fd::OwnedFd,
}

pub(crate) struct TrackLease {
    receiver: watch::Receiver<DeviceSnapshot>,
    socket: std::sync::Arc<TrackSocket>,
}

impl TrackLease {
    pub(crate) fn address(&self) -> SocketAddr {
        self.socket.address
    }

    pub(crate) fn current(&self) -> bool {
        // Check the existing subscription itself as well as published rows.
        // A dead local server or queued frame may precede the watch update.
        let mut fd = libc::pollfd { fd: self.socket.fd.as_raw_fd(), events: libc::POLLIN | libc::POLLRDHUP, revents: 0 };
        let idle = unsafe { libc::poll(&mut fd, 1, 0) } == 0;
        idle && self.receiver.has_changed().ok() == Some(false)
    }
}

impl DeviceEvents {
    pub fn start() -> Self {
        let (wake, changes) = watch::channel(DeviceSnapshot::default());
        let task = managed_default().then(|| tokio::spawn(async move {
            loop {
                if let Err(error) = track_devices(DEFAULT_ADDRESS, &wake).await {
                    tracing::debug!(%error, "ADB device subscription interrupted");
                }
                tokio::time::sleep(TRACK_RETRY).await;
            }
        }));
        Self { changes, last_listing: None, listed_generation: 0, task }
    }

    pub fn generation(&self) -> u64 {
        self.changes.borrow().generation
    }

    pub(crate) fn tracked(&self) -> TrackedDevices {
        TrackedDevices(self.changes.clone())
    }

    pub fn record_listing(&mut self, rows: Vec<u8>) {
        self.last_listing = Some(rows);
        self.listed_generation = self.generation();
    }

    pub async fn changed(&mut self) {
        while self.changes.changed().await.is_ok() {
            let update = self.changes.borrow_and_update();
            // Compare before the next fresh read, so an event arriving during
            // that read stays queued. Even an identical listing can follow
            // the loss of the previous subscription.
            if update.generation != self.listed_generation || update.rows != self.last_listing {
                return;
            }
        }
        std::future::pending().await
    }
}

impl Drop for DeviceEvents {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

async fn track_devices(address: SocketAddr, wake: &watch::Sender<DeviceSnapshot>) -> Result<()> {
    let (mut socket, initial) = tokio::time::timeout(PROBE_TIMEOUT, async {
        let mut socket = TcpStream::connect(address).await?;
        send_request(&mut socket, b"0014host:track-devices-l").await?;
        let initial = read_frame(&mut socket, PROBE_TIMEOUT).await?;
        Ok::<_, anyhow::Error>((socket, initial))
    }).await.context("opening the ADB device subscription timed out")??;

    // The first frame may include a change that happened before subscribing.
    let socket_witness = {
        use std::os::fd::AsFd;
        std::sync::Arc::new(TrackSocket { address: socket.peer_addr()?, fd: socket.as_fd().try_clone_to_owned()? })
    };
    wake.send_modify(|snapshot| {
        snapshot.rows = Some(initial);
        snapshot.track_socket = Some(socket_witness);
    });
    loop {
        match read_frame(&mut socket, PROBE_TIMEOUT).await {
            Ok(frame) => {
                wake.send_if_modified(|snapshot| {
                    if snapshot.rows.as_ref() == Some(&frame) {
                        return false;
                    }
                    snapshot.rows = Some(frame);
                    true
                });
            }
            Err(error) => {
                // A new server can reuse every transport ID in its first
                // listing. Keep the boundary even when watch coalesces rows.
                wake.send_modify(|snapshot| {
                    snapshot.rows = None;
                    snapshot.generation = snapshot.generation.wrapping_add(1);
                    snapshot.track_socket = None;
                });
                return Err(error);
            }
        }
    }
}

async fn probe(address: SocketAddr) -> Result<Option<u32>> {
    let Some(reply) = query(address, b"000Chost:version").await? else {
        return Ok(None);
    };
    anyhow::ensure!(reply.len() == 4, "invalid ADB protocol version response length");
    Ok(Some(u32::from_str_radix(std::str::from_utf8(&reply)?, 16)?))
}

async fn query(address: SocketAddr, request: &[u8]) -> Result<Option<Vec<u8>>> {
    let mut socket = match tokio::time::timeout(PROBE_TIMEOUT, TcpStream::connect(address)).await? {
        Ok(socket) => socket,
        Err(error) if error.kind() == ErrorKind::ConnectionRefused => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    tokio::time::timeout(PROBE_TIMEOUT, async {
        send_request(&mut socket, request).await?;
        Ok(Some(read_frame(&mut socket, PROBE_TIMEOUT).await?))
    }).await.context("the ADB endpoint did not respond")?
}

async fn send_request(socket: &mut TcpStream, request: &[u8]) -> Result<()> {
    let status = request_status(socket, request).await?;
    anyhow::ensure!(&status == b"OKAY", "the ADB endpoint rejected the request");
    Ok(())
}

async fn request_status(socket: &mut TcpStream, request: &[u8]) -> Result<[u8; 4]> {
    socket.write_all(request).await?;
    let mut status = [0; 4];
    socket.read_exact(&mut status).await?;
    Ok(status)
}

async fn read_frame(socket: &mut TcpStream, frame_timeout: Duration) -> Result<Vec<u8>> {
    let mut length = [0; 4];
    // A healthy subscription may be idle indefinitely between frames.
    socket.read_exact(&mut length[..1]).await?;
    tokio::time::timeout(frame_timeout, async {
        socket.read_exact(&mut length[1..]).await?;
        anyhow::ensure!(length.iter().all(u8::is_ascii_hexdigit), "invalid ADB frame length");
        let size = u16::from_str_radix(std::str::from_utf8(&length)?, 16)?;
        let mut reply = vec![0; usize::from(size)];
        socket.read_exact(&mut reply).await?;
        Ok(reply)
    }).await.context("reading an ADB frame timed out")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn role_track_rejects_pending_bytes_or_eof_before_watch_publication() -> Result<()> {
        use std::{os::fd::AsFd, sync::Arc};

        for eof in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let (client, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
            let client = client?;
            let (mut peer, _) = accepted?;
            let (_publisher, receiver) = watch::channel(DeviceSnapshot {
                rows: Some(b"fixture".to_vec()),
                track_socket: Some(Arc::new(TrackSocket { address, fd: client.as_fd().try_clone_to_owned()? })),
                ..Default::default()
            });
            let tracked = TrackedDevices(receiver);
            let lease = tracked.lease(0, |row| row == b"fixture").unwrap();
            assert!(lease.current());
            if eof {
                peer.shutdown().await?;
            } else {
                peer.write_all(b"0000").await?;
            }
            let available = tokio::time::timeout(PROBE_TIMEOUT, client.peek(&mut [0])).await??;
            assert_eq!(available, usize::from(!eof));
            assert_eq!(lease.receiver.has_changed().ok(), Some(false));
            assert!(!lease.current());
        }
        Ok(())
    }
    use tokio::sync::mpsc;

    const REVERSE_TEST_SERIAL: &str = "192.0.2.1:1234";
    const REVERSE_TEST_SELECTOR: &[u8; 36] = b"0020host:tport:serial:192.0.2.1:1234";

    #[tokio::test]
    async fn fenced_role_reverse_does_not_mutate_either_selected_socket_after_owner_loss() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let mock = tokio::spawn(async move {
            let (mut video, _) = listener.accept().await?;
            let (mut control, _) = listener.accept().await?;
            for socket in [&mut video, &mut control] {
                let mut selection = [0; REVERSE_TEST_SELECTOR.len()];
                socket.read_exact(&mut selection).await?;
                assert_eq!(&selection, REVERSE_TEST_SELECTOR);
                socket.write_all(b"OKAY").await?;
                socket.write_all(&19_u64.to_ne_bytes()).await?;
            }
            for socket in [&mut video, &mut control] {
                assert_eq!(socket.read(&mut [0]).await?, 0, "an unauthorized reverse command was sent");
            }
            Ok::<(), anyhow::Error>(())
        });
        let result = rebind_reverse_pair_fenced(address, REVERSE_TEST_SERIAL, 19, [(8890, 31890), (8891, 31891)],
            || anyhow::bail!("selected role owner retired")).await;
        assert_eq!(result.unwrap_err().root_cause().to_string(), "selected role owner retired");
        mock.await??;
        Ok(())
    }

    #[tokio::test]
    async fn reverse_listing_reads_only_after_selecting_the_expected_transport() {
        for rows in [b"".as_slice(), b"host-3 tcp:8890 tcp:8894\n".as_slice()] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let mock = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut selection = [0; REVERSE_TEST_SELECTOR.len()];
                socket.read_exact(&mut selection).await.unwrap();
                assert_eq!(&selection, REVERSE_TEST_SELECTOR);
                socket.write_all(b"OKAY").await.unwrap();
                socket.write_all(&19_u64.to_ne_bytes()).await.unwrap();
                let mut request = [0; 24];
                socket.read_exact(&mut request).await.unwrap();
                assert_eq!(&request, b"0014reverse:list-forward");
                socket.write_all(format!("OKAY{:04X}", rows.len()).as_bytes()).await.unwrap();
                socket.write_all(rows).await.unwrap();
            });
            let result = query_reverse_listing(address, REVERSE_TEST_SERIAL, 19).await.unwrap();
            assert_eq!(result.as_deref(), Some(rows));
            mock.await.unwrap();
        }
    }

    #[tokio::test]
    async fn reverse_listing_distinguishes_legacy_support_from_failed_queries() {
        let cases = [
            (b"FAIL0014unknown host service".as_slice(), None, true),
            (b"FAIL000Edevice offline".as_slice(), None, false),
            (b"OKAY".as_slice(), Some((18_u64, None)), false),
            (b"OKAY".as_slice(), Some((19_u64, Some(b"OKAY0005bad".as_slice()))), false),
            (b"OKAY".as_slice(), Some((19_u64, Some(b"OKAY+001x".as_slice()))), false),
        ];
        for (status, selected, unsupported) in cases {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let mock = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut selection = [0; REVERSE_TEST_SELECTOR.len()];
                socket.read_exact(&mut selection).await.unwrap();
                assert_eq!(&selection, REVERSE_TEST_SELECTOR);
                socket.write_all(status).await.unwrap();
                if let Some((id, response)) = selected {
                    socket.write_all(&id.to_ne_bytes()).await.unwrap();
                    if let Some(response) = response {
                        let mut request = [0; 24];
                        socket.read_exact(&mut request).await.unwrap();
                        assert_eq!(&request, b"0014reverse:list-forward");
                        socket.write_all(response).await.unwrap();
                    } else {
                        assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
                    }
                }
            });
            let result = query_reverse_listing(address, REVERSE_TEST_SERIAL, 19).await;
            if unsupported {
                assert_eq!(result.unwrap(), None);
            } else {
                assert!(result.is_err());
            }
            mock.await.unwrap();
        }
    }

    #[tokio::test]
    async fn reverse_pair_sends_both_requests_and_requires_both_android_acknowledgements() {
        let ports = [(8890, 31890), (8891, 31891)];
        for (secondary_reply, success) in [
            (b"OKAYOKAY00048891".as_slice(), true),
            (b"OKAYFAIL0009port busy".as_slice(), false),
            (b"OKAY".as_slice(), false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let mock = tokio::spawn(async move {
                let (mut video, _) = listener.accept().await.unwrap();
                let (mut control, _) = listener.accept().await.unwrap();
                for socket in [&mut video, &mut control] {
                    let mut selector = [0; REVERSE_TEST_SELECTOR.len()];
                    socket.read_exact(&mut selector).await.unwrap();
                    assert_eq!(&selector, REVERSE_TEST_SELECTOR);
                    socket.write_all(b"OKAY").await.unwrap();
                    socket.write_all(&19_u64.to_ne_bytes()).await.unwrap();
                }
                // Wait for both mutations before acknowledging either one.
                let mut requests = Vec::new();
                for socket in [&mut video, &mut control] {
                    requests.push(read_frame(socket, REVERSE_TIMEOUT).await.unwrap());
                }
                requests.sort_unstable();
                assert_eq!(requests, [b"reverse:forward:tcp:8890;tcp:31890".to_vec(),
                                      b"reverse:forward:tcp:8891;tcp:31891".to_vec()]);
                video.write_all(b"OKAYOKAY").await.unwrap();
                control.write_all(secondary_reply).await.unwrap();
            });
            let result = rebind_reverse_pair_on(address, REVERSE_TEST_SERIAL, 19, ports).await;
            if success {
                assert!(result.unwrap());
            } else {
                assert!(result.is_err());
            }
            mock.await.unwrap();
        }
    }

    #[tokio::test]
    async fn reverse_pair_selects_both_transports_before_mutating_either() {
        let selection = |id: u64| [b"OKAY".as_slice(), &id.to_ne_bytes()].concat();
        let unsupported = b"FAIL0014unknown host service".to_vec();
        for (first, second, legacy) in [
            (unsupported.clone(), unsupported.clone(), true),
            (selection(19), unsupported, false),
            (selection(19), selection(18), false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let mock = tokio::spawn(async move {
                let (mut first_socket, _) = listener.accept().await.unwrap();
                let (mut second_socket, _) = listener.accept().await.unwrap();
                for (socket, response) in [(&mut first_socket, first), (&mut second_socket, second)] {
                    let mut selector = [0; REVERSE_TEST_SELECTOR.len()];
                    socket.read_exact(&mut selector).await.unwrap();
                    assert_eq!(&selector, REVERSE_TEST_SELECTOR);
                    socket.write_all(&response).await.unwrap();
                }
                for socket in [&mut first_socket, &mut second_socket] {
                    assert_eq!(socket.read(&mut [0]).await.unwrap(), 0);
                }
            });
            let result = rebind_reverse_pair_on(address, REVERSE_TEST_SERIAL, 19, [(8890, 31890), (8891, 31891)]).await;
            if legacy {
                assert!(!result.unwrap());
            } else {
                assert!(result.is_err());
            }
            mock.await.unwrap();
        }
    }

    #[test]
    fn client_identity_follows_sdk_symlinks_and_changes_at_path_precedence() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("first");
        let sdk = dir.path().join("sdk");
        fs::create_dir(&first).unwrap();
        fs::create_dir(&sdk).unwrap();
        let write_executable = |path: &Path, contents: &[u8]| {
            fs::write(path, contents).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        };
        let original = dir.path().join("platform-tools-a");
        let updated = dir.path().join("platform-tools-b");
        write_executable(&original, b"\x7fELF41");
        write_executable(&updated, b"\x7fELF42");
        let command = sdk.join("adb");
        symlink(&original, &command).unwrap();
        let search = std::env::join_paths([&first, &sdk]).unwrap();
        let before = path_candidate(&search).unwrap();
        assert!(before.is_reported_executable(&original));
        assert!(!before.is_reported_executable(&updated));

        let replacement = sdk.join("adb.new");
        symlink(&updated, &replacement).unwrap();
        fs::rename(&replacement, &command).unwrap();
        let after = path_candidate(&search).unwrap();
        assert!(before != after);
        assert!(after.is_reported_executable(&updated));
        write_executable(&first.join("adb"), b"#!/bin/sh\n");
        let shadowed = path_candidate(&search).unwrap();
        assert!(after != shadowed);
        assert!(!shadowed.is_reported_executable(&first.join("adb")));
    }

    #[tokio::test]
    async fn tracker_does_not_wake_for_the_already_read_listing() {
        let (wake, changes) = watch::channel(DeviceSnapshot::default());
        let mut tracker = DeviceEvents { changes, last_listing: None, listed_generation: 0, task: None };
        tracker.record_listing(b"previous".to_vec());
        wake.send_modify(|snapshot| snapshot.rows = Some(b"previous".to_vec()));
        assert!(tokio::time::timeout(Duration::from_millis(10), tracker.changed()).await.is_err());
        wake.send_modify(|snapshot| snapshot.rows = Some(b"new".to_vec()));
        tokio::time::timeout(Duration::from_secs(1), tracker.changed()).await.unwrap();
        wake.send_modify(|snapshot| {
            snapshot.rows = None;
            snapshot.generation += 1;
        });
        tokio::time::timeout(Duration::from_secs(1), tracker.changed()).await.unwrap();
    }

    #[tokio::test]
    async fn tracker_keeps_the_server_boundary_when_a_transport_id_is_reused() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let rows = b"192.0.2.2:5555 device transport_id:7\n";
        let mock = tokio::spawn(async move {
            for stay_open in [false, true] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 24];
                socket.read_exact(&mut request).await.unwrap();
                assert_eq!(&request, b"0014host:track-devices-l");
                socket.write_all(format!("OKAY{:04x}", rows.len()).as_bytes()).await.unwrap();
                socket.write_all(rows).await.unwrap();
                if stay_open {
                    std::future::pending::<()>().await;
                }
            }
        });
        let (wake, mut updates) = watch::channel(DeviceSnapshot::default());
        let mut events = DeviceEvents { changes: updates.clone(), last_listing: None, listed_generation: 0, task: None };
        events.record_listing(rows.to_vec());

        assert!(track_devices(address, &wake).await.is_err());
        let replacement = tokio::spawn(async move { track_devices(address, &wake).await });
        tokio::time::timeout(Duration::from_secs(1), updates.wait_for(|snapshot| {
            snapshot.rows.as_deref() == Some(rows)
        })).await.unwrap().unwrap();

        // The intermediate EOF was replaced by the identical listing before
        // the consumer was scheduled, but its generation still forces a wake.
        tokio::time::timeout(Duration::from_secs(1), events.changed()).await.unwrap();
        assert_eq!(events.generation(), 1);
        replacement.abort();
        mock.abort();
    }

    #[tokio::test]
    async fn tracker_wakes_for_a_complete_change_and_for_disconnect() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (send, mut frames) = mpsc::channel::<&[u8]>(1);
        let mock = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 24];
            socket.read_exact(&mut request).await.unwrap();
            assert_eq!(&request, b"0014host:track-devices-l");
            socket.write_all(b"OKAY0003one").await.unwrap();
            while let Some(bytes) = frames.recv().await {
                socket.write_all(bytes).await.unwrap();
            }
        });
        let (wake, mut updates) = watch::channel(DeviceSnapshot::default());
        let tracker = tokio::spawn(async move { track_devices(address, &wake).await });

        tokio::time::timeout(Duration::from_secs(1), updates.changed()).await.unwrap().unwrap();
        send.send(b"0003one").await.unwrap();
        send.send(b"00").await.unwrap();
        assert!(tokio::time::timeout(Duration::from_millis(30), updates.changed()).await.is_err());
        send.send(b"00").await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), updates.changed()).await.unwrap().unwrap();

        drop(send);
        mock.await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), updates.changed()).await.unwrap().unwrap();
        assert!(tracker.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn tracker_rejects_unsupported_or_malformed_subscriptions() {
        for reply in [b"FAIL0004busy", b"OKAYnope0000"] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let mock = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 24];
                socket.read_exact(&mut request).await.unwrap();
                assert_eq!(&request, b"0014host:track-devices-l");
                socket.write_all(reply).await.unwrap();
            });
            let (wake, updates) = watch::channel(DeviceSnapshot::default());
            assert!(track_devices(address, &wake).await.is_err());
            assert!(!updates.has_changed().unwrap());
            mock.await.unwrap();
        }
    }

    #[tokio::test]
    async fn passive_adb_probe_distinguishes_listeners_and_missing_servers() {
        for reply in [b"OKAY00040029", b"FAIL0004busy"] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let mock = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 16];
                socket.read_exact(&mut request).await.unwrap();
                assert_eq!(&request, b"000Chost:version");
                socket.write_all(reply).await.unwrap();
            });
            let result = probe(address).await;
            mock.await.unwrap();
            if reply.starts_with(b"OKAY") {
                let actual = result.unwrap().unwrap();
                assert!(check_protocol(41, actual).is_ok());
                assert!(check_protocol(40, actual).is_err());
            } else {
                assert!(result.is_err());
            }
            assert_eq!(probe(address).await.unwrap(), None);
        }
    }
}
