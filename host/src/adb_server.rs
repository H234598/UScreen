use crate::adb_endpoint::{explicitly_configured, DEFAULT_ADDRESS};
use anyhow::{Context, Result};
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Command;
use tokio::sync::watch;
use tokio::task::JoinHandle;

const PROBE_TIMEOUT: Duration = Duration::from_millis(500);
const START_TIMEOUT: Duration = Duration::from_secs(8);
const TRACK_RETRY: Duration = Duration::from_secs(5);

pub fn managed_default() -> bool {
    std::env::var_os("USCREEN_MANAGE_ADB").as_deref() == Some("1".as_ref())
        && !explicitly_configured()
}

pub fn command() -> Command {
    let mut command = Command::new("adb");
    if managed_default() {
        // ADB treats numeric -H hosts as client-only endpoints. Even if the
        // server exits between the probe and this invocation, don't let this
        // client fork a replacement inside uscreen.service.
        command.env("ADB_SERVER_SOCKET", "tcp:127.0.0.1:5037");
    }
    command
}

pub async fn ensure() -> Result<()> {
    if !managed_default() {
        return Ok(());
    }
    let expected = client_protocol().await?;
    if let Some(actual) = probe(DEFAULT_ADDRESS).await? {
        return check_protocol(expected, actual);
    }

    // Start the listener itself, so an external server winning the bind
    // race is left intact. The scope inherits ADB's environment and survives
    // the launcher and the UScreen service's control-group shutdown.
    tokio::time::timeout(START_TIMEOUT, async {
        let output = Command::new("systemd-run")
            .args(["--user", "--scope", "--quiet", "--", "sh", "-c",
                   "adb server nodaemon </dev/null >/dev/null 2>&1 &"])
            .kill_on_drop(true).output().await?;
        anyhow::ensure!(output.status.success(), "could not start ADB in a separate user scope: {}",
                       String::from_utf8_lossy(&output.stderr).trim());
        loop {
            if let Some(actual) = probe(DEFAULT_ADDRESS).await? {
                return check_protocol(expected, actual);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.context("starting ADB in a separate user scope timed out")?
}

fn check_protocol(expected: u32, actual: u32) -> Result<()> {
    anyhow::ensure!(actual == expected,
                   "the running ADB server uses protocol {actual}, but the ADB client uses {expected}");
    Ok(())
}

async fn client_protocol() -> Result<u32> {
    let output = tokio::time::timeout(Duration::from_secs(2), Command::new("adb").arg("version")
        .kill_on_drop(true).output()).await.context("querying the ADB client version timed out")??;
    anyhow::ensure!(output.status.success(), "could not query the ADB client version");
    let text = std::str::from_utf8(&output.stdout)?;
    text.lines().find_map(|line| line.strip_prefix("Android Debug Bridge version 1.0.")?.trim().parse().ok())
        .context("could not read the protocol version from adb version")
}

pub async fn device_listing() -> Result<Vec<u8>> {
    query(DEFAULT_ADDRESS, b"000Ehost:devices-l")
        .await?
        .context("the ADB server stopped before listing devices")
}

/// Wake device reconciliation when the managed ADB server publishes a change.
/// The main watcher still gets a fresh listing before making routing decisions.
pub struct DeviceEvents {
    changes: watch::Receiver<Option<Vec<u8>>>,
    last_listing: Option<Vec<u8>>,
    task: Option<JoinHandle<()>>,
}

impl DeviceEvents {
    pub fn start() -> Self {
        let (wake, changes) = watch::channel(None);
        let task = managed_default().then(|| tokio::spawn(async move {
            loop {
                if let Err(error) = track_devices(DEFAULT_ADDRESS, &wake).await {
                    tracing::debug!(%error, "ADB device subscription interrupted");
                }
                tokio::time::sleep(TRACK_RETRY).await;
            }
        }));
        Self { changes, last_listing: None, task }
    }

    pub fn record_listing(&mut self, rows: Vec<u8>) {
        self.last_listing = Some(rows);
    }

    pub async fn changed(&mut self) {
        while self.changes.changed().await.is_ok() {
            let update = self.changes.borrow_and_update();
            // Compare before the next fresh read, so an event arriving during
            // that read stays queued. None means a live subscription closed.
            if update.is_none() || *update != self.last_listing {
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

async fn track_devices(address: SocketAddr, wake: &watch::Sender<Option<Vec<u8>>>) -> Result<()> {
    let (mut socket, initial) = tokio::time::timeout(PROBE_TIMEOUT, async {
        let mut socket = TcpStream::connect(address).await?;
        send_request(&mut socket, b"0014host:track-devices-l").await?;
        let initial = read_frame(&mut socket).await?;
        Ok::<_, anyhow::Error>((socket, initial))
    }).await.context("opening the ADB device subscription timed out")??;

    // The first frame may include a change that happened before subscribing.
    wake.send_replace(Some(initial));
    loop {
        match read_frame(&mut socket).await {
            Ok(frame) => {
                wake.send_if_modified(|previous| {
                    if previous.as_ref() == Some(&frame) {
                        return false;
                    }
                    *previous = Some(frame);
                    true
                });
            }
            Err(error) => {
                // Let the normal lifecycle check detect a stopped ADB server.
                wake.send_replace(None);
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
        Ok(Some(read_frame(&mut socket).await?))
    }).await.context("the ADB endpoint did not respond")?
}

async fn send_request(socket: &mut TcpStream, request: &[u8]) -> Result<()> {
    socket.write_all(request).await?;
    let mut status = [0; 4];
    socket.read_exact(&mut status).await?;
    anyhow::ensure!(&status == b"OKAY", "the ADB endpoint rejected the request");
    Ok(())
}

async fn read_frame(socket: &mut TcpStream) -> Result<Vec<u8>> {
    let mut length = [0; 4];
    // A healthy subscription may be idle indefinitely between frames.
    socket.read_exact(&mut length[..1]).await?;
    tokio::time::timeout(PROBE_TIMEOUT, async {
        socket.read_exact(&mut length[1..]).await?;
        let size = u16::from_str_radix(std::str::from_utf8(&length)?, 16)?;
        let mut reply = vec![0; usize::from(size)];
        socket.read_exact(&mut reply).await?;
        Ok(reply)
    }).await.context("reading an ADB frame timed out")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn tracker_does_not_wake_for_the_already_read_listing() {
        let (wake, changes) = watch::channel(None);
        let mut tracker = DeviceEvents { changes, last_listing: Some(b"previous".to_vec()), task: None };
        wake.send_replace(Some(b"previous".to_vec()));
        assert!(tokio::time::timeout(Duration::from_millis(10), tracker.changed()).await.is_err());
        wake.send_replace(Some(b"new".to_vec()));
        tokio::time::timeout(Duration::from_secs(1), tracker.changed()).await.unwrap();
        wake.send_replace(None);
        tokio::time::timeout(Duration::from_secs(1), tracker.changed()).await.unwrap();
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
        let (wake, mut updates) = watch::channel(None);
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
            let (wake, updates) = watch::channel(None);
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
