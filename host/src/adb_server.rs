use crate::adb_endpoint::{explicitly_configured, DEFAULT_ADDRESS};
use anyhow::{Context, Result};
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::Command;

const PROBE_TIMEOUT: Duration = Duration::from_millis(500);
const START_TIMEOUT: Duration = Duration::from_secs(8);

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

pub async fn device_listing() -> Result<String> {
    let rows = query(DEFAULT_ADDRESS, b"000Ehost:devices-l")
        .await?
        .context("the ADB server stopped before listing devices")?;
    Ok(String::from_utf8_lossy(&rows).into_owned())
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
        socket.write_all(request).await?;
        let mut header = [0; 8];
        socket.read_exact(&mut header).await?;
        anyhow::ensure!(&header[..4] == b"OKAY", "the ADB endpoint rejected the query");
        let size = u16::from_str_radix(std::str::from_utf8(&header[4..])?, 16)?;
        let mut reply = vec![0; usize::from(size)];
        socket.read_exact(&mut reply).await?;
        Ok(Some(reply))
    }).await.context("the ADB endpoint did not respond")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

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
