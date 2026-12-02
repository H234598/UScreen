use crate::{config, runtime};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::ffi::OsStr;
use std::io::ErrorKind;
use std::os::fd::OwnedFd;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::PathBuf;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};

const MAX_MESSAGE: u64 = 512;

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RateEdits {
    pub fps: Option<u32>,
    pub bitrate: Option<u32>,
    pub quality: Option<u32>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Reload {
    reload: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) adb_libusb: Option<bool>,
}

impl Reload {
    fn from_environment(value: Option<&OsStr>) -> Result<Self> {
        let adb_libusb = match value {
            None => None,
            Some(value) if value == "0" => Some(false),
            Some(value) if value == "1" => Some(true),
            Some(_) => anyhow::bail!("ADB_LIBUSB must be 0 or 1 for a live reload"),
        };
        Ok(Self { reload: true, adb_libusb })
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
pub(crate) enum Request {
    Reload(Reload),
    Rates(RateEdits),
}

impl RateEdits {
    pub(crate) fn matches(&self, config: &config::FileConfig) -> bool {
        (self.fps.is_some() || self.bitrate.is_some() || self.quality.is_some())
            && self.fps.is_none_or(|v| config.fps == v)
            && self.bitrate.is_none_or(|v| config.bitrate == v)
            && self.quality.is_none_or(|v| config.quality == v)
    }
}

fn socket_path() -> PathBuf {
    runtime::runtime_dir().join("rates.sock")
}

pub(crate) struct Listener {
    socket: UnixListener,
    path: PathBuf,
}

impl Listener {
    pub(crate) fn bind() -> Result<Self> {
        let path = socket_path();
        let socket = match UnixListener::bind(&path) {
            Err(error) if error.kind() == ErrorKind::AddrInUse => {
                let metadata = std::fs::symlink_metadata(&path)?;
                anyhow::ensure!(metadata.file_type().is_socket() && metadata.uid() == unsafe { libc::geteuid() },
                    "rate socket path is already occupied");
                match std::os::unix::net::UnixStream::connect(&path) {
                    Err(error) if error.kind() == ErrorKind::ConnectionRefused => {
                        std::fs::remove_file(&path)?;
                    }
                    _ => anyhow::bail!("rate socket already has an owner"),
                }
                UnixListener::bind(&path)?
            }
            other => other?,
        };
        Ok(Self { socket, path })
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub(crate) async fn accept(listener: &Option<Listener>) -> Option<UnixStream> {
    let Some(listener) = listener else { return std::future::pending().await };
    match listener.socket.accept().await {
        Ok((socket, _)) => Some(socket),
        Err(error) => {
            tracing::warn!("Failed to accept live video settings: {error}");
            None
        }
    }
}

fn same_user(socket: &UnixStream) -> bool {
    socket.peer_cred().is_ok_and(|peer| peer.uid() == unsafe { libc::geteuid() })
}

pub(crate) async fn receive(socket: &mut UnixStream) -> Result<Request> {
    anyhow::ensure!(same_user(socket), "Live control requires the daemon's user");
    tokio::time::timeout(Duration::from_secs(1), async {
        let mut bytes = Vec::new();
        socket.take(MAX_MESSAGE + 1).read_to_end(&mut bytes).await?;
        anyhow::ensure!(bytes.len() as u64 <= MAX_MESSAGE, "Invalid live control request");
        let request = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(!matches!(&request, Request::Reload(reload) if !reload.reload),
            "Invalid reload request");
        Ok(request)
    }).await.context("Timed out reading live control request")?
}

pub(crate) fn inherit_reply(fd: OwnedFd) -> Result<UnixStream> {
    let socket = std::os::unix::net::UnixStream::from(fd);
    anyhow::ensure!(socket.local_addr()?.as_pathname() == Some(socket_path().as_path()),
        "Inherited reply socket does not belong to the live control listener");
    socket.set_nonblocking(true)?;
    let socket = UnixStream::from_std(socket)?;
    anyhow::ensure!(same_user(&socket), "Inherited reply socket has a different user");
    Ok(socket)
}

pub(crate) async fn reply(socket: &mut UnixStream, result: Result<()>) {
    if !same_user(socket) {
        return;
    }
    let reply = match result {
        Ok(()) => "OK".to_owned(),
        Err(error) => error.to_string(),
    };
    let _ = tokio::time::timeout(Duration::from_secs(1), socket.write_all(reply.as_bytes())).await;
}

pub(crate) async fn request(edits: RateEdits) -> Result<()> {
    send(&serde_json::to_vec(&edits)?, Duration::from_secs(8)).await
}

pub(crate) async fn reload() -> Result<()> {
    // Omit an unset value so a legacy handler can still reload the executable.
    let request = Reload::from_environment(std::env::var_os("ADB_LIBUSB").as_deref())?;
    send(&serde_json::to_vec(&request)?, Duration::from_secs(35)).await
}

async fn send(request: &[u8], timeout: Duration) -> Result<()> {
    tokio::time::timeout(timeout, async {
        let mut socket = UnixStream::connect(socket_path()).await.context("Live host control is unavailable")?;
        socket.write_all(request).await?;
        socket.shutdown().await?;
        let mut reply = String::new();
        socket.take(MAX_MESSAGE).read_to_string(&mut reply).await?;
        anyhow::ensure!(reply == "OK", "{}", if reply.is_empty() { "The daemon did not confirm the changes" } else { &reply });
        Ok(())
    }).await.context("The daemon did not confirm the changes in time")?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reload_payload_can_request_the_unit_adb_usb_backend() {
        for (setting, expected, json) in [
            (None, None, r#"{"reload":true}"#),
            (Some("0"), Some(false), r#"{"reload":true,"adb_libusb":false}"#),
            (Some("1"), Some(true), r#"{"reload":true,"adb_libusb":true}"#),
        ] {
            let request = Reload::from_environment(setting.map(OsStr::new)).unwrap();
            assert_eq!(serde_json::to_string(&request).unwrap(), json);
            let Request::Reload(decoded) = serde_json::from_str(json).unwrap() else { panic!("expected reload") };
            assert_eq!(decoded.adb_libusb, expected);
            assert_eq!(serde_json::to_string(&decoded).unwrap(), json);
        }
        assert!(Reload::from_environment(Some(OsStr::new("yes"))).is_err());
        assert!(serde_json::from_str::<Request>(r#"{"reload":true,"adb_libusb":"1"}"#).is_err());
        assert!(serde_json::from_str::<Request>(r#"{"reload":true,"PATH":"/tmp"}"#).is_err());
    }
}
