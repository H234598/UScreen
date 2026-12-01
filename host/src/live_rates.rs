use crate::{config, runtime};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::io::ErrorKind;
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

pub(crate) async fn serve(mut socket: UnixStream, apply: impl FnOnce(RateEdits) -> Result<()>) {
    let same_user = socket.peer_cred().is_ok_and(|peer| peer.uid() == unsafe { libc::geteuid() });
    if !same_user {
        return;
    }
    let result = async {
        let mut request = Vec::new();
        (&mut socket).take(MAX_MESSAGE + 1).read_to_end(&mut request).await?;
        anyhow::ensure!(request.len() as u64 <= MAX_MESSAGE, "Invalid live video settings request");
        apply(serde_json::from_slice(&request)?)
    };
    let reply = match tokio::time::timeout(Duration::from_secs(1), result).await {
        Ok(Ok(())) => "OK".to_owned(),
        Ok(Err(error)) => error.to_string(),
        Err(_) => return,
    };
    let _ = tokio::time::timeout(Duration::from_secs(1), socket.write_all(reply.as_bytes())).await;
}

pub(crate) async fn request(edits: RateEdits) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(8), async {
        let mut socket = UnixStream::connect(socket_path()).await.context("Live video settings are unavailable")?;
        socket.write_all(&serde_json::to_vec(&edits)?).await?;
        socket.shutdown().await?;
        let mut reply = String::new();
        socket.take(MAX_MESSAGE).read_to_string(&mut reply).await?;
        anyhow::ensure!(reply == "OK", "{}", if reply.is_empty() { "The daemon did not confirm the changes" } else { &reply });
        Ok(())
    }).await.context("The daemon did not confirm the changes in time")?
}
