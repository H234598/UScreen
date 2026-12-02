use anyhow::{Context, Result};
use std::{io, path::Path, time::Duration};
use tokio::{io::{AsyncWrite, AsyncWriteExt}, process::Command, time::Instant};

mod gate;
mod readers;

pub(super) fn command(device: &Path, filter: Option<&str>) -> Command {
    let mut command = Command::new("ffmpeg");
    // Tablet H.264 starts with codec parameters. Bound probing even when a quiet scene sends few bytes.
    command.args(["-hide_banner", "-loglevel", "error", "-nostdin", "-probesize", "32768",
                  "-analyzeduration", "120000", "-flags", "low_delay", "-f", "h264", "-i", "pipe:0",
                  "-an"]);
    if let Some(filter) = filter {
        command.args(["-vf", filter]);
    }
    // Bound the output encoder's queue at an idle drain boundary. Leave
    // the input decoder's threading and probing behavior unchanged.
    command.args(["-threads", "1", "-pix_fmt", "yuyv422", "-f", "v4l2"]).arg(device);
    command
}

// Only gate a camera after the existing FFmpeg writer has made it
// discoverable. Keep that writer alive while waiting for a real client.
pub(super) struct Activity {
    gate: gate::CameraGate,
    discovery: Option<readers::Discovery>,
    readers: Option<readers::Readers>,
    next_probe: Instant,
    probe_until: Instant,
}

impl Activity {
    pub(super) fn new(device: &Path) -> Option<Self> {
        let discovery = readers::Discovery::new(device)?;
        let now = Instant::now();
        Some(Self {
            gate: gate::CameraGate::default(),
            discovery: Some(discovery),
            readers: None,
            next_probe: now,
            probe_until: now + Duration::from_secs(8),
        })
    }

    pub(super) async fn changed(camera: &mut Option<Self>) -> Vec<bytes::Bytes> {
        let Some(state) = camera else { return std::future::pending().await };
        let Some(readers) = &mut state.readers else { return std::future::pending().await };
        match readers.changed().await {
            Ok(()) => {
                state.gate.readers(readers.active);
                Vec::new()
            }
            Err(error) => {
                tracing::debug!("Camera reader events unavailable: {error}");
                state.continuous()
            }
        }
    }

    fn continuous(&mut self) -> Vec<bytes::Bytes> {
        self.discovery = None;
        self.readers = None;
        self.gate.fallback()
    }

    pub(super) fn input(&mut self, data: bytes::Bytes) -> Result<Vec<bytes::Bytes>> {
        if let Some(discovery) = &self.discovery {
            let now = Instant::now();
            if now >= self.next_probe {
                self.next_probe = now + Duration::from_millis(50);
                match discovery.probe() {
                    Ok(Some(readers)) => {
                        self.discovery = None;
                        self.readers = Some(readers);
                    }
                    Ok(None) if now < self.probe_until => {}
                    result => {
                        if let Err(error) = result {
                            tracing::debug!("Camera reader events unavailable: {error}");
                        }
                        let mut output = self.continuous();
                        output.push(data);
                        return Ok(output);
                    }
                }
            }
        }
        if let Some(readers) = &self.readers {
            self.gate.readers(readers.active);
        }
        let output = self.gate.input(data)?;
        if !self.gate.usable() {
            self.discovery = None;
            self.readers = None;
        }
        Ok(output)
    }
}

pub(super) async fn write(stdin: &mut (impl AsyncWrite + Unpin), pending: Vec<bytes::Bytes>) -> Result<()> {
    if pending.is_empty() {
        return Ok(());
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        for bytes in &pending {
            stdin.write_all(bytes).await?;
        }
        Ok::<(), io::Error>(())
    }).await.context("The Linux webcam stopped accepting video")?
        .context("Could not write to the Linux webcam")
}
