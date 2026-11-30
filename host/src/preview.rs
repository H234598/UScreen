//! Optional small H.264 rendition of the same EVDI NV12 source.
//! A reader owns its encoder child and size-bound FIFO. No reader means no
//! child, no raw-frame conversion, and no change to the normal stream.

use crate::capture::{Codec, H264AnnexBPacketizer};
use anyhow::{Context, Result};
use std::os::unix::fs::FileTypeExt;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::sync::{watch, Semaphore};
use tracing::{info, warn};

const AUTH_TIMEOUT: Duration = Duration::from_secs(3);
const START_TIMEOUT: Duration = Duration::from_secs(8);
const PREVIEW_FPS: u32 = 8;
// Offline 960x600/8 fps was 168.6 kbit/s with a 6,107-byte largest IDR.
// Start with headroom for text changes but keep a short, closed 1-second GOP.
const PREVIEW_RATE_K: u32 = 250;
const PREVIEW_BUFFER_K: u32 = 64;

pub async fn x264_available() -> bool {
    let probe = Command::new("ffmpeg")
        .args(["-hide_banner", "-encoders"])
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    matches!(tokio::time::timeout(Duration::from_secs(3), probe).await,
        Ok(Ok(output)) if output.status.success()
            && String::from_utf8_lossy(&output.stdout).lines()
                .any(|line| line.split_whitespace().nth(1) == Some("libx264")))
}

pub struct PreviewServer {
    listener: TcpListener,
    token: String,
    source_size: watch::Receiver<Option<(u32, u32)>>,
    fifo_base: PathBuf,
}

pub(crate) fn dimensions((sw, sh): (u32, u32)) -> (u32, u32) {
    let (mut w, mut h) = (sw, sh);
    if u64::from(w) * 600 > u64::from(h) * 960 {
        if w > 960 { h = ((u64::from(h) * 960 + u64::from(w / 2)) / u64::from(w)) as u32; w = 960; }
    } else if h > 600 {
        w = ((u64::from(w) * 600 + u64::from(h / 2)) / u64::from(h)) as u32;
        h = 600;
    }
    (((w + 1) & !1).clamp(2, 960), ((h + 1) & !1).clamp(2, 600))
}

impl PreviewServer {
    pub fn start(
        instance: u32,
        token: Option<&str>,
        codec: &str,
        source_size: watch::Receiver<Option<(u32, u32)>>,
        shutdown: watch::Receiver<bool>,
    ) -> Option<(u16, tokio::task::JoinHandle<()>)> {
        // Mirrors with an HEVC greeting keep their normal video port.
        let token = token.filter(|_| codec == Codec::H264.name())?;
        let bind = || -> Result<_> {
            let tcp = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
            tcp.set_nonblocking(true)?;
            let port = tcp.local_addr()?.port();
            Ok((port, TcpListener::from_std(tcp)?))
        };
        let (port, listener) = match bind() {
            Ok(bound) => bound,
            Err(error) => {
                warn!(instance, "Could not bind preview listener: {error:#}");
                return None;
            }
        };
        let server = Self {
            listener, token: token.to_owned(), source_size,
            fifo_base: crate::runtime::preview_fifo_path_for(instance),
        };
        info!(port, instance, "Preview listener ready");
        let handle = tokio::spawn(async move {
            if let Err(error) = server.run(shutdown).await {
                warn!(instance, "Preview listener failed: {error:#}");
            }
        });
        Some((port, handle))
    }

    async fn run(self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let one_reader = std::sync::Arc::new(Semaphore::new(1));
        let mut clients = tokio::task::JoinSet::new();
        loop {
            let accepted = tokio::select! {
                _ = shutdown.wait_for(|stop| *stop) => break,
                joined = clients.join_next(), if !clients.is_empty() => {
                    if let Some(Err(error)) = joined { warn!("Preview task failed: {error}"); }
                    continue;
                }
                accepted = self.listener.accept() => accepted,
            };
            let (socket, peer) = accepted?;
            socket.set_nodelay(true)?;
            crate::stream::StreamServer::set_send_buffer(&socket, 16 * 1024);
            let Ok(permit) = one_reader.clone().try_acquire_owned() else { continue };
            let token = self.token.clone();
            let size = self.source_size.clone();
            let stop = shutdown.clone();
            let fifo_base = self.fifo_base.clone();
            clients.spawn(async move {
                let _permit = permit;
                if let Err(error) = serve(socket, &fifo_base, &token, size, stop).await {
                    warn!(%peer, "Preview session ended: {error:#}");
                }
            });
        }
        clients.shutdown().await;
        Ok(())
    }
}

fn sized_fifo(base: &std::path::Path, (w, h): (u32, u32)) -> PathBuf {
    let mut name = base.as_os_str().to_os_string();
    name.push(format!(".{w}x{h}"));
    PathBuf::from(name)
}

fn create_fifo(path: &std::path::Path) -> Result<()> {
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        anyhow::ensure!(meta.file_type().is_fifo(), "preview path is not a FIFO: {}", path.display());
        std::fs::remove_file(path)?;
    }
    let c = std::ffi::CString::new(std::os::unix::ffi::OsStrExt::as_bytes(path.as_os_str()))?;
    let rc = unsafe { libc::mkfifo(c.as_ptr(), 0o600) };
    if rc != 0 { return Err(std::io::Error::last_os_error()).context("create preview FIFO"); }
    Ok(())
}

struct FifoLease(PathBuf);

impl Drop for FifoLease {
    fn drop(&mut self) { let _ = std::fs::remove_file(&self.0); }
}

fn encoder_args(size: (u32, u32), fifo: &std::path::Path) -> Vec<String> {
    let fps = PREVIEW_FPS.to_string();
    let rate = format!("{PREVIEW_RATE_K}k");
    let buffer = format!("{PREVIEW_BUFFER_K}k");
    let size_arg = format!("{}x{}", size.0, size.1);
    let fifo_arg = fifo.to_string_lossy();
    // The raw format is fully specified. With nobuffer, probing consumes the
    // first frame and can leave startup waiting for an idle keepalive.
    vec![
        "-hide_banner", "-loglevel", "warning", "-fflags", "nobuffer",
        "-nofind_stream_info",
        "-color_primaries", "bt709", "-color_trc", "bt709",
        "-colorspace", "bt709", "-color_range", "tv",
        "-f", "rawvideo", "-pix_fmt", "nv12", "-s", &size_arg,
        "-framerate", &fps, "-i", &fifo_arg,
        "-an", "-c:v", "libx264", "-preset", "veryfast", "-tune", "zerolatency",
        "-crf", "30", "-maxrate", &rate, "-bufsize", &buffer,
        "-bf", "0", "-g", &fps, "-keyint_min", &fps,
        "-x264-params", "scenecut=0:repeat-headers=1",
        "-flush_packets", "1", "-f", "avi", "pipe:1",
    ].into_iter().map(str::to_owned).collect()
}

async fn serve<S: AsyncRead + AsyncWrite + Unpin>(mut socket: S, fifo_base: &std::path::Path, token: &str,
               mut size_rx: watch::Receiver<Option<(u32, u32)>>,
               mut shutdown: watch::Receiver<bool>) -> Result<()> {
    let mut presented = [0u8; 64];
    tokio::time::timeout(AUTH_TIMEOUT, socket.read_exact(&mut presented)).await??;
    let claimed = std::str::from_utf8(&presented).unwrap_or("");
    anyhow::ensure!(crate::runtime::token_matches(token, claimed), "invalid preview credential");
    let raw_size = {
        let source = tokio::time::timeout(START_TIMEOUT, size_rx.wait_for(Option::is_some)).await??;
        (*source).context("preview source unavailable")?
    };
    let size = dimensions(raw_size);
    let fifo = sized_fifo(fifo_base, size);
    create_fifo(&fifo)?;
    let _fifo_lease = FifoLease(fifo.clone());
    let mut child = Command::new("ffmpeg").args(encoder_args(size, &fifo))
        .stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::inherit())
        .kill_on_drop(true).spawn().context("start preview encoder")?;
    let mut stdout = child.stdout.take().context("preview encoder stdout")?;
    let result = async {
        let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
        let mut avi = crate::avi::AviDemuxer::default();
        let mut buf = [0u8; 64 * 1024];
        let mut peer_read = [0u8; 1];
        let mut seq = 0u32;
        let mut first = true;
        let startup = tokio::time::sleep(START_TIMEOUT);
        tokio::pin!(startup);
        let mut frame_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let read = tokio::select! {
                _ = shutdown.wait_for(|stop| *stop) => break Ok(()),
                changed = size_rx.changed() => {
                    if changed.is_err() || *size_rx.borrow() != Some(raw_size) { break Ok(()); }
                    continue;
                }
                _ = &mut startup, if first => break Err(anyhow::anyhow!("preview encoder produced no IDR")),
                _ = tokio::time::sleep_until(frame_deadline), if !first => {
                    break Err(anyhow::anyhow!("preview encoder stopped producing frames"));
                }
                peer = socket.read(&mut peer_read) => {
                    peer?;
                    break Ok(());
                }
                read = stdout.read(&mut buf) => read?,
            };
            if read == 0 { break Err(anyhow::anyhow!("preview encoder exited")); }
            for frame in avi.push(&buf[..read])? {
                for packet in packetizer.push_frame(&frame) {
                    if first && (!packet.is_idr || packet.codec_config.is_none()) { continue; }
                    first = false;
                    tokio::time::timeout(Duration::from_secs(3),
                        crate::stream::StreamServer::write_frame(&mut socket, seq, &packet.data,
                            packet.codec_config.as_deref())).await
                        .context("preview client held a frame for over 3 seconds")??;
                    frame_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                    seq = seq.wrapping_add(1);
                }
            }
        }
    }.await;
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(1), child.wait()).await;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;
    use tokio::io::AsyncWriteExt;

    #[test]
    fn preview_never_upscales_or_exceeds_measured_profile() {
        for source in [(2960, 1848), (1920, 1200), (800, 480), (600, 960)] {
            let (w, h) = dimensions(source);
            assert!(w <= 960 && h <= 600 && w <= source.0 && h <= source.1);
            assert_eq!(w % 2, 0);
            assert_eq!(h % 2, 0);
        }
        assert_eq!(dimensions((1920, 1200)), (960, 600));
        assert_eq!(dimensions((2960, 1848)), (960, 600));
    }

    #[test]
    fn preview_encoder_starts_with_short_closed_gop_and_bounded_rate() {
        let args = encoder_args((960, 600), std::path::Path::new("/tmp/preview.fifo"));
        assert!(args.windows(2).any(|pair| pair == ["-g", "8"]));
        assert!(args.windows(2).any(|pair| pair == ["-maxrate", "250k"]));
        assert_eq!(PREVIEW_FPS, 8);
        assert_eq!(PREVIEW_RATE_K, 250);
        assert_eq!(PREVIEW_BUFFER_K, 64);
    }

    #[tokio::test]
    async fn separate_fifo_encoder_sends_idr_from_the_first_raw_frame() {
        if !std::process::Command::new("ffmpeg").arg("-version").output().is_ok() {
            return; // Optional external encoder is absent on this build host.
        }
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("preview.fifo");
        let fifo = sized_fifo(&base, (320, 200));
        let fifo_check = fifo.clone();
        let (mut client, server) = tokio::io::duplex(1 << 20);
        let token = "a".repeat(64);
        let (_size_tx, size_rx) = watch::channel(Some((320, 200)));
        let (_stop_tx, stop_rx) = watch::channel(false);
        let server_task = tokio::spawn(async move { serve(server, &base, &token, size_rx, stop_rx).await });
        client.write_all("a".repeat(64).as_bytes()).await.unwrap();
        let (release_writer, keep_fifo_open) = tokio::sync::oneshot::channel::<()>();
        let writer = tokio::spawn(async move {
            let raw = tokio::time::timeout(Duration::from_secs(5), async {
                let mut raw = loop {
                    match tokio::net::unix::pipe::OpenOptions::new().open_sender(&fifo) {
                        Ok(raw) => break raw,
                        Err(err) if err.kind() == ErrorKind::NotFound || err.raw_os_error() == Some(libc::ENXIO) => {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        Err(err) => return Err(err),
                    }
                };
                raw.write_all(&vec![0x80u8; 320 * 200 * 3 / 2]).await?;
                Ok(raw)
            }).await??;
            // The next raw frame may be delayed on a still desktop.
            let _ = keep_fifo_open.await;
            drop(raw);
            Ok::<_, anyhow::Error>(())
        });
        let got = tokio::time::timeout(Duration::from_secs(10), async {
            let mut saw_config = false;
            loop {
                let mut size = [0u8; 4];
                client.read_exact(&mut size).await?;
                let size = u32::from_be_bytes(size) as usize;
                anyhow::ensure!((1..256 * 1024).contains(&size), "invalid frame size: {size}");
                let mut packet = vec![0u8; size];
                client.read_exact(&mut packet).await?;
                if packet[0] == 0 { saw_config = true; }
                if packet[0] == 1 {
                    anyhow::ensure!(saw_config, "preview frame is missing codec configuration");
                    anyhow::ensure!(packet.get(1..5) == Some(&[0, 0, 0, 0]), "unexpected first preview sequence");
                    break Ok::<_, anyhow::Error>(packet.len());
                }
            }
        }).await;
        drop(release_writer);
        drop(client);
        let writer_result = writer.await.unwrap();
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await.unwrap();
        assert!(!fifo_check.exists(), "preview FIFO must follow the reader lifetime");
        writer_result.expect("write the first raw frame to the preview encoder");
        assert!(got.expect("preview must emit an IDR from the only raw frame").expect("read the first preview IDR") > 5);
    }
}
