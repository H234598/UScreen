//! On-demand H.264 streams for EVDI previews and physical X11 outputs.
//! An authenticated viewer owns its encoder child and any required FIFO.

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

pub async fn x11grab_available() -> bool {
    let probe = Command::new("ffmpeg")
        .args(["-hide_banner", "-devices"])
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output();
    matches!(tokio::time::timeout(Duration::from_secs(3), probe).await,
        Ok(Ok(output)) if output.status.success()
            && String::from_utf8_lossy(&output.stdout).lines()
                .any(|line| line.split_whitespace().nth(1) == Some("x11grab")))
}

#[derive(Clone)]
enum Source {
    Evdi {
        size: watch::Receiver<Option<(u32, u32)>>,
        fifo_base: PathBuf,
    },
    Desktop {
        region: crate::x11::DesktopRegion,
        preview: bool,
    },
}

pub struct PreviewServer {
    listener: TcpListener,
    token: String,
    source: Source,
    readers: usize,
}

pub(crate) fn dimensions((sw, sh): (u32, u32)) -> (u32, u32) {
    fit_dimensions((sw, sh), (960, 600))
}

fn fit_dimensions((sw, sh): (u32, u32), (max_width, max_height): (u32, u32)) -> (u32, u32) {
    let (mut w, mut h) = (sw, sh);
    if u64::from(w) * u64::from(max_height) > u64::from(h) * u64::from(max_width) {
        if w > max_width {
            h = ((u64::from(h) * u64::from(max_width) + u64::from(w / 2)) / u64::from(w)) as u32;
            w = max_width;
        }
    } else if h > max_height {
        w = ((u64::from(w) * u64::from(max_height) + u64::from(h / 2)) / u64::from(h)) as u32;
        h = max_height;
    }
    (((w + 1) & !1).clamp(2, max_width), ((h + 1) & !1).clamp(2, max_height))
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
        let source = Source::Evdi {
            size: source_size, fifo_base: crate::runtime::preview_fifo_path_for(instance),
        };
        let (port, handle) = match Self::spawn(source, token, 1, shutdown) {
            Ok(result) => result,
            Err(error) => { warn!(instance, "Could not bind preview listener: {error:#}"); return None; }
        };
        info!(port, instance, "Preview listener ready");
        Some((port, handle))
    }

    pub fn start_desktop(region: crate::x11::DesktopRegion, preview: bool, token: &str, readers: usize,
        shutdown: watch::Receiver<bool>) -> Result<(u16, tokio::task::JoinHandle<()>)> {
        Self::spawn(Source::Desktop { region, preview }, token, readers, shutdown)
    }

    fn spawn(source: Source, token: &str, readers: usize, shutdown: watch::Receiver<bool>)
        -> Result<(u16, tokio::task::JoinHandle<()>)> {
        let tcp = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        tcp.set_nonblocking(true)?;
        let port = tcp.local_addr()?.port();
        let server = Self { listener: TcpListener::from_std(tcp)?, token: token.to_owned(), source, readers };
        let handle = tokio::spawn(async move {
            if let Err(error) = server.run(shutdown).await {
                warn!(port, "Mirror video listener failed: {error:#}");
            }
        });
        Ok((port, handle))
    }

    async fn run(self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let readers = std::sync::Arc::new(Semaphore::new(self.readers));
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
            let Ok(permit) = readers.clone().try_acquire_owned() else { continue };
            let token = self.token.clone();
            let stop = shutdown.clone();
            let source = self.source.clone();
            clients.spawn(async move {
                let _permit = permit;
                let result = match source {
                    Source::Evdi { size, fifo_base } => serve(socket, &fifo_base, &token, size, stop).await,
                    Source::Desktop { region, preview } => serve_desktop(socket, &token, region, preview, stop).await,
                };
                if let Err(error) = result {
                    warn!(%peer, "Mirror video session ended: {error:#}");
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
               shutdown: watch::Receiver<bool>) -> Result<()> {
    authenticate(&mut socket, token).await?;
    let raw_size = {
        let source = tokio::time::timeout(START_TIMEOUT, size_rx.wait_for(Option::is_some)).await??;
        (*source).context("preview source unavailable")?
    };
    let size = dimensions(raw_size);
    let fifo = sized_fifo(fifo_base, size);
    create_fifo(&fifo)?;
    let _fifo_lease = FifoLease(fifo.clone());
    stream_encoder(socket, encoder_args(size, &fifo), Some((size_rx, raw_size)), shutdown).await
}

async fn authenticate(socket: &mut (impl AsyncRead + Unpin), token: &str) -> Result<()> {
    let mut presented = [0u8; 64];
    tokio::time::timeout(AUTH_TIMEOUT, socket.read_exact(&mut presented)).await??;
    let claimed = std::str::from_utf8(&presented).unwrap_or("");
    anyhow::ensure!(crate::runtime::token_matches(token, claimed), "invalid mirror video credential");
    Ok(())
}

fn desktop_encoder_args(region: crate::x11::DesktopRegion, preview: bool, display: &str) -> Vec<String> {
    let (fps, rate, buffer, crf, limit, preset) = if preview {
        (PREVIEW_FPS, PREVIEW_RATE_K, PREVIEW_BUFFER_K, 30, (960, 600), "veryfast")
    } else {
        (30, 8000, 1000, 23, (1920, 1200), "superfast")
    };
    let size = fit_dimensions((region.width, region.height), limit);
    let geometry = format!("{}x{}", region.width, region.height);
    let fps = fps.to_string();
    // x11grab timestamps start at the wall clock. Base the AVI timestamps on
    // the first captured frame so the muxer does not see billions of gaps.
    let filter = format!(
        "scale={}:{}:flags=fast_bilinear:out_color_matrix=bt709,setpts=PTS-STARTPTS",
        size.0, size.1,
    );
    vec![
        "-hide_banner", "-loglevel", "warning", "-fflags", "nobuffer", "-nofind_stream_info",
        "-f", "x11grab", "-video_size", &geometry, "-framerate", &fps,
        "-grab_x", &region.x.to_string(), "-grab_y", &region.y.to_string(), "-i", display,
        // Set the encoder rate explicitly. The X11 clock's microsecond time
        // base otherwise produces an out-of-spec H.264 macroblock rate.
        "-an", "-vf", &filter, "-r", &fps, "-pix_fmt", "yuv420p", "-colorspace", "bt709", "-color_range", "tv",
        "-c:v", "libx264", "-threads", "2", "-preset", preset, "-tune", "zerolatency",
        "-crf", &crf.to_string(), "-maxrate", &format!("{rate}k"), "-bufsize", &format!("{buffer}k"),
        "-bf", "0", "-g", &fps, "-keyint_min", &fps,
        "-x264-params", "scenecut=0:repeat-headers=1", "-flush_packets", "1", "-f", "avi", "pipe:1",
    ].into_iter().map(str::to_owned).collect()
}

async fn serve_desktop<S: AsyncRead + AsyncWrite + Unpin>(mut socket: S, token: &str,
    region: crate::x11::DesktopRegion, preview: bool, shutdown: watch::Receiver<bool>) -> Result<()> {
    authenticate(&mut socket, token).await?;
    let display = std::env::var("DISPLAY").context("Missing X11 display")?;
    stream_encoder(socket, desktop_encoder_args(region, preview, &display), None, shutdown).await
}

type SizeWatch = (watch::Receiver<Option<(u32, u32)>>, (u32, u32));

async fn stream_encoder<S: AsyncRead + AsyncWrite + Unpin>(mut socket: S, args: Vec<String>,
    mut size_watch: Option<SizeWatch>, mut shutdown: watch::Receiver<bool>) -> Result<()> {
    let mut child = Command::new("ffmpeg").args(args)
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
        let mut last_sent_config = None;
        let startup = tokio::time::sleep(START_TIMEOUT);
        tokio::pin!(startup);
        let mut frame_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let read = tokio::select! {
                _ = shutdown.wait_for(|stop| *stop) => break Ok(()),
                source_changed = async {
                    let Some((size_rx, raw_size)) = size_watch.as_mut() else { return std::future::pending().await };
                    size_rx.changed().await.is_err() || *size_rx.borrow() != Some(*raw_size)
                } => {
                    if source_changed { break Ok(()); }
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
                    // Every IDR already carries SPS/PPS. A separate copy is
                    // only needed when initializing or changing the decoder.
                    let config = packet.codec_config
                        .filter(|config| last_sent_config.as_ref() != Some(config));
                    tokio::time::timeout(Duration::from_secs(3),
                        crate::stream::StreamServer::write_frame(&mut socket, seq, &packet.data,
                            config.as_deref())).await
                        .context("preview client held a frame for over 3 seconds")??;
                    if config.is_some() {
                        last_sent_config = config;
                    }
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
    fn desktop_profiles_crop_the_same_output_and_keep_pan_small() {
        let region = crate::x11::DesktopRegion { x: 1079, y: 1200, width: 1920, height: 1080 };
        for (preview, fps, scale, rate, preset) in [
            (true, "8", "960:540", "250k", "veryfast"),
            (false, "30", "1920:1080", "8000k", "superfast"),
        ] {
            let args = desktop_encoder_args(region, preview, ":0");
            let value = |key| args.windows(2).find(|pair| pair[0] == key).unwrap()[1].as_str();
            assert_eq!(value("-grab_x"), "1079");
            assert_eq!(value("-grab_y"), "1200");
            assert_eq!(value("-video_size"), "1920x1080");
            assert_eq!(value("-framerate"), fps);
            let input = args.iter().position(|arg| arg == "-i").unwrap();
            let output_rate = args.iter().position(|arg| arg == "-r").unwrap();
            assert!(output_rate > input);
            assert_eq!(value("-r"), fps);
            assert_eq!(value("-maxrate"), rate);
            assert_eq!(value("-preset"), preset);
            assert!(value("-vf").starts_with(&format!("scale={scale}:")));
            assert!(value("-vf").ends_with(",setpts=PTS-STARTPTS"));
        }
    }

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
    async fn separate_fifo_encoder_sends_first_idr_and_deduplicates_config() {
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
        let (first_received, send_remaining) = tokio::sync::oneshot::channel::<()>();
        let writer = tokio::spawn(async move {
            let mut raw = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    match tokio::net::unix::pipe::OpenOptions::new().open_sender(&fifo) {
                        Ok(raw) => return Ok::<_, std::io::Error>(raw),
                        Err(err) if err.kind() == ErrorKind::NotFound || err.raw_os_error() == Some(libc::ENXIO) => {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }).await??;
            let frame = vec![0x80u8; 320 * 200 * 3 / 2];
            raw.write_all(&frame).await?;
            // The next raw frame may be delayed on a still desktop.
            if send_remaining.await.is_ok() {
                for _ in 0..PREVIEW_FPS {
                    raw.write_all(&frame).await?;
                }
            }
            Ok::<_, anyhow::Error>(())
        });
        let got = tokio::time::timeout(Duration::from_secs(10), async {
            let mut first_received = Some(first_received);
            let mut config_count = 0;
            for seq in 0..=PREVIEW_FPS {
                let frame = loop {
                    let size = client.read_u32().await? as usize;
                    anyhow::ensure!((1..256 * 1024).contains(&size), "invalid frame size: {size}");
                    let mut packet = vec![0u8; size];
                    client.read_exact(&mut packet).await?;
                    if packet[0] == 0 {
                        config_count += 1;
                    } else {
                        break packet;
                    }
                };
                anyhow::ensure!(frame[0] == 1 && frame.get(1..5) == Some(&seq.to_be_bytes()),
                    "unexpected preview frame sequence {seq}");
                anyhow::ensure!(config_count == 1, "expected exactly one standalone decoder config");
                if seq == 0 || seq == PREVIEW_FPS {
                    for nal in [7, 8, 5] {
                        anyhow::ensure!(frame[5..].windows(4).any(|data| data[..3] == [0, 0, 1] && data[3] & 0x1f == nal),
                            "preview IDR {seq} is missing H.264 NAL type {nal}");
                    }
                }
                if let Some(ready) = first_received.take() {
                    let _ = ready.send(());
                }
            }
            Ok::<_, anyhow::Error>(())
        }).await;
        drop(client);
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await.unwrap();
        let writer_result = writer.await.unwrap();
        assert!(!fifo_check.exists(), "preview FIFO must follow the reader lifetime");
        writer_result.expect("write the first raw frame to the preview encoder");
        got.expect("preview must emit an IDR from the only raw frame").expect("read both preview IDRs");
    }
}
