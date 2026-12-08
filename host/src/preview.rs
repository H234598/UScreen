//! On-demand H.264 streams for EVDI previews and physical X11 outputs.
//! Each source and rendition has one encoder while it has authenticated viewers.

use crate::capture::{Codec, H264AnnexBPacketizer, VideoPacket};
use crate::latency::{MirrorVideoTiming, PreviewRefinementTarget};
use crate::stream::{MirrorViewers, PreviewWrite, StreamServer};
use anyhow::{Context, Result};
use bytes::BufMut;
use futures_util::FutureExt;
use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::sync::{broadcast, mpsc, watch, Mutex, OnceCell, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{debug, info, warn};

const AUTH_TIMEOUT: Duration = Duration::from_secs(3);
const START_TIMEOUT: Duration = Duration::from_secs(8);
const NATIVE_PREVIEW_PATH_TIMEOUT: Duration = Duration::from_secs(2);
// Three search paths, including the two libdir layouts. Include cache wait time.
const NATIVE_PREVIEW_PROBE_BUDGET: Duration = Duration::from_secs(6);
const NATIVE_DESKTOP_START_TIMEOUT: Duration = Duration::from_secs(2);
// Full capture emits at least every five 30 Hz samples. Retire a stalled
// child before the viewer timeout can end the lease and hide the failure.
const NATIVE_DESKTOP_FRAME_TIMEOUT: Duration = Duration::from_secs(2);
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const STATIC_PREVIEW_PULSE: Duration = Duration::from_secs(3);
const HQ_STILL_SUCCESSOR_INTERVAL: Duration = Duration::from_millis(111);
const HQ_REFINEMENT_SUCCESSORS: u8 = 2;
const PREVIEW_QUEUE: usize = 4;
const MAX_PENDING_AGE: Duration = Duration::from_millis(500);
const MAX_UNACKNOWLEDGED_FRAMES: usize = 4;
const MAX_UNACKNOWLEDGED_BYTES: usize = 16 * 1024;
const PAN_REOPEN_DECODER_PREFIX: usize = 4;
const EVDI_PREVIEW_FPS: u32 = 9;
const EVDI_PREVIEW_GOP: u32 = 8;
const EVDI_PREVIEW_DIMENSIONS: (u32, u32) = (960, 600);
const DESKTOP_PREVIEW_FPS: u32 = 8;
// Leave bandwidth for ADB control traffic without shrinking the buffer that
// preserves small text in keyframes. Keep a closed GOP for quick recovery.
const PREVIEW_RATE_K: u32 = 220;
const PREVIEW_BUFFER_K: u32 = 64;
// H.264 user_data_unregistered SEI. Old players can decode the same AU.
use crate::stream::KEEP_PICTURE_SEI;
const DESKTOP_FPS: u32 = 30;
// A listener forced to stop can still be dropping its lease when a replacement
// listener opens the same slot. Serialize pathname changes between both tasks.
static FIFO_PATHS: std::sync::Mutex<()> = std::sync::Mutex::new(());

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

#[derive(Clone, Copy, Default)]
pub struct DesktopDeduplication {
    full: bool,
    preview: bool,
}

pub async fn desktop_deduplication_available() -> DesktopDeduplication {
    let (full, preview) = tokio::join!(probe_desktop_deduplication(false), probe_desktop_deduplication(true));
    DesktopDeduplication { full, preview }
}

async fn probe_desktop_deduplication(preview: bool) -> bool {
    // Exercise both filter graphs and their output options. FFmpeg builds
    // may differ in the pixel formats supported by mpdecimate.
    let fps = if preview { DESKTOP_PREVIEW_FPS } else { DESKTOP_FPS };
    let probe = Command::new("ffmpeg")
        .args(["-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i",
               &format!("color=s=16x16:r={fps},format=bgr0"), "-t", "1.2"])
        .args(desktop_output_args((16, 16), preview, true))
        .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null())
        .kill_on_drop(true)
        .status();
    matches!(tokio::time::timeout(Duration::from_secs(3), probe).await, Ok(Ok(status)) if status.success())
}

enum Source {
    Evdi {
        raw: Arc<EvdiPreviewSource>,
        rendition: EvdiRendition,
    },
    Desktop {
        region: crate::x11::DesktopRegion,
        preview: bool,
        deduplicate: watch::Receiver<DesktopDeduplication>,
        native_failed: AtomicBool,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EvdiRendition {
    Constrained,
    HighQuality,
}

impl EvdiRendition {
    fn encoding_limits(self) -> (u32, u32, u32) {
        match self {
            Self::Constrained => (PREVIEW_RATE_K, PREVIEW_BUFFER_K, 30),
            Self::HighQuality => (800, 192, 22),
        }
    }

    fn in_flight_bytes(self) -> usize {
        match self {
            Self::Constrained => MAX_UNACKNOWLEDGED_BYTES,
            Self::HighQuality => {
                // Some decoders present only after a third packet arrives.
                // Allow three encoder buffer sizes while retaining the frame cap.
                let (_, buffer_kbits, _) = self.encoding_limits();
                3 * buffer_kbits as usize * 1000 / 8
            }
        }
    }
}

type FrameSize = (u32, u32);
type PreviewProducerWatch = watch::Receiver<Option<crate::capture::PreviewFifoProducer>>;

async fn preview_producer_changed(owner: &mut Option<PreviewProducerWatch>,
    expected: Option<crate::capture::PreviewFifoProducer>) {
    if let Some(owner) = owner {
        let _ = owner.wait_for(|current| *current != expected).await;
    } else {
        std::future::pending::<()>().await;
    }
}

struct EvdiPreviewSource {
    size: watch::Receiver<Option<FrameSize>>,
    fifo_base: PathBuf,
    producer: Option<PreviewProducerWatch>,
    run: Mutex<Option<RawPreviewRun>>,
}

struct RawPreviewRun {
    lease: Weak<RawPreviewLease>,
    task: JoinHandle<()>,
}

impl Drop for RawPreviewRun {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct RawPreviewLease {
    size: FrameSize,
    producer: Option<crate::capture::PreviewFifoProducer>,
    producer_watch: Option<PreviewProducerWatch>,
    mode: watch::Receiver<Option<FrameSize>>,
    frames: watch::Receiver<Option<RawPreviewFrame>>,
    error: Arc<OnceLock<anyhow::Error>>,
    _lifetime: watch::Sender<()>,
}

#[derive(Clone)]
struct RawPreviewFrame {
    pixels: Arc<Vec<u8>>,
    revision: u64,
}

impl EvdiPreviewSource {
    #[cfg(test)]
    fn new(size: watch::Receiver<Option<FrameSize>>, fifo_base: PathBuf) -> Self {
        Self { size, fifo_base, producer: None, run: Mutex::new(None) }
    }

    fn with_producer(size: watch::Receiver<Option<FrameSize>>, fifo_base: PathBuf,
        producer: PreviewProducerWatch) -> Self {
        Self { size, fifo_base, producer: Some(producer), run: Mutex::new(None) }
    }

    async fn subscribe(&self, size: FrameSize, admission: crate::admission::Admission) -> Option<Arc<RawPreviewLease>> {
        loop {
            if *self.size.borrow() != Some(size) {
                return None;
            }
            let mut producer_watch = self.producer.clone();
            let producer = if let Some(owner) = producer_watch.as_mut() {
                loop {
                    if let Some(current) = *owner.borrow_and_update() {
                        break Some(current);
                    }
                    let mut size_rx = self.size.clone();
                    tokio::select! {
                        changed = owner.changed() => if changed.is_err() { return None },
                        _ = size_rx.wait_for(|mode| *mode != Some(size)) => return None,
                    }
                }
            } else {
                None
            };

            let mut run = self.run.lock().await;
            if *self.size.borrow() != Some(size) {
                return None;
            }
            if producer_watch.as_ref().is_some_and(|owner| *owner.borrow() != producer) {
                continue;
            }
            if let Some(lease) = run.as_ref().and_then(|current| current.lease.upgrade())
                .filter(|lease| lease.size == size && lease.producer == producer
                    && lease.frames.has_changed().is_ok())
            {
                return Some(lease);
            }
            if let Some(old) = run.as_mut() {
                // A replacement may not open the FIFO until its previous reader retires.
                let _ = (&mut old.task).await;
                *run = None;
                continue;
            }
            let mut size_rx = self.size.clone();
            if *size_rx.borrow_and_update() != Some(size) {
                return None;
            }
            if producer_watch.as_ref().is_some_and(|owner| *owner.borrow() != producer) {
                continue;
            }
            let (frames_tx, frames) = watch::channel(None);
            let (lifetime, idle) = watch::channel(());
            let error = Arc::new(OnceLock::new());
            let lease = Arc::new(RawPreviewLease {
                size, producer, producer_watch: producer_watch.clone(), mode: size_rx.clone(),
                frames, error: error.clone(), _lifetime: lifetime,
            });
            let fifo = preview_fifo(&self.fifo_base, dimensions(size), producer);
            let task = tokio::spawn(async move {
                if let Err(failure) = read_raw_preview(fifo, size, producer, producer_watch,
                    size_rx, idle, &frames_tx, admission).await {
                    let _ = error.set(failure);
                }
            });
            *run = Some(RawPreviewRun { lease: Arc::downgrade(&lease), task });
            return Some(lease);
        }
    }

    async fn reap(&self) {
        let mut run = self.run.lock().await;
        if let Some(current) = run.as_mut() {
            let _ = (&mut current.task).await;
        }
        *run = None;
    }

    async fn reap_idle(&self) {
        let mut run = self.run.lock().await;
        if let Some(current) = run.as_mut().filter(|current| current.lease.strong_count() == 0) {
            let _ = (&mut current.task).await;
            *run = None;
        }
    }
}

struct SharedEncoder {
    source: Arc<Source>,
    run: Mutex<Option<EncoderRun>>,
    admission: crate::admission::Admission,
}

struct EncoderRun {
    lease: Weak<EncoderLease>,
    task: JoinHandle<()>,
}

impl Drop for EncoderRun {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct EncoderLease {
    frames: broadcast::WeakSender<PreviewFrame>,
    join: watch::Receiver<Option<PreviewJoin>>,
    ready: watch::Receiver<bool>,
    _lifetime: watch::Sender<()>,
}

impl SharedEncoder {
    fn new(source: Source, admission: crate::admission::Admission) -> Self {
        Self { source: Arc::new(source), run: Mutex::new(None), admission }
    }

    async fn subscribe(&self) -> (Arc<EncoderLease>, broadcast::Receiver<PreviewFrame>, Option<PreviewJoin>) {
        let mut run = self.run.lock().await;
        if let Some(subscription) = run.as_ref().and_then(|run| run.lease.upgrade())
            .filter(|lease| lease.ready.has_changed().is_ok())
            .and_then(|lease| {
                // The seed has already been published. Snapshot before taking
                // the new tail, so every packet from the tail follows it.
                let join = lease.join.borrow().clone();
                let pending = lease.frames.upgrade()?.subscribe();
                Some((lease, pending, join))
            })
        {
            return subscription;
        }
        if let Some(old) = run.as_mut() {
            // Await retirement before reusing the pathname of a raw source FIFO.
            // Keeping the handle here also makes cancellation of this join safe.
            let _ = (&mut old.task).await;
        }
        let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
        let (lifetime, idle) = watch::channel(());
        let (ready_tx, ready) = watch::channel(false);
        let frames = PreviewOutput::new(frames);
        let lease = Arc::new(EncoderLease { frames: frames.frames.downgrade(), join: frames.join.subscribe(), ready, _lifetime: lifetime });
        let source = self.source.clone();
        let admission = self.admission.clone();
        let task = tokio::spawn(async move {
            if let Err(error) = encode(&source, frames, idle, &ready_tx, admission).await {
                warn!("Mirror encoder stopped: {error:#}");
            }
        });
        *run = Some(EncoderRun { lease: Arc::downgrade(&lease), task });
        (lease, pending, None)
    }

    async fn reap(&self) {
        let mut slot = self.run.lock().await;
        if let Some(run) = slot.as_mut() {
            let _ = (&mut run.task).await;
        }
        *slot = None;
    }
}

pub struct PreviewServer {
    listener: TcpListener,
    high_quality: Option<TcpListener>,
    mirrors: MirrorViewers,
    source: Source,
    readers: usize,
    admission: crate::admission::Admission,
}

pub(crate) fn dimensions((sw, sh): (u32, u32)) -> (u32, u32) {
    fit_dimensions((sw, sh), EVDI_PREVIEW_DIMENSIONS)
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
        mirrors: &MirrorViewers,
        source_size: watch::Receiver<Option<(u32, u32)>>,
        producer: watch::Receiver<Option<crate::capture::PreviewFifoProducer>>,
        shutdown: watch::Receiver<bool>,
        admission: crate::admission::Admission,
        enable_high_quality: bool,
    ) -> Option<(crate::EvdiPreviewPorts, tokio::task::JoinHandle<()>)> {
        // This rendition encodes raw pixels to AVC independently of full video.
        let readers = mirrors.len();
        if readers == 0 {
            return None;
        }
        let source = Source::Evdi {
            raw: Arc::new(EvdiPreviewSource::with_producer(source_size,
                crate::runtime::preview_fifo_path_for(instance), producer)),
            rendition: EvdiRendition::Constrained,
        };
        let (ports, handle) = match Self::spawn(source, mirrors, readers, shutdown, admission, enable_high_quality) {
            Ok(result) => result,
            Err(error) => { warn!(instance, "Could not bind preview listener: {error:#}"); return None; }
        };
        info!(port = ports.constrained, high_quality_port = ports.high_quality, instance, "Preview listener ready");
        Some((ports, handle))
    }

    pub fn start_desktop(region: crate::x11::DesktopRegion, preview: bool, deduplicate: watch::Receiver<DesktopDeduplication>,
        mirrors: &MirrorViewers, readers: usize,
        shutdown: watch::Receiver<bool>, admission: crate::admission::Admission) -> Result<(u16, tokio::task::JoinHandle<()>)> {
        let (ports, task) = Self::spawn(Source::Desktop {
            region, preview, deduplicate, native_failed: AtomicBool::new(false),
        }, mirrors, readers, shutdown, admission, false)?;
        Ok((ports.constrained, task))
    }

    fn spawn(source: Source, mirrors: &MirrorViewers, readers: usize, shutdown: watch::Receiver<bool>,
        admission: crate::admission::Admission, enable_high_quality: bool)
        -> Result<(crate::EvdiPreviewPorts, tokio::task::JoinHandle<()>)> {
        let listener = loopback_listener()?;
        let constrained = listener.local_addr()?.port();
        let high_quality = if enable_high_quality {
            match loopback_listener() {
                Ok(listener) => Some(listener),
                Err(error) => {
                    warn!("Could not bind the higher-quality preview listener: {error:#}");
                    None
                }
            }
        } else {
            None
        };
        let ports = crate::EvdiPreviewPorts { constrained,
            high_quality: high_quality.as_ref().and_then(|listener| listener.local_addr().ok()).map(|addr| addr.port()) };
        let server = Self { listener, high_quality, mirrors: mirrors.clone(), source, readers, admission };
        let handle = tokio::spawn(async move {
            if let Err(error) = server.run(shutdown).await {
                warn!(port = ports.constrained, "Mirror video listener failed: {error:#}");
            }
        });
        Ok((ports, handle))
    }

    async fn run(self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let readers = Arc::new(Semaphore::new(self.readers));
        let higher_quality = match (&self.high_quality, &self.source) {
            (Some(listener), Source::Evdi { raw, .. }) => {
                let encoder = SharedEncoder::new(Source::Evdi { raw: raw.clone(), rendition: EvdiRendition::HighQuality },
                    self.admission.clone());
                Some((listener, Arc::new(encoder), Arc::new(Semaphore::new(self.readers))))
            }
            _ => None,
        };
        let encoder = Arc::new(SharedEncoder::new(self.source, self.admission.clone()));
        let mut clients = tokio::task::JoinSet::new();
        if let (Some(_), Source::Evdi { raw, .. }) = (&higher_quality, &*encoder.source) {
            clients.spawn(HIGH_QUALITY_NATIVE.warmup(raw.size.clone(), self.admission.clone(),
                async { probe_native_preview_encoder(EvdiRendition::HighQuality).await.ok().flatten() }));
        }
        let result = loop {
            let accepted = tokio::select! {
                _ = shutdown.wait_for(|stop| *stop) => break Ok(()),
                joined = clients.join_next(), if !clients.is_empty() => {
                    if let Some(Err(error)) = joined { warn!("Preview task failed: {error}"); }
                    continue;
                }
                accepted = async { self.admission.until_open().await; self.listener.accept().await } =>
                    (accepted, &encoder, &readers),
                accepted = async {
                    let Some((listener, high_encoder, high_readers)) = &higher_quality else {
                        return std::future::pending().await;
                    };
                    self.admission.until_open().await;
                    (listener.accept().await, high_encoder, high_readers)
                } => accepted,
            };
            let (accepted, selected, readers) = accepted;
            let (socket, peer) = match accepted {
                Ok(client) => client,
                Err(error) => break Err(error.into()),
            };
            if let Err(error) = socket.set_nodelay(true) {
                warn!(%peer, "Could not configure mirror socket: {error}");
                continue;
            }
            crate::stream::StreamServer::set_send_buffer(&socket, 16 * 1024);
            let Ok(permit) = readers.clone().try_acquire_owned() else { continue };
            let mirrors = self.mirrors.clone();
            let stop = shutdown.clone();
            let encoder = selected.clone();
            clients.spawn(async move {
                let _permit = permit;
                if let Err(error) = serve(socket, &mirrors, &encoder, stop).await {
                    warn!(%peer, "Mirror video session ended: {error:#}");
                }
            });
        };
        clients.shutdown().await;
        encoder.reap().await;
        if let Some((_, high_encoder, _)) = higher_quality {
            high_encoder.reap().await;
        }
        if let Source::Evdi { raw, .. } = &*encoder.source {
            raw.reap().await;
        }
        result
    }
}

fn loopback_listener() -> Result<TcpListener> {
    let tcp = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
    tcp.set_nonblocking(true)?;
    Ok(TcpListener::from_std(tcp)?)
}

fn sized_fifo(base: &std::path::Path, (w, h): (u32, u32)) -> PathBuf {
    let mut name = base.as_os_str().to_os_string();
    name.push(format!(".{w}x{h}"));
    PathBuf::from(name)
}

fn preview_fifo(base: &std::path::Path, size: (u32, u32),
    producer: Option<crate::capture::PreviewFifoProducer>) -> PathBuf {
    let path = sized_fifo(base, size);
    if producer.is_some_and(|current| current.repeat_v1) {
        let mut name = path.into_os_string();
        name.push(".repeat-v1");
        PathBuf::from(name)
    } else {
        path
    }
}

struct FifoLease {
    path: PathBuf,
    file: File,
}

impl FifoLease {
    fn create(path: PathBuf) -> Result<Self> {
        let _paths = FIFO_PATHS.lock().unwrap();
        if let Ok(meta) = std::fs::symlink_metadata(&path) {
            anyhow::ensure!(meta.file_type().is_fifo(), "preview path is not a FIFO: {}", path.display());
            std::fs::remove_file(&path)?;
        }
        let c = std::ffi::CString::new(std::os::unix::ffi::OsStrExt::as_bytes(path.as_os_str()))?;
        let rc = unsafe { libc::mkfifo(c.as_ptr(), 0o600) };
        if rc != 0 {
            return Err(std::io::Error::last_os_error()).context("create preview FIFO");
        }
        // O_PATH pins this inode without becoming a reader or writer.
        match OpenOptions::new().read(true).custom_flags(libc::O_PATH | libc::O_NOFOLLOW).open(&path) {
            Ok(file) => Ok(Self { path, file }),
            Err(error) => {
                let _ = std::fs::remove_file(&path);
                Err(error).context("retain the preview FIFO identity")
            }
        }
    }
}

impl Drop for FifoLease {
    fn drop(&mut self) {
        let _paths = FIFO_PATHS.lock().unwrap();
        if let (Ok(owned), Ok(current)) = (self.file.metadata(), std::fs::symlink_metadata(&self.path)) {
            if (owned.dev(), owned.ino()) == (current.dev(), current.ino()) {
                let _ = std::fs::remove_file(&self.path);
            }
        }
    }
}

fn encoder_args(size: FrameSize, rendition: EvdiRendition) -> Vec<String> {
    let fps = EVDI_PREVIEW_FPS.to_string();
    let gop = EVDI_PREVIEW_GOP.to_string();
    let (rate, buffer, crf) = rendition.encoding_limits();
    let rate = format!("{rate}k");
    let buffer = format!("{buffer}k");
    let crf = crf.to_string();
    let size_arg = format!("{}x{}", size.0, size.1);
    // The raw format is fully specified. With nobuffer, probing consumes the
    // first frame and can leave startup waiting for an idle keepalive.
    // At this low rate, one encoding thread gives the whole picture one
    // rate-control pass. Keep adaptive quantization gentle so periodic IDRs
    // preserve thin text without increasing the Bluetooth rate allowance.
    let mut args: Vec<String> = [
        "-hide_banner", "-loglevel", "warning", "-fflags", "nobuffer",
        "-nofind_stream_info",
        "-color_primaries", "bt709", "-color_trc", "bt709",
        "-colorspace", "bt709", "-color_range", "tv",
        "-f", "rawvideo", "-pix_fmt", "nv12", "-s", &size_arg,
        "-framerate", &fps, "-i", "pipe:0", "-fps_mode", "passthrough",
    ].into_iter().map(str::to_owned).collect();
    // Keep the FIFO geometry. The legacy native-window YV12 importer needs
    // a visible height aligned to 16 rows, even when using the CLI encoder.
    if matches!(rendition, EvdiRendition::HighQuality) && size.1 % 16 != 0 {
        args.extend([
            "-vf".to_owned(),
            format!("scale=iw:{}:flags=neighbor", size.1.next_multiple_of(16)),
        ]);
    }
    args.extend([
        "-an", "-c:v", "libx264", "-threads", "1", "-preset", "fast", "-tune", "zerolatency",
        "-crf", &crf, "-maxrate", &rate, "-bufsize", &buffer,
        "-bf", "0", "-g", &gop, "-keyint_min", &gop,
        "-x264-params", "scenecut=0:repeat-headers=1:aq-strength=0.8",
        "-flush_packets", "1", "-f", "avi", "pipe:1",
    ].into_iter().map(str::to_owned));
    args
}

async fn authenticate(socket: &mut (impl AsyncRead + Unpin), mirrors: &MirrorViewers, preview: bool,
    constrained: bool) -> Result<MirrorVideoTiming> {
    let mut presented = [0u8; 64];
    tokio::time::timeout(AUTH_TIMEOUT, socket.read_exact(&mut presented)).await??;
    let claimed = std::str::from_utf8(&presented).unwrap_or("");
    let viewer = mirrors.authenticate(claimed).context("invalid mirror video credential")?;
    Ok(if constrained {
        viewer.latency.begin_constrained_preview()
    } else if preview {
        viewer.latency.begin_mirror_preview()
    } else {
        viewer.latency.begin_mirror_video()
    })
}

fn desktop_encoder_args(region: crate::x11::DesktopRegion, preview: bool, deduplicate: bool,
    display: &str) -> Vec<String> {
    let fps = if preview { DESKTOP_PREVIEW_FPS } else { DESKTOP_FPS };
    let geometry = format!("{}x{}", region.width, region.height);
    let mut args: Vec<_> = [
        "-hide_banner", "-loglevel", "warning", "-fflags", "nobuffer", "-nofind_stream_info",
        "-f", "x11grab", "-video_size", &geometry, "-framerate", &fps.to_string(),
        "-grab_x", &region.x.to_string(), "-grab_y", &region.y.to_string(), "-i", display,
    ].into_iter().map(str::to_owned).collect();
    args.extend(desktop_output_args((region.width, region.height), preview, deduplicate));
    args
}

fn desktop_output_args(region: (u32, u32), preview: bool, deduplicate: bool) -> Vec<String> {
    let (fps, rate, buffer, crf, limit, preset) = if preview {
        (DESKTOP_PREVIEW_FPS, PREVIEW_RATE_K, PREVIEW_BUFFER_K, 30, (960, 600), "veryfast")
    } else {
        (DESKTOP_FPS, 8000, 1000, 23, (1920, 1200), "superfast")
    };
    let size = fit_dimensions(region, limit);
    let fps = fps.to_string();
    // x11grab timestamps start at the wall clock. Base the AVI timestamps on
    // the first captured frame so the muxer does not see billions of gaps.
    // At preview sizes, sampling the full footprint preserves fine text and
    // avoids spending the small rate allowance on downsampling artifacts.
    let scale_flags = if preview { "area" } else { "fast_bilinear" };
    let scale = format!("scale={}:{}:flags={scale_flags}:out_color_matrix=bt709", size.0, size.1);
    // At 8 Hz, keep a repeated picture every 375 ms so predictive frames
    // can restore text detail between the small keyframes.
    let max_drops = if preview { 2 } else { 4 };
    // mpdecimate skips edge pixels. Inspect all visible pixels by adding
    // temporary padding around them.
    let dedup_filter =
        format!("pad=iw+32:ih+32:16:16,mpdecimate=hi=0:lo=0:frac=0:max={max_drops},crop=iw-32:ih-32:16:16");
    let filter = match (deduplicate, preview) {
        // Compare the pixels the preview can actually transmit. Doing this
        // after downscaling avoids scanning and padding the full desktop.
        (true, true) => format!("{scale},format=yuv420p,{dedup_filter}"),
        (true, false) => format!("format=gbrp,{dedup_filter},{scale}"),
        (false, _) => scale,
    };
    let filter = format!("{filter},setpts=PTS-STARTPTS");
    let mut args: Vec<_> = ["-an", "-vf", &filter].into_iter().map(str::to_owned).collect();
    // A codec clock in 30 Hz ticks avoids x11grab's microsecond macroblock
    // rate. VFR also stops FFmpeg from reinserting the duplicates we removed.
    let encoder_clock = format!("1:{fps}");
    if deduplicate {
        args.extend(["-fps_mode", "vfr", "-enc_time_base", &encoder_clock,
                      "-force_key_frames", "expr:if(isnan(prev_forced_t),1,gte(t,prev_forced_t+1))"]
            .into_iter().map(str::to_owned));
    } else {
        args.extend(["-r", &fps].into_iter().map(str::to_owned));
    }
    // A frame-count GOP can stretch on static content. The VFR path above
    // also requests an IDR every second of media time for joining viewers.
    let min_gop = if deduplicate { "1" } else { &fps };
    args.extend([
        "-pix_fmt", "yuv420p", "-colorspace", "bt709", "-color_range", "tv",
        "-c:v", "libx264", "-threads", "2", "-preset", preset, "-tune", "zerolatency",
        "-crf", &crf.to_string(), "-maxrate", &format!("{rate}k"), "-bufsize", &format!("{buffer}k"),
        "-bf", "0", "-g", &fps, "-keyint_min", min_gop,
        "-x264-params", "scenecut=0:repeat-headers=1", "-flush_packets", "1", "-f", "avi", "pipe:1",
    ].into_iter().map(str::to_owned));
    args
}

async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
    mut socket: S,
    mirrors: &MirrorViewers,
    encoder: &SharedEncoder,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let preview = matches!(&*encoder.source, Source::Evdi { .. } | Source::Desktop { preview: true, .. });
    let rendition = match &*encoder.source {
        Source::Evdi { rendition, .. } => Some(*rendition),
        Source::Desktop { .. } => None,
    };
    let constrained = preview && rendition != Some(EvdiRendition::HighQuality);
    let timing = authenticate(&mut socket, mirrors, preview, constrained).await?;
    let (mut read, write) = tokio::io::split(socket);
    let mut peer_read = [0; 1];
    tokio::select! {
        _ = shutdown.wait_for(|stop| *stop) => Ok(()),
        peer = read.read(&mut peer_read) => peer.map(|_| ()).map_err(Into::into),
        result = async {
            let (lease, pending, join) = encoder.subscribe().await;
            let mut ready = lease.ready.clone();
            if ready.wait_for(|started| *started).await.is_err() {
                return Ok(());
            }
            tokio::select! {
                biased;
                _ = async {
                    if ready.wait_for(|running| !*running).await.is_err() {
                        // On clean EOF the frame channel still has ordered
                        // output to deliver. Only an explicit abort cuts it off.
                        std::future::pending::<()>().await;
                    }
                } => Ok(()),
                result = send_preview_frames(write, pending, timing, rendition, join) => result,
            }
        } => result,
    }
}

type SizeWatch = (watch::Receiver<Option<FrameSize>>, FrameSize);

#[derive(Clone)]
struct PreviewFrame {
    packet: VideoPacket,
    content: Option<u64>,
    resumes_with_idr: bool,
}

#[derive(Clone)]
struct PreviewJoin {
    frame: PreviewFrame,
    source: Weak<RawPreviewLease>,
}

impl PreviewJoin {
    fn is_current(source: &Weak<RawPreviewLease>, content: Option<u64>) -> bool {
        source.upgrade().is_some_and(|raw| {
            raw.frames.has_changed().is_ok()
                && raw.frames.borrow().as_ref().is_some_and(|frame| Some(frame.revision) == content)
                // Reject a transition away and back even if the current
                // dimensions once again equal the lease's original mode.
                && matches!(raw.mode.has_changed(), Ok(false))
                && raw.producer_watch.as_ref().is_none_or(|owner| *owner.borrow() == raw.producer)
        })
    }
}

struct PreviewOutput {
    frames: broadcast::Sender<PreviewFrame>,
    join: watch::Sender<Option<PreviewJoin>>,
}

impl PreviewOutput {
    fn new(frames: broadcast::Sender<PreviewFrame>) -> Self {
        Self { frames, join: watch::Sender::new(None) }
    }
}

struct NativePreviewEncoder {
    path: PathBuf,
    file_id: (u64, u64),
    resumes_with_idr: bool,
    repeat_input: bool,
}

impl NativePreviewEncoder {
    fn is_current(&self) -> bool {
        std::fs::metadata(&self.path).is_ok_and(|file| (file.dev(), file.ino()) == self.file_id)
    }
}

struct NativePreviewWarmup {
    encoder: OnceCell<Option<NativePreviewEncoder>>,
    started: AtomicBool,
}

impl NativePreviewWarmup {
    const fn new() -> Self {
        Self { encoder: OnceCell::const_new(), started: AtomicBool::new(false) }
    }

    async fn warmup(&self, mut source_size: watch::Receiver<Option<FrameSize>>,
        admission: crate::admission::Admission,
        probe: impl std::future::Future<Output = Option<NativePreviewEncoder>>,
    ) {
        let mut pause = admission.subscribe();
        tokio::select! {
            biased;
            _ = crate::admission::wait_paused(&mut pause) => {},
            _ = async {
                if source_size.wait_for(|mode| mode.is_some_and(|size| dimensions(size) == EVDI_PREVIEW_DIMENSIONS))
                    .await.is_err()
                {
                    return;
                }
                let Some(_activity) = admission.enter().await else { return };
                if self.encoder.get().is_some() || self.started.swap(true, Ordering::Relaxed) {
                    return;
                }
                // Only a successful speculative check fills the cell. The
                // first viewer keeps the ordinary probe and fallback if it fails.
                let _ = self.encoder.get_or_try_init(|| async { probe.await.map(Some).ok_or(()) }).await;
            } => {},
        }
    }
}

static HIGH_QUALITY_NATIVE: NativePreviewWarmup = NativePreviewWarmup::new();

async fn cached_native_preview_probe<F>(cache: &OnceCell<Option<NativePreviewEncoder>>,
    probe: impl FnOnce() -> F) -> Option<&NativePreviewEncoder>
where
    F: std::future::Future<Output = Result<Option<NativePreviewEncoder>>>,
{
    match tokio::time::timeout(NATIVE_PREVIEW_PROBE_BUDGET, cache.get_or_try_init(probe)).await {
        Ok(Ok(native)) => native.as_ref(),
        Ok(Err(error)) => {
            warn!(%error, "Native preview probe failed; using FFmpeg for this generation");
            None
        }
        Err(_) => {
            warn!("Timed out waiting for native preview probe; using FFmpeg for this generation");
            None
        }
    }
}

async fn native_preview_encoder(dimensions: FrameSize, rendition: EvdiRendition) -> Option<&'static NativePreviewEncoder> {
    if dimensions != EVDI_PREVIEW_DIMENSIONS {
        return None;
    }
    static CONSTRAINED: OnceCell<Option<NativePreviewEncoder>> = OnceCell::const_new();
    let cache = match rendition {
        EvdiRendition::Constrained => &CONSTRAINED,
        EvdiRendition::HighQuality => &HIGH_QUALITY_NATIVE.encoder,
    };
    cached_native_preview_probe(cache, || probe_native_preview_encoder(rendition)).await
}

fn native_preview_paths() -> Option<[PathBuf; 3]> {
    let exe = std::env::current_exe().ok()?;
    let dir = exe.parent()?;
    let prefix = dir.parent()?;
    Some([dir.join("uscreen-preview-encoder"),
          prefix.join("lib/uscreen/uscreen-preview-encoder"),
          prefix.join("lib64/uscreen/uscreen-preview-encoder")])
}

async fn probe_native_preview_encoder(rendition: EvdiRendition) -> Result<Option<NativePreviewEncoder>> {
    let paths = native_preview_paths().context("resolve native preview helper paths")?;
    probe_native_preview_paths(paths, rendition).await
}

async fn probe_native_preview_paths(paths: impl IntoIterator<Item = PathBuf>,
    rendition: EvdiRendition) -> Result<Option<NativePreviewEncoder>> {
    let mut transient = None;
    for path in paths {
        let file = match std::fs::metadata(&path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                transient = Some(anyhow::Error::new(error).context(format!("read metadata for {}", path.display())));
                continue;
            }
        };
        if !file.is_file() {
            continue;
        }
        let probe = async {
            for repeat_input in [true, false] {
                let output = native_command(&path, rendition, repeat_input).arg("--check")
                    .stdin(Stdio::null()).stderr(Stdio::piped()).kill_on_drop(true).output().await;
                match output {
                    Ok(output) if output.status.success() && (!repeat_input || output.stdout == b"repeat-input-v1\n") => {
                        return Ok(Some((repeat_input || output.stdout == b"static-resume-v1\n", repeat_input)));
                    }
                    _ if repeat_input => continue,
                    Ok(output) if preview_check_unsupported(&output) => return Ok(None),
                    Ok(output) => anyhow::bail!("native preview check exited with {}", output.status),
                    Err(error) => return Err(error.into()),
                }
            }
            Ok(None)
        };
        match tokio::time::timeout(NATIVE_PREVIEW_PATH_TIMEOUT, probe).await {
            Ok(Ok(Some((resumes_with_idr, repeat_input)))) => return Ok(Some(NativePreviewEncoder {
                path, file_id: (file.dev(), file.ino()), resumes_with_idr, repeat_input,
            })),
            Ok(Ok(None)) => {},
            Ok(Err(error)) => transient = Some(error.context(format!("check {}", path.display()))),
            Err(_) => transient = Some(anyhow::anyhow!("timed out checking {}", path.display())),
        }
    }
    transient.map_or(Ok(None), Err)
}

fn preview_check_unsupported(output: &std::process::Output) -> bool {
    output.status.code() == Some(2)
        || output.stderr.split(|&byte| byte == b'\n').any(|line| matches!(line,
            b"preview encoder: libx264 is unavailable" | b"preview encoder: AVI or stdio unavailable"))
}

fn native_command(path: &std::path::Path, rendition: EvdiRendition, repeat_input: bool) -> Command {
    let mut command = Command::new(path);
    if rendition == EvdiRendition::HighQuality {
        command.arg("--high-quality");
    }
    if repeat_input {
        command.arg("--repeat-input");
    }
    command
}

async fn native_desktop_encoder() -> Option<&'static PathBuf> {
    static CACHE: OnceCell<Option<PathBuf>> = OnceCell::const_new();
    // A timed-out capability check only affects this attempt. Caching its
    // fallback would disable the native backend for all later viewers.
    let probe = CACHE.get_or_init(|| async {
        for path in native_preview_paths()? {
            if !path.is_file() { continue; }
            let output = Command::new(&path).arg("--check-desktop-full")
                .stdin(Stdio::null()).stderr(Stdio::null()).kill_on_drop(true).output().await;
            if matches!(output, Ok(output) if output.status.success() && output.stdout == b"desktop-packed-v1\n") {
                return Some(path);
            }
        }
        None
    });
    tokio::time::timeout(NATIVE_DESKTOP_START_TIMEOUT, probe).await.ok().and_then(Option::as_ref)
}

struct DesktopStartup {
    avi: crate::avi::AviDemuxer,
    packetizer: H264AnnexBPacketizer,
    packets: Vec<VideoPacket>,
}

async fn native_desktop_start(stdout: &mut (impl AsyncRead + Unpin)) -> Result<DesktopStartup> {
    const MAX_START_BYTES: usize = 2 * 1024 * 1024;
    let mut avi = crate::avi::AviDemuxer::default();
    let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
    let mut received = 0;
    let mut chunk = [0; 8192];
    loop {
        let count = stdout.read(&mut chunk).await?;
        anyhow::ensure!(count > 0, "native desktop encoder closed before its first AVC picture");
        let total = received + count;
        anyhow::ensure!(total <= MAX_START_BYTES, "native desktop encoder exceeded startup buffer");
        if received < 4 {
            anyhow::ensure!(chunk[..count].starts_with(&b"RIFF"[received..total.min(4)]),
                "invalid native desktop AVI header");
        }
        received = total;
        let mut packets: Vec<VideoPacket> = Vec::new();
        for frame in avi.push(&chunk[..count])? {
            packets.extend(packetizer.push_frame(frame));
        }
        if let Some(first) = packets.first() {
            anyhow::ensure!(first.is_idr && first.codec_config.is_some(),
                "native desktop AVI did not start with a configured IDR");
            // These packets and any incomplete AVI chunk already belong to
            // this reader. Continue from here without replaying the input.
            return Ok(DesktopStartup { avi, packetizer, packets });
        }
    }
}

// False means the native child was reaped before it could publish a picture.
async fn run_native_desktop(mut command: Command, idle: &mut watch::Receiver<()>, frames: &PreviewOutput,
    ready: &watch::Sender<bool>, pause: &mut watch::Receiver<bool>, failed: &AtomicBool) -> Result<bool> {
    let mut child = match spawn_encoder(&mut command, false) {
        Ok(child) => child,
        Err(error) => {
            warn!(%error, "Could not spawn native desktop encoder; using FFmpeg");
            return Ok(false);
        }
    };
    let mut stdout = child.stdout.take().context("native desktop encoder stdout")?;
    let started = tokio::select! {
        biased;
        _ = crate::admission::wait_paused(pause) => None,
        _ = idle.changed() => None,
        read = tokio::time::timeout(NATIVE_DESKTOP_START_TIMEOUT, native_desktop_start(&mut stdout)) => Some(read),
    };
    let startup = match started {
        None => {
            child.kill().await.context("reap native desktop encoder during startup")?;
            return Ok(true);
        }
        Some(Ok(Ok(startup))) => startup,
        _ => {
            child.kill().await.context("reap failed native desktop encoder")?;
            warn!("Native desktop encoder could not start capture; using FFmpeg");
            return Ok(false);
        }
    };

    info!(pid = child.id(), "Started native X11 desktop encoder");
    ready.send_replace(true);
    let result = tokio::select! {
        biased;
        _ = crate::admission::wait_paused(pause) => None,
        _ = idle.changed() => None,
        output = read_encoded_frames(stdout, frames, None, false, Some(startup)) => Some(output),
    };
    if !matches!(&result, Some(Ok(()))) {
        ready.send_replace(false);
    }
    if result.is_some() && frames.frames.receiver_count() > 0 {
        // A new lease starts a fresh AVI/sequence after an unexpected exit.
        failed.store(true, Ordering::Relaxed);
    }
    child.kill().await.context("reap native desktop encoder")?;
    if let Some(output) = result { output?; }
    Ok(true)
}

async fn encode(source: &Source, frames: PreviewOutput, mut idle: watch::Receiver<()>,
    ready: &watch::Sender<bool>, admission: crate::admission::Admission) -> Result<()> {
    let Some(_activity) = admission.enter().await else { return Ok(()) };
    let mut pause = admission.subscribe();
    match source {
        Source::Evdi { raw, rendition } => {
            let mut size = raw.size.clone();
            let raw_size = tokio::select! {
                _ = crate::admission::wait_paused(&mut pause) => return Ok(()),
                _ = idle.changed() => return Ok(()),
                source = tokio::time::timeout(START_TIMEOUT, size.wait_for(Option::is_some)) => {
                    (*source??).context("preview source unavailable")?
                }
            };
            let preview_size = dimensions(raw_size);
            let Some(lease) = (tokio::select! {
                biased;
                _ = crate::admission::wait_paused(&mut pause) => return Ok(()),
                _ = idle.changed() => return Ok(()),
                lease = raw.subscribe(raw_size, admission.clone()) => lease,
            }) else { return Ok(()) };
            let probe = tokio::select! {
                biased;
                _ = crate::admission::wait_paused(&mut pause) => None,
                _ = idle.changed() => None,
                native = native_preview_encoder(preview_size, *rendition) => Some(native.map(|native| (native, *rendition))),
            };
            let result = if let Some(native) = probe {
                run_encoder(encoder_args(preview_size, *rendition), native, Some((size, raw_size)),
                    Some(lease), idle, frames, ready, pause).await
            } else {
                drop(lease);
                Ok(())
            };
            raw.reap_idle().await;
            result
        }
        Source::Desktop { region, preview, deduplicate, native_failed } => {
            let display = std::env::var("DISPLAY").context("Missing X11 display")?;
            let support = *deduplicate.borrow();
            let deduplicate = if *preview { support.preview } else { support.full };
            // The native helper checks its own filters. The CLI probe only selects fallback flags.
            if !*preview && !native_failed.load(Ordering::Relaxed) {
                let native = tokio::select! {
                    biased;
                    _ = crate::admission::wait_paused(&mut pause) => return Ok(()),
                    _ = idle.changed() => return Ok(()),
                    native = native_desktop_encoder() => native,
                };
                if let Some(path) = native {
                    let (width, height) = fit_dimensions((region.width, region.height), (1920, 1200));
                    let mut command = Command::new(path);
                    command.args(["--desktop-full", &display, &region.x.to_string(), &region.y.to_string(),
                        &region.width.to_string(), &region.height.to_string(), &width.to_string(), &height.to_string()]);
                    if run_native_desktop(command, &mut idle, &frames, ready, &mut pause, native_failed).await? {
                        return Ok(());
                    }
                    native_failed.store(true, Ordering::Relaxed);
                }
            }
            if *pause.borrow() || idle.has_changed().unwrap_or(true) { return Ok(()); }
            debug!(deduplicate, preview, "Starting physical mirror encoder");
            let args = desktop_encoder_args(*region, *preview, deduplicate, &display);
            run_encoder(args, None, None, None, idle, frames, ready, pause).await
        }
    }
}

fn spawn_encoder(command: &mut Command, raw: bool) -> std::io::Result<tokio::process::Child> {
    command.stdin(if raw { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped()).stderr(Stdio::inherit())
        .kill_on_drop(true).spawn()
}

#[cfg(target_os = "linux")]
const PREVIEW_ENCODER_PIPE_CAPACITY: libc::c_int = 128 * 1024;

#[cfg(target_os = "linux")]
fn grow_preview_encoder_input(stdin: &tokio::process::ChildStdin, size: FrameSize) {
    use std::os::fd::AsRawFd;

    let (width, height) = dimensions(size);
    // Match the capture helper's threshold for large NV12 preview transfers.
    // The resized pipe still holds less than one picture.
    let bytes = u64::from(width) * u64::from(height) * 3 / 2;
    if bytes < 6 * PREVIEW_ENCODER_PIPE_CAPACITY as u64 {
        return;
    }

    let fd = stdin.as_raw_fd();
    // The ChildStdin owns the descriptor for both synchronous fcntl calls.
    // A kernel limit can prevent growth, so use whatever capacity is available.
    unsafe {
        let current = libc::fcntl(fd, libc::F_GETPIPE_SZ);
        if current > 0 && current < PREVIEW_ENCODER_PIPE_CAPACITY {
            let _ = libc::fcntl(fd, libc::F_SETPIPE_SZ, PREVIEW_ENCODER_PIPE_CAPACITY);
        }
    }
}

async fn run_encoder(args: Vec<String>, native: Option<(&NativePreviewEncoder, EvdiRendition)>,
    mut size_watch: Option<SizeWatch>, raw: Option<Arc<RawPreviewLease>>,
    mut idle: watch::Receiver<()>, frames: PreviewOutput, ready: &watch::Sender<bool>,
    mut pause: watch::Receiver<bool>) -> Result<()> {
    // A package can replace the helper while the daemon still holds its probe result.
    let capabilities = native.filter(|(encoder, _)| encoder.is_current());
    let repeat_input = capabilities.is_some_and(|(encoder, _)| encoder.repeat_input);
    let child = native.and_then(|(encoder, rendition)| match spawn_encoder(
        &mut native_command(&encoder.path, rendition, repeat_input), true) {
        Ok(child) => {
            info!(pid = child.id(), "Started native AVC preview encoder");
            Some(child)
        }
        Err(error) => {
            warn!(%error, "Could not start native preview encoder; using FFmpeg");
            None
        }
    });
    let resumes_with_idr = child.is_some() && capabilities.is_some_and(|(encoder, _)| encoder.resumes_with_idr);
    let repeat_input = child.is_some() && repeat_input;
    let advance_still = resumes_with_idr && native.is_some_and(|(_, rendition)| rendition == EvdiRendition::HighQuality);
    let mut child = match child {
        Some(child) => child,
        None => spawn_encoder(Command::new("ffmpeg").args(args), raw.is_some())
            .context("start preview encoder")?,
    };
    let stdout = child.stdout.take().context("preview encoder stdout")?;
    let stdin = child.stdin.take();
    ready.send_replace(true);
    let mut producer_watch = raw.as_ref().and_then(|lease| lease.producer_watch.clone());
    let producer = raw.as_ref().and_then(|lease| lease.producer);
    let result = tokio::select! {
        biased;
        _ = crate::admission::wait_paused(&mut pause) => {
            ready.send_replace(false);
            return child.kill().await.context("Reap preview encoder for handover");
        },
        _ = idle.changed() => {
            ready.send_replace(false);
            Ok(())
        },
        _ = async {
            let Some((size_rx, raw_size)) = size_watch.as_mut() else { return std::future::pending().await };
            let _ = size_rx.wait_for(|size| *size != Some(*raw_size)).await;
        } => {
            ready.send_replace(false);
            Ok(())
        },
        _ = preview_producer_changed(&mut producer_watch, producer) => {
            ready.send_replace(false);
            Ok(())
        },
        result = async {
            if let Some(raw) = raw {
                let stdin = stdin.context("preview encoder stdin")?;
                #[cfg(target_os = "linux")]
                grow_preview_encoder_input(&stdin, raw.size);
                let (content_tx, content_rx) = mpsc::channel(2);
                let source = Arc::downgrade(&raw);
                let input = forward_raw_preview(raw, stdin, content_tx, advance_still, repeat_input);
                let output = read_encoded_frames(stdout, &frames, Some((content_rx, source)), resumes_with_idr, None);
                tokio::pin!(input, output);
                tokio::select! {
                    result = &mut input => {
                        // Clean EOF on a complete frame boundary closes stdin.
                        // Read the remaining encoded chunks before cleanup.
                        result?;
                        output.await
                    },
                    result = &mut output => result,
                }
            } else {
                read_encoded_frames(stdout, &frames, None, false, None).await
            }
        } => {
            if result.is_err() {
                ready.send_replace(false);
            }
            result
        },
    };
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(1), child.wait()).await;
    result
}

async fn read_raw_preview(fifo: PathBuf, raw_size: FrameSize,
    producer: Option<crate::capture::PreviewFifoProducer>,
    mut producer_watch: Option<PreviewProducerWatch>,
    mut size: watch::Receiver<Option<FrameSize>>, mut idle: watch::Receiver<()>,
    frames: &watch::Sender<Option<RawPreviewFrame>>,
    admission: crate::admission::Admission) -> Result<()> {
    let mut pause = admission.subscribe();
    if let Some(owner) = producer_watch.as_mut() {
        let _ = owner.borrow_and_update();
    }
    let Some(_activity) = (tokio::select! {
        biased;
        _ = crate::admission::wait_paused(&mut pause) => return Ok(()),
        _ = size.wait_for(|mode| *mode != Some(raw_size)) => return Ok(()),
        _ = preview_producer_changed(&mut producer_watch, producer) => return Ok(()),
        _ = idle.changed() => return Ok(()),
        activity = admission.enter() => activity,
    }) else { return Ok(()) };
    let _fifo_lease = FifoLease::create(fifo.clone())?;
    // Avoid EOF before the helper attaches. Its later disconnect ends the
    // shared source, even if one of the rendition encoders is blocked.
    let mut pipe = tokio::net::unix::pipe::OpenOptions::new().open_receiver(&fifo)?;
    let mut startup_writer = Some(tokio::net::unix::pipe::OpenOptions::new().open_sender(&fifo)?);
    let (width, height) = dimensions(raw_size);
    let bytes = width as usize * height as usize * 3 / 2;
    let tagged = producer.is_some_and(|producer| producer.repeat_v1);
    let read_context = if tagged { "read complete tagged preview pixels" } else { "read complete preview pixels" };
    let mut current = Vec::with_capacity(bytes);
    let mut previous: Option<RawPreviewFrame> = None;
    let mut spare = None;
    tokio::select! {
        biased;
        _ = crate::admission::wait_paused(&mut pause) => Ok(()),
        _ = size.wait_for(|mode| *mode != Some(raw_size)) => Ok(()),
        _ = preview_producer_changed(&mut producer_watch, producer) => Ok(()),
        _ = idle.changed() => Ok(()),
        result = async {
            loop {
                if tagged {
                    let mut tag = [0];
                    if pipe.read(&mut tag).await.context("read preview producer tag")? == 0 {
                        return Ok(());
                    }
                    startup_writer.take();
                    match tag[0] {
                        0 => {}
                        1 => {
                            let frame = previous.as_ref().context("preview repeat tag preceded its first full frame")?;
                            frames.send_replace(Some(frame.clone()));
                            continue;
                        }
                        other => anyhow::bail!("unknown preview producer tag: {other}"),
                    }
                }
                // Fill spare capacity directly. The limit leaves the next
                // record in the FIFO even when several frames are ready.
                current.clear();
                let mut picture = (&mut current).limit(bytes);
                while picture.has_remaining_mut() {
                    if pipe.read_buf(&mut picture).await.context(read_context)? == 0 {
                        break;
                    }
                    startup_writer.take();
                }
                if current.len() != bytes {
                    if !tagged && current.is_empty() {
                        return Ok(());
                    }
                    return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof)).context(read_context);
                }
                let picture = match &previous {
                    Some(frame) if *frame.pixels == current => {
                        frames.send_replace(Some(frame.clone()));
                        continue;
                    }
                    old => {
                        let revision = old.as_ref().map_or(1, |frame| frame.revision.wrapping_add(1));
                        let pixels = Arc::new(std::mem::take(&mut current));
                        RawPreviewFrame { pixels, revision }
                    }
                };
                // A slow encoder must not block other renditions or the EVDI
                // writer. Each rendition can independently take the latest frame.
                let displaced = frames.send_replace(Some(picture.clone()));
                previous = Some(picture);
                // A rendition may still be writing the displaced image. Keep
                // at most one such allocation across repeats to try again
                // when a changed picture displaces the current one.
                let reclaimed = displaced.and_then(|frame| match Arc::try_unwrap(frame.pixels) {
                    Ok(buffer) => {
                        spare = None;
                        Some(buffer)
                    }
                    Err(shared) => spare.replace(shared).and_then(Arc::into_inner),
                });
                current = reclaimed.unwrap_or_else(|| Vec::with_capacity(bytes));
            }
        } => result,
    }
}

async fn forward_raw_preview(raw: Arc<RawPreviewLease>, mut stdin: impl AsyncWrite + Unpin,
    content: mpsc::Sender<u64>, advance_still: bool, repeat_input: bool) -> Result<()> {
    let mut frames = raw.frames.clone();
    let mut next = frames.borrow_and_update().clone().map(|frame| (frame, false));
    let mut revision = None;
    let mut last_written = None;
    let mut regular_repeats = 0u8;
    let mut early_repeats_left = 0u8;
    let mut replaced_repeats = 0u8;
    let mut deadline = Instant::now();
    loop {
        if let Some((mut frame, mut early)) = next.take() {
            let already_advanced = advance_still && !early
                && revision == Some(frame.revision) && replaced_repeats > 0;
            let permit = if !already_advanced && content.capacity() == 0 {
                let permit = content.reserve().await.context("preview ended before encoding its input")?;
                // Nothing from this picture has reached the encoder yet.
                // Keep a pending repeat notification unless we substitute a
                // different picture, so idle decoders still get successors.
                let newer = frames.borrow().as_ref().is_some_and(|latest| latest.revision != frame.revision);
                if newer {
                    if let Some(latest) = frames.borrow_and_update().clone() {
                        frame = latest;
                        early = false;
                    }
                }
                Some(permit)
            } else {
                None
            };
            let mut write = true;
            if advance_still {
                if early {
                    early_repeats_left -= 1;
                    replaced_repeats += 1;
                } else if revision != Some(frame.revision) {
                    // Start a burst after idle. Later changes inherit only
                    // the still-unused successors and never refill the burst.
                    if regular_repeats == 2 {
                        early_repeats_left = 2;
                    }
                    regular_repeats = 0;
                    replaced_repeats = 0;
                    revision = Some(frame.revision);
                } else if replaced_repeats > 0 {
                    replaced_repeats -= 1;
                    write = false;
                } else {
                    regular_repeats = (regular_repeats + 1).min(2);
                    early_repeats_left = 0;
                }
            }
            if write {
                // A zero-latency, passthrough encoder delivers one AVI video
                // chunk per input. Publish the exact revision before its bytes.
                if let Some(permit) = permit {
                    permit.send(frame.revision);
                } else {
                    content.send(frame.revision).await.context("preview ended before encoding its input")?;
                }
                let repeat = repeat_input && last_written == Some(frame.revision);
                if repeat_input {
                    stdin.write_u8(u8::from(repeat)).await.context("feed preview encoder input tag")?;
                }
                if !repeat {
                    stdin.write_all(&frame.pixels).await.context("feed preview encoder")?;
                }
                last_written = Some(frame.revision);
                if early_repeats_left > 0 {
                    deadline = Instant::now() + HQ_STILL_SUCCESSOR_INTERVAL;
                }
            }
        }
        tokio::select! {
            biased;
            changed = frames.changed() => {
                if changed.is_err() {
                    if let Some(error) = raw.error.get() {
                        anyhow::bail!("{error:#}");
                    }
                    return Ok(());
                }
                next = frames.borrow_and_update().clone().map(|frame| (frame, false));
            },
            _ = tokio::time::sleep_until(deadline), if early_repeats_left > 0 => {
                // The AVI reader retires the revision after receiving the
                // coded frame. Keep optional repeats behind that progress.
                if content.capacity() != content.max_capacity() {
                    early_repeats_left = 0;
                } else if !frames.has_changed().unwrap_or(true) {
                    next = frames.borrow().as_ref().filter(|frame| Some(frame.revision) == revision)
                        .cloned().map(|frame| (frame, true));
                    if next.is_none() {
                        early_repeats_left = 0;
                    }
                }
            }
        }
    }
}

async fn read_encoded_frames(mut stdout: impl AsyncRead + Unpin, output: &PreviewOutput,
    mut raw_revisions: Option<(mpsc::Receiver<u64>, Weak<RawPreviewLease>)>, resumes_with_idr: bool,
    startup: Option<DesktopStartup>) -> Result<()> {
    let progress_timeout = startup.as_ref().map(|_| NATIVE_DESKTOP_FRAME_TIMEOUT);
    let (mut avi, mut packetizer, packets) = match startup {
        Some(DesktopStartup { avi, packetizer, packets }) => (avi, packetizer, packets),
        None => {
            let avi = if raw_revisions.is_some() {
                crate::avi::AviDemuxer::with_empty_frames()
            } else {
                crate::avi::AviDemuxer::default()
            };
            (avi, H264AnnexBPacketizer::new(Codec::H264), Vec::new())
        }
    };
    let mut seq = 0u32;
    let join_source = raw_revisions.as_ref()
        .filter(|_| resumes_with_idr)
        .map(|(_, source)| source.clone());
    let mut publish = |mut packet: VideoPacket, content| {
        packet.seq = seq;
        seq = seq.wrapping_add(1);
        let frame = PreviewFrame { packet, content, resumes_with_idr };
        let join = join_source.as_ref()
            .filter(|_| frame.packet.is_idr && frame.packet.codec_config.is_some())
            .map(|source| PreviewJoin { frame: frame.clone(), source: source.clone() });
        if output.frames.send(frame).is_err() {
            return false;
        }
        if let Some(join) = join {
            output.join.send_replace(Some(join));
        }
        true
    };
    for packet in packets {
        if !publish(packet, None) {
            return Ok(());
        }
    }

    let mut deadline = progress_timeout.map(|gap| Instant::now() + gap);
    loop {
        let read = avi.read_frames(&mut stdout, 64 * 1024);
        let (count, frames) = if let Some(deadline) = deadline {
            anyhow::ensure!(Instant::now() < deadline, "native desktop encoder stopped producing AVC pictures");
            tokio::time::timeout_at(deadline, read).await
                .context("native desktop encoder stopped producing AVC pictures")??
        } else {
            read.await?
        };
        if count == 0 {
            return Ok(());
        }
        for frame in frames {
            let content = match &mut raw_revisions {
                Some((revisions, _)) => Some(revisions.recv().await.context("unpaired encoded preview frame")?),
                None => None,
            };
            if frame.is_empty() {
                continue;
            }
            let packets = packetizer.push_frame(frame);
            anyhow::ensure!(content.is_none() || packets.len() == 1, "unexpected access-unit count in raw preview");
            for packet in packets {
                deadline = progress_timeout.map(|gap| Instant::now() + gap);
                if !publish(packet, content) {
                    return Ok(());
                }
            }
        }
    }
}

#[derive(Clone, Copy, Default)]
struct PreviewPresentation {
    content: Option<u64>,
    frames: u32,
    retain: bool,
    refinement_successors: u8,
    refinement_retry_used: bool,
}

impl PreviewPresentation {
    fn refined(&self, content: Option<u64>) -> bool {
        content.is_some() && self.content == content && self.frames >= EVDI_PREVIEW_GOP
    }

    fn advance(&mut self, content: Option<u64>, keyframe: bool, resync: bool) -> bool {
        if content.is_none() || self.content != content || resync {
            let refinement_retry_used = self.content == content && self.refinement_retry_used;
            *self = Self { content, refinement_retry_used, ..Self::default() };
        }
        // An IDR can discard detail that earlier P-frames restored. Count
        // refinement from the last visible IDR for this revision, then keep
        // the resulting picture when the next IDR would replace it.
        if keyframe {
            self.retain |= self.refined(content);
            if !self.retain {
                self.frames = 1;
            }
        } else if self.frames > 0 {
            self.frames = self.frames.saturating_add(1);
        }
        self.retain
    }
}

fn retain_picture_offset(packet: &VideoPacket) -> Option<usize> {
    if packet.is_idr {
        // The packetizer puts the repeated parameter sets before the AU.
        // The supplemental message belongs after them and before the slices.
        let config = packet.codec_config.as_ref()?;
        packet.data.strip_prefix(config.as_ref())?;
        Some(config.len())
    } else {
        Some(0)
    }
}

fn preview_wire_bytes(packet: &VideoPacket, config: Option<&bytes::Bytes>, marked: bool) -> usize {
    packet.data.len() + crate::stream::FRAME_HEADER_BYTES
        + if marked { KEEP_PICTURE_SEI.len() } else { 0 }
        + config.map_or(0, |set| set.len() + crate::stream::CONFIG_HEADER_BYTES)
}

type PendingPreview = Result<PreviewFrame, broadcast::error::RecvError>;

fn discarded_preview_pictures(entry: PendingPreview) -> u64 {
    match entry {
        Ok(_) => 1,
        Err(broadcast::error::RecvError::Lagged(count)) => count,
        Err(broadcast::error::RecvError::Closed) => 0,
    }
}

async fn wait_for_constrained_preview_room(
    timing: &MirrorVideoTiming, wire_bytes: usize, content: Option<u64>,
    pending: &mut broadcast::Receiver<PreviewFrame>,
    prefetched: &mut VecDeque<PendingPreview>, idr_wire_bytes: impl Fn(&PreviewFrame) -> Option<usize>,
) -> Option<usize> {
    let mut has_gap = prefetched.iter().any(|entry| matches!(entry, Err(broadcast::error::RecvError::Lagged(_))));
    loop {
        let required = prefetched.iter()
            .filter_map(|frame| idr_wire_bytes(frame.as_ref().ok()?))
            .fold(wire_bytes, usize::min);
        let full = prefetched.len() >= PREVIEW_QUEUE + usize::from(has_gap);
        let room = timing.wait_for_preview_room(required, MAX_UNACKNOWLEDGED_FRAMES, MAX_UNACKNOWLEDGED_BYTES);
        tokio::pin!(room);
        // Prefer an already available keyframe when an ACK and a picture
        // arrive together. Once the buffer fills, use credit first to keep
        // the queued references and make progress under continuous input.
        let available = if full { room.as_mut().now_or_never() } else { None };
        let credit = match available {
            Some(credit) => credit,
            None => tokio::select! {
                biased;
                frame = pending.recv(),
                    if !matches!(prefetched.back(), Some(Err(broadcast::error::RecvError::Closed))) =>
                {
                    if full {
                        // Keep looking for a keyframe while credit is blocked.
                        // Reserve space for the new entry and a gap in the old
                        // prefix, so no dependent frame crosses the eviction.
                        let count = prefetched.len() + 1 - PREVIEW_QUEUE;
                        let dropped = prefetched.drain(..count).map(discarded_preview_pictures).sum();
                        prefetched.push_front(Err(broadcast::error::RecvError::Lagged(dropped)));
                        has_gap = true;
                    }
                    has_gap |= matches!(frame, Err(broadcast::error::RecvError::Lagged(_)));
                    prefetched.push_back(frame);
                    continue;
                }
                credit = &mut room => credit,
            },
        };
        return prefetched.iter().enumerate().rev().find_map(|(index, frame)| {
            let frame = frame.as_ref().ok()?;
            let bytes = idr_wire_bytes(frame)?;
            let supersedes = content.is_some() && frame.content.is_some() && frame.content != content;
            let replaces_pending = credit < wire_bytes || (supersedes && bytes <= wire_bytes);
            (bytes <= credit && replaces_pending).then_some(index)
        });
    }
}

async fn send_preview_frames(mut socket: impl AsyncWrite + Unpin, mut pending: broadcast::Receiver<PreviewFrame>,
    timing: MirrorVideoTiming, rendition: Option<EvdiRendition>, mut join: Option<PreviewJoin>) -> Result<()> {
    let max_unacknowledged_bytes = rendition.map_or(MAX_UNACKNOWLEDGED_BYTES, EvdiRendition::in_flight_bytes);
    let high_quality = rendition == Some(EvdiRendition::HighQuality);
    let constrained = rendition == Some(EvdiRendition::Constrained);
    let mut need_idr = true;
    let mut joined_at: Option<u32> = None;
    let mut dropped = 0u64;
    let mut last_sent_config = None;
    let mut presentation = PreviewPresentation::default();
    let mut static_pulse_at = Instant::now();
    let mut frame_deadline = static_pulse_at + START_TIMEOUT;
    let mut ack_deadline_limit = frame_deadline;
    let mut bootstrap_left = timing.has_bounded_bootstrap().then_some(PAN_REOPEN_DECODER_PREFIX);
    let mut prefetched = VecDeque::new();
    'frames: loop {
        if bootstrap_left == Some(0) {
            // Preserve a full decoder prefix regardless of the initial IDR's
            // size. A delayed ACK has its own budget once those AUs are sent.
            // Warm source switches still have a nine-second end-to-end limit.
            if timing.wait_for_bootstrap_ack(START_TIMEOUT).await? {
                frame_deadline = Instant::now() + FRAME_TIMEOUT;
                ack_deadline_limit = frame_deadline + FRAME_TIMEOUT;
            }
            bootstrap_left = None;
        }
        let (frame, seed_source) = match join.take() {
            Some(join) => (join.frame, Some(join.source)),
            None => match tokio::time::timeout_at(frame_deadline, async {
                match prefetched.pop_front() {
                    Some(frame) => frame,
                    None => pending.recv().await,
                }
            }).await {
                Ok(Ok(frame)) => (frame, None),
                Ok(Err(broadcast::error::RecvError::Lagged(count))) => {
                    need_idr = true;
                    dropped += count;
                    continue;
                }
                Ok(Err(broadcast::error::RecvError::Closed)) => anyhow::bail!("preview encoder exited"),
                Err(_) if last_sent_config.is_none() => anyhow::bail!("preview encoder produced no IDR"),
                // A late ACK can free the window just before the watchdog.
                // Give a responsive decoder time for the next fresh IDR, up
                // to one extra watchdog interval without a new frame.
                Err(_) if timing.extend_preview_deadline(&mut frame_deadline, FRAME_TIMEOUT, ack_deadline_limit) => continue,
                Err(_) => anyhow::bail!("preview encoder produced no fresh decodable frame"),
            },
        };
        let PreviewFrame { mut packet, content, resumes_with_idr } = frame;
        // The live tail may begin after one or more skipped pictures. A
        // predicted picture can follow the seed only when it is its successor.
        if seed_source.is_none() && joined_at.take().is_some_and(|seq| packet.seq != seq.wrapping_add(1)) {
            need_idr = true;
        }
        let now = Instant::now();
        let config_changed = packet.codec_config.as_ref().is_some_and(|config| last_sent_config.as_ref() != Some(config));
        let hold_static = resumes_with_idr && !config_changed && presentation.refined(content);
        // Some HQ decoders only release a picture after two successors.
        // Finish the visible refinement before slowing down to IDR pulses.
        let pending_refinement = hold_static && high_quality
            && presentation.refinement_successors < HQ_REFINEMENT_SUCCESSORS;
        let drain_refinement = pending_refinement && !need_idr;
        // A dropped successor may have stranded the final visible AU in the
        // decoder. Reopen its reference chain once if presentation is unconfirmed.
        let can_retry = hold_static && packet.is_idr && !presentation.refinement_retry_used;
        let retry_hq = can_retry && pending_refinement && need_idr
            && !timing.preview_refinement_presented();
        // Use the ordinary constrained pulse to reopen a refinement whose
        // decoder output was released but has had no presentation callback.
        let retry_constrained = can_retry && constrained && now >= static_pulse_at
            && timing.preview_refinement_needs_retry(MAX_PENDING_AGE);
        let retry_refinement = retry_hq || retry_constrained;
        if hold_static && !drain_refinement && !retry_refinement && (!packet.is_idr || now < static_pulse_at) {
            // The original decoder stream continues for every viewer. After
            // skipping packets, resume this connection at an independent AU.
            need_idr = true;
            continue;
        }
        // Once any packet is skipped, P-frames may refer to it. Do not send
        // them until a fresh IDR supplies an independent reference picture.
        // A cached IDR still represents the desktop if its source revision
        // matches at the first write. Bound how long this new viewer can wait
        // to send it, independently of how long the picture was cached.
        let encoded_at = seed_source.is_none().then_some(packet.encoded_at);
        let expires_at = encoded_at.map_or(now, Instant::from_std) + MAX_PENDING_AGE;
        if now >= expires_at || (need_idr && (!packet.is_idr || packet.codec_config.is_none())) {
            need_idr = true;
            dropped += 1;
            continue;
        }
        // Every IDR already carries SPS/PPS. A separate copy is only needed
        // when initializing or changing the decoder.
        let mut next = presentation;
        let retain = next.advance(content, packet.is_idr, config_changed || (need_idr && !hold_static) || retry_refinement);
        if retry_refinement {
            next.refinement_retry_used = true;
        } else if hold_static && need_idr {
            // A recovery pulse ends the interrupted refinement for this still.
            next.refinement_successors = HQ_REFINEMENT_SUCCESSORS;
        } else if drain_refinement {
            next.refinement_successors += 1;
        }
        let marker_offset = (retain || drain_refinement).then(|| retain_picture_offset(&packet)).flatten();
        let config = packet.codec_config.take().filter(|_| config_changed);
        let wire_bytes = preview_wire_bytes(&packet, config.as_ref(), marker_offset.is_some());
        let idr_wire_bytes = |frame: &PreviewFrame| {
            let candidate = &frame.packet;
            if !candidate.is_idr || candidate.encoded_at < packet.encoded_at {
                return None;
            }
            let candidate_config = candidate.codec_config.as_ref().filter(|set| !set.is_empty())?;
            let config = (last_sent_config.as_ref() != Some(candidate_config)).then_some(candidate_config);
            if frame.resumes_with_idr && config.is_none() && presentation.refined(frame.content) {
                return None;
            }
            Some(preview_wire_bytes(candidate, config, false))
        };
        // ADB can immediately accept local writes while its Bluetooth transport
        // queues them. A packet which expires while waiting must give way to
        // a fresh IDR that can fit in the remaining window.
        let admitted = loop {
            let room = async {
                if constrained && last_sent_config.is_some() && bootstrap_left.is_none()
                {
                    wait_for_constrained_preview_room(&timing, wire_bytes, content, &mut pending, &mut prefetched, idr_wire_bytes).await
                } else {
                    timing.wait_for_preview_room(wire_bytes, MAX_UNACKNOWLEDGED_FRAMES, max_unacknowledged_bytes).await;
                    None
                }
            };
            match tokio::time::timeout_at(frame_deadline.min(expires_at), room).await {
                Ok(Some(index)) => {
                    dropped += 1 + prefetched.drain(..index).map(discarded_preview_pictures).sum::<u64>();
                    need_idr = true;
                    continue 'frames;
                }
                Ok(None) => break Instant::now() < expires_at,
                Err(error) if frame_deadline <= expires_at => {
                    if !timing.extend_preview_deadline(&mut frame_deadline, FRAME_TIMEOUT, ack_deadline_limit) {
                        return Err(error).context("mirror tablet stopped acknowledging preview video");
                    }
                }
                Err(_) => break false,
            }
        };
        if !admitted {
            timing.preview_credit_expired();
            need_idr = true;
            dropped += 1;
            continue;
        }
        let refinement = if !hold_static && next.refined(content) {
            if high_quality {
                Some(PreviewRefinementTarget::HighQuality)
            } else if resumes_with_idr && constrained {
                content.map(PreviewRefinementTarget::Constrained)
            } else {
                None
            }
        } else {
            None
        };
        let still_current = || seed_source.as_ref().is_none_or(|source| PreviewJoin::is_current(source, content))
            && (!retry_constrained || timing.preview_refinement_needs_retry(MAX_PENDING_AGE));
        let preview_write = PreviewWrite {
            timing: &timing, encoded_at, wire_bytes, refinement,
            expires_at: expires_at.min(frame_deadline),
            still_current: &still_current,
        };
        let written = tokio::time::timeout(Duration::from_secs(3),
            StreamServer::write_preview_frame(
                &mut socket, &packet.data, config.as_deref(), marker_offset, preview_write,
            )).await.context("preview client held a frame for over 3 seconds")??;
        if !written {
            if Instant::now() >= frame_deadline
                && !timing.extend_preview_deadline(&mut frame_deadline, FRAME_TIMEOUT, ack_deadline_limit)
            {
                anyhow::bail!("preview client did not accept a fresh frame");
            }
            need_idr = true;
            dropped += 1;
            continue;
        }
        need_idr = false;
        if dropped > 0 {
            debug!(dropped, seq = packet.seq, "Resumed mirror at a fresh IDR");
            dropped = 0;
        }
        if seed_source.is_some() {
            joined_at = Some(packet.seq);
        }
        presentation = next;
        timing.maybe_report();
        if config.is_some() {
            last_sent_config = config;
        }
        if let Some(left) = &mut bootstrap_left {
            *left -= 1;
        }
        let written_at = Instant::now();
        static_pulse_at = written_at + STATIC_PREVIEW_PULSE;
        frame_deadline = written_at + FRAME_TIMEOUT;
        ack_deadline_limit = frame_deadline + FRAME_TIMEOUT;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn desktop_avi(frame: &[u8]) -> Vec<u8> {
        let mut avi = b"RIFF\0\0\0\0AVI LIST\0\0\0\0movi".to_vec();
        append_desktop_frame(&mut avi, frame);
        avi
    }

    fn append_desktop_frame(avi: &mut Vec<u8>, frame: &[u8]) {
        avi.extend(b"00dc");
        avi.extend((frame.len() as u32).to_le_bytes());
        avi.extend(frame);
        if frame.len() % 2 != 0 { avi.push(0); }
    }

    const DESKTOP_IDR: &[u8] = &[0, 0, 1, 0x67, 1, 0, 0, 1, 0x68, 1, 0, 0, 1, 0x65, 0x80];

    #[tokio::test]
    async fn native_desktop_requires_a_complete_configured_idr_before_starting() {
        let valid = desktop_avi(DESKTOP_IDR);
        let startup = native_desktop_start(&mut valid.as_slice()).await.unwrap();
        assert_eq!(startup.packets.len(), 1);
        assert!(startup.packets[0].is_idr && startup.packets[0].codec_config.is_some());
        let predicted = desktop_avi(&[0, 0, 1, 0x41, 0x80]);
        let no_config = desktop_avi(&[0, 0, 1, 0x65, 0x80]);
        for malformed in [b"RIFF".as_slice(), b"invalid AVI", &valid[..valid.len()-2], &predicted, &no_config] {
            assert!(native_desktop_start(&mut &malformed[..]).await.is_err());
        }
    }

    #[tokio::test]
    async fn native_desktop_keeps_all_pictures_and_partial_chunks_from_its_startup_read() {
        let delta = &[0, 0, 1, 0x41, 0x80];
        let mut avi = desktop_avi(DESKTOP_IDR);
        append_desktop_frame(&mut avi, delta);
        let split = avi.len() + 10;
        append_desktop_frame(&mut avi, DESKTOP_IDR);
        let mut input = (&avi[..2]).chain(&avi[2..split]).chain(&avi[split..]);
        let startup = native_desktop_start(&mut input).await.unwrap();
        assert_eq!(startup.packets.len(), 2);

        let (frames, mut viewer) = broadcast::channel(4);
        let output = PreviewOutput::new(frames);
        read_encoded_frames(input, &output, None, false, Some(startup)).await.unwrap();
        for (seq, idr) in [(0, true), (1, false), (2, true)] {
            let frame = viewer.try_recv().unwrap();
            assert_eq!(frame.packet.seq, seq);
            assert_eq!(frame.packet.is_idr, idr);
        }
        assert!(matches!(viewer.try_recv(), Err(broadcast::error::TryRecvError::Empty)));
    }

    #[tokio::test]
    async fn native_desktop_falls_back_after_early_exit_and_pins_cli_after_a_started_exit() {
        let (alive, mut idle) = watch::channel(());
        let (_pause, mut pause) = watch::channel(false);
        let (ready, mut ready_state) = watch::channel(false);
        let (frames, mut viewer) = broadcast::channel(2);
        let frames = PreviewOutput::new(frames);
        let failed = AtomicBool::new(false);
        let mut child = Command::new("sh");
        child.args(["-c", "printf RIFF"]);
        assert!(!run_native_desktop(child, &mut idle, &frames, &ready, &mut pause, &failed).await.unwrap());
        assert!(!*ready_state.borrow_and_update());
        assert!(!ready_state.has_changed().unwrap());
        assert!(!failed.load(Ordering::Relaxed));
        assert!(viewer.try_recv().is_err());

        let avi = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(avi.path(), desktop_avi(DESKTOP_IDR)).unwrap();
        let mut child = Command::new("cat");
        child.arg(avi.path());
        assert!(run_native_desktop(child, &mut idle, &frames, &ready, &mut pause, &failed).await.unwrap());
        assert!(viewer.try_recv().unwrap().packet.is_idr);
        assert!(failed.load(Ordering::Relaxed));
        // A clean EOF leaves a queued first IDR available to the viewer.
        assert!(*ready_state.borrow());
        drop(alive);
    }

    #[tokio::test]
    async fn native_desktop_stall_after_a_configured_idr_pins_cli_and_reaps() {
        let fixture = tempfile::tempdir().unwrap();
        let avi = fixture.path().join("startup.avi");
        let pid = fixture.path().join("child-pid");
        std::fs::write(&avi, desktop_avi(DESKTOP_IDR)).unwrap();
        let (_alive, mut idle) = watch::channel(());
        let (_pause, mut pause) = watch::channel(false);
        let (ready, ready_state) = watch::channel(false);
        let (frames, mut viewer) = broadcast::channel(2);
        let frames = PreviewOutput::new(frames);
        let failed = AtomicBool::new(false);
        let mut child = Command::new("sh");
        child.args(["-c", r#"printf '%s' $$ > "$2"; cat "$1"; exec sleep 60"#, "sh"]).arg(avi).arg(&pid);
        let result = tokio::time::timeout(Duration::from_secs(5),
            run_native_desktop(child, &mut idle, &frames, &ready, &mut pause, &failed)).await.unwrap();
        assert!(result.unwrap_err().to_string().contains("stopped producing AVC pictures"));
        assert!(viewer.try_recv().unwrap().packet.is_idr);
        assert!(failed.load(Ordering::Relaxed));
        assert!(!*ready_state.borrow());
        let pid = std::fs::read_to_string(pid).unwrap();
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    }

    #[tokio::test]
    async fn native_desktop_pause_before_first_idr_reaps_the_child_without_fallback() {
        let fixture = tempfile::tempdir().unwrap();
        let path = fixture.path().join("child-pid");
        let (_alive, mut idle) = watch::channel(());
        let (pause_tx, mut pause) = watch::channel(false);
        let (ready, ready_state) = watch::channel(false);
        let (frames, _viewer) = broadcast::channel(2);
        let frames = PreviewOutput::new(frames);
        let failed = AtomicBool::new(false);
        let mut child = Command::new("sh");
        child.args(["-c", r#"printf '%s' $$ > "$1"; printf RIFF; exec sleep 60"#, "sh"]).arg(&path);
        let pause_active = async {
            let pid = tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if let Ok(pid) = std::fs::read_to_string(&path) {
                        if let Ok(pid) = pid.parse::<u32>() { break pid; }
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }).await.unwrap();
            pause_tx.send_replace(true);
            // Keep the watch sender alive until the cancelled operation returns.
            (pid, pause_tx)
        };
        let (result, (pid, _pause)) = tokio::join!(
            run_native_desktop(child, &mut idle, &frames, &ready, &mut pause, &failed), pause_active);
        assert!(result.unwrap());
        assert!(!*ready_state.borrow());
        assert!(!failed.load(Ordering::Relaxed));
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
    }

    #[tokio::test]
    async fn desktop_uses_each_backends_capabilities_after_authentication() {
        const FIXTURE: &str = "USCREEN_TEST_DESKTOP_FALLBACK";
        const TEST: &str = "preview::tests::desktop_uses_each_backends_capabilities_after_authentication";
        let Some(fixture) = std::env::var_os(FIXTURE) else {
            use std::os::unix::fs::PermissionsExt;
            for (kind, cli_dedup, low_rate) in [
                ("missing", true, false),
                ("old", true, false),
                ("native", false, false),
                ("old", false, false),
                ("native", false, true),
                ("slow-once", true, false),
            ] {
                let fixture = tempfile::tempdir().unwrap();
                let bin = fixture.path().join("bin");
                std::fs::create_dir(&bin).unwrap();
                let executable = bin.join("uscreen-test");
                let original = std::env::current_exe().unwrap();
                std::fs::hard_link(&original, &executable).or_else(|_| std::fs::copy(&original, &executable).map(|_| ())).unwrap();
                let ffmpeg = bin.join("ffmpeg");
                std::fs::write(&ffmpeg, r#"#!/bin/sh
printf '%s\n' "$@" > "$USCREEN_TEST_DESKTOP_FALLBACK/ffmpeg"
/bin/cat "$USCREEN_TEST_DESKTOP_FALLBACK/startup.avi"
exec /bin/sleep 60
"#).unwrap();
                std::fs::set_permissions(ffmpeg, std::fs::Permissions::from_mode(0o700)).unwrap();
                std::fs::write(fixture.path().join("startup.avi"), desktop_avi(DESKTOP_IDR)).unwrap();
                if kind != "missing" {
                    let helper = bin.join("uscreen-preview-encoder");
                    std::fs::write(&helper, r#"#!/bin/sh
kind=$USCREEN_TEST_DESKTOP_HELPER_KIND
log=$USCREEN_TEST_DESKTOP_FALLBACK
if [ "$1" = '--check-desktop-full' ]; then
    if [ "$kind" = 'slow-once' ] && [ ! -f "$log/probe" ]; then
        printf '%s\n' "$@" > "$log/probe"
        exec /bin/sleep 15
    fi
    printf '%s\n' "$@" > "$log/probe"
    case "$kind" in
        native|slow-once) printf 'desktop-packed-v1\n' ;;
        *) printf 'static-resume-v1\n' ;;
    esac
    exit 0
fi
test "$1" = '--desktop-full' || exit 1
case "$kind" in native|slow-once) ;; *) exit 1 ;; esac
printf '%s\n' "$@" > "$log/native"
/bin/cat "$log/startup.avi"
exec /bin/sleep 60
"#).unwrap();
                    std::fs::set_permissions(helper, std::fs::Permissions::from_mode(0o700)).unwrap();
                }
                let result = std::process::Command::new(&executable).args(["--exact", TEST, "--nocapture"])
                    .env(FIXTURE, fixture.path()).env("PATH", &bin).env("DISPLAY", ":test-only")
                    .env("USCREEN_TEST_DESKTOP_HELPER_KIND", kind)
                    .env("USCREEN_TEST_DESKTOP_CLI_DEDUP", if cli_dedup { "1" } else { "0" })
                    .env("USCREEN_TEST_DESKTOP_LOW_RATE", if low_rate { "1" } else { "0" })
                    .output().unwrap();
                assert!(result.status.success(), "{kind}/{cli_dedup}/{low_rate}: {}{}",
                        String::from_utf8_lossy(&result.stdout), String::from_utf8_lossy(&result.stderr));
            }
            return;
        };
        let fixture = PathBuf::from(fixture);
        let kind = std::env::var("USCREEN_TEST_DESKTOP_HELPER_KIND").unwrap();
        let cli_dedup = std::env::var("USCREEN_TEST_DESKTOP_CLI_DEDUP").unwrap() == "1";
        let low_rate = std::env::var("USCREEN_TEST_DESKTOP_LOW_RATE").unwrap() == "1";
        let (_support, deduplicate) = watch::channel(DesktopDeduplication { full: cli_dedup, preview: cli_dedup });
        let source = Source::Desktop {
            region: crate::x11::DesktopRegion { x: 7, y: 9, width: 96, height: 64 },
            preview: low_rate, deduplicate, native_failed: AtomicBool::new(false),
        };
        let encoder = SharedEncoder::new(source, crate::admission::Admission::default());
        let mirrors = MirrorViewers::new(["mirror".into()].into_iter(), 1).unwrap();
        let (_stop, shutdown) = watch::channel(false);
        let (mut client, socket) = tokio::io::duplex(8192);
        client.write_all(&[b'x'; 64]).await.unwrap();
        assert_eq!(serve(socket, &mirrors, &encoder, shutdown.clone()).await.unwrap_err().to_string(),
                   "invalid mirror video credential");
        assert!(["ffmpeg", "probe", "native"].iter().all(|file| !fixture.join(file).exists()));

        let open_viewer = || async {
            let token = mirrors.iter().next().unwrap().1.token.clone();
            let (mut client, socket) = tokio::io::duplex(8192);
            let receive = async move {
                client.write_all(token.as_bytes()).await.unwrap();
                assert_eq!(read_packet(&mut client).await.unwrap()[0], 0);
                assert_eq!(read_packet(&mut client).await.unwrap()[0], 1);
            };
            tokio::time::timeout(START_TIMEOUT, async {
                let (served, ()) = tokio::join!(serve(socket, &mirrors, &encoder, shutdown.clone()), receive);
                served.unwrap();
                encoder.reap().await;
            }).await.unwrap();
        };
        open_viewer().await;
        if kind == "slow-once" {
            assert!(fixture.join("ffmpeg").exists(), "the timed-out viewer must fall back promptly");
            assert!(!fixture.join("native").exists());
            std::fs::remove_file(fixture.join("ffmpeg")).unwrap();
            open_viewer().await;
        }
        if matches!(kind.as_str(), "native" | "slow-once") && !low_rate {
            assert!(!fixture.join("ffmpeg").exists(), "a working native helper must be used after a transient timeout");
            let args = std::fs::read_to_string(fixture.join("native")).unwrap();
            assert_eq!(args, "--desktop-full\n:test-only\n7\n9\n96\n64\n96\n64\n");
        } else {
            assert!(!fixture.join("native").exists());
            let args = std::fs::read_to_string(fixture.join("ffmpeg")).unwrap();
            assert!(args.contains("-grab_x\n7\n-grab_y\n9\n-i\n:test-only\n"));
            assert_eq!(args.contains("mpdecimate=hi=0:lo=0:frac=0:max=4"), cli_dedup);
        }
        if kind != "missing" && !low_rate {
            assert_eq!(std::fs::read_to_string(fixture.join("probe")).unwrap(), "--check-desktop-full\n");
        } else {
            assert!(!fixture.join("probe").exists());
        }
    }

    #[tokio::test]
    async fn high_quality_listener_checks_native_encoder_before_its_first_viewer() {
        const FIXTURE: &str = "USCREEN_TEST_HQ_PREVIEW_WARMUP";
        const TEST: &str = "preview::tests::high_quality_listener_checks_native_encoder_before_its_first_viewer";
        let Some(fixture) = std::env::var_os(FIXTURE) else {
            use std::os::unix::fs::PermissionsExt;
            let fixture = tempfile::tempdir().unwrap();
            let current = std::env::current_exe().unwrap();
            let executable = fixture.path().join("uscreen-test");
            std::fs::hard_link(&current, &executable)
                .or_else(|_| std::fs::copy(&current, &executable).map(|_| ())).unwrap();
            let encoder = fixture.path().join("uscreen-preview-encoder");
            std::fs::write(&encoder, r#"#!/bin/sh
test "$*" = '--high-quality --check' || exit 1
fixture="$USCREEN_TEST_HQ_PREVIEW_WARMUP"
if test -p "$fixture/probe-gate"; then
    : > "$fixture/blocked"
    read -r _ < "$fixture/probe-gate"
fi
printf 'check\n' >> "$fixture/probes"
printf 'static-resume-v1\n'
"#).unwrap();
            std::fs::set_permissions(&encoder, std::fs::Permissions::from_mode(0o700)).unwrap();
            let result = std::process::Command::new(executable)
                .args(["--exact", TEST, "--nocapture"]).env(FIXTURE, fixture.path()).output().unwrap();
            assert!(result.status.success(), "{}{}", String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr));
            return;
        };

        let fixture = PathBuf::from(fixture);
        cancelled_native_probe_reaps_raw_fifo(&fixture).await;
        let (size, source_size) = watch::channel(None);
        let (stop, shutdown) = watch::channel(false);
        let mirrors = MirrorViewers::new(["wired".into()].into_iter(), 3).unwrap();
        let admission = crate::admission::Admission::default();
        let start = || PreviewServer::spawn(evdi_source(source_size.clone(), fixture.join("unused.fifo")),
            &mirrors, 1, shutdown.clone(), admission.clone(), true).unwrap().1;
        let first = start();
        let second = start();
        size.send_replace(Some((1920, 1200)));
        let probes = fixture.join("probes");
        tokio::time::timeout(Duration::from_secs(3), async {
            while !probes.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.expect("the first native check must start before any viewer arrives");
        let native = native_preview_encoder(EVDI_PREVIEW_DIMENSIONS, EvdiRendition::HighQuality).await.unwrap();
        assert!(native.resumes_with_idr);
        assert_eq!(std::fs::read_to_string(probes).unwrap(), "check\n");
        stop.send_replace(true);
        first.await.unwrap();
        second.await.unwrap();
    }

    async fn cancelled_native_probe_reaps_raw_fifo(fixture: &std::path::Path) {
        let probe_gate = FifoLease::create(fixture.join("probe-gate")).unwrap();
        let (_size, mode) = watch::channel(Some((1920, 1200)));
        let fifo_base = fixture.join("cancelled.fifo");
        let fifo = sized_fifo(&fifo_base, EVDI_PREVIEW_DIMENSIONS);
        let raw = Arc::new(EvdiPreviewSource::new(mode, fifo_base));
        let source = Source::Evdi { raw: raw.clone(), rendition: EvdiRendition::HighQuality };
        let (viewer, idle) = watch::channel(());
        let (frames, _pending) = broadcast::channel(PREVIEW_QUEUE);
        let (ready, _encoder) = watch::channel(false);
        let encoding = encode(&source, PreviewOutput::new(frames), idle, &ready, crate::admission::Admission::default());
        tokio::pin!(encoding);
        tokio::select! {
            result = &mut encoding => panic!("native probe ended before cancellation: {result:?}"),
            started = tokio::time::timeout(Duration::from_secs(3), async {
                while !fixture.join("blocked").exists() || !fifo.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }) => started.expect("the first viewer must open its raw FIFO and start the native probe"),
        }
        drop(viewer);
        encoding.await.unwrap();
        assert!(raw.run.lock().await.is_none());
        assert!(!fifo.exists());
        drop(probe_gate);
    }

    #[tokio::test]
    async fn unsuccessful_native_warmup_leaves_the_first_viewer_its_normal_fallback() {
        let warmup = NativePreviewWarmup::new();
        let admission = crate::admission::Admission::default();
        let (_size, mode) = watch::channel(Some((1920, 1200)));
        let attempts = std::cell::Cell::new(0);
        let unavailable = || async {
            attempts.set(attempts.get() + 1);
            None
        };
        warmup.warmup(mode.clone(), admission.clone(), unavailable()).await;
        warmup.warmup(mode, admission, unavailable()).await;
        assert_eq!(attempts.get(), 1);
        assert!(warmup.encoder.get().is_none());
        assert!(warmup.encoder.get_or_init(unavailable).await.is_none());
        assert_eq!(attempts.get(), 2);
    }

    #[tokio::test]
    async fn native_preview_cache_retries_after_an_operational_probe_failure() {
        let cache = OnceCell::new();
        let first = cached_native_preview_probe(&cache, || async {
            anyhow::bail!("native helper temporarily could not start")
        }).await;
        assert!(first.is_none(), "the failed viewer falls back to FFmpeg");

        let second = cached_native_preview_probe(&cache, || async {
            Ok(Some(NativePreviewEncoder {
                path: PathBuf::from("/test-uscreen-preview-encoder"), file_id: (17, 29),
                resumes_with_idr: true, repeat_input: true,
            }))
        }).await;
        assert!(second.is_some_and(|encoder| encoder.repeat_input),
            "the next generation must regain native repeat input");
    }

    #[tokio::test]
    async fn native_preview_cache_remembers_a_missing_optional_helper() {
        let directory = tempfile::tempdir().unwrap();
        let cache = OnceCell::new();
        let unavailable = [directory.path().join("uscreen-preview-encoder")];
        assert!(cached_native_preview_probe(&cache, || {
            probe_native_preview_paths(unavailable, EvdiRendition::Constrained)
        }).await.is_none());
        assert!(cached_native_preview_probe(&cache, || async {
            panic!("a build without the local helper should not reprobe for each viewer")
        }).await.is_none());
    }

    #[tokio::test]
    async fn native_warmup_waits_for_a_supported_size_and_releases_admission_on_reload() {
        let warmup = NativePreviewWarmup::new();
        let admission = crate::admission::Admission::default();
        let (size, mode) = watch::channel(Some((1280, 720)));
        let started = std::cell::Cell::new(false);
        let warm = warmup.warmup(mode, admission.clone(), async {
            started.set(true);
            std::future::pending().await
        });
        tokio::pin!(warm);
        assert!(futures_util::poll!(&mut warm).is_pending());
        assert!(!started.get());

        size.send_replace(Some((1920, 1200)));
        assert!(futures_util::poll!(&mut warm).is_pending());
        assert!(started.get());
        let pause = admission.pause();
        tokio::pin!(pause);
        assert!(futures_util::poll!(&mut pause).is_pending());
        assert!(futures_util::poll!(&mut warm).is_ready());
        assert!(futures_util::poll!(&mut pause).is_ready());
        assert!(warmup.encoder.get().is_none());
    }

    #[test]
    fn cli_encoder_aligns_only_unaligned_high_quality_preview() {
        let resized = encoder_args((960, 600), EvdiRendition::HighQuality);
        assert!(resized.windows(2).any(|pair| pair == ["-vf", "scale=iw:608:flags=neighbor"]));
        let aligned = encoder_args((960, 608), EvdiRendition::HighQuality);
        assert!(!aligned.iter().any(|arg| arg == "-vf"));
        let constrained = encoder_args((960, 600), EvdiRendition::Constrained);
        assert!(!constrained.iter().any(|arg| arg == "-vf"));
    }
    use std::io::ErrorKind;
    use tokio::io::AsyncWriteExt;

    fn evdi_source(size: watch::Receiver<Option<FrameSize>>, fifo_base: PathBuf) -> Source {
        Source::Evdi { raw: Arc::new(EvdiPreviewSource::new(size, fifo_base)), rendition: EvdiRendition::Constrained }
    }

    async fn serve_test_preview(
        socket: tokio::io::DuplexStream,
        fifo_base: PathBuf,
        mirrors: MirrorViewers,
        size: watch::Receiver<Option<(u32, u32)>>,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let encoder = SharedEncoder::new(evdi_source(size, fifo_base), crate::admission::Admission::default());
        let result = serve(socket, &mirrors, &encoder, shutdown).await;
        encoder.reap().await;
        result
    }

    async fn read_packet(reader: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
        let size = reader.read_u32().await? as usize;
        anyhow::ensure!((1..256 * 1024).contains(&size), "invalid frame size: {size}");
        let mut packet = vec![0; size];
        reader.read_exact(&mut packet).await?;
        Ok(packet)
    }

    async fn open_preview_fifo(path: &std::path::Path) -> Result<tokio::net::unix::pipe::Sender> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match tokio::net::unix::pipe::OpenOptions::new().open_sender(path) {
                    Ok(raw) => return Ok(raw),
                    Err(err) if err.kind() == ErrorKind::NotFound || err.raw_os_error() == Some(libc::ENXIO) => {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Err(err) => return Err(err),
                }
            }
        }).await?.map_err(Into::into)
    }

    #[tokio::test]
    async fn warm_native_preview_sends_a_fresh_idr_to_an_authenticated_joiner() {
        const FIXTURE: &str = "USCREEN_TEST_PREVIEW_LATE_JOIN";
        const TEST: &str = "preview::tests::warm_native_preview_sends_a_fresh_idr_to_an_authenticated_joiner";
        let Some(fixture) = std::env::var_os(FIXTURE) else {
            if !std::process::Command::new("pkg-config")
                .args(["--exists", "libavformat", "libavcodec", "libavutil"])
                .status().is_ok_and(|status| status.success()) || !x264_available().await
            {
                return;
            }
            let fixture = tempfile::tempdir().unwrap();
            let helper = fixture.path().join("uscreen-preview-encoder");
            let build = std::process::Command::new("make")
                .args(["-C", concat!(env!("CARGO_MANIFEST_DIR"), "/preview")])
                .arg(format!("EXE={}", helper.display())).output().unwrap();
            assert!(build.status.success(), "{}", String::from_utf8_lossy(&build.stderr));
            let test = fixture.path().join("uscreen-test");
            let current = std::env::current_exe().unwrap();
            std::fs::hard_link(&current, &test)
                .or_else(|_| std::fs::copy(&current, &test).map(|_| ())).unwrap();
            let result = std::process::Command::new(test)
                .args(["--exact", TEST, "--nocapture"]).env(FIXTURE, fixture.path()).output().unwrap();
            eprint!("{}", String::from_utf8_lossy(&result.stderr));
            assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stdout));
            return;
        };

        tokio::time::timeout(START_TIMEOUT, async {
            let fifo_base = PathBuf::from(fixture).join("preview.fifo");
            let size = EVDI_PREVIEW_DIMENSIONS;
            let fifo = sized_fifo(&fifo_base, size);
            let (_mode, source_size) = watch::channel(Some(size));
            let (stop, shutdown) = watch::channel(false);
            let mirrors = MirrorViewers::new(["first".into(), "near".into(), "late".into()].into_iter(), 3).unwrap();
            let encoder = Arc::new(SharedEncoder::new(evdi_source(source_size, fifo_base), crate::admission::Admission::default()));
            let connect = |name: &str| {
                let token = mirrors.iter().find(|(hardware, _)| hardware.as_str() == name).unwrap().1.token.clone();
                let (encoder, mirrors, shutdown) = (encoder.clone(), mirrors.clone(), shutdown.clone());
                let (mut client, socket) = tokio::io::duplex(128 * 1024);
                tokio::spawn(async move { serve(socket, &mirrors, &encoder, shutdown).await.unwrap() });
                async move {
                    client.write_all(token.as_bytes()).await.unwrap();
                    client
                }
            };
            let mut first = connect("first").await;
            let mut raw = open_preview_fifo(&fifo).await.unwrap();
            let mut image = vec![128; 960 * 600 * 3 / 2];
            raw.write_all(&image).await.unwrap();
            let config = read_packet(&mut first).await.unwrap();
            assert_eq!(config[0], 0);
            let idr = read_packet(&mut first).await.unwrap();
            assert_eq!(idr[0], 1);
            assert!(idr[5..].windows(4).any(|n| n[..3] == [0, 0, 1] && n[3] & 31 == 5));

            raw.write_all(&image).await.unwrap();
            read_packet(&mut first).await.unwrap();

            let (mut rejected, socket) = tokio::io::duplex(128 * 1024);
            rejected.write_all(&[b'!'; 64]).await.unwrap();
            let error = serve(socket, &mirrors, &encoder, shutdown.clone()).await.unwrap_err();
            assert_eq!(error.to_string(), "invalid mirror video credential");
            assert_eq!(rejected.read(&mut [0]).await.unwrap(), 0, "an invalid token must receive no cached preview bytes");

            let authenticated_at = Instant::now();
            let mut late = connect("late").await;
            let received = tokio::time::timeout(Duration::from_millis(300), async {
                let config = read_packet(&mut late).await.unwrap();
                let idr = read_packet(&mut late).await.unwrap();
                (config, idr)
            }).await;
            eprintln!("hot-join first independent AU: {:?}", authenticated_at.elapsed());
            let (late_config, late_idr) = received.expect("an authenticated joiner must receive the current IDR without waiting for another GOP");
            assert_eq!(late_config, config);
            assert_eq!(&late_idr[5..], &idr[5..]);

            raw.write_all(&image).await.unwrap();
            read_packet(&mut first).await.unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(40), read_packet(&mut late)).await.is_err(),
                "the next P picture depends on the frame missed before joining");
            drop(late);

            image[..960 * 600].fill(192);
            raw.write_all(&image).await.unwrap();
            read_packet(&mut first).await.unwrap();
            let mut changed = connect("late").await;
            assert!(tokio::time::timeout(Duration::from_millis(40), read_packet(&mut changed)).await.is_err(),
                "the cache must not send an IDR for a different source revision");
            for _ in 4..=EVDI_PREVIEW_GOP {
                raw.write_all(&image).await.unwrap();
                read_packet(&mut first).await.unwrap();
            }
            let current_config = read_packet(&mut changed).await.unwrap();
            assert_eq!(current_config[0], 0);
            let current = read_packet(&mut changed).await.unwrap();
            assert!(current[5..].windows(4).any(|n| n[..3] == [0, 0, 1] && n[3] & 31 == 5));
            assert_ne!(&current[5..], &idr[5..]);
            drop(changed);

            let mut near = connect("near").await;
            assert_eq!(read_packet(&mut near).await.unwrap(), current_config);
            assert_eq!(&read_packet(&mut near).await.unwrap()[5..], &current[5..]);
            raw.write_all(&image).await.unwrap();
            let live = read_packet(&mut first).await.unwrap();
            assert_eq!(&read_packet(&mut near).await.unwrap()[5..], &live[5..]);
            drop(near);

            tokio::time::sleep(MAX_PENDING_AGE).await;
            let mut still = connect("late").await;
            let (still_config, still_idr) = tokio::time::timeout(Duration::from_millis(300), async {
                (read_packet(&mut still).await.unwrap(), read_packet(&mut still).await.unwrap())
            }).await.expect("a cached IDR for the current pixels must still start a new stream");
            assert_eq!(still_config, current_config);
            assert_eq!(&still_idr[5..], &current[5..]);
            stop.send_replace(true);
            encoder.reap().await;
        }).await.unwrap();
    }

    #[test]
    fn preview_join_requires_the_original_active_mode_and_source_lease() {
        let size = (64, 48);
        let (mode, active_mode) = watch::channel(Some(size));
        let (frames, pixels) = watch::channel(Some(RawPreviewFrame { pixels: Arc::new(Vec::new()), revision: 1 }));
        let lease = Arc::new(RawPreviewLease { size, producer: None, producer_watch: None, mode: active_mode, frames: pixels,
            error: Arc::new(OnceLock::new()), _lifetime: watch::channel(()).0 });
        let source = Arc::downgrade(&lease);
        assert!(PreviewJoin::is_current(&source, Some(1)));
        mode.send_replace(Some((80, 48)));
        assert!(!PreviewJoin::is_current(&source, Some(1)));
        mode.send_replace(Some(size));
        assert!(!PreviewJoin::is_current(&source, Some(1)));
        drop(frames);
        assert!(!PreviewJoin::is_current(&source, Some(1)));
        drop(lease);
        assert!(!PreviewJoin::is_current(&source, Some(1)));
    }

    #[tokio::test(start_paused = true)]
    async fn warm_preview_sends_an_old_idr_for_current_pixels_without_measuring_its_cache_age() {
        let _samples = crate::latency::enable_latency_sample_tracing();
        let size = (64, 48);
        let (_mode, mode) = watch::channel(Some(size));
        let (_pixels, pixels) = watch::channel(test_raw_frame(7));
        let raw = Arc::new(RawPreviewLease { size, producer: None, producer_watch: None, mode, frames: pixels,
            error: Arc::new(OnceLock::new()), _lifetime: watch::channel(()).0 });
        let packet = |seq, key, encoded_at: Instant| PreviewFrame {
            packet: VideoPacket {
                codec: Codec::H264,
                data: bytes::Bytes::from_static(if key { b"sps-ppsimage" } else { b"next" }),
                is_idr: key,
                generation: 0,
                encoded_at: encoded_at.into_std(),
                codec_config: key.then(|| bytes::Bytes::from_static(b"sps-pps")),
                raw_revision: None,
                seq,
            },
            content: Some(7),
            resumes_with_idr: true,
        };
        let join = PreviewJoin {
            frame: packet(12, true, Instant::now() - Duration::from_secs(30)),
            source: Arc::downgrade(&raw),
        };
        let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
        let (mut client, server) = tokio::io::duplex(128);
        let latency = crate::latency::LatencyTracker::for_mirror(0);
        let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(),
            Some(EvdiRendition::Constrained), Some(join)));
        let (config, first) = tokio::time::timeout(Duration::from_millis(100), async {
            (read_packet(&mut client).await.unwrap(), read_packet(&mut client).await.unwrap())
        }).await.expect("the current still must be delivered without waiting for the encoder");
        assert_eq!(config, b"\0sps-pps");
        assert_eq!(&first[5..], b"sps-ppsimage");
        latency.on_rendered(u32::from_be_bytes(first[1..5].try_into().unwrap()), -1, None, None);
        assert!(latency.mirror_sample_values().is_empty(), "cache residency is not encoding latency");

        assert!(frames.send(packet(13, false, Instant::now())).is_ok());
        let next = read_packet(&mut client).await.unwrap();
        assert_eq!(&next[5..], b"next");
        latency.on_rendered(u32::from_be_bytes(next[1..5].try_into().unwrap()), -1, None, None);
        assert_eq!(latency.mirror_sample_values().len(), 1);
        writer.abort();
    }

    #[tokio::test]
    async fn evdi_preview_pairs_exact_pixels_with_encoded_access_units() {
        if !x264_available().await {
            return;
        }
        tokio::time::timeout(START_TIMEOUT, async {
            let dir = tempfile::tempdir().unwrap();
            let base = dir.path().join("preview.fifo");
            let size = (64, 48);
            let fifo = sized_fifo(&base, size);
            let (_size_tx, size_rx) = watch::channel(Some(size));
            let (lifetime, idle) = watch::channel(());
            let (ready, _ack) = watch::channel(false);
            let (encoded, mut pictures) = broadcast::channel(PREVIEW_QUEUE);
            let task = tokio::spawn(async move {
                encode(&evdi_source(size_rx, base), PreviewOutput::new(encoded), idle, &ready,
                    crate::admission::Admission::default()).await
            });
            let mut raw = open_preview_fifo(&fifo).await.unwrap();
            let mut image = vec![128; 64 * 48 * 3 / 2];
            for index in 0..18 {
                if index == 9 {
                    image[17] = 129; // One changed luma sample.
                }
                raw.write_all(&image).await.unwrap();
                let picture = pictures.recv().await.unwrap();
                assert_eq!(picture.content, Some(if index < 9 { 1 } else { 2 }));
                assert_eq!(picture.packet.seq, index);
                assert_eq!(picture.packet.is_idr, index % EVDI_PREVIEW_GOP == 0);
            }
            raw.write_all(&image[..100]).await.unwrap();
            drop(raw);
            let result = tokio::time::timeout(Duration::from_secs(2), task).await.unwrap().unwrap();
            assert!(result.unwrap_err().to_string().contains("read complete preview pixels"));
            drop(lifetime);
            assert!(!fifo.exists());
        }).await.unwrap();
    }

    #[tokio::test]
    async fn only_a_viewer_with_a_complete_unchanged_group_retains_the_picture() {
        let _samples = crate::latency::enable_latency_sample_tracing();
        use std::{io, pin::Pin, sync::atomic::{AtomicU8, Ordering}, task::{Context, Poll}};

        static STORAGE: &[u8] = b"sps-ppsimageimage";

        struct ObserveWrites(tokio::io::DuplexStream, Arc<AtomicU8>);
        impl AsyncWrite for ObserveWrites {
            fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
                Pin::new(&mut self.get_mut().0).poll_write(cx, data)
            }
            fn poll_write_vectored(self: Pin<&mut Self>, cx: &mut Context<'_>, parts: &[io::IoSlice<'_>]) -> Poll<io::Result<usize>> {
                let this = self.get_mut();
                if let Some(picture) = parts.iter().position(|part| &**part == KEEP_PICTURE_SEI)
                    .and_then(|index| parts.get(index + 1))
                {
                    if picture.as_ptr() == STORAGE[7..].as_ptr() {
                        this.1.fetch_or(1, Ordering::Relaxed);
                    }
                    if picture.as_ptr() == STORAGE[12..].as_ptr() {
                        this.1.fetch_or(2, Ordering::Relaxed);
                    }
                }
                Pin::new(&mut this.0).poll_write_vectored(cx, parts)
            }
            fn is_write_vectored(&self) -> bool { true }
            fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Pin::new(&mut self.get_mut().0).poll_flush(cx)
            }
            fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
            }
        }

        tokio::time::timeout(Duration::from_secs(2), async {
            let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
            let (mut client, server) = tokio::io::duplex(16 * 1024);
            let borrowed = Arc::new(AtomicU8::new(0));
            let server = ObserveWrites(server, Arc::clone(&borrowed));
            let latency = crate::latency::LatencyTracker::for_mirror(3);
            let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(), None, None));
            let config = bytes::Bytes::from_static(b"sps-pps");
            let send = |seq, revision, key: bool| {
                let data = if key { &STORAGE[..12] } else { &STORAGE[12..] };
                let packet = VideoPacket {
                    codec: Codec::H264,
                    data: bytes::Bytes::from_static(data),
                    is_idr: key,
                    generation: 0,
                    encoded_at: std::time::Instant::now(),
                    codec_config: key.then(|| config.clone()),
                    raw_revision: None,
                    seq,
                };
                assert!(frames.send(PreviewFrame { packet, content: Some(revision), resumes_with_idr: false }).is_ok());
            };
            for index in 0..11 {
                let key = matches!(index, 0 | 8);
                send(index, if index < 10 { 1 } else { 2 }, key);
                if index == 0 {
                    assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
                }
                let wire = read_packet(&mut client).await.unwrap();
                let payload = &wire[5..];
                match index {
                    8 => assert_eq!(payload, [b"sps-pps".as_slice(), KEEP_PICTURE_SEI, b"image"].concat()),
                    9 => assert_eq!(payload, [KEEP_PICTURE_SEI, b"image"].concat()),
                    0 => assert_eq!(payload, b"sps-ppsimage"),
                    _ => assert_eq!(payload, b"image"),
                }
                if matches!(index, 8 | 9) {
                    latency.on_decoded(index);
                    if index == 8 {
                        // Android can report a discarded output before the
                        // surface callback for the last visible frame.
                        latency.on_rendered(7, 0, None, None);
                    }
                } else if index != 7 {
                    latency.on_rendered(index, 0, None, None);
                }
            }
            assert_eq!(latency.mirror_sample_values().len(), 9);
            assert_eq!(borrowed.load(Ordering::Relaxed), 3, "marked IDR and P-frame must borrow their original bytes");
            writer.abort();
        }).await.unwrap();
    }

    #[test]
    fn preview_refines_a_still_that_begins_at_any_position_in_the_gop() {
        for change in 1..EVDI_PREVIEW_GOP {
            let mut presentation = PreviewPresentation::default();
            for index in 0..2 * EVDI_PREVIEW_GOP {
                let content = Some(if index < change { 1 } else { 2 });
                let idr = index % EVDI_PREVIEW_GOP == 0;
                assert!(!presentation.refined(content), "change {change}, frame {index}");
                assert!(!presentation.advance(content, idr, false));
            }

            assert!(presentation.refined(Some(2)));
            assert!(presentation.advance(Some(2), true, false));
            assert!(!presentation.advance(Some(3), true, false));
            assert!(!presentation.refined(Some(3)));
        }
    }

    #[tokio::test]
    async fn native_preview_omits_static_frames_but_resumes_with_the_first_new_idr() {
        tokio::time::timeout(STATIC_PREVIEW_PULSE + Duration::from_secs(2), async {
            let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
            let (mut client, server) = tokio::io::duplex(16 * 1024);
            let latency = crate::latency::LatencyTracker::for_mirror(3);
            let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(),
                Some(EvdiRendition::Constrained), None));
            let config = bytes::Bytes::from_static(b"sps-pps");
            let send = |seq, revision, key: bool| {
                let packet = VideoPacket {
                    codec: Codec::H264,
                    data: bytes::Bytes::from_static(if key { b"sps-ppsimage" } else { b"image" }),
                    is_idr: key,
                    generation: 0,
                    encoded_at: std::time::Instant::now(),
                    codec_config: key.then(|| config.clone()),
                    raw_revision: None,
                    seq,
                };
                assert!(frames.send(PreviewFrame { packet, content: Some(revision), resumes_with_idr: true }).is_ok());
            };
            for index in 0..EVDI_PREVIEW_GOP {
                send(index, 1, index == 0);
                if index == 0 {
                    assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
                }
                assert!(!read_packet(&mut client).await.unwrap()[5..].starts_with(KEEP_PICTURE_SEI));
                latency.on_rendered(index, 0, None, None);
            }
            send(8, 1, true);
            send(9, 1, false);
            let early = tokio::time::timeout(Duration::from_millis(40), read_packet(&mut client)).await;
            assert!(early.is_err(), "static GOP was transmitted ahead of the pulse");

            tokio::time::sleep(STATIC_PREVIEW_PULSE).await;
            send(16, 1, true);
            let pulse = read_packet(&mut client).await.unwrap();
            assert_eq!(&pulse[5..], [b"sps-pps".as_slice(), KEEP_PICTURE_SEI, b"image"].concat());
            latency.on_decoded(EVDI_PREVIEW_GOP);

            send(17, 1, false);
            send(18, 2, true);
            assert_eq!(&read_packet(&mut client).await.unwrap()[5..], b"sps-ppsimage");
            writer.abort();
        }).await.unwrap();
    }

    #[tokio::test]
    async fn writable_adb_preview_waits_for_tablet_render_ack_before_piling_up_frames() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
            let (mut client, server) = tokio::io::duplex(128 * 1024);
            let latency = crate::latency::LatencyTracker::for_mirror(3);
            let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(), None, None));
            let publish = |seq: u32, encoded_at: Instant| {
                let packet = VideoPacket {
                    codec: Codec::H264,
                    data: bytes::Bytes::from(vec![seq as u8; 128]),
                    is_idr: seq == 0 || seq == 8,
                    generation: 0,
                    encoded_at: encoded_at.into_std(),
                    codec_config: (seq == 0 || seq == 8).then(|| bytes::Bytes::from_static(b"sps-pps")),
                    raw_revision: None,
                    seq,
                };
                assert!(frames.send(PreviewFrame { packet, content: None, resumes_with_idr: false }).is_ok());
            };
            publish(0, Instant::now());
            assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
            let first = read_packet(&mut client).await.unwrap();
            assert_eq!(first[5], 0);
            latency.on_rendered(0, -1, None, None);

            for seq in 1..=MAX_UNACKNOWLEDGED_FRAMES as u32 {
                publish(seq, Instant::now());
                assert_eq!(read_packet(&mut client).await.unwrap()[5], seq as u8);
            }
            publish(5, Instant::now() - MAX_PENDING_AGE + Duration::from_millis(20));
            assert!(tokio::time::timeout(Duration::from_millis(60), read_packet(&mut client)).await.is_err());
            latency.on_rendered(2, -1, None, None);
            publish(6, Instant::now());
            publish(8, Instant::now());
            assert_eq!(read_packet(&mut client).await.unwrap()[5], 8);
            writer.abort();
        }).await.unwrap();
    }

    #[tokio::test]
    async fn expired_preview_packet_leaves_room_for_the_next_small_idr() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
            let (mut client, server) = tokio::io::duplex(32 * 1024);
            let latency = crate::latency::LatencyTracker::for_mirror(3);
            let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(), None, None));
            let publish = |seq, size, is_idr, encoded_at: Instant| {
                let packet = VideoPacket {
                    codec: Codec::H264,
                    data: bytes::Bytes::from(vec![seq as u8; size]),
                    is_idr,
                    generation: 0,
                    encoded_at: encoded_at.into_std(),
                    codec_config: is_idr.then(|| bytes::Bytes::from_static(b"sps-pps")),
                    raw_revision: None,
                    seq,
                };
                assert!(frames.send(PreviewFrame { packet, content: None, resumes_with_idr: false }).is_ok());
            };

            publish(0, 128, true, Instant::now());
            assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
            assert_eq!(read_packet(&mut client).await.unwrap()[5], 0);
            latency.on_rendered(0, -1, None, None);
            publish(1, 8 * 1024, false, Instant::now());
            assert_eq!(read_packet(&mut client).await.unwrap()[5], 1);
            publish(2, 7 * 1024, false, Instant::now());
            assert_eq!(read_packet(&mut client).await.unwrap()[5], 2);
            // Both frames remain unacknowledged. The next IDR would exceed
            // the byte budget, but a smaller IDR can still fit once it expires.
            publish(3, 2 * 1024, true, Instant::now() - MAX_PENDING_AGE + Duration::from_millis(100));
            publish(4, 128, false, Instant::now());
            publish(5, 512, true, Instant::now());
            let frame = tokio::time::timeout(Duration::from_millis(350), read_packet(&mut client))
                .await.expect("a stale frame should not block the next eligible IDR").unwrap();
            assert_eq!(&frame[..5], b"\x01\0\0\0\x03");
            assert_eq!(frame[5..], [5; 512]);
            writer.abort();
        }).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn constrained_preview_uses_a_fitting_idr_without_waiting_for_blocked_packet_expiry() {
        // When an ACK admits the original, only a different known picture
        // with no additional wire cost can take its place.
        let prefetched = Some(Duration::from_millis(20));
        let same_wakeup = Some(Duration::ZERO);
        for (first, second, blocked, smaller, newest, ack_after, expected) in [
            (8192, 7168, 2048, 512, None, None, 5u8),
            (2048, 13312, 4096, 1536, None, prefetched, 5),
            (8192, 7168, 2048, 1536, None, prefetched, 3),
            (2048, 13312, 4096, 1536, Some((2304, Some(1))), prefetched, 6),
            (2048, 13312, 4096, 1536, Some((3512, Some(1))), prefetched, 5),
            (2048, 13312, 4096, 1536, Some((1536, Some(1))), prefetched, 6),
            (8192, 7168, 2048, 1536, Some((1536, Some(2))), prefetched, 6),
            (8192, 7168, 2048, 1536, Some((2048, Some(2))), prefetched, 6),
            (8192, 7168, 2048, 1536, Some((3072, Some(2))), prefetched, 3),
            (8192, 7168, 2048, 1536, Some((1536, Some(1))), prefetched, 3),
            (8192, 7168, 2048, 1536, Some((1536, None)), prefetched, 3),
            (8192, 7168, 2048, 1536, Some((1536, Some(2))), same_wakeup, 6),
            (8192, 7168, 2048, 1536, Some((3072, Some(2))), same_wakeup, 3),
        ] {
            let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
            let (mut client, server) = tokio::io::duplex(32 * 1024);
            let latency = crate::latency::LatencyTracker::for_mirror(0);
            let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(),
                Some(EvdiRendition::Constrained), None));
            let publish = |seq: u32, size, key: bool, content| {
                let packet = VideoPacket {
                    codec: Codec::H264,
                    data: bytes::Bytes::from(vec![seq as u8; size]),
                    is_idr: key,
                    generation: 0,
                    encoded_at: Instant::now().into_std(),
                    codec_config: key.then(|| bytes::Bytes::from_static(b"sps-pps")),
                    raw_revision: None,
                    seq,
                };
                assert!(frames.send(PreviewFrame { packet, content, resumes_with_idr: false }).is_ok());
            };
            publish(0, 128, true, Some(1));
            assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
            let initial = read_packet(&mut client).await.unwrap();
            latency.on_rendered(u32::from_be_bytes(initial[1..5].try_into().unwrap()), -1, None, None);
            for (seq, size) in [(1, first), (2, second)] {
                publish(seq, size, false, Some(1));
                assert_eq!(read_packet(&mut client).await.unwrap()[5], seq as u8);
            }
            publish(3, blocked, true, Some(1));
            assert!(tokio::time::timeout(Duration::from_millis(20), read_packet(&mut client)).await.is_err());
            publish(4, 128, false, Some(1));
            publish(5, smaller, true, Some(1));
            if let Some((size, content)) = newest {
                publish(6, size, true, content);
            }
            if let Some(delay) = ack_after {
                if !delay.is_zero() {
                    assert!(tokio::time::timeout(delay, read_packet(&mut client)).await.is_err());
                }
                latency.on_decoded(1);
            }
            let received = tokio::time::timeout(Duration::from_millis(100), read_packet(&mut client)).await
                .expect("a fitting IDR is already available within the byte budget").unwrap();
            assert_eq!(&received[..5], b"\x01\0\0\0\x03");
            let size = match expected {
                3 => blocked,
                5 => smaller,
                6 => newest.unwrap().0,
                _ => unreachable!(),
            };
            assert_eq!(received.len(), size + 5);
            assert!(received[5..].iter().all(|&byte| byte == expected));
            if expected == 3 {
                assert_eq!(read_packet(&mut client).await.unwrap()[5], 4);
                assert_eq!(read_packet(&mut client).await.unwrap()[5], 5);
            }
            writer.abort();
            let _ = writer.await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn constrained_preview_recovers_at_a_fitting_keyframe_after_receiver_lag() {
        let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
        let (mut client, server) = tokio::io::duplex(32 * 1024);
        let latency = crate::latency::LatencyTracker::for_mirror(0);
        let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(),
            Some(EvdiRendition::Constrained), None));
        let publish = |seq: u32, size, key: bool| {
            let packet = VideoPacket {
                codec: Codec::H264,
                data: bytes::Bytes::from(vec![seq as u8; size]),
                is_idr: key,
                generation: 0,
                encoded_at: Instant::now().into_std(),
                codec_config: key.then(|| bytes::Bytes::from_static(b"sps-pps")),
                raw_revision: None,
                seq,
            };
            assert!(frames.send(PreviewFrame { packet, content: Some(u64::from(seq)), resumes_with_idr: false }).is_ok());
        };
        publish(0, 128, true);
        assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
        let initial = read_packet(&mut client).await.unwrap();
        latency.on_rendered(u32::from_be_bytes(initial[1..5].try_into().unwrap()), -1, None, None);
        for (seq, size) in [(1, 8192), (2, 7168)] {
            publish(seq, size, false);
            assert_eq!(read_packet(&mut client).await.unwrap()[5], seq as u8);
        }
        publish(3, 2048, true);
        assert!(tokio::time::timeout(Duration::from_millis(20), read_packet(&mut client)).await.is_err());

        // Overrun the receiver while it is waiting for credit. The new
        // keyframe is last in the retained ring and still fits the budget.
        for seq in 4..4 + PREVIEW_QUEUE as u32 {
            publish(seq, 128, false);
        }
        let keyframe = 4 + PREVIEW_QUEUE as u32;
        let lag_at = Instant::now();
        publish(keyframe, 512, true);
        let received = tokio::time::timeout(MAX_PENDING_AGE, read_packet(&mut client)).await
            .expect("a fitting keyframe beyond the lag must be sent").unwrap();
        let recovery = lag_at.elapsed();
        println!("lagged preview recovery took {} ms", recovery.as_millis());
        assert!(recovery < Duration::from_millis(100), "waited for the blocked packet to expire");
        assert_eq!(&received[..5], b"\x01\0\0\0\x03");
        assert_eq!(received[5..], [keyframe as u8; 512]);

        latency.on_rendered(3, -1, None, None);
        publish(keyframe + 1, 128, false);
        assert_eq!(read_packet(&mut client).await.unwrap()[5], (keyframe + 1) as u8);
        writer.abort();
        let _ = writer.await;
    }

    #[tokio::test(start_paused = true)]
    async fn constrained_preview_finds_a_fitting_keyframe_after_prefetch_fills() {
        let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
        let (mut client, server) = tokio::io::duplex(32 * 1024);
        let latency = crate::latency::LatencyTracker::for_mirror(0);
        let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(),
            Some(EvdiRendition::Constrained), None));
        let publish = |seq: u32, size, is_idr: bool| {
            let packet = VideoPacket {
                codec: Codec::H264,
                data: bytes::Bytes::from(vec![seq as u8; size]),
                is_idr,
                generation: 0,
                encoded_at: Instant::now().into_std(),
                codec_config: is_idr.then(|| bytes::Bytes::from_static(b"sps-pps")),
                raw_revision: None,
                seq,
            };
            assert!(frames.send(PreviewFrame { packet, content: Some(u64::from(seq)), resumes_with_idr: false }).is_ok());
        };
        publish(0, 128, true);
        assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
        let initial = read_packet(&mut client).await.unwrap();
        latency.on_rendered(u32::from_be_bytes(initial[1..5].try_into().unwrap()), -1, None, None);
        for (seq, size) in [(1, 8192), (2, 7168)] {
            publish(seq, size, false);
            assert_eq!(read_packet(&mut client).await.unwrap()[5], seq as u8);
        }

        publish(3, 2048, true);
        assert!(tokio::time::timeout(Duration::from_millis(5), read_packet(&mut client)).await.is_err());
        let keyframe = 4 + PREVIEW_QUEUE as u32 + 2;
        for seq in 4..keyframe {
            // Let the writer consume each picture, so the first four fill
            // local prefetch without ever overrunning the broadcast ring.
            publish(seq, 128, false);
            assert!(tokio::time::timeout(Duration::from_millis(5), read_packet(&mut client)).await.is_err());
        }
        publish(keyframe, 512, true);
        let received = tokio::time::timeout(Duration::from_millis(100), read_packet(&mut client)).await
            .expect("a fitting keyframe must reach the viewer while the original is still blocked").unwrap();
        assert_eq!(&received[..5], b"\x01\0\0\0\x03");
        assert_eq!(received[5..], [keyframe as u8; 512]);

        latency.on_rendered(3, -1, None, None);
        publish(keyframe + 1, 128, false);
        assert_eq!(read_packet(&mut client).await.unwrap()[5], (keyframe + 1) as u8);
        writer.abort();
        let _ = writer.await;
    }

    #[tokio::test(start_paused = true)]
    async fn preview_expires_before_the_first_socket_byte_and_finishes_a_started_frame() {
        let _samples = crate::latency::enable_latency_sample_tracing();
        let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
        let (mut client, mut server) = tokio::io::duplex(1);
        server.write_u8(b'x').await.unwrap();
        let latency = crate::latency::LatencyTracker::for_mirror(0);
        let send = send_preview_frames(server, pending, latency.begin_mirror_preview(), None, None);
        tokio::pin!(send);
        let publish = |seq: u32, key: bool, config: &'static [u8]| {
            let packet = VideoPacket {
                codec: Codec::H264,
                data: bytes::Bytes::from(vec![seq as u8; 16]),
                is_idr: key,
                generation: 0,
                encoded_at: Instant::now().into_std(),
                codec_config: key.then(|| bytes::Bytes::from_static(config)),
                raw_revision: None,
                seq,
            };
            assert!(frames.send(PreviewFrame { packet, content: None, resumes_with_idr: false }).is_ok());
        };

        publish(0, true, b"cfg-stale");
        assert!(futures_util::poll!(&mut send).is_pending());
        tokio::time::advance(MAX_PENDING_AGE + Duration::from_millis(1)).await;
        assert!(futures_util::poll!(&mut send).is_pending());
        latency.on_rendered(0, -1, None, None);
        assert!(latency.mirror_sample_values().is_empty(), "a blocked write never entered ACK tracking");

        let receive = async {
            assert_eq!(client.read_u8().await.unwrap(), b'x');
            publish(1, false, b"");
            publish(2, true, b"cfg-fresh");
            assert_eq!(read_packet(&mut client).await.unwrap(), b"\0cfg-fresh");
            let fresh = read_packet(&mut client).await.unwrap();
            assert_eq!(&fresh[5..], [2; 16]);
            let seq = u32::from_be_bytes(fresh[1..5].try_into().unwrap());
            latency.on_rendered(seq, -1, None, None);
            assert_eq!(latency.mirror_sample_values().len(), 1);

            publish(3, true, b"cfg-started");
            let first = [client.read_u8().await.unwrap()];
            assert_eq!(first, [0]);
            tokio::time::advance(MAX_PENDING_AGE + Duration::from_millis(1)).await;
            let mut started = first.as_slice().chain(&mut client);
            assert_eq!(read_packet(&mut started).await.unwrap(), b"\0cfg-started");
            assert_eq!(&read_packet(&mut started).await.unwrap()[5..], [3; 16]);
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                result = &mut send => panic!("preview sender stopped: {result:?}"),
                _ = receive => {},
            }
        }).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn late_preview_ack_preserves_the_connection_for_the_next_keyframe() {
        let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
        let (mut client, server) = tokio::io::duplex(1024);
        let latency = crate::latency::LatencyTracker::for_mirror(0);
        let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(), None, None));
        let publish = |seq| {
            let frame = PreviewFrame {
                packet: VideoPacket {
                    codec: Codec::H264,
                    data: bytes::Bytes::from(vec![seq as u8; 128]),
                    is_idr: true,
                    generation: 0,
                    encoded_at: Instant::now().into_std(),
                    codec_config: Some(bytes::Bytes::from_static(b"sps-pps")),
                    raw_revision: None,
                    seq,
                },
                content: None,
                resumes_with_idr: false,
            };
            assert!(frames.send(frame).is_ok());
        };
        publish(0);
        assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
        assert_eq!(read_packet(&mut client).await.unwrap()[5], 0);

        tokio::time::advance(Duration::from_millis(4200)).await;
        latency.on_rendered(0, 0, None, None);
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(!writer.is_finished(), "recent tablet ACK should keep the decoder connection open");
        publish(1);
        assert_eq!(read_packet(&mut client).await.unwrap()[5], 1);
        publish(2);
        assert_eq!(read_packet(&mut client).await.unwrap()[5], 2);

        tokio::time::advance(Duration::from_millis(4200)).await;
        latency.on_rendered(1, 0, None, None);
        tokio::time::advance(Duration::from_secs(4)).await;
        latency.on_rendered(2, 0, None, None);
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert!(writer.is_finished(), "ACKs of queued frames cannot indefinitely extend the watchdog");

        let error = writer.await.unwrap().unwrap_err();
        assert!(error.to_string().contains("no fresh decodable frame"));
    }

    #[tokio::test(start_paused = true)]
    async fn acknowledged_pan_reopen_requires_its_control_ack_until_detached() {
        use crate::tablet_media::SpeakerRoute;

        for delay in [Some(Duration::from_millis(5_600)), Some(Duration::from_secs(8)), None] {
            let latency = crate::latency::LatencyTracker::for_mirror(0);
            let (_route, route_rx) = watch::channel(SpeakerRoute::BluetoothPan);
            let (_codec, codec_rx) = watch::channel(Some(Codec::H264));
            let stale = latency.begin_mirror_control(route_rx.clone(), codec_rx.clone(), true);
            let control = latency.begin_mirror_control(route_rx, codec_rx, true);
            let first = latency.begin_constrained_preview();
            control.acknowledge(first.frame_sequence_for_preview(Instant::now().into_std(), 256), 0, None, None, true);
            drop(first);

            let (mut client, server) = tokio::io::duplex(128 * 1024);
            let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
            let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_constrained_preview(),
                Some(EvdiRendition::Constrained), None));
            let publish = |seq: u32, size, is_idr: bool| {
                let packet = VideoPacket {
                    codec: Codec::H264,
                    data: bytes::Bytes::from(vec![seq as u8; size]),
                    is_idr, generation: 0, encoded_at: Instant::now().into_std(), raw_revision: None, seq,
                    codec_config: is_idr.then(|| bytes::Bytes::from_static(b"sps-pps")),
                };
                frames.send(PreviewFrame { packet, content: None, resumes_with_idr: false }).unwrap_or_else(|_| panic!("preview ended"));
            };
            let started = Instant::now();
            publish(0, 18 * 1024, true);
            assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
            let first_packet = read_packet(&mut client).await.unwrap();
            assert_eq!(first_packet.len(), 18 * 1024 + 5);
            let first_seq = u32::from_be_bytes(first_packet[1..5].try_into().unwrap());
            for seq in 1..4 {
                tokio::time::advance(Duration::from_millis(111)).await;
                publish(seq, 4 * 1024, false);
                assert_eq!(read_packet(&mut client).await.unwrap()[5], seq as u8);
            }
            publish(4, 1024, false);
            assert!(tokio::time::timeout(Duration::from_millis(1), read_packet(&mut client)).await.is_err(),
                "the fifth AU must stay out of the transport until a matching ACK");
            stale.acknowledge(first_seq, 0, None, None, true);
            assert!(tokio::time::timeout(Duration::from_millis(1), read_packet(&mut client)).await.is_err(),
                "a superseded control must not release the fifth AU");

            if let Some(delay) = delay {
                tokio::time::advance(delay.saturating_sub(started.elapsed())).await;
                tokio::task::yield_now().await;
                assert!(!writer.is_finished(), "a slow, ACK-capable decoder should not restart before its first ACK");
                control.acknowledge(first_seq, 0, None, None, true);
            } else {
                tokio::time::advance(Duration::from_secs(1)).await;
                drop(control);
            }
            publish(5, 1024, false);
            publish(6, 1024, true);
            assert_eq!(read_packet(&mut client).await.unwrap()[5], 6, "resume at a fresh independent frame");
            writer.abort();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn high_quality_preview_keeps_feeding_a_decoder_that_holds_two_frames() {
        let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
        let (mut client, server) = tokio::io::duplex(128 * 1024);
        let latency = crate::latency::LatencyTracker::for_mirror(3);
        let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(),
            Some(EvdiRendition::HighQuality), None));
        let publish = |size, is_idr: bool| {
            let packet = VideoPacket {
                codec: Codec::H264,
                data: bytes::Bytes::from(vec![42; size]),
                is_idr,
                generation: 0,
                encoded_at: Instant::now().into_std(),
                codec_config: is_idr.then(|| bytes::Bytes::from_static(b"sps-pps")),
                raw_revision: None,
                seq: 0,
            };
            assert!(frames.send(PreviewFrame { packet, content: None, resumes_with_idr: false }).is_ok());
        };
        publish(20_380, true);
        assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
        let first = read_packet(&mut client).await.unwrap();
        latency.on_rendered(u32::from_be_bytes(first[1..5].try_into().unwrap()), -1, None, None);
        publish(1_759, false);
        let second = read_packet(&mut client).await.unwrap();
        latency.on_rendered(u32::from_be_bytes(second[1..5].try_into().unwrap()), -1, None, None);
        let mut held = std::collections::VecDeque::new();
        for size in [9_769, 17_704, 20_380, 17_799, 18_720, 19_163, 16_903] {
            publish(size, false);
            let frame = tokio::time::timeout(Duration::from_millis(30), read_packet(&mut client)).await
                .expect("the next frame must get past two pending presentations").unwrap();
            assert_eq!(frame.len(), size + 5);
            held.push_back(u32::from_be_bytes(frame[1..5].try_into().unwrap()));
            if held.len() > 2 {
                latency.on_rendered(held.pop_front().unwrap(), -1, None, None);
            }
        }
        writer.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn high_quality_preview_drains_the_last_visible_still_frames_before_static_pulses() {
        let _samples = crate::latency::enable_latency_sample_tracing();
        let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
        let (mut client, server) = tokio::io::duplex(128 * 1024);
        let latency = crate::latency::LatencyTracker::for_mirror(9);
        let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(),
            Some(EvdiRendition::HighQuality), None));
        let config = bytes::Bytes::from_static(b"sps-pps");
        let publish = |seq, revision, key: bool| {
            let packet = VideoPacket {
                codec: Codec::H264,
                data: bytes::Bytes::from_static(if key { b"sps-ppsimage" } else { b"image" }),
                is_idr: key,
                generation: 0,
                encoded_at: Instant::now().into_std(),
                codec_config: key.then(|| config.clone()),
                raw_revision: None,
                seq,
            };
            assert!(frames.send(PreviewFrame { packet, content: Some(revision), resumes_with_idr: true }).is_ok());
        };
        let cadence = Duration::from_millis(200);
        let mut decoder = std::collections::VecDeque::new();
        for seq in 0..EVDI_PREVIEW_GOP {
            publish(seq, 1, seq == 0);
            if seq == 0 {
                assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
            }
            let frame = read_packet(&mut client).await.unwrap();
            assert!(!frame[5..].windows(KEEP_PICTURE_SEI.len()).any(|window| window == KEEP_PICTURE_SEI));
            decoder.push_back(u32::from_be_bytes(frame[1..5].try_into().unwrap()));
            if decoder.len() > 2 {
                latency.on_rendered(decoder.pop_front().unwrap(), -1, None, None);
            }
            tokio::time::advance(cadence).await;
        }
        let refined_at = Instant::now() - cadence;
        assert_eq!(latency.mirror_sample_values().len(), EVDI_PREVIEW_GOP as usize - 2);

        for seq in EVDI_PREVIEW_GOP..EVDI_PREVIEW_GOP + 2 {
            let idr = seq == EVDI_PREVIEW_GOP;
            publish(seq, 1, idr);
            let frame = tokio::time::timeout(Duration::from_millis(50), read_packet(&mut client)).await
                .expect("a successor must release a pending visible refinement before the static pulse").unwrap();
            let config = if idr { b"sps-pps".as_slice() } else { b"".as_slice() };
            assert_eq!(frame[5..], [config, KEEP_PICTURE_SEI, b"image"].concat());
            decoder.push_back(u32::from_be_bytes(frame[1..5].try_into().unwrap()));
            latency.on_rendered(decoder.pop_front().unwrap(), -1, None, None);
            if idr {
                tokio::time::advance(cadence).await;
            }
        }
        assert_eq!(latency.mirror_sample_values().len(), EVDI_PREVIEW_GOP as usize);
        assert!(refined_at.elapsed() <= cadence * 2 + Duration::from_millis(10));

        publish(10, 1, false);
        assert!(tokio::time::timeout(Duration::from_millis(50), read_packet(&mut client)).await.is_err());
        publish(11, 2, false);
        publish(12, 2, true);
        assert_eq!(&read_packet(&mut client).await.unwrap()[5..], b"sps-ppsimage");
        writer.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn high_quality_preview_does_not_restart_an_expired_refinement_after_a_static_pulse() {
        let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
        let (mut client, server) = tokio::io::duplex(128 * 1024);
        let latency = crate::latency::LatencyTracker::for_mirror(9);
        let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(),
            Some(EvdiRendition::HighQuality), None));
        let config = bytes::Bytes::from_static(b"sps-pps");
        let publish = |seq, revision, key: bool, encoded_at: Instant| {
            let packet = VideoPacket {
                codec: Codec::H264,
                data: bytes::Bytes::from_static(if key { b"sps-ppsimage" } else { b"image" }),
                is_idr: key,
                generation: 0,
                encoded_at: encoded_at.into_std(),
                codec_config: key.then(|| config.clone()),
                raw_revision: None,
                seq,
            };
            assert!(frames.send(PreviewFrame { packet, content: Some(revision), resumes_with_idr: true }).is_ok());
        };
        for seq in 0..=EVDI_PREVIEW_GOP {
            publish(seq, 1, seq == 0 || seq == EVDI_PREVIEW_GOP, Instant::now());
            if seq == 0 {
                assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
            }
            let frame = read_packet(&mut client).await.unwrap();
            if seq == EVDI_PREVIEW_GOP {
                assert_eq!(frame[5..], [b"sps-pps".as_slice(), KEEP_PICTURE_SEI, b"image"].concat());
            }
            latency.on_rendered(u32::from_be_bytes(frame[1..5].try_into().unwrap()), -1, None, None);
        }

        let expect_quiet = Duration::from_millis(50);
        publish(EVDI_PREVIEW_GOP + 1, 1, false, Instant::now() - MAX_PENDING_AGE);
        assert!(tokio::time::timeout(expect_quiet, read_packet(&mut client)).await.is_err());
        tokio::time::advance(STATIC_PREVIEW_PULSE).await;
        publish(EVDI_PREVIEW_GOP + 2, 1, true, Instant::now());
        let pulse = read_packet(&mut client).await.unwrap();
        assert_eq!(pulse[5..], [b"sps-pps".as_slice(), KEEP_PICTURE_SEI, b"image"].concat());

        publish(EVDI_PREVIEW_GOP + 3, 1, false, Instant::now());
        assert!(tokio::time::timeout(expect_quiet, read_packet(&mut client)).await.is_err());
        publish(EVDI_PREVIEW_GOP + 4, 2, true, Instant::now());
        assert_eq!(&read_packet(&mut client).await.unwrap()[5..], b"sps-ppsimage");
        writer.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn constrained_preview_retries_a_released_refinement_without_presentation_once() {
        use crate::tablet_media::SpeakerRoute;

        for feedback in ["missing", "presented", "late_release", "foreign_release", "no_render_feedback"] {
            let latency = crate::latency::LatencyTracker::for_mirror(0);
            let (_route, route) = watch::channel(SpeakerRoute::BluetoothPan);
            let (_codec, codec) = watch::channel(Some(Codec::H264));
            let stale = latency.begin_mirror_control(route.clone(), codec.clone(), true);
            let owner = latency.begin_mirror_control(route, codec, true);
            let (mut client, server) = tokio::io::duplex(128 * 1024);
            let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
            let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_constrained_preview(),
                Some(EvdiRendition::Constrained), None));
            let config = bytes::Bytes::from_static(b"sps-pps");
            let publish = |seq, key| {
                let packet = VideoPacket {
                    codec: Codec::H264,
                    data: bytes::Bytes::from_static(if key { b"sps-ppsimage" } else { b"image" }),
                    is_idr: key,
                    generation: 0,
                    encoded_at: Instant::now().into_std(),
                    codec_config: key.then(|| config.clone()),
                    raw_revision: None,
                    seq,
                };
                assert!(frames.send(PreviewFrame { packet, content: Some(1), resumes_with_idr: true }).is_ok());
            };
            let wire_seq = |frame: &[u8]| u32::from_be_bytes(frame[1..5].try_into().unwrap());
            let budget = Duration::from_millis(50);
            let gop = EVDI_PREVIEW_GOP;
            let mut refinement = None;
            for index in 0..gop {
                publish(index, index == 0);
                if index == 0 {
                    assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
                }
                let seq = wire_seq(&read_packet(&mut client).await.unwrap());
                if index == gop - 1 {
                    refinement = Some(seq);
                } else if feedback == "no_render_feedback" {
                    owner.release_preview_credit(seq);
                } else {
                    owner.acknowledge(seq, 0, None, None, true);
                }
            }
            let refinement = refinement.unwrap();
            match feedback {
                "late_release" => {}
                "foreign_release" => stale.release_preview_credit(refinement),
                _ => owner.release_preview_credit(refinement),
            }
            if feedback == "presented" {
                owner.acknowledge(refinement, 0, None, None, true);
            }
            publish(gop, true);
            assert!(tokio::time::timeout(budget, read_packet(&mut client)).await.is_err(),
                "the retry must use the scheduled pulse, even with no rendering yet");

            tokio::time::advance(STATIC_PREVIEW_PULSE).await;
            if feedback == "late_release" {
                owner.release_preview_credit(refinement);
            }
            let pulse = 2 * gop;
            publish(pulse, true);
            let frame = tokio::time::timeout(budget, read_packet(&mut client)).await.unwrap().unwrap();
            let retained_idr = [b"sps-pps".as_slice(), KEEP_PICTURE_SEI, b"image"].concat();
            if feedback != "missing" {
                assert_eq!(frame[5..], retained_idr, "{feedback}");
                writer.abort();
                continue;
            }

            assert_eq!(&frame[5..], b"sps-ppsimage", "retry must be visible");
            owner.acknowledge(wire_seq(&frame), 0, None, None, true);
            for index in 1..gop {
                publish(pulse + index, false);
                let next = read_packet(&mut client).await.unwrap();
                assert_eq!(&next[5..], b"image");
                let seq = wire_seq(&next);
                if index == gop - 1 {
                    owner.release_preview_credit(seq);
                } else {
                    owner.acknowledge(seq, 0, None, None, true);
                }
            }
            tokio::time::advance(STATIC_PREVIEW_PULSE).await;
            publish(pulse + gop, true);
            let next_pulse = tokio::time::timeout(budget, read_packet(&mut client)).await.unwrap().unwrap();
            assert_eq!(next_pulse[5..], retained_idr, "the same revision must not retry twice");
            writer.abort();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn high_quality_preview_retries_a_lost_unpresented_refinement_once() {
        let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
        let (mut client, server) = tokio::io::duplex(128 * 1024);
        let latency = crate::latency::LatencyTracker::for_mirror(9);
        let writer = tokio::spawn(send_preview_frames(server, pending, latency.begin_mirror_preview(),
            Some(EvdiRendition::HighQuality), None));
        let config = bytes::Bytes::from_static(b"sps-pps");
        let publish = |seq, revision, key: bool, encoded_at: Instant| {
            let packet = VideoPacket {
                codec: Codec::H264,
                data: bytes::Bytes::from_static(if key { b"sps-ppsimage" } else { b"image" }),
                is_idr: key,
                generation: 0,
                encoded_at: encoded_at.into_std(),
                codec_config: key.then(|| config.clone()),
                raw_revision: None,
                seq,
            };
            assert!(frames.send(PreviewFrame { packet, content: Some(revision), resumes_with_idr: true }).is_ok());
        };
        let wire_seq = |frame: &[u8]| u32::from_be_bytes(frame[1..5].try_into().unwrap());
        let read_budget = Duration::from_millis(50);
        let gop = EVDI_PREVIEW_GOP;
        // The last two refined AUs are still pending in the decoder. A
        // following retained AU can report decoder progress in the meantime.
        for seq in 0..=gop {
            publish(seq, 1, seq == 0 || seq == gop, Instant::now());
            if seq == 0 {
                assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
            }
            let frame = read_packet(&mut client).await.unwrap();
            if seq < gop - 2 {
                latency.on_rendered(wire_seq(&frame), -1, None, None);
            } else if seq == gop {
                assert_eq!(frame[5..], [b"sps-pps".as_slice(), KEEP_PICTURE_SEI, b"image"].concat());
                latency.on_decoded(wire_seq(&frame));
            }
        }

        publish(gop + 1, 1, false, Instant::now() - MAX_PENDING_AGE);
        assert!(tokio::time::timeout(read_budget, read_packet(&mut client)).await.is_err());
        tokio::time::advance(Duration::from_millis(1400)).await;
        let retry = 2 * gop;
        publish(retry, 1, true, Instant::now());
        let frame = tokio::time::timeout(read_budget, read_packet(&mut client)).await
            .expect("the next fresh IDR must reopen the unpresented refinement").unwrap();
        assert_eq!(&frame[5..], b"sps-ppsimage");
        latency.on_decoded(wire_seq(&frame));

        // Losing a reference in the new GOP still permits ordinary resync.
        // It must not replenish the one-shot recovery for the same picture.
        publish(retry + 1, 1, false, Instant::now() - MAX_PENDING_AGE);
        assert!(tokio::time::timeout(read_budget, read_packet(&mut client)).await.is_err());
        tokio::time::advance(Duration::from_millis(1400)).await;
        let fresh = retry + gop;
        for seq in fresh..=fresh + gop {
            publish(seq, 1, seq == fresh || seq == fresh + gop, Instant::now());
            let frame = read_packet(&mut client).await.unwrap();
            if seq == fresh {
                assert_eq!(&frame[5..], b"sps-ppsimage");
            }
            latency.on_decoded(wire_seq(&frame));
        }
        publish(fresh + gop + 1, 1, false, Instant::now() - MAX_PENDING_AGE);
        assert!(tokio::time::timeout(read_budget, read_packet(&mut client)).await.is_err());
        tokio::time::advance(Duration::from_millis(1400)).await;
        publish(fresh + 2 * gop, 1, true, Instant::now());
        assert!(tokio::time::timeout(read_budget, read_packet(&mut client)).await.is_err());
        tokio::time::advance(STATIC_PREVIEW_PULSE).await;
        publish(fresh + 3 * gop, 1, true, Instant::now());
        let pulse = read_packet(&mut client).await.unwrap();
        assert_eq!(pulse[5..], [b"sps-pps".as_slice(), KEEP_PICTURE_SEI, b"image"].concat());
        writer.abort();
    }

    #[tokio::test]
    async fn stalled_mirror_finishes_its_packet_then_resumes_at_a_fresh_idr() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (frames, pending) = broadcast::channel(PREVIEW_QUEUE);
            let (mut client, server) = tokio::io::duplex(16);
            let timing = crate::latency::LatencyTracker::for_mirror(3).begin_mirror_video();
            let writer = tokio::spawn(send_preview_frames(server, pending, timing, None, None));
            let publish = |seq, is_idr, encoded_at: Instant| {
                let packet = VideoPacket {
                    codec: Codec::H264,
                    data: bytes::Bytes::from(vec![seq as u8; 128]),
                    is_idr,
                    generation: 0,
                    encoded_at: encoded_at.into_std(),
                    codec_config: is_idr.then(|| bytes::Bytes::from_static(b"sps-pps")),
                    raw_revision: None,
                    seq,
                };
                assert!(frames.send(PreviewFrame { packet, content: None, resumes_with_idr: false }).is_ok());
            };

            publish(0, true, Instant::now());
            assert_eq!(read_packet(&mut client).await.unwrap(), b"\0sps-pps");
            // The first frame is larger than the socket buffer. Leave its
            // payload unread while publishing more than one queue of frames.
            assert_eq!(client.read_u32().await.unwrap(), 133);
            for seq in 1..=8 {
                publish(seq, seq == 4 || seq == 7, Instant::now());
            }
            let mut first = [0; 133];
            client.read_exact(&mut first).await.unwrap();
            assert_eq!(&first[..5], b"\x01\0\0\0\0");
            assert_eq!(first[5..], [0; 128]);
            for (wire_seq, encoded_seq) in [(1, 7), (2, 8)] {
                let frame = read_packet(&mut client).await.unwrap();
                assert_eq!(&frame[..5], &[1, 0, 0, 0, wire_seq]);
                assert_eq!(frame[5..], [encoded_seq; 128]);
            }

            // An old packet can invalidate a reference chain even with room
            // left in the queue. The next P-frame must then be suppressed.
            publish(9, false, Instant::now() - MAX_PENDING_AGE - Duration::from_millis(1));
            publish(10, false, Instant::now());
            publish(11, true, Instant::now());
            let frame = read_packet(&mut client).await.unwrap();
            assert_eq!(&frame[..5], b"\x01\0\0\0\x03");
            assert_eq!(frame[5..], [11; 128]);
            drop(frames);
            assert!(writer.await.unwrap().is_err());
        }).await.expect("the mirror writer must recover after the client resumes reading");
    }

    #[tokio::test]
    async fn preview_size_change_cancels_a_blocked_writer_and_removes_the_fifo() {
        if !std::process::Command::new("ffmpeg").arg("-version").output().is_ok() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("preview.fifo");
        let fifo = sized_fifo(&base, (320, 200));
        let (mut client, server) = tokio::io::duplex(16);
        let (size_tx, size_rx) = watch::channel(Some((320, 200)));
        let (_stop_tx, stop_rx) = watch::channel(false);
        let mirrors = MirrorViewers::new(["resize".to_owned()].into_iter(), 3).unwrap();
        let presented = mirrors.iter().next().unwrap().1.token.clone();
        let task = tokio::spawn(serve_test_preview(server, base, mirrors, size_rx, stop_rx));
        client.write_all(presented.as_bytes()).await.unwrap();
        let mut raw = open_preview_fifo(&fifo).await.unwrap();
        raw.write_all(&vec![0x80; 320 * 200 * 3 / 2]).await.unwrap();
        let size = tokio::time::timeout(START_TIMEOUT, client.read_u32()).await.unwrap().unwrap();
        // The config payload alone exceeds the socket capacity. Keep the
        // reader and raw producer open while changing the source size.
        assert!(size > 16);
        size_tx.send(Some((640, 400))).unwrap();
        tokio::time::timeout(Duration::from_secs(2), task).await.unwrap().unwrap().unwrap();
        assert!(!fifo.exists());
    }

    #[test]
    fn desktop_profiles_crop_the_same_output_and_keep_pan_small() {
        let region = crate::x11::DesktopRegion { x: 1079, y: 1200, width: 1920, height: 1080 };
        for (preview, fps, scale, scale_flags, rate, preset) in [
            (true, "8", "960:540", "area", "220k", "veryfast"),
            (false, "30", "1920:1080", "fast_bilinear", "8000k", "superfast"),
        ] {
            let args = desktop_encoder_args(region, preview, false, ":0");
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
            assert!(value("-vf").starts_with(&format!("scale={scale}:flags={scale_flags}:")));
            assert!(value("-vf").ends_with(",setpts=PTS-STARTPTS"));
        }
    }

    #[tokio::test]
    async fn desktop_duplicates_are_removed_without_delaying_periodic_idrs() {
        let support = desktop_deduplication_available().await;
        for (preview, supported, fps, frame_count, idrs) in [
            (false, support.full, DESKTOP_FPS, 13, [0, 6, 12]),
            (true, support.preview, DESKTOP_PREVIEW_FPS, 7, [0, 3, 6]),
        ] {
            if !supported {
                continue;
            }
            let size = (64, 64);
            let mut encoder = Command::new("ffmpeg")
                .args(["-hide_banner", "-loglevel", "error", "-f", "rawvideo", "-pixel_format", "bgr0",
                       "-video_size", "64x64", "-framerate", &fps.to_string(), "-i", "pipe:0"])
                .args(desktop_output_args(size, preview, true))
                .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
                .kill_on_drop(true).spawn().unwrap();
            let mut stdin = encoder.stdin.take().unwrap();
            let raw = vec![32; size.0 as usize * size.1 as usize * 4];
            let input = tokio::spawn(async move {
                for _ in 0..(fps * 2 + 5) {
                    stdin.write_all(&raw).await.unwrap();
                }
            });
            let output = tokio::time::timeout(START_TIMEOUT, encoder.wait_with_output()).await.unwrap().unwrap();
            input.await.unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
            let mut demuxer = crate::avi::AviDemuxer::default();
            let mut packetizer = H264AnnexBPacketizer::new(Codec::H264);
            let packets: Vec<_> = demuxer.push(&output.stdout).unwrap()
                .flat_map(|frame| packetizer.push_frame(frame)).collect();
            assert_eq!(packets.len(), frame_count, "unexpected cadence for repeated desktop frames");
            let keyframes: Vec<_> = packets.iter().enumerate().filter(|(_, frame)| frame.is_idr)
                .map(|(index, frame)| (index, frame.codec_config.is_some())).collect();
            assert_eq!(keyframes, idrs.map(|index| (index, true)));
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
        let args = encoder_args((960, 600), EvdiRendition::Constrained);
        for (flag, value) in [
            ("-framerate", "9"), ("-fps_mode", "passthrough"),
            ("-g", "8"), ("-keyint_min", "8"), ("-bf", "0"),
            ("-maxrate", "220k"), ("-bufsize", "64k"),
            ("-preset", "fast"), ("-threads", "1"),
            ("-x264-params", "scenecut=0:repeat-headers=1:aq-strength=0.8"),
        ] {
            assert!(args.windows(2).any(|pair| pair == [flag, value]), "missing {flag} {value}");
        }
        let args = encoder_args((960, 600), EvdiRendition::HighQuality);
        for (flag, value) in [("-framerate", "9"), ("-g", "8"), ("-bf", "0"),
            ("-maxrate", "800k"), ("-bufsize", "192k"), ("-crf", "22")] {
            assert!(args.windows(2).any(|pair| pair == [flag, value]), "missing {flag} {value}");
        }
    }

    #[test]
    fn preview_without_high_quality_uses_the_legacy_port_for_every_transport() {
        let legacy = crate::EvdiPreviewPorts { constrained: 1234, high_quality: None };
        assert_eq!(legacy.for_transport(true), 1234);
        assert_eq!(legacy.for_transport(false), 1234);
        let split = crate::EvdiPreviewPorts { high_quality: Some(5678), ..legacy };
        assert_eq!(split.for_transport(false), 1234);
        assert_eq!(split.for_transport(true), 5678);
    }

    #[test]
    fn replacing_a_listener_cannot_unlink_its_successors_fifo() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("preview.fifo");
        let outgoing = FifoLease::create(path.clone()).unwrap();
        let incoming = FifoLease::create(path.clone()).unwrap();
        drop(outgoing);
        assert!(path.symlink_metadata().unwrap().file_type().is_fifo());
        drop(incoming);
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn raw_preview_reuses_only_pixels_no_longer_held_by_a_reader() {
        tokio::time::timeout(Duration::from_secs(3), async {
            let dir = tempfile::tempdir().unwrap();
            let fifo_base = dir.path().join("preview.fifo");
            let size = (64, 32);
            let fifo = sized_fifo(&fifo_base, size);
            let (_mode, source_size) = watch::channel(Some(size));
            let raw = EvdiPreviewSource::new(source_size, fifo_base);
            let lease = raw.subscribe(size, crate::admission::Admission::default()).await.unwrap();
            let mut reader = lease.frames.clone();
            let mut writer = open_preview_fifo(&fifo).await.unwrap();
            let planes = [0x10, 0x20, 0x30, 0x40].map(|level| vec![level; 64 * 32 * 3 / 2]);

            writer.write_all(&planes[0]).await.unwrap();
            reader.changed().await.unwrap();
            let first = reader.borrow_and_update().as_ref().unwrap().pixels.as_ptr();
            writer.write_all(&planes[1]).await.unwrap();
            reader.changed().await.unwrap();
            let held = reader.borrow_and_update().clone().unwrap();
            writer.write_all(&planes[2]).await.unwrap();
            reader.changed().await.unwrap();
            let third = reader.borrow_and_update().clone().unwrap();
            assert_eq!(third.pixels.as_ptr(), first, "reuse the released first buffer");
            assert_eq!((*third.pixels).as_slice(), planes[2]);
            assert_eq!(third.revision, 3);

            writer.write_all(&planes[3]).await.unwrap();
            reader.changed().await.unwrap();
            let fourth = reader.borrow_and_update().clone().unwrap();
            assert_ne!(fourth.pixels.as_ptr(), held.pixels.as_ptr());
            assert_eq!((*held.pixels).as_slice(), planes[1]);
            assert_eq!((*fourth.pixels).as_slice(), planes[3]);
            writer.write_all(&planes[3]).await.unwrap();
            reader.changed().await.unwrap();
            let repeated = reader.borrow_and_update().clone().unwrap();
            assert!(Arc::ptr_eq(&fourth.pixels, &repeated.pixels));
            assert_eq!(fourth.revision, 4);
            assert_eq!(repeated.revision, fourth.revision);
            drop((writer, lease, reader));
            raw.reap().await;
        }).await.expect("raw preview must progress while a reader holds old pixels");
    }

    #[tokio::test]
    async fn raw_preview_reclaims_late_pixels_after_equal_full_picture() {
        check_late_preview_reuse(false).await;
    }

    #[tokio::test]
    async fn raw_preview_reclaims_late_pixels_after_repeat_tag() {
        check_late_preview_reuse(true).await;
    }

    async fn check_late_preview_reuse(repeat_v1: bool) {
        async fn write_full(writer: &mut tokio::net::unix::pipe::Sender, repeat_v1: bool, pixels: &[u8]) {
            if repeat_v1 {
                writer.write_u8(0).await.unwrap();
            }
            writer.write_all(pixels).await.unwrap();
        }

        tokio::time::timeout(Duration::from_secs(3), async {
            let dir = tempfile::tempdir().unwrap();
            let fifo_base = dir.path().join("preview.fifo");
            let size = EVDI_PREVIEW_DIMENSIONS;
            let bytes = size.0 as usize * size.1 as usize * 3 / 2;
            let source = crate::capture::PreviewFifoProducer { epoch: 1, repeat_v1 };
            let fifo = preview_fifo(&fifo_base, size, Some(source));
            let (_mode, source_size) = watch::channel(Some(size));
            let (_owner, producer) = watch::channel(Some(source));
            let raw = EvdiPreviewSource::with_producer(source_size, fifo_base, producer);
            let lease = raw.subscribe(size, crate::admission::Admission::default()).await.unwrap();
            let mut reader = lease.frames.clone();
            let mut writer = open_preview_fifo(&fifo).await.unwrap();
            let planes = [0x11, 0x22, 0x33, 0x44].map(|level| vec![level; bytes]);

            write_full(&mut writer, repeat_v1, &planes[0]).await;
            reader.changed().await.unwrap();
            let first = reader.borrow_and_update().clone().unwrap();
            let first_buffer = first.pixels.as_ptr();
            let first_allocation = Arc::downgrade(&first.pixels);
            write_full(&mut writer, repeat_v1, &planes[1]).await;
            reader.changed().await.unwrap();
            let second = reader.borrow_and_update().clone().unwrap();
            assert_eq!(first.pixels.as_slice(), planes[0]);
            drop(first);
            assert!(first_allocation.upgrade().is_some());

            if repeat_v1 {
                writer.write_u8(1).await.unwrap();
                reader.changed().await.unwrap();
                assert!(Arc::ptr_eq(&reader.borrow_and_update().as_ref().unwrap().pixels, &second.pixels));
                assert!(first_allocation.upgrade().is_some(), "spare discarded by repeat tag");
            }
            write_full(&mut writer, repeat_v1, &planes[1]).await;
            reader.changed().await.unwrap();
            let repeated = reader.borrow_and_update().clone().unwrap();
            assert_eq!(repeated.revision, second.revision);
            assert!(Arc::ptr_eq(&repeated.pixels, &second.pixels));
            assert!(first_allocation.upgrade().is_some(), "spare discarded by equal full picture");

            write_full(&mut writer, repeat_v1, &planes[2]).await;
            reader.changed().await.unwrap();
            assert_eq!(reader.borrow_and_update().as_ref().unwrap().pixels.as_slice(), planes[2]);
            write_full(&mut writer, repeat_v1, &planes[3]).await;
            reader.changed().await.unwrap();
            let fourth = reader.borrow_and_update().clone().unwrap();
            assert_eq!(fourth.pixels.as_ptr(), first_buffer, "late-released buffer must be reused");
            assert_eq!(fourth.pixels.as_slice(), planes[3]);
            assert_eq!(fourth.revision, 4);
            assert_eq!(second.pixels.as_slice(), planes[1], "held buffer must remain immutable");
            drop((writer, lease, reader));
            raw.reap().await;
        }).await.expect("late-released preview pixels must not stall the source");
    }

    #[tokio::test]
    async fn tagged_raw_preview_repeats_last_full_frame_and_rejects_bad_tags() {
        tokio::time::timeout(Duration::from_secs(3), async {
            let dir = tempfile::tempdir().unwrap();
            let size = (64, 32);
            let bytes = size.0 as usize * size.1 as usize * 3 / 2;
            let fifo_base = dir.path().join("tagged.fifo");
            let producer_value = crate::capture::PreviewFifoProducer { epoch: 1, repeat_v1: true };
            let fifo = preview_fifo(&fifo_base, size, Some(producer_value));
            let (_mode, source_size) = watch::channel(Some(size));
            let (_owner, producer) = watch::channel(Some(producer_value));
            let raw = EvdiPreviewSource::with_producer(source_size, fifo_base, producer);
            let lease = raw.subscribe(size, crate::admission::Admission::default()).await.unwrap();
            let mut reader = lease.frames.clone();
            let mut writer = open_preview_fifo(&fifo).await.unwrap();

            let first_pixels = vec![0x31; bytes];
            writer.write_u8(0).await.unwrap();
            writer.write_all(&first_pixels).await.unwrap();
            reader.changed().await.unwrap();
            let first = reader.borrow_and_update().clone().unwrap();
            assert_eq!(first.revision, 1);
            assert_eq!(&*first.pixels, &first_pixels);

            writer.write_u8(1).await.unwrap();
            reader.changed().await.unwrap();
            let repeated = reader.borrow_and_update().clone().unwrap();
            assert_eq!(repeated.revision, first.revision);
            assert!(Arc::ptr_eq(&repeated.pixels, &first.pixels));

            let second_pixels = vec![0x72; bytes];
            writer.write_u8(0).await.unwrap();
            writer.write_all(&second_pixels).await.unwrap();
            reader.changed().await.unwrap();
            let second = reader.borrow_and_update().clone().unwrap();
            assert_eq!(second.revision, 2);
            assert_eq!(&*second.pixels, &second_pixels);
            drop(writer);
            assert!(reader.changed().await.is_err(), "clean tagged EOF closes reader");
            raw.reap().await;
        }).await.unwrap();

        async fn rejects(input: &[u8], expected: &str) {
            let dir = tempfile::tempdir().unwrap();
            let size = (2, 2);
            let fifo_base = dir.path().join("reject.fifo");
            let producer_value = crate::capture::PreviewFifoProducer { epoch: 1, repeat_v1: true };
            let fifo = preview_fifo(&fifo_base, size, Some(producer_value));
            let (_mode, source_size) = watch::channel(Some(size));
            let (_owner, producer) = watch::channel(Some(producer_value));
            let raw = EvdiPreviewSource::with_producer(source_size, fifo_base, producer);
            let lease = raw.subscribe(size, crate::admission::Admission::default()).await.unwrap();
            let mut reader = lease.frames.clone();
            let mut writer = open_preview_fifo(&fifo).await.unwrap();
            writer.write_all(input).await.unwrap();
            drop(writer);
            assert!(reader.changed().await.is_err());
            assert!(lease.error.get().unwrap().to_string().contains(expected), "{expected}");
            raw.reap().await;
        }

        rejects(&[1], "repeat tag preceded").await;
        rejects(&[7], "unknown preview producer tag").await;
        rejects(&[0, 0x11], "read complete tagged preview pixels").await;
    }

    #[tokio::test]
    async fn raw_preview_publishes_only_complete_records_even_when_reads_can_cross_the_boundary() {
        tokio::time::timeout(Duration::from_secs(3), async {
            for repeat_v1 in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let base = dir.path().join("burst.fifo");
                let size = (64, 32);
                let bytes = size.0 as usize * size.1 as usize * 3 / 2;
                let producer = crate::capture::PreviewFifoProducer { epoch: 1, repeat_v1 };
                let fifo = preview_fifo(&base, size, Some(producer));
                let (_mode, mode) = watch::channel(Some(size));
                let (_owner, owner) = watch::channel(Some(producer));
                let source = EvdiPreviewSource::with_producer(mode, base, owner);
                let lease = source.subscribe(size, crate::admission::Admission::default()).await.unwrap();
                let mut reader = lease.frames.clone();
                let mut writer = open_preview_fifo(&fifo).await.unwrap();
                let record = |pixels: &[u8]| {
                    if repeat_v1 { [&[0], pixels].concat() } else { pixels.to_vec() }
                };
                let first = vec![0x21; bytes];
                writer.write_all(&record(&first)).await.unwrap();
                reader.changed().await.unwrap();
                let previous = reader.borrow_and_update().clone().unwrap();

                let second = vec![0x42; bytes];
                let burst = [record(&second), record(&[0x63; 73])].concat();
                writer.write_all(&burst).await.unwrap();
                drop(writer);
                reader.changed().await.unwrap();
                let latest = reader.borrow_and_update().clone().unwrap();
                assert_eq!(latest.revision, 2);
                assert_eq!(*latest.pixels, second);
                assert_eq!(*previous.pixels, first);
                assert!(reader.changed().await.is_err(), "a truncated record must never be published");
                let failure = lease.error.get().unwrap().downcast_ref::<std::io::Error>().unwrap();
                assert_eq!(failure.kind(), std::io::ErrorKind::UnexpectedEof);
                drop((lease, reader));
                source.reap().await;
            }
        }).await.unwrap();
    }

    #[tokio::test]
    async fn same_size_preview_producer_epoch_retires_old_fifo_before_replacement() {
        tokio::time::timeout(Duration::from_secs(3), async {
            let dir = tempfile::tempdir().unwrap();
            let size = (2, 2);
            let fifo_base = dir.path().join("epoch.fifo");
            let old_producer = crate::capture::PreviewFifoProducer { epoch: 1, repeat_v1: true };
            let new_producer = crate::capture::PreviewFifoProducer { epoch: 2, repeat_v1: false };
            let old_fifo = preview_fifo(&fifo_base, size, Some(old_producer));
            let new_fifo = preview_fifo(&fifo_base, size, Some(new_producer));
            let (_mode, source_size) = watch::channel(Some(size));
            let (owner, producer) = watch::channel(Some(old_producer));
            let raw = EvdiPreviewSource::with_producer(source_size, fifo_base, producer);
            let old_lease = raw.subscribe(size, crate::admission::Admission::default()).await.unwrap();
            let mut old_frames = old_lease.frames.clone();
            let mut old_writer = open_preview_fifo(&old_fifo).await.unwrap();
            old_writer.write_u8(0).await.unwrap();
            old_writer.write_all(&[0x41; 6]).await.unwrap();
            old_frames.changed().await.unwrap();
            old_frames.borrow_and_update();

            owner.send_replace(Some(new_producer));
            let new_lease = raw.subscribe(size, crate::admission::Admission::default()).await.unwrap();
            assert!(old_frames.changed().await.is_err(), "old epoch's frame channel must close");
            assert!(!old_fifo.exists(), "old FIFO lease must retire before same-size replacement");
            assert_eq!(new_lease.producer, Some(new_producer));

            let mut new_frames = new_lease.frames.clone();
            let mut new_writer = open_preview_fifo(&new_fifo).await.unwrap();
            assert!(new_fifo.exists(), "legacy replacement uses unsuffixed dimensions path");
            new_writer.write_all(&[0x52; 6]).await.unwrap();
            new_frames.changed().await.unwrap();
            assert_eq!(&*new_frames.borrow().as_ref().unwrap().pixels, &[0x52; 6]);
            drop((old_writer, new_writer));
            raw.reap().await;
        }).await.unwrap();
    }

    fn test_raw_frame(value: u8) -> Option<RawPreviewFrame> {
        Some(RawPreviewFrame { pixels: Arc::new(vec![value]), revision: value.into() })
    }

    fn test_raw_source() -> (watch::Sender<Option<RawPreviewFrame>>, Arc<RawPreviewLease>) {
        let (frames, source) = watch::channel(test_raw_frame(1));
        let (_mode, mode) = watch::channel(Some((2, 2)));
        let (lifetime, _) = watch::channel(());
        let raw = Arc::new(RawPreviewLease { size: (2, 2), producer: None, producer_watch: None, mode, frames: source,
            error: Arc::new(OnceLock::new()), _lifetime: lifetime });
        (frames, raw)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn preview_encoder_pipe_grows_only_for_large_input_when_available() {
        use std::os::fd::AsRawFd;

        fn capacity(stdin: &tokio::process::ChildStdin) -> libc::c_int {
            unsafe { libc::fcntl(stdin.as_raw_fd(), libc::F_GETPIPE_SZ) }
        }

        let mut encoder = spawn_encoder(&mut Command::new("cat"), true).unwrap();
        let stdin = encoder.stdin.as_ref().unwrap();
        let before = capacity(stdin);
        assert!(before > 0);
        grow_preview_encoder_input(stdin, (320, 240));
        assert_eq!(capacity(stdin), before);

        let mut probe = spawn_encoder(&mut Command::new("cat"), true).unwrap();
        let fd = probe.stdin.as_ref().unwrap().as_raw_fd();
        let kernel_capacity = if before < PREVIEW_ENCODER_PIPE_CAPACITY {
            unsafe { libc::fcntl(fd, libc::F_SETPIPE_SZ, PREVIEW_ENCODER_PIPE_CAPACITY) }
        } else {
            before
        };
        probe.kill().await.unwrap();

        grow_preview_encoder_input(stdin, (960, 600));
        let after = capacity(stdin);
        assert_eq!(after, before.max(kernel_capacity));
        eprintln!("preview encoder pipe: {before} -> {after} bytes");
        encoder.kill().await.unwrap();
    }

    #[test]
    fn replaced_native_preview_helper_invalidates_cached_capabilities() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("preview");
        std::fs::write(&path, b"repeat-input-v1").unwrap();
        let file = std::fs::metadata(&path).unwrap();
        let encoder = NativePreviewEncoder {
            path, file_id: (file.dev(), file.ino()), resumes_with_idr: true, repeat_input: true,
        };
        assert!(encoder.is_current());

        let old_helper = directory.path().join("previous-preview");
        std::fs::write(&old_helper, b"static-resume-v1").unwrap();
        std::fs::rename(old_helper, &encoder.path).unwrap();
        assert!(!encoder.is_current());
    }

    #[tokio::test]
    async fn native_preview_repeat_input_preserves_one_sequence_per_picture() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (frames, raw) = test_raw_source();
            let (content, mut revisions) = mpsc::channel(2);
            let (mut encoder, stdin) = tokio::io::duplex(16);
            let forward = tokio::spawn(forward_raw_preview(raw, stdin, content, false, true));

            for (index, (revision, tag)) in [(1, 0), (1, 1), (2, 0), (2, 1), (1, 0)].into_iter().enumerate() {
                if index > 0 {
                    frames.send_replace(test_raw_frame(revision));
                }
                assert_eq!(revisions.recv().await, Some(u64::from(revision)));
                assert_eq!(encoder.read_u8().await.unwrap(), tag);
                if tag == 0 {
                    assert_eq!(encoder.read_u8().await.unwrap(), revision);
                }
            }
            drop(frames);
            forward.await.unwrap().unwrap();
            assert_eq!(encoder.read(&mut [0]).await.unwrap(), 0);
        }).await.expect("native preview input must progress to EOF");
    }

    #[tokio::test]
    async fn raw_preview_chooses_the_latest_picture_after_encoder_backpressure() {
        for advance_still in [false, true] {
            for repeat_input in [false, true] {
                let (frames, raw) = test_raw_source();
                let (content, mut revisions) = mpsc::channel(2);
                let (mut encoder, stdin) = tokio::io::duplex(16);
                let mut forward = std::pin::pin!(forward_raw_preview(raw, stdin, content, advance_still, repeat_input));

                assert!(futures_util::poll!(&mut forward).is_pending());
                frames.send_replace(test_raw_frame(2));
                assert!(futures_util::poll!(&mut forward).is_pending());
                frames.send_replace(test_raw_frame(3));
                assert!(futures_util::poll!(&mut forward).is_pending());
                frames.send_replace(test_raw_frame(4));

                assert_eq!(revisions.try_recv().unwrap(), 1);
                assert!(futures_util::poll!(&mut forward).is_pending());
                assert_eq!(revisions.try_recv().unwrap(), 2);
                assert_eq!(revisions.try_recv().unwrap(), 4);
                assert!(revisions.try_recv().is_err());
                for picture in [1, 2, 4] {
                    if repeat_input {
                        assert_eq!(encoder.read_u8().await.unwrap(), 0);
                    }
                    assert_eq!(encoder.read_u8().await.unwrap(), picture);
                }

                frames.send_replace(test_raw_frame(4));
                assert!(futures_util::poll!(&mut forward).is_pending());
                assert_eq!(revisions.try_recv().unwrap(), 4);
                assert_eq!(encoder.read_u8().await.unwrap(), if repeat_input { 1 } else { 4 });

                drop(frames);
                forward.await.unwrap();
                assert_eq!(encoder.read(&mut [0]).await.unwrap(), 0);
            }
        }
    }

    #[tokio::test]
    async fn raw_preview_keeps_a_same_revision_notification_during_backpressure() {
        let (frames, raw) = test_raw_source();
        let (content, mut revisions) = mpsc::channel(1);
        let (mut encoder, stdin) = tokio::io::duplex(16);
        let mut forward = std::pin::pin!(forward_raw_preview(raw, stdin, content, false, true));

        assert!(futures_util::poll!(&mut forward).is_pending());
        frames.send_replace(test_raw_frame(2));
        assert!(futures_util::poll!(&mut forward).is_pending());
        frames.send_replace(test_raw_frame(2));

        for revision in [1, 2, 2] {
            assert_eq!(revisions.try_recv().unwrap(), revision);
            assert!(futures_util::poll!(&mut forward).is_pending());
        }
        let mut records = [0; 5];
        encoder.read_exact(&mut records).await.unwrap();
        assert_eq!(records, [0, 1, 0, 2, 1]);
        drop(frames);
        forward.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn high_quality_preview_advances_two_idle_successors_without_adding_steady_frames() {
        use tokio::time::advance;

        let (frames, raw) = test_raw_source();
        let (content, mut revisions) = mpsc::channel(2);
        let (mut encoder, stdin) = tokio::io::duplex(16);
        let forward = tokio::spawn(forward_raw_preview(raw, stdin, content, true, false));

        async fn expect_frame(revisions: &mut mpsc::Receiver<u64>, encoder: &mut tokio::io::DuplexStream, expected: u8) {
            let revision = tokio::time::timeout(Duration::from_millis(1), revisions.recv()).await
                .expect("an encoder input was due");
            assert_eq!(revision, Some(expected.into()));
            assert_eq!(encoder.read_u8().await.unwrap(), expected);
        }

        expect_frame(&mut revisions, &mut encoder, 1).await;
        for _ in 0..2 {
            advance(Duration::from_millis(200)).await;
            assert!(revisions.try_recv().is_err(), "startup must not prime an idle repeat timer");
            frames.send_replace(test_raw_frame(1));
            expect_frame(&mut revisions, &mut encoder, 1).await;
        }

        frames.send_replace(test_raw_frame(2));
        expect_frame(&mut revisions, &mut encoder, 2).await;
        advance(Duration::from_millis(110)).await;
        assert!(revisions.try_recv().is_err());
        advance(Duration::from_millis(1)).await;
        expect_frame(&mut revisions, &mut encoder, 2).await;

        advance(Duration::from_millis(89)).await;
        frames.send_replace(test_raw_frame(2)); // Original 200-ms slot already spent.
        advance(Duration::from_millis(21)).await;
        assert!(revisions.try_recv().is_err());
        advance(Duration::from_millis(1)).await;
        expect_frame(&mut revisions, &mut encoder, 2).await;

        advance(Duration::from_millis(178)).await;
        frames.send_replace(test_raw_frame(2)); // Original 400-ms slot already spent.
        advance(Duration::from_millis(199)).await;
        assert!(revisions.try_recv().is_err());
        advance(Duration::from_millis(1)).await;
        frames.send_replace(test_raw_frame(2));
        expect_frame(&mut revisions, &mut encoder, 2).await;

        // A single regular repeat between changing pictures must not re-arm.
        frames.send_replace(test_raw_frame(3));
        expect_frame(&mut revisions, &mut encoder, 3).await;
        advance(Duration::from_millis(120)).await;
        assert!(revisions.try_recv().is_err());
        frames.send_replace(test_raw_frame(4));
        expect_frame(&mut revisions, &mut encoder, 4).await;
        advance(Duration::from_millis(190)).await;
        assert!(revisions.try_recv().is_err());

        for _ in 0..2 {
            advance(Duration::from_millis(200)).await;
            frames.send_replace(test_raw_frame(4));
            expect_frame(&mut revisions, &mut encoder, 4).await;
        }
        frames.send_replace(test_raw_frame(5));
        expect_frame(&mut revisions, &mut encoder, 5).await;
        advance(HQ_STILL_SUCCESSOR_INTERVAL).await;
        expect_frame(&mut revisions, &mut encoder, 5).await;

        frames.send_replace(test_raw_frame(6));
        expect_frame(&mut revisions, &mut encoder, 6).await;
        advance(HQ_STILL_SUCCESSOR_INTERVAL - Duration::from_millis(1)).await;
        assert!(revisions.try_recv().is_err());
        advance(Duration::from_millis(1)).await;
        expect_frame(&mut revisions, &mut encoder, 6).await;

        advance(Duration::from_millis(89)).await;
        frames.send_replace(test_raw_frame(6)); // This regular slot was advanced.
        advance(Duration::from_millis(199)).await;
        assert!(revisions.try_recv().is_err(), "no extra burst after more damage");
        advance(Duration::from_millis(1)).await;
        frames.send_replace(test_raw_frame(6));
        expect_frame(&mut revisions, &mut encoder, 6).await;

        drop(frames);
        forward.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn high_quality_preview_idle_successors_yield_to_encoder_work_damage_and_eof() {
        use tokio::time::advance;

        let (frames, raw) = test_raw_source();
        let (content, mut revisions) = mpsc::channel(2);
        let (mut encoder, stdin) = tokio::io::duplex(16);
        let forward = forward_raw_preview(raw, stdin, content, true, false);
        tokio::pin!(forward);

        for revision in [1, 1, 1] {
            frames.send_replace(test_raw_frame(revision));
            assert!(futures_util::poll!(&mut forward).is_pending());
            assert_eq!(revisions.try_recv().unwrap(), u64::from(revision));
            assert_eq!(encoder.read_u8().await.unwrap(), revision);
            advance(Duration::from_millis(200)).await;
        }

        frames.send_replace(test_raw_frame(2));
        assert!(futures_util::poll!(&mut forward).is_pending());
        assert_eq!(encoder.read_u8().await.unwrap(), 2);
        // The native encoder has read pixels but has not produced this AU.
        advance(Duration::from_millis(111)).await;
        assert!(futures_util::poll!(&mut forward).is_pending());
        assert_eq!(revisions.try_recv().unwrap(), 2);
        assert!(revisions.try_recv().is_err());

        advance(Duration::from_millis(89)).await;
        for _ in 0..2 {
            frames.send_replace(test_raw_frame(2));
            assert!(futures_util::poll!(&mut forward).is_pending());
            assert_eq!(revisions.try_recv().unwrap(), 2);
            assert_eq!(encoder.read_u8().await.unwrap(), 2);
            advance(Duration::from_millis(200)).await;
        }
        frames.send_replace(test_raw_frame(3));
        assert!(futures_util::poll!(&mut forward).is_pending());
        assert_eq!(revisions.try_recv().unwrap(), 3);
        assert_eq!(encoder.read_u8().await.unwrap(), 3);

        // With both branches ready, the new revision wins over the timer.
        advance(Duration::from_millis(111)).await;
        frames.send_replace(test_raw_frame(4));
        assert!(futures_util::poll!(&mut forward).is_pending());
        assert_eq!(revisions.try_recv().unwrap(), 4);
        assert_eq!(encoder.read_u8().await.unwrap(), 4);
        assert!(revisions.try_recv().is_err());

        for _ in 0..2 {
            advance(Duration::from_millis(200)).await;
            frames.send_replace(test_raw_frame(4));
            assert!(futures_util::poll!(&mut forward).is_pending());
            assert_eq!(revisions.try_recv().unwrap(), 4);
            assert_eq!(encoder.read_u8().await.unwrap(), 4);
        }
        frames.send_replace(test_raw_frame(5));
        assert!(futures_util::poll!(&mut forward).is_pending());
        assert_eq!(revisions.try_recv().unwrap(), 5);
        assert_eq!(encoder.read_u8().await.unwrap(), 5);
        advance(Duration::from_millis(111)).await;
        drop(frames);
        assert!(matches!(futures_util::poll!(&mut forward), std::task::Poll::Ready(Ok(()))));
        assert!(revisions.try_recv().is_err());
    }

    #[tokio::test]
    async fn preview_viewers_share_one_fifo_through_join_disconnect_and_restart() {
        if !x264_available().await {
            return;
        }
        tokio::time::timeout(Duration::from_secs(12), async {
            let dir = tempfile::tempdir().unwrap();
            let fifo_base = dir.path().join("preview.fifo");
            let fifo = sized_fifo(&fifo_base, (320, 200));
            let (_size_tx, size) = watch::channel(Some((320, 200)));
            let encoder = SharedEncoder::new(evdi_source(size, fifo_base), crate::admission::Admission::default());
            let raw_frame = vec![0x80; 320 * 200 * 3 / 2];

            let (first, mut fast, _) = encoder.subscribe().await;
            let mut raw = open_preview_fifo(&fifo).await.unwrap();
            raw.write_all(&raw_frame).await.unwrap();
            let initial = fast.recv().await.unwrap().packet;
            assert!(initial.is_idr && initial.codec_config.is_some());

            let (second, mut late, _) = encoder.subscribe().await;
            assert!(Arc::ptr_eq(&first, &second));
            for seq in 1..=EVDI_PREVIEW_GOP {
                raw.write_all(&raw_frame).await.unwrap();
                assert_eq!(fast.recv().await.unwrap().packet.seq, seq);
            }
            // A lagged viewer does not slow the other viewer or the producer.
            assert!(matches!(late.recv().await, Err(broadcast::error::RecvError::Lagged(_))));
            let recovered = loop {
                let packet = late.recv().await.unwrap().packet;
                if packet.is_idr {
                    break packet;
                }
            };
            assert_eq!(recovered.seq, EVDI_PREVIEW_GOP);
            assert!(recovered.codec_config.is_some());

            drop((first, fast));
            raw.write_all(&raw_frame).await.unwrap();
            assert_eq!(late.recv().await.unwrap().packet.seq, EVDI_PREVIEW_GOP + 1);
            drop((second, late));

            // Reconnect immediately while the old FIFO writer still exists.
            // The new generation waits for the old producer's cleanup.
            let (replacement, mut next, _) = encoder.subscribe().await;
            let mut new_raw = open_preview_fifo(&fifo).await.unwrap();
            new_raw.write_all(&raw_frame).await.unwrap();
            let restarted = next.recv().await.unwrap().packet;
            assert!(restarted.seq == 0 && restarted.is_idr);
            drop((replacement, next, raw, new_raw));
            encoder.reap().await;
            assert!(!fifo.exists());
        }).await.expect("shared preview must remain decodable across viewer and encoder changes");
    }

    #[tokio::test]
    async fn evdi_renditions_share_pixels_without_sharing_backpressure_or_source_changes() {
        if !x264_available().await {
            return;
        }
        tokio::time::timeout(Duration::from_secs(12), async {
            let dir = tempfile::tempdir().unwrap();
            let primary = dir.path().join("primary.fifo");
            let other = dir.path().join("other.fifo");
            let size = (320, 200);
            let primary_fifo = sized_fifo(&primary, size);
            let other_fifo = sized_fifo(&other, size);
            let admission = crate::admission::Admission::default();
            let mirrors = MirrorViewers::new(["pan".into(), "wired".into()].into_iter(), 3).unwrap();
            let viewer = |name| mirrors.iter().find(|(hardware, _)| hardware.as_str() == name).unwrap().1;
            let (_primary_size, primary_size) = watch::channel(Some(size));
            let (_other_size, other_size) = watch::channel(Some(size));
            let (stop, shutdown) = watch::channel(false);
            let (ports, primary_task) = PreviewServer::spawn(evdi_source(primary_size, primary),
                &mirrors, 2, shutdown.clone(), admission.clone(), true).unwrap();
            let (other_ports, other_task) = PreviewServer::spawn(evdi_source(other_size, other),
                &mirrors, 2, shutdown, admission, true).unwrap();
            assert_ne!(ports.for_transport(true), ports.for_transport(false));
            assert!(!primary_fifo.exists() && !other_fifo.exists());

            async fn open(port: u16, token: &str) -> tokio::net::TcpStream {
                let mut socket = tokio::net::TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)).await.unwrap();
                socket.write_all(token.as_bytes()).await.unwrap();
                socket
            }

            async fn start(socket: &mut tokio::net::TcpStream) -> Vec<u8> {
                assert_eq!(read_packet(socket).await.unwrap()[0], 0);
                let packet = read_packet(socket).await.unwrap();
                assert_eq!(packet[0], 1);
                packet
            }

            fn ack(packet: &[u8], timing: &crate::latency::LatencyTracker) {
                timing.on_rendered(u32::from_be_bytes(packet[1..5].try_into().unwrap()), 0, None, None);
            }

            let mut plane = vec![128; 320 * 200 * 3 / 2];
            let mut value = 17u32;
            for pixel in &mut plane[..320 * 200] {
                value ^= value << 13;
                value ^= value >> 17;
                value ^= value << 5;
                *pixel = 16 + (value % 220) as u8;
            }
            let mut pan = open(ports.for_transport(false), &viewer("pan").token).await;
            let mut raw = open_preview_fifo(&primary_fifo).await.unwrap();
            let inode = primary_fifo.metadata().unwrap().ino();
            raw.write_all(&plane).await.unwrap();
            let low = start(&mut pan).await;
            ack(&low, &viewer("pan").latency);

            let mut wired = open(ports.for_transport(true), &viewer("wired").token).await;
            let high = start(&mut wired).await;
            // Both encoders joined the same raw producer and got the same
            // pixels, but their independently chosen quality limits matter.
            assert!(high.len() > low.len(), "higher bitrate did not preserve more of the textured frame");
            assert_eq!(primary_fifo.metadata().unwrap().ino(), inode);

            // Leave all high-quality pictures unacknowledged, then deliver
            // more low-quality pictures than the high-quality window allows.
            for index in 0..MAX_UNACKNOWLEDGED_FRAMES + 2 {
                plane[7 + index] = (16 + index) as u8;
                raw.write_all(&plane).await.unwrap();
                ack(&read_packet(&mut pan).await.unwrap(), &viewer("pan").latency);
            }

            // A wired viewer switches to a different display. The ongoing
            // PAN viewer still owns the original capture and never rebinds.
            drop(wired);
            let mut switched = open(other_ports.for_transport(true), &viewer("wired").token).await;
            let mut other_raw = open_preview_fifo(&other_fifo).await.unwrap();
            other_raw.write_all(&plane).await.unwrap();
            let switched_idr = start(&mut switched).await;
            ack(&switched_idr, &viewer("wired").latency);
            assert_eq!(primary_fifo.metadata().unwrap().ino(), inode);
            raw.write_all(&plane).await.unwrap();
            ack(&read_packet(&mut pan).await.unwrap(), &viewer("pan").latency);

            drop((pan, switched));
            stop.send_replace(true);
            primary_task.await.unwrap();
            other_task.await.unwrap();
            assert!(!primary_fifo.exists() && !other_fifo.exists());
        }).await.expect("preview sources and profile limits must remain independent");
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
        let mirrors = MirrorViewers::new(["fifo".to_owned()].into_iter(), 3).unwrap();
        let presented = mirrors.iter().next().unwrap().1.token.clone();
        let (_size_tx, size_rx) = watch::channel(Some((320, 200)));
        let (_stop_tx, stop_rx) = watch::channel(false);
        let server_task = tokio::spawn(serve_test_preview(server, base, mirrors, size_rx, stop_rx));
        client.write_all(presented.as_bytes()).await.unwrap();
        let (frame_received, mut send_next) = tokio::sync::mpsc::channel::<()>(1);
        let writer = tokio::spawn(async move {
            let mut raw = open_preview_fifo(&fifo).await?;
            let frame = vec![0x80u8; 320 * 200 * 3 / 2];
            raw.write_all(&frame).await?;
            // The next raw frame may be delayed on a still desktop.
            for _ in 0..EVDI_PREVIEW_GOP {
                if send_next.recv().await.is_none() {
                    break;
                }
                raw.write_all(&frame).await?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let got = tokio::time::timeout(Duration::from_secs(10), async {
            let mut config_count = 0;
            for seq in 0..=EVDI_PREVIEW_GOP {
                let frame = loop {
                    let packet = read_packet(&mut client).await?;
                    if packet[0] == 0 {
                        config_count += 1;
                    } else {
                        break packet;
                    }
                };
                anyhow::ensure!(frame[0] == 1 && frame.get(1..5) == Some(&seq.to_be_bytes()),
                    "unexpected preview frame sequence {seq}");
                anyhow::ensure!(config_count == 1, "expected exactly one standalone decoder config");
                if seq == 0 || seq == EVDI_PREVIEW_GOP {
                    for nal in [7, 8, 5] {
                        anyhow::ensure!(frame[5..].windows(4).any(|data| data[..3] == [0, 0, 1] && data[3] & 0x1f == nal),
                            "preview IDR {seq} is missing H.264 NAL type {nal}");
                    }
                }
                if seq < EVDI_PREVIEW_GOP {
                    frame_received.send(()).await?;
                }
            }
            Ok::<_, anyhow::Error>(())
        }).await;
        drop(frame_received);
        drop(client);
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await.unwrap();
        let writer_result = writer.await.unwrap();
        assert!(!fifo_check.exists(), "preview FIFO must follow the reader lifetime");
        writer_result.expect("write the first raw frame to the preview encoder");
        got.expect("preview must emit an IDR from the only raw frame").expect("read both preview IDRs");
    }
}
