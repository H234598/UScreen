use crate::capture::{Codec, EncoderSettings, VideoPacket};
use crate::latency::{LatencyTracker, MirrorVideoTiming, PreviewRefinementTarget};
use anyhow::{Context, Result};
use bytes::Bytes;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt, Interest};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, watch, Notify};
use tokio::task::JoinSet;
use tracing::{error, info, info_span, warn, Instrument};

const PACKET_TYPE_CONFIG: u8 = 0;
const PACKET_TYPE_FRAME: u8 = 1;
pub(crate) const CONFIG_HEADER_BYTES: usize = 5;
pub(crate) const FRAME_HEADER_BYTES: usize = 9;
pub(crate) const KEEP_PICTURE_SEI: &[u8] = b"\0\0\0\x01\x06\x05\x10UScreenStill.v1!\x80";

pub(crate) struct PreviewWrite<'a> {
    pub timing: &'a MirrorVideoTiming,
    pub encoded_at: Option<Instant>,
    pub wire_bytes: usize,
    pub refinement: Option<PreviewRefinementTarget>,
    pub expires_at: tokio::time::Instant,
    pub still_current: &'a (dyn Fn() -> bool + Sync),
}

enum FirstWrite<'a> {
    Video {
        expires_at: Option<tokio::time::Instant>,
        timing: Option<VideoWriteTiming<'a>>,
        encoded_at: Instant,
        replace_if_blocked: Option<&'a mut (dyn FnMut() -> bool + Send)>,
    },
    Preview(PreviewWrite<'a>),
}

enum VideoWriteTiming<'a> {
    Direct(&'a LatencyTracker),
    Mirror(&'a MirrorVideoTiming),
}

const STILL_SETTLED_FRAMES: u8 = 16;

/// If more than this many frames are queued for a client, skip ahead to the
/// most recent IDR instead of letting latency accumulate.
const MAX_BACKLOG: usize = 2;
pub(crate) const VIDEO_QUEUE_CAPACITY: usize = 8;

/// Kernel send-buffer cap, in bytes. Roughly a couple of frames' worth at the
/// rates this streams at — enough to absorb scheduling jitter, too small to
/// hide a genuinely slow link.
const SEND_BUFFER_BYTES: libc::c_int = 128 * 1024;

#[derive(Clone)]
pub struct StreamConfig {
    pub video_port: u16,
    /// This run's session token; `None` disables the check.
    pub token: Option<String>,
    pub mirrors: MirrorViewers,
    pub(crate) settings: Option<watch::Receiver<EncoderSettings>>,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self { video_port: 8890, token: None, mirrors: MirrorViewers::default(), settings: None }
    }
}

#[derive(Clone, Default)]
pub struct MirrorViewers(Arc<HashMap<String, MirrorViewer>>);

pub struct MirrorViewer {
    pub instance: u32,
    pub token: String,
    pub latency: crate::latency::LatencyTracker,
}

impl MirrorViewers {
    pub fn new(hardware: impl Iterator<Item = String>, first_instance: u32) -> Result<Self> {
        let mut viewers = HashMap::new();
        for (index, hardware) in hardware.enumerate() {
            let instance = first_instance + u32::try_from(index)?;
            let token = crate::runtime::random_hex().context("create read-only mirror token")?;
            viewers.insert(hardware, MirrorViewer {
                instance, token, latency: crate::latency::LatencyTracker::for_mirror(instance),
            });
        }
        Ok(Self(Arc::new(viewers)))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &MirrorViewer)> {
        self.0.iter()
    }

    pub fn authenticate(&self, token: &str) -> Option<&MirrorViewer> {
        self.0.values().find(|viewer| crate::runtime::token_matches(&viewer.token, token))
    }
}

/// How long a client gets to present the token before the socket is closed.
const AUTH_TIMEOUT: Duration = Duration::from_secs(3);

/// Allow slow readers to finish a frame while the socket can still accept bytes.
const VIDEO_WRITE_STALL_TIMEOUT: Duration = Duration::from_secs(3);

// A half-closed caller can still receive. Give it time to receive a delayed
// first IDR (the Android AVC deadline can reach 58s), and keep it through
// a slow write for as long as bytes continue to leave the video socket.
const HALF_CLOSED_STARTUP_GRACE: Duration = Duration::from_secs(60);
const HALF_CLOSED_IDLE_GRACE: Duration = Duration::from_secs(12);

/// Require sustained delivery before granting another midstream restart.
const RESYNC_REARM_DELAY: Duration = Duration::from_secs(1);

// On an idle display the encoder emits only keepalives, so waiting for the
// next periodic IDR can take tens of seconds. A small complete GOP lets a
// second reader join without restarting the encoder for its existing viewer.
// This also covers a tablet reconnect while ADB still holds its old socket.
const JOIN_REPLAY_BYTES: usize = 1024 * 1024;
const JOIN_REPLAY_FRAMES: usize = 256;
// Match the maximum age of pending preview frames. Use it for a recovery
// replay and for live P-frames that have not started writing.
const MAX_UNSENT_FRAME_AGE: Duration = Duration::from_millis(500);

/// Authentication, restart decisions and first-IDR publication are serialized
/// per display. A session registered during startup can use the initial IDR.
#[derive(Default)]
pub struct VideoSessions {
    state: Mutex<VideoSessionState>,
    restart: Notify,
    startup_restart_skipped: Notify,
    direct_latency: Option<LatencyTracker>,
    viewers_changed: Notify,
}

/// Confirms a renderer through the same authenticated video listener that
/// the tablet will reach after the paired role route is published.
pub(crate) struct RoleVideoProbe {
    socket: TcpStream,
    packets: broadcast::Receiver<VideoPacket>,
    sessions: Arc<VideoSessions>,
}

pub(crate) struct ReadyRoleVideo {
    // Keep an admitted receiver until the new route can accept the tablet.
    socket: TcpStream,
    sessions: Arc<VideoSessions>,
    generation: u64,
}

impl RoleVideoProbe {
    pub(crate) async fn connect(
        port: u16, token: &str, packets: broadcast::Receiver<VideoPacket>, sessions: Arc<VideoSessions>,
    ) -> Result<Self> {
        anyhow::ensure!(token.len() == 64 && token.as_bytes().iter().all(u8::is_ascii_hexdigit),
            "The staged role renderer requires its authenticated video credential");
        let mut socket = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)).await?;
        socket.write_all(token.as_bytes()).await?;
        Ok(Self { socket, packets, sessions })
    }

    /// The caller sets its absolute role deadline and holds the exact capture
    /// helper and target listeners. Read one fresh decodable access unit from
    /// this socket before the actor attempts to commit the physical output.
    pub(crate) async fn ready_after(mut self, activated: Instant) -> Result<ReadyRoleVideo> {
        let packet = async {
            loop {
                let packet = self.packets.recv().await.context("The staged role encoder stopped")?;
                if packet.encoded_at >= activated && packet.is_idr
                    && packet.codec_config.as_ref().is_some_and(|config| !config.is_empty())
                {
                    break Ok::<_, anyhow::Error>(packet);
                }
            }
        };
        let wire = async {
            let mut config = [0; CONFIG_HEADER_BYTES];
            self.socket.read_exact(&mut config).await?;
            anyhow::ensure!(config[4] == PACKET_TYPE_CONFIG, "The staged role stream is missing its codec config");
            let config_bytes = u32::from_be_bytes(config[..4].try_into()?).checked_sub(1)
                .context("Invalid staged role codec config size")?;
            discard_probe_payload(&mut self.socket, config_bytes).await?;
            let mut frame = [0; FRAME_HEADER_BYTES];
            self.socket.read_exact(&mut frame).await?;
            anyhow::ensure!(frame[4] == PACKET_TYPE_FRAME, "The staged role codec config has no matching frame");
            let frame_bytes = u32::from_be_bytes(frame[..4].try_into()?).checked_sub(5)
                .context("Invalid staged role frame size")?;
            discard_probe_payload(&mut self.socket, frame_bytes).await?;
            Ok::<_, anyhow::Error>((u32::from_be_bytes(frame[5..].try_into()?), config_bytes, frame_bytes))
        };
        let (packet, (seq, config_bytes, frame_bytes)) = tokio::try_join!(packet, wire)?;
        anyhow::ensure!(packet.seq == seq && packet.data.len() == frame_bytes as usize
            && packet.codec_config.as_ref().is_some_and(|config| config.len() == config_bytes as usize)
            && packet.generation == self.sessions.generation(),
            "The staged role output changed before its first complete frame");
        Ok(ReadyRoleVideo { socket: self.socket, sessions: self.sessions, generation: packet.generation })
    }
}

impl ReadyRoleVideo {
    pub(crate) fn current(&self) -> bool {
        self.sessions.generation() == self.generation
    }

    pub(crate) fn proves(&self, port: u16) -> bool {
        self.current() && self.socket.peer_addr().is_ok_and(|address| {
            address == (std::net::Ipv4Addr::LOCALHOST, port).into()
        })
    }
}

async fn discard_probe_payload(socket: &mut TcpStream, bytes: u32) -> Result<()> {
    // Match the Android client's bound and avoid retaining any frame bytes.
    anyhow::ensure!((1..=8 * 1024 * 1024).contains(&bytes), "Invalid staged role video payload");
    let bytes = u64::from(bytes);
    let drained = tokio::io::copy(&mut socket.take(bytes), &mut tokio::io::sink()).await?;
    anyhow::ensure!(drained == bytes, "Incomplete staged role video payload");
    Ok(())
}

#[derive(Default)]
struct VideoSessionState {
    /// Each connected reader and the generation it can request a restart in
    /// while it waits for a decodable keyframe.
    peers: HashMap<u64, Option<u64>>,
    next_peer: u64,
    reader_epoch: u64,
    readers_changed_at: Option<Instant>,
    idle_since: Option<tokio::time::Instant>,
    settled: watch::Sender<Option<SettledPicture>>,
    requested: Option<u64>,
    generation: u64,
    vaapi_ready: bool,
    native_keyframe_request: Option<NativeKeyframeRequest>,
    gop: JoinReplay,
}

struct NativeKeyframeRequest {
    pending: Arc<AtomicBool>,
    signal: Option<Arc<UnixStream>>,
}

impl NativeKeyframeRequest {
    fn request(&self) {
        if !self.pending.swap(true, Ordering::Relaxed) {
            if let Some(mut signal) = self.signal.as_deref() {
                // The socket is nonblocking. If it is full, a wake is already queued.
                let _ = std::io::Write::write_all(&mut signal, &[1]);
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct SettledPicture {
    pub(crate) generation: u64,
    pub(crate) revision: u64,
    pub(crate) expires_ms: u64,
}

impl SettledPicture {
    fn new(generation: u64, revision: u64) -> Option<Self> {
        // Share Linux's clock with the helper. Measure when the picture is
        // granted, so a delayed control byte cannot renew it on arrival.
        let expires_ms = Self::monotonic_ms()?.checked_add(2500)?;
        Some(Self { generation, revision, expires_ms })
    }

    fn monotonic_ms() -> Option<u64> {
        let mut now = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        if unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) } != 0 {
            return None;
        }
        u64::try_from(now.tv_sec).ok()?.checked_mul(1000)?
            .checked_add(u64::try_from(now.tv_nsec).ok()? / 1_000_000)
    }

    #[cfg(feature = "inproc-encoder")]
    pub(crate) fn covers(self, generation: u64, revision: Option<u64>) -> bool {
        self.generation == generation && Some(self.revision) == revision
            && Self::monotonic_ms().is_some_and(|now| now < self.expires_ms)
    }
}

#[derive(Default)]
struct JoinReplay {
    packets: VecDeque<VideoPacket>,
    bytes: usize,
}

impl JoinReplay {
    fn clear(&mut self) {
        self.packets.clear();
        self.bytes = 0;
    }

    fn push(&mut self, packet: &VideoPacket) {
        if packet.is_idr {
            self.clear();
            if packet.codec_config.is_none() {
                return;
            }
        } else if self.packets.is_empty() {
            return;
        }
        let bytes = packet.data.len() + packet.codec_config.as_ref().map_or(0, Bytes::len);
        if self.bytes + bytes > JOIN_REPLAY_BYTES || self.packets.len() >= JOIN_REPLAY_FRAMES {
            self.clear();
            return;
        }
        self.bytes += bytes;
        self.packets.push_back(packet.clone());
    }
}

struct VideoReader {
    live: broadcast::Receiver<VideoPacket>,
    replay: VecDeque<VideoPacket>,
    startup_restart_generation: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Viewer {
    Legacy,
    Tablet,
    Mirror,
}

impl Viewer {
    fn can_use_replay(self, has_other_viewer: bool) -> bool {
        self == Self::Mirror || (self == Self::Tablet && has_other_viewer)
    }
}

struct VideoSession<'a> {
    sessions: &'a VideoSessions,
    id: u64,
    joined: Instant,
    viewer: Viewer,
    mirror: Option<crate::latency::MirrorVideoTiming>,
    codec: Option<Codec>,
    bytes_written: AtomicU64,
}

impl VideoSession<'_> {
    fn accepts_codec(&self, packet: &VideoPacket) -> bool {
        self.codec.is_none_or(|codec| packet.codec == codec)
    }

    fn sole_reader_epoch(&self, packet: &VideoPacket) -> Option<u64> {
        if self.viewer != Viewer::Tablet || packet.raw_revision.is_none() {
            return None;
        }
        self.sessions.state.lock().unwrap().sole_reader_epoch(self.id, packet)
    }

    fn renew_settled(&self, packet: &VideoPacket, reader_epoch: u64) {
        let Some(revision) = packet.raw_revision else { return };
        let state = self.sessions.state.lock().unwrap();
        if state.settled.receiver_count() > 0 && state.sole_reader_epoch(self.id, packet) == Some(reader_epoch) {
            if let Some(picture) = SettledPicture::new(packet.generation, revision).filter(|picture| state.has_settled_replay(*picture)) {
                state.settled.send_replace(Some(picture));
            }
        }
    }

    fn revoke_settled(&self) {
        self.sessions.state.lock().unwrap().revoke_settled();
    }

    fn request_resync(&self, generation: u64, allow_restart: bool) -> bool {
        if self.viewer != Viewer::Tablet {
            return false;
        }
        let mut state = self.sessions.state.lock().unwrap();
        if state.generation != generation || state.peers.len() != 1 {
            return false;
        }
        if let Some(request) = &state.native_keyframe_request {
            request.request();
            return true;
        }
        if !allow_restart || !state.vaapi_ready {
            return false;
        }
        state.peers.insert(self.id, Some(generation));
        self.sessions.request_if_sole(&mut state);
        true
    }

    fn replay_from_newer_keyframe(
        &self,
        rx: &mut broadcast::Receiver<VideoPacket>,
        generation: u64,
        after_seq: u32,
    ) -> Option<VecDeque<VideoPacket>> {
        let state = self.sessions.state.lock().unwrap();
        // Recovery can use a newer entry point even for a tablet that is
        // alone on this encoder. Joining still follows its own replay policy.
        if self.viewer == Viewer::Legacy || state.generation != generation
            || state.requested == Some(self.id)
        {
            return None;
        }
        let start = state.gop.packets.front()?;
        if !start.is_idr || start.generation != generation || !self.accepts_codec(start)
            || !start.codec_config.as_ref().is_some_and(|config| !config.is_empty())
            || !(1..(1 << 31)).contains(&start.seq.wrapping_sub(after_seq))
            || tokio::time::Instant::from_std(start.encoded_at).elapsed() >= MAX_UNSENT_FRAME_AGE
        {
            return None;
        }
        // The live receiver starts exactly where this complete cached GOP ends.
        *rx = rx.resubscribe();
        Some(state.gop.packets.clone())
    }
}

impl Drop for VideoSession<'_> {
    fn drop(&mut self) {
        let mut state = self.sessions.state.lock().unwrap();
        state.peers.remove(&self.id);
        if state.peers.is_empty() {
            state.idle_since = Some(tokio::time::Instant::now());
            self.sessions.viewers_changed.notify_one();
        }
        state.readers_changed();
        if state.requested == Some(self.id) {
            state.requested = None;
        }
        self.sessions.request_if_sole(&mut state);
    }
}

impl VideoSessionState {
    fn sole_reader_epoch(&self, id: u64, packet: &VideoPacket) -> Option<u64> {
        // Packets encoded before the membership change may also have been
        // written to an earlier direct connection with the same sequence.
        (self.peers.len() == 1
            && self.peers.contains_key(&id)
            && self.requested != Some(id)
            && self.generation == packet.generation
            && self.readers_changed_at.is_some_and(|at| packet.encoded_at > at))
            .then_some(self.reader_epoch)
    }

    fn has_settled_replay(&self, picture: SettledPicture) -> bool {
        self.gop.packets.front().is_some_and(|keyframe| {
            keyframe.generation == picture.generation && keyframe.raw_revision == Some(picture.revision)
        }) && self.gop.packets.back().is_some_and(|last| last.raw_revision == Some(picture.revision))
    }

    fn revoke_settled(&self) {
        self.settled.send_if_modified(|picture| picture.take().is_some());
    }

    fn remember_packet(&mut self, packet: &VideoPacket) {
        self.gop.push(packet);
        {
            let settled = *self.settled.borrow();
            if settled.is_some_and(|picture| !self.has_settled_replay(picture)) {
                self.revoke_settled();
            }
        }
    }

    fn readers_changed(&mut self) {
        self.reader_epoch = self.reader_epoch.wrapping_add(1);
        self.readers_changed_at = Some(Instant::now());
        self.revoke_settled();
    }

    fn close_generation(&mut self) {
        self.generation += 1;
        self.vaapi_ready = false;
        self.native_keyframe_request = None;
        self.requested = None;
        self.gop.clear();
        self.revoke_settled();
    }
}

impl VideoSessions {
    pub(crate) fn with_latency(latency: LatencyTracker) -> Self {
        Self { direct_latency: Some(latency), ..Self::default() }
    }

    pub(crate) fn settled_pictures(&self) -> watch::Receiver<Option<SettledPicture>> {
        self.state.lock().unwrap().settled.subscribe()
    }

    fn join(
        &self,
        video_rx: &broadcast::Receiver<VideoPacket>,
        viewer: Viewer,
    ) -> (VideoSession<'_>, VideoReader) {
        let joined = Instant::now();
        let mut state = self.state.lock().unwrap();
        let live = video_rx.resubscribe();
        let replay = if viewer.can_use_replay(!state.peers.is_empty()) {
            state.gop.packets.clone()
        } else {
            VecDeque::new()
        };
        let id = state.next_peer;
        state.next_peer += 1;
        let restart_generation = (viewer == Viewer::Tablet && state.vaapi_ready).then_some(state.generation);
        state.peers.insert(id, restart_generation);
        state.readers_changed();
        {
            state.idle_since = None;
            self.viewers_changed.notify_one();
        }
        self.request_if_sole(&mut state);
        let startup_restart_generation = (state.requested == Some(id)).then_some(state.generation);
        (
            VideoSession {
                sessions: self,
                id,
                joined,
                viewer,
                mirror: None,
                codec: None,
                bytes_written: AtomicU64::new(0),
            },
            VideoReader { live, replay, startup_restart_generation },
        )
    }

    fn request_if_sole(&self, state: &mut VideoSessionState) {
        if !state.vaapi_ready || state.peers.len() != 1 {
            return;
        }
        if let Some((&id, &generation)) = state.peers.iter().next() {
            if generation == Some(state.generation) && state.requested != Some(id) {
                state.requested = Some(id);
                self.restart.notify_one();
            }
        }
    }

    pub async fn restart_requested(&self) {
        self.restart.notified().await;
    }

    pub(crate) async fn wait_for_viewer(&self) {
        while self.state.lock().unwrap().peers.is_empty() {
            self.viewers_changed.notified().await;
        }
    }

    pub(crate) async fn wait_for_idle(&self, grace: Duration) {
        loop {
            let changed = self.viewers_changed.notified();
            let idle_since = self.state.lock().unwrap().idle_since;
            if let Some(idle_since) = idle_since {
                tokio::select! {
                    _ = changed => {},
                    _ = tokio::time::sleep_until(idle_since + grace) => return,
                }
            } else {
                changed.await;
            }
        }
    }

    pub(crate) fn park_idle_encoder(&self, grace: Duration, rotate_fifo: impl FnOnce() -> Result<()>) -> Result<bool> {
        let mut state = self.state.lock().unwrap();
        // A new reader can have arrived between the deadline and this check.
        if !state.idle_since.is_some_and(|idle_since| idle_since.elapsed() >= grace) {
            return Ok(false);
        }
        if let Err(error) = rotate_fifo() {
            // Give a failed rotation another grace period before retrying.
            state.idle_since = Some(tokio::time::Instant::now());
            return Err(error);
        }
        state.idle_since = None;
        state.close_generation();
        Ok(true)
    }

    /// Recheck occupancy immediately before rotating the FIFO. Once rotation
    /// is committed, newly authenticated readers wait for the replacement.
    pub fn restart_if_alone(&self, rotate_fifo: impl FnOnce() -> Result<()>) -> Result<bool> {
        let mut state = self.state.lock().unwrap();
        let Some(requester) = state.requested.take() else {
            return Ok(false);
        };
        let generation = state.generation;
        if state.peers.len() > 1 {
            self.startup_restart_skipped.notify_waiters();
            return Ok(false);
        }
        if state.peers.get(&requester) != Some(&Some(generation)) {
            return Ok(false);
        }
        state.peers.insert(requester, None);
        if let Err(error) = rotate_fifo() {
            self.startup_restart_skipped.notify_waiters();
            return Err(error);
        }
        state.close_generation();
        Ok(true)
    }

    pub fn close_generation(&self) {
        self.state.lock().unwrap().close_generation();
    }

    pub fn generation(&self) -> u64 {
        self.state.lock().unwrap().generation
    }

    #[cfg(any(feature = "inproc-encoder", test))]
    pub(crate) fn set_native_keyframe_request(
        &self, generation: u64, pending: Arc<AtomicBool>, signal: Option<Arc<UnixStream>>,
    ) {
        let mut state = self.state.lock().unwrap();
        if state.generation == generation {
            state.native_keyframe_request = Some(NativeKeyframeRequest { pending, signal });
        }
    }

    fn request_native_keyframe(&self) -> bool {
        if let Some(request) = &self.state.lock().unwrap().native_keyframe_request {
            request.request();
            return true;
        }
        false
    }

    pub fn publish_first_vaapi_idr(
        &self,
        tx: &broadcast::Sender<VideoPacket>,
        packet: VideoPacket,
    ) {
        let mut state = self.state.lock().unwrap();
        if packet.generation == state.generation {
            state.vaapi_ready = true;
            state.remember_packet(&packet);
            let _ = tx.send(packet);
        }
    }

    pub fn publish_replay_packet(&self, tx: &broadcast::Sender<VideoPacket>, packet: VideoPacket) {
        // Publish and subscribe under the same lock so the replay ends
        // exactly where the new reader's live subscription begins.
        let mut state = self.state.lock().unwrap();
        if packet.generation == state.generation {
            state.remember_packet(&packet);
            let _ = tx.send(packet);
        }
    }

    fn allowed_generation(&self, id: u64) -> Option<u64> {
        let state = self.state.lock().unwrap();
        (state.requested != Some(id)).then_some(state.generation)
    }

    /// The natural keyframe and a deferred restart race for the same waiter.
    /// Once a keyframe write starts, finish it without scheduling a restart.
    fn begin_idr(&self, id: u64, generation: u64) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.generation != generation || state.requested == Some(id) {
            return false;
        }
        state.peers.insert(id, None);
        true
    }
}

#[derive(Default)]
struct DirectStillPresentation {
    source: Option<(u64, u64, u64)>,
    has_keyframe: bool,
    frames: u8,
    settled_seq: Option<u32>,
    last_seq: Option<u32>,
    retaining: bool,
}

impl DirectStillPresentation {
    fn marker_offset(
        &mut self,
        packet: &VideoPacket,
        reader_epoch: Option<u64>,
        reset: bool,
        latency: &LatencyTracker,
    ) -> Option<usize> {
        let source = reader_epoch.zip(packet.raw_revision)
            .map(|(epoch, revision)| (packet.generation, epoch, revision));
        if reset || self.source != source || source.is_none() {
            *self = Self { source, ..Self::default() };
        }
        source?;
        // A complex scene can remain blurry until its first true refresh.
        // Always display that keyframe and allow its following frames to refine it.
        if !self.has_keyframe {
            if !packet.is_idr {
                return None;
            }
            self.has_keyframe = true;
        }

        // Once the tablet has presented this refined revision, a predicted
        // packet can maintain its decoder references without redrawing it.
        let start_holding = !self.retaining
            && self.settled_seq.zip(self.last_seq)
                .is_some_and(|(first, last)| latency.presented_directly_in(first, last));
        self.frames = self.frames.saturating_add(1);
        if self.frames == STILL_SETTLED_FRAMES && self.settled_seq.is_none() {
            self.settled_seq = Some(packet.seq);
        }
        self.last_seq = Some(packet.seq);

        if !(start_holding || self.retaining) {
            return None;
        }
        let offset = if packet.is_idr {
            // Put the SEI after the in-band SPS/PPS and before the IDR slices.
            let Some(config) = packet.codec_config.as_deref()
                .filter(|config| !config.is_empty() && packet.data.starts_with(config))
            else {
                *self = Self::default();
                return None;
            };
            config.len()
        } else {
            0
        };
        if start_holding {
            self.retaining = true;
        }
        Some(offset)
    }
}

pub struct StreamServer {
    config: StreamConfig,
    sessions: Arc<VideoSessions>,
    /// Raised when a client attaches so the encoder makes the next frame a
    /// keyframe. Without it a client joining an idle screen waits for the
    /// scheduled one, which on a mostly-static desktop can be seconds of black.
    idr_wanted: Arc<AtomicBool>,
}

impl StreamServer {
    pub fn new(
        config: StreamConfig,
        sessions: Arc<VideoSessions>,
        idr_wanted: Arc<AtomicBool>,
    ) -> Self {
        Self {
            config,
            sessions,
            idr_wanted,
        }
    }

    pub async fn run(
        &self, video_rx: broadcast::Receiver<VideoPacket>, mut shutdown: watch::Receiver<bool>,
        listener: Option<TcpListener>,
    ) -> Result<()> {
        // Loopback only. The tablet reaches us through `adb reverse`, where the
        // adb server on this machine opens the connection locally — binding all
        // interfaces would put an unauthenticated live view of the screen on
        // the LAN for anyone who cares to connect.
        let addr = format!("127.0.0.1:{}", self.config.video_port);
        let listener = match listener {
            Some(listener) => listener,
            None => TcpListener::bind(&addr).await?,
        };

        info!("Stream server on tcp://{}", addr);

        let mut clients = JoinSet::new();
        loop {
            let accept = tokio::select! {
                biased;
                _ = shutdown.wait_for(|stop| *stop) => break,
                _ = clients.join_next(), if !clients.is_empty() => continue,
                res = listener.accept() => res,
            };

            let (socket, peer) = match accept {
                Ok(s) => s,
                Err(e) => {
                    error!("Accept failed: {}", e);
                    continue;
                }
            };

            info!("Client connected: {}", peer);
            let rx = video_rx.resubscribe();
            let sessions = self.sessions.clone();
            let config = self.config.clone();
            let idr_wanted = self.idr_wanted.clone();
            let span = info_span!("video_session", port = self.config.video_port, %peer);
            clients.spawn(
                async move {
                    if let Err(e) =
                        Self::handle_client(socket, rx, sessions, config, idr_wanted).await
                    {
                        warn!("Client {} disconnected: {}", peer, e);
                    }
                    info!("Client {} session ended", peer);
                }
                .instrument(span),
            );
        }

        drop(listener);
        clients.shutdown().await;
        Ok(())
    }

    async fn handle_client(
        mut socket: TcpStream,
        rx: broadcast::Receiver<VideoPacket>,
        sessions: Arc<VideoSessions>,
        config: StreamConfig,
        idr_wanted: Arc<AtomicBool>,
    ) -> Result<()> {
        // Disable Nagle's algorithm for lower latency
        socket.set_nodelay(true)?;

        // Nothing leaves this socket until the client has proved it is the
        // tablet we launched. The first 64 bytes are the session token in
        // hex; anything else, or silence, and the connection is dropped.
        let (viewer, mirror) = if let Some(expected) = config.token.as_deref() {
            let mut buf = [0u8; 64];
            let read = tokio::time::timeout(AUTH_TIMEOUT, socket.read_exact(&mut buf)).await;
            let presented = matches!(read, Ok(Ok(_))).then(|| std::str::from_utf8(&buf).ok()).flatten();
            if presented.is_some_and(|token| crate::runtime::token_matches(expected, token)) {
                (Viewer::Tablet, None)
            } else if let Some(mirror) = presented.and_then(|token| config.mirrors.authenticate(token)) {
                (Viewer::Mirror, Some(mirror.latency.begin_mirror_video()))
            } else {
                warn!("Video client did not present a valid session token — dropped. \
                       An app older than 1.1.0 cannot authenticate: update it.");
                return Ok(());
            }
        } else {
            (Viewer::Legacy, None)
        };

        let mut settings = config.settings;
        let (mut session, mut rx) = sessions.join(&rx, viewer);
        session.codec = settings.as_ref().map(|settings| settings.borrow().codec());
        if rx.replay.front().is_some_and(|packet| !session.accepts_codec(packet)) {
            rx.replay.clear();
        }
        session.mirror = mirror;
        if viewer == Viewer::Mirror {
            // A native mirror can use cached video or wake the running encoder.
            if rx.replay.is_empty() {
                sessions.request_native_keyframe();
            }
        } else if !sessions.request_native_keyframe() {
            idr_wanted.store(true, Ordering::SeqCst);
        }

        // Cap the kernel send buffer. Linux auto-tunes this into the megabytes,
        // which on a link slower than the encoder means frames sit invisibly in
        // the socket instead of surfacing as backpressure — the skip-ahead
        // logic below never sees them, and the delay lands on screen instead.
        // A small buffer makes a slow link show up immediately as a blocked
        // write, which is exactly what the backlog handling needs to react to.
        Self::set_send_buffer(&socket, SEND_BUFFER_BYTES);
        // A FIN only closes the peer's write half. Give such a reader a grace
        // period while continuing to send, and retire a reset immediately.
        let result = {
            let (reader, mut writer) = socket.split();
            let socket = reader.as_ref();
            tokio::select! {
                biased;
                _ = async {
                    if let Some(settings) = settings.as_mut() {
                        let _ = settings.wait_for(|value| Some(value.codec()) != session.codec).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => Ok(()),
                error = socket.async_io(Interest::ERROR, || {
                    socket.take_error()?.ok_or_else(|| io::ErrorKind::WouldBlock.into())
                }) => Err(error?.into()),
                result = Self::retire_idle_half_closed(socket, &session.bytes_written) => result.map_err(Into::into),
                result = Self::send_video(&mut writer, rx, &session) => result,
            }
        };
        if result.as_ref().is_err_and(|error| {
            error
                .downcast_ref::<io::Error>()
                .is_some_and(|error| error.kind() == io::ErrorKind::TimedOut)
        }) {
            // A partial frame cannot be followed by a new packet. Discard
            // the queued tail instead of attempting an orderly TCP finish.
            if let Err(error) = socket.set_zero_linger() {
                warn!("Could not reset the stalled video socket: {error}");
            }
        }
        result
    }

    async fn retire_idle_half_closed(socket: &TcpStream, bytes_written: &AtomicU64) -> io::Result<()> {
        let mut discarded = [0; 128];
        loop {
            socket.readable().await?;
            match socket.try_read(&mut discarded) {
                Ok(0) => break,
                Ok(_) => tokio::task::consume_budget().await,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {},
                Err(error) => return Err(error),
            }
        }

        let mut previous = bytes_written.load(Ordering::Relaxed);
        loop {
            let grace = if previous == 0 {
                HALF_CLOSED_STARTUP_GRACE
            } else {
                HALF_CLOSED_IDLE_GRACE
            };
            tokio::time::sleep(grace).await;
            let current = bytes_written.load(Ordering::Relaxed);
            if current == previous {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "half-closed video socket made no write progress",
                ));
            }
            previous = current;
        }
    }

    async fn send_video(
        socket: &mut (impl AsyncWrite + Unpin),
        reader: VideoReader,
        session: &VideoSession<'_>,
    ) -> Result<()> {
        let VideoReader { live: mut rx, mut replay, mut startup_restart_generation } = reader;
        if !replay.is_empty() {
            info!(frames = replay.len(), "New viewer starting from cached keyframe");
        }
        let mut last_generation = None;
        let mut last_sent_config: Option<Bytes> = None;
        let mut first_idr_sent = false;
        let mut replay_origin = replay.front().map(|packet| (packet.generation, packet.seq));
        let mut recovery_replay = false;
        let mut last_written = None;

        // New clients can only start decoding at an IDR
        let mut wait_for_idr = true;
        let mut dropped: u64 = 0;
        let mut resync_requested = false;
        let mut replaced_blocked_keyframe = false;
        let mut healthy_delivery = None;
        let mut still = DirectStillPresentation::default();

        let mut pending = VecDeque::new();
        loop {
            let restart_skipped = startup_restart_generation.and_then(|generation| {
                // Observe a cancellation even if it races the state check or
                // the encoder has no more data to wake this reader.
                let skipped = session.sessions.startup_restart_skipped.notified();
                let mut state = session.sessions.state.lock().unwrap();
                if state.generation != generation {
                    startup_restart_generation = None;
                } else if state.requested != Some(session.id)
                    && (state.peers.len() > 1 || state.peers.get(&session.id) == Some(&None))
                {
                    if let Some(keyframe) = state.gop.packets.front().filter(|start| {
                        start.is_idr && start.codec_config.is_some() && start.generation == generation
                            && session.accepts_codec(start)
                    }) {
                        replay_origin = Some((generation, keyframe.seq));
                        replay = state.gop.packets.clone();
                        rx = rx.resubscribe();
                        pending.clear();
                        // Reserve this IDR before the other viewer can leave
                        // and rearm our sole-reader restart.
                        state.peers.insert(session.id, None);
                        startup_restart_generation = None;
                    }
                }
                startup_restart_generation.map(|_| skipped)
            });
            if let Some(origin) = replay_origin {
                // Reconsider before selecting a packet, including before the
                // first write. The shared cache retains the whole newer GOP even
                // if its IDR has already left the ring. Snapshot and subscribe
                // under the publication lock so every subsequent reference frame
                // is covered exactly once.
                let state = session.sessions.state.lock().unwrap();
                if state.requested != Some(session.id)
                    && state.gop.packets.front().is_some_and(|start| {
                        start.is_idr
                            && session.accepts_codec(start)
                            && start.codec_config.is_some()
                            && start.generation == state.generation
                            && (start.generation, start.seq) != origin
                    })
                {
                    dropped += replay.len() as u64;
                    replay = state.gop.packets.clone();
                    rx = rx.resubscribe();
                    wait_for_idr = true;
                    healthy_delivery = None;
                    // Finish this replacement replay even if more IDRs arrive;
                    // repeated replacement could otherwise starve its tail.
                    replay_origin = None;
                } else if replay.is_empty() {
                    replay_origin = None;
                }
            }
            recovery_replay &= !replay.is_empty();
            let (packet, replayed) = if let Some(packet) = replay.pop_front() {
                (packet, true)
            } else {
                if pending.is_empty() {
                    let received = if let Some(skipped) = restart_skipped {
                        tokio::select! {
                            biased;
                            _ = skipped => continue,
                            packet = rx.recv() => packet,
                        }
                    } else {
                        rx.recv().await
                    };
                    match received {
                        Ok(packet) => pending.push_back(packet),
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            warn!("Client lagged {} frames, resuming at next IDR", n);
                            session.revoke_settled();
                            wait_for_idr = true;
                            dropped += n;
                            continue;
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }

                // Backpressure can keep a single write pending long enough for a
                // newer IDR to arrive. Check again before committing another frame.
                for _ in 0..VIDEO_QUEUE_CAPACITY {
                    match rx.try_recv() {
                        Ok(packet) => pending.push_back(packet),
                        Err(broadcast::error::TryRecvError::Lagged(n)) => {
                            warn!("Client lagged {} frames, resuming at next IDR", n);
                            session.revoke_settled();
                            wait_for_idr = true;
                            dropped += n + pending.len() as u64;
                            pending.clear();
                        }
                        Err(_) => break,
                    }
                }

                let generation = session.sessions.allowed_generation(session.id);
                pending.retain(|packet| Some(packet.generation) == generation && session.accepts_codec(packet));
                let catch_up = if pending.len() > MAX_BACKLOG {
                    pending.iter().rposition(|packet| packet.is_idr)
                } else if first_idr_sent && pending.len() > 1 {
                    // A low-rate source can leave just two frames queued
                    // through a long write. Prefer a fresh entry point if one
                    // is already available, even below the usual depth limit.
                    let now = tokio::time::Instant::now();
                    let expired = |packet: &VideoPacket| {
                        now.duration_since(tokio::time::Instant::from_std(packet.encoded_at)) >= MAX_UNSENT_FRAME_AGE
                    };
                    pending.front().filter(|packet| expired(packet)).and_then(|_| {
                        pending.iter().rposition(|packet| {
                            packet.is_idr && !expired(packet)
                                && packet.codec_config.as_ref().is_some_and(|config| !config.is_empty())
                        })
                    })
                } else {
                    None
                };
                if let Some(pos) = catch_up.filter(|&pos| pos > 0) {
                    dropped += pos as u64;
                    pending.drain(..pos);
                    session.revoke_settled();
                    healthy_delivery = None;
                    still = DirectStillPresentation::default();
                }
                // Keep the private queue as shallow as the broadcast ring. If
                // pictures must be discarded, wait for an independent entry point.
                if pending.len() > VIDEO_QUEUE_CAPACITY {
                    let excess = pending.len() - VIDEO_QUEUE_CAPACITY;
                    pending.drain(..excess);
                    session.revoke_settled();
                    dropped += excess as u64;
                    wait_for_idr = true;
                }
                let Some(packet) = pending.pop_front() else {
                    continue;
                };
                (packet, false)
            };
            if !session.accepts_codec(&packet) || session.sessions.allowed_generation(session.id) != Some(packet.generation) {
                continue;
            }
            if last_generation != Some(packet.generation) {
                last_generation = Some(packet.generation);
                last_sent_config = None;
                wait_for_idr = true;
            }
            let resuming = wait_for_idr;
            if wait_for_idr {
                healthy_delivery = None;
                // A fresh HEVC decoder needs VPS, SPS and PPS before it can
                // use an IRAP. The packetizer may see the IRAP first.
                let missing_hevc_config = packet.codec == Codec::Hevc
                    && last_sent_config.is_none()
                    && packet.codec_config.as_ref().is_none_or(Bytes::is_empty);
                if !packet.is_idr || missing_hevc_config {
                    dropped += 1;
                    // Prefer a live IDR. A shared VAAPI encoder cannot restart
                    // for just this reader, but its complete GOP may help.
                    if first_idr_sent && rx.is_empty() && !pending.iter().any(|packet| packet.is_idr) {
                        if let Some((generation, seq)) = last_written.filter(|&(generation, _)| {
                            generation == packet.generation
                        }) {
                            if let Some(cached) = session.replay_from_newer_keyframe(&mut rx, generation, seq) {
                                replay = cached;
                                pending.clear();
                                recovery_replay = true;
                                continue;
                            }
                        }
                        if !resync_requested {
                            // Rearm recovery only after healthy delivery.
                            resync_requested = session.request_resync(packet.generation, true);
                        }
                    }
                    continue;
                }
                if !session.sessions.begin_idr(session.id, packet.generation) {
                    continue;
                }
                startup_restart_generation = None;
                if dropped > 0 {
                    info!("Resumed at IDR after dropping {} frames", dropped);
                    dropped = 0;
                }
                wait_for_idr = false;
            }
            let config = packet.codec_config.as_ref()
                .filter(|config| last_sent_config.as_ref() != Some(*config));
            if let Some(config) = config {
                info!("Sending codec config to client ({} bytes)", config.len());
            }
            // Once a config write starts, finish its paired IDR even if the
            // encoder changes generation before the write resumes.
            let seq = session.mirror.as_ref().map_or(packet.seq, MirrorVideoTiming::reserve_sequence);
            let was_retaining = still.retaining;
            let reader_epoch = session.sessions.direct_latency.as_ref()
                .and_then(|_| (!replayed).then(|| session.sole_reader_epoch(&packet)).flatten());
            let retained_picture_offset = session.sessions.direct_latency.as_ref().and_then(|latency| {
                still.marker_offset(&packet, reader_epoch, resuming || config.is_some(), latency)
            });
            if was_retaining && retained_picture_offset.is_none() {
                session.revoke_settled();
            }
            // HEVC can share the quiet capture lease. The hold-picture wire
            // marker is an AVC SEI and must never be written to HEVC.
            let marker_offset = retained_picture_offset.filter(|_| packet.codec == Codec::H264);
            // A cached packet has no useful live latency sample. For a live
            // packet, start accounting only if the socket takes its first byte.
            let timing = if replayed {
                None
            } else if let Some(mirror) = &session.mirror {
                Some(VideoWriteTiming::Mirror(mirror))
            } else if session.viewer != Viewer::Mirror {
                session.sessions.direct_latency.as_ref().map(VideoWriteTiming::Direct)
            } else {
                None
            };
            let expires_at = (recovery_replay || (!replayed && !packet.is_idr)).then(|| {
                tokio::time::Instant::from_std(packet.encoded_at) + MAX_UNSENT_FRAME_AGE
            });
            let mut replacement = None;
            let mut replace_blocked_keyframe = || {
                replacement = session.replay_from_newer_keyframe(&mut rx, packet.generation, packet.seq);
                replacement.is_some()
            };
            let replace_if_blocked = (session.viewer != Viewer::Legacy && first_idr_sent && !replayed
                && packet.is_idr && !replaced_blocked_keyframe)
                .then_some(&mut replace_blocked_keyframe as &mut (dyn FnMut() -> bool + Send));
            if !Self::write_frame_parts(
                socket,
                seq,
                &packet.data,
                config.map(Bytes::as_ref),
                marker_offset,
                Some(&session.bytes_written),
                Some(FirstWrite::Video { expires_at, timing, encoded_at: packet.encoded_at, replace_if_blocked }),
            )
            .await? {
                // No config or frame bytes were committed. Later cached and
                // live P-frames would depend on the skipped picture.
                if let Some(replacement) = replacement {
                    // This snapshot also replaced the live subscription.
                    replay = replacement;
                    pending.clear();
                    recovery_replay = true;
                    // Bound replacement to one attempt until a frame is sent.
                    replaced_blocked_keyframe = true;
                } else {
                    replay.clear();
                }
                session.revoke_settled();
                still = DirectStillPresentation::default();
                dropped += 1;
                wait_for_idr = true;
                if replay.is_empty() && first_idr_sent && !resync_requested && rx.is_empty()
                    && !pending.iter().any(|packet| packet.is_idr)
                {
                    // Request a native keyframe without waiting for another delta.
                    resync_requested = session.request_resync(packet.generation, false);
                }
                continue;
            }
            replaced_blocked_keyframe = false;
            last_written = Some((packet.generation, packet.seq));
            if let (Some(_), Some(epoch)) = (retained_picture_offset, reader_epoch) {
                session.renew_settled(&packet, epoch);
            }
            if marker_offset.is_some() && !was_retaining {
                info!(generation = packet.generation, seq, "Retaining settled direct AVC picture");
            }
            if config.is_some() {
                last_sent_config = packet.codec_config;
            }
            socket.flush().await?;
            if let Some(mirror) = &session.mirror {
                mirror.maybe_report();
            }
            if resync_requested {
                if pending.len() + rx.len() <= MAX_BACKLOG
                    && session.sessions.allowed_generation(session.id) == Some(packet.generation)
                {
                    let (since, frames) =
                        healthy_delivery.get_or_insert_with(|| (Instant::now(), 0));
                    *frames += 1;
                    // A quiet socket by itself is no evidence of recovery.
                    if *frames >= VIDEO_QUEUE_CAPACITY && since.elapsed() >= RESYNC_REARM_DELAY {
                        resync_requested = false;
                        healthy_delivery = None;
                    }
                } else {
                    healthy_delivery = None;
                }
            }
            if !first_idr_sent && packet.is_idr {
                first_idr_sent = true;
                info!(
                    generation = packet.generation,
                    seq,
                    elapsed_ms = session.joined.elapsed().as_millis() as u64,
                    replayed,
                    "First IDR sent after opening video session"
                );
            }
        }

        Ok(())
    }

    /// Best-effort: a kernel that refuses the hint is not a reason to fail the
    /// connection, it just means latency behaves as it did before.
    pub(crate) fn set_send_buffer(socket: &TcpStream, bytes: libc::c_int) {
        let fd = socket.as_raw_fd();
        let rc = unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                &bytes as *const libc::c_int as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            warn!(
                "Could not set SO_SNDBUF: {}",
                std::io::Error::last_os_error()
            );
        }
    }

    /// Frame packets carry a 4-byte big-endian sequence number after the type
    /// byte. The tablet hands it to the decoder as the presentation timestamp
    /// and echoes it back once the frame is on screen, which is what makes
    /// end-to-end latency measurable on a single clock.
    #[cfg(test)]
    pub(crate) async fn write_frame(
        socket: &mut (impl AsyncWrite + Unpin),
        seq: u32,
        payload: &[u8],
        config: Option<&[u8]>,
        marker_offset: Option<usize>,
    ) -> Result<()> {
        Self::write_frame_parts(socket, seq, payload, config, marker_offset, None, None)
            .await
            .map(|_| ())
    }

    pub(crate) async fn write_preview_frame(
        socket: &mut (impl AsyncWrite + Unpin),
        payload: &[u8],
        config: Option<&[u8]>,
        marker_offset: Option<usize>,
        preview: PreviewWrite<'_>,
    ) -> Result<bool> {
        let seq = preview.timing.reserve_sequence();
        Self::write_frame_parts(socket, seq, payload, config, marker_offset,
            None, Some(FirstWrite::Preview(preview))).await
    }

    async fn write_frame_parts(
        socket: &mut (impl AsyncWrite + Unpin),
        seq: u32,
        payload: &[u8],
        config: Option<&[u8]>,
        marker_offset: Option<usize>,
        bytes_written: Option<&AtomicU64>,
        mut first_write: Option<FirstWrite<'_>>,
    ) -> Result<bool> {
        let (prefix, marker, suffix) = match marker_offset {
            Some(offset) => (&payload[..offset], KEEP_PICTURE_SEI, &payload[offset..]),
            None => (&[][..], &[][..], payload),
        };
        let mut frame_header = [0; FRAME_HEADER_BYTES];
        frame_header[..4].copy_from_slice(&((payload.len() + marker.len() + 5) as u32).to_be_bytes());
        frame_header[4] = PACKET_TYPE_FRAME;
        frame_header[5..].copy_from_slice(&seq.to_be_bytes());

        let mut config_header = [0; CONFIG_HEADER_BYTES];
        let config_prefix: &[u8] = if let Some(config) = config {
            config_header[..4].copy_from_slice(&((config.len() + 1) as u32).to_be_bytes());
            config_header[4] = PACKET_TYPE_CONFIG;
            &config_header
        } else {
            &[]
        };

        // A frame has at most six wire slices. Keep that list across
        // partial writes and readiness polls.
        let mut parts = [io::IoSlice::new(&[]); 6];
        let mut count = 0;
        for chunk in [config_prefix, config.unwrap_or_default(), &frame_header, prefix, marker, suffix] {
            if !chunk.is_empty() {
                parts[count] = io::IoSlice::new(chunk);
                count += 1;
            }
        }
        let mut wire = &mut parts[..count];
        while !wire.is_empty() {
            let mut first = first_write.take();
            let deadline = first.as_ref().and_then(|start| match start {
                FirstWrite::Video { expires_at, .. } => *expires_at,
                FirstWrite::Preview(preview) => Some(preview.expires_at),
            });
            let write_deadline = deadline.unwrap_or_else(|| tokio::time::Instant::now() + VIDEO_WRITE_STALL_TIMEOUT);
            let mut blocked = false;
            let write = std::future::poll_fn(|cx| {
                // Timeout polls the write first. Check again on each poll so
                // a socket that becomes writable after expiry commits nothing.
                if deadline.is_some_and(|at| tokio::time::Instant::now() >= at) {
                    return Poll::Ready(Ok(None));
                }
                // Recheck the cached keyframe after backpressure only while
                // the entire packet, including its config, is still unsent.
                if blocked {
                    if let Some(FirstWrite::Video { replace_if_blocked: Some(replace), .. }) = &mut first {
                        if tokio::time::Instant::now() < write_deadline && replace() {
                            return Poll::Ready(Ok(None));
                        }
                    }
                }
                let mut write = || {
                    let socket = std::pin::Pin::new(&mut *socket);
                    if socket.is_write_vectored() {
                        socket.poll_write_vectored(cx, wire)
                    } else {
                        socket.poll_write(cx, &wire[0])
                    }
                };
                let result = match &first {
                    Some(FirstWrite::Preview(preview)) => {
                        if !(preview.still_current)() {
                            return Poll::Ready(Ok(None));
                        }
                        preview.timing.poll_preview_write(seq, preview.encoded_at, preview.wire_bytes,
                            preview.refinement, preview.expires_at, write)
                    }
                    Some(FirstWrite::Video { expires_at, timing: Some(timing), encoded_at, .. }) => {
                        match timing {
                            VideoWriteTiming::Direct(tracker) =>
                                tracker.poll_direct_frame_write(seq, *encoded_at, *expires_at, write),
                            VideoWriteTiming::Mirror(tracker) =>
                                tracker.poll_video_frame_write(seq, *encoded_at, *expires_at, write),
                        }
                    }
                    _ => write().map(|result| result.map(Some)),
                };
                blocked = result.is_pending();
                result
            });
            // Ready sockets can finish a frame without constructing a timer.
            let mut write = std::pin::pin!(write);
            let written = match futures_util::poll!(write.as_mut()) {
                Poll::Ready(result) => result?,
                Poll::Pending => match tokio::time::timeout_at(write_deadline, write).await {
                    Ok(result) => result?,
                    Err(_) if deadline.is_some() => None,
                    Err(_) => return Err(io::Error::new(
                        io::ErrorKind::TimedOut, "video socket made no write progress",
                    ).into()),
                },
            };
            let Some(written) = written else { return Ok(false) };
            if written == 0 {
                return Err(io::Error::from(io::ErrorKind::WriteZero).into());
            }
            io::IoSlice::advance_slices(&mut wire, written);
            if let Some(bytes_written) = bytes_written {
                bytes_written.fetch_add(written as u64, Ordering::Relaxed);
            }
        }
        Ok(true)
    }

}

#[cfg(test)]
mod tests {
    use super::*;

    async fn socket_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, server) = tokio::join!(
            TcpStream::connect(listener.local_addr().unwrap()),
            listener.accept()
        );
        (client.unwrap(), server.unwrap().0)
    }

    fn first_packet(generation: u64) -> VideoPacket {
        VideoPacket {
            codec: Codec::H264,
            raw_revision: None,
            data: Bytes::from_static(b"idr"),
            generation,
            is_idr: true,
            seq: 0,
            encoded_at: Instant::now(),
            codec_config: Some(Bytes::from_static(b"config")),
        }
    }

    #[tokio::test]
    async fn staged_role_requires_a_fresh_complete_frame_from_its_authenticated_listener() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(2), async {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let port = listener.local_addr()?.port();
            let token = "a".repeat(64);
            let (packets, initial) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
            let (stop, shutdown) = watch::channel(false);
            let sessions = Arc::new(VideoSessions::default());
            let video = StreamServer::new(StreamConfig {
                video_port: port, token: Some(token.clone()), ..Default::default()
            }, sessions.clone(), Arc::new(AtomicBool::new(false)));
            let server = tokio::spawn(async move { video.run(initial, shutdown, Some(listener)).await });

            let denied = RoleVideoProbe::connect(port, &"b".repeat(64), packets.subscribe(), sessions.clone()).await?;
            assert!(denied.ready_after(Instant::now()).await.is_err());

            let probe = RoleVideoProbe::connect(port, &token, packets.subscribe(), sessions.clone()).await?;
            sessions.wait_for_viewer().await;
            let activated = Instant::now();
            let mut proof = std::pin::pin!(probe.ready_after(activated));
            let mut no_config = first_packet(sessions.generation());
            no_config.is_idr = false;
            no_config.codec_config = None;
            sessions.publish_replay_packet(&packets, no_config);
            assert!(futures_util::poll!(&mut proof).is_pending());

            let mut keyframe = first_packet(sessions.generation());
            keyframe.seq = 13;
            sessions.publish_first_vaapi_idr(&packets, keyframe);
            let ready = proof.await?;
            assert!(ready.proves(port));
            assert!(!ready.proves(port.wrapping_add(1)));
            sessions.close_generation();
            assert!(!ready.current());
            stop.send_replace(true);
            server.await??;
            Ok::<_, anyhow::Error>(())
        }).await?
    }

    #[tokio::test]
    async fn idle_and_mirror_output_do_not_enter_the_direct_ack_history() {
        let latency = LatencyTracker::new(0);
        let sessions = VideoSessions::with_latency(latency.clone());
        let (sender, listener) = broadcast::channel::<VideoPacket>(2);
        let _pending_authentication = listener.resubscribe();
        let idle = latency.video_sequence();
        latency.on_rendered(idle, -1, None, None);
        assert!(!latency.presented_directly_in(idle, idle));

        let (mirror, reader) = sessions.join(&listener, Viewer::Mirror);
        let mirrored = latency.video_sequence();
        assert_eq!(mirrored, idle.wrapping_add(1));
        let mut packet = first_packet(0);
        packet.seq = mirrored;
        assert!(sender.send(packet).is_ok());
        drop(sender);

        let mut wire = Vec::new();
        StreamServer::send_video(&mut wire, reader, &mirror).await.unwrap();
        assert_eq!(&wire[wire.len() - 3..], b"idr");
        latency.on_rendered(mirrored, -1, None, None);
        assert!(!latency.presented_directly_in(mirrored, mirrored));
    }

    #[tokio::test]
    async fn a_written_direct_frame_can_be_acknowledged_after_video_disconnect() {
        let latency = LatencyTracker::new(0);
        let sessions = VideoSessions::with_latency(latency.clone());
        let (sender, listener) = broadcast::channel(2);
        let mut packet = first_packet(0);
        // The first IDR can leave the encoder just before authentication
        // registers the reader. The video write makes it eligible for an ACK.
        let seq = latency.video_sequence();
        packet.seq = seq;
        let (session, reader) = sessions.join(&listener, Viewer::Tablet);
        assert!(sender.send(packet).is_ok());
        drop(sender);

        let mut wire = Vec::new();
        StreamServer::send_video(&mut wire, reader, &session).await.unwrap();
        assert_eq!(&wire[wire.len() - 3..], b"idr");
        drop(session);

        latency.on_rendered(seq, -1, None, None);
        assert!(latency.presented_directly_in(seq, seq));
    }

    #[tokio::test(start_paused = true)]
    async fn idle_encoder_parks_only_after_the_last_reader_and_a_fresh_grace_period() {
        let sessions = VideoSessions::default();
        let (sender, listener) = broadcast::channel(2);
        let grace = Duration::from_secs(8);
        let (tablet, _) = sessions.join(&listener, Viewer::Tablet);
        let (mirror, _) = sessions.join(&listener, Viewer::Mirror);
        sessions.publish_first_vaapi_idr(&sender, first_packet(0));

        drop(tablet);
        assert!(tokio::time::timeout(grace, sessions.wait_for_idle(grace)).await.is_err());
        drop(mirror);
        sessions.wait_for_idle(grace).await;

        let (returning, replay) = sessions.join(&listener, Viewer::Mirror);
        assert_eq!(replay.replay.len(), 1);
        assert!(!sessions.park_idle_encoder(grace, || panic!("a viewer rejoined")).unwrap());
        drop(returning);
        assert!(!sessions.park_idle_encoder(grace, || panic!("grace restarted")).unwrap());
        sessions.wait_for_idle(grace).await;

        assert!(sessions.park_idle_encoder(grace, || Ok(())).unwrap());
        assert_eq!(sessions.generation(), 1);
        assert!(!sessions.park_idle_encoder(grace, || panic!("already parked")).unwrap());
        let (next, mut reader) = sessions.join(&listener, Viewer::Tablet);
        sessions.wait_for_viewer().await;
        assert!(reader.replay.is_empty());
        sessions.publish_first_vaapi_idr(&sender, first_packet(sessions.generation()));
        let first = reader.live.recv().await.unwrap();
        assert!(first.is_idr && first.codec_config.is_some());
        assert_eq!(sessions.allowed_generation(next.id), Some(first.generation));
    }

    #[tokio::test(start_paused = true)]
    async fn idle_encoder_retries_after_fifo_rotation_fails() {
        let sessions = VideoSessions::default();
        let (sender, listener) = broadcast::channel(2);
        let grace = Duration::from_secs(8);
        let (viewer, _) = sessions.join(&listener, Viewer::Tablet);
        sessions.publish_first_vaapi_idr(&sender, first_packet(0));
        drop(viewer);

        sessions.wait_for_idle(grace).await;
        assert!(sessions.park_idle_encoder(grace, || anyhow::bail!("fixture FIFO error")).is_err());
        assert_eq!(sessions.generation(), 0);
        assert_eq!(sessions.state.lock().unwrap().gop.packets.len(), 1);
        assert!(!sessions.park_idle_encoder(grace, || panic!("retry must observe the grace period")).unwrap());

        let failed_at = tokio::time::Instant::now();
        tokio::time::timeout(grace + Duration::from_secs(1), sessions.wait_for_idle(grace)).await
            .expect("idle parking must retry after a transient FIFO error");
        assert_eq!(failed_at.elapsed(), grace);
        assert!(sessions.park_idle_encoder(grace, || Ok(())).unwrap());
        assert_eq!(sessions.generation(), 1);
        assert!(sessions.state.lock().unwrap().gop.packets.is_empty());
    }

    #[tokio::test]
    async fn sole_tablet_holds_only_a_mature_presented_revision_and_resets_after_a_skip() {
        check_direct_still(Codec::H264).await;
        check_direct_still(Codec::Hevc).await;
    }

    #[cfg(feature = "inproc-encoder")]
    #[tokio::test]
    async fn native_capture_encodes_fewer_confirmed_still_repeats() -> Result<()> {
        use std::{io::Write, os::unix::ffi::OsStrExt};
        use tokio::{net::unix::pipe::OpenOptions, time::timeout};

        let temp = tempfile::tempdir()?;
        let path = temp.path().join("still.fifo");
        let fifo = std::ffi::CString::new(path.as_os_str().as_bytes())?;
        // The private directory owns the FIFO for this test.
        if unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) } < 0 {
            return Err(io::Error::last_os_error().into());
        }
        let mut input = OpenOptions::new().read_write(true).open_sender(&path)?;
        let full = |luma| {
            let mut record = vec![128; 1 + 32 * 32 * 3 / 2];
            record[0] = 0;
            record[1..=32 * 32].fill(luma);
            record
        };
        let (output, mut packets) = broadcast::channel(8);
        let sessions = Arc::new(VideoSessions::default());
        let worker_sessions = sessions.clone();
        let requested = Arc::new(AtomicBool::new(false));
        let worker_requested = requested.clone();
        let (stop, wake) = crate::encoder::EncoderStop::channel();
        let signal = stop.keyframe_signal().context("missing encoder wake socket")?;
        let worker = tokio::task::spawn_blocking(move || {
            crate::encoder::run(path.to_str().context("test FIFO path")?, "libx264",
                32, 32, 30, 4_000, 16, false, output, &worker_sessions, 0,
                worker_requested, wake, LatencyTracker::new(0), true)
        });
        let packet_timeout = Duration::from_secs(2);
        input.write_all(&full(40)).await?;
        let first = timeout(packet_timeout, packets.recv()).await??;
        assert_eq!(first.raw_revision, Some(1), "native tagged pictures must have a content revision");
        let settled = sessions.state.lock().unwrap().settled.clone();
        settled.send_replace(SettledPicture::new(0, 1));

        input.write_all(&[1, 1, 1, 1]).await?;
        assert!(timeout(Duration::from_millis(100), packets.recv()).await.is_err(),
            "a confirmed picture must skip early repeat records");

        requested.store(true, Ordering::Relaxed);
        (&*signal).write_all(&[1])?;
        let keyframe = timeout(packet_timeout, packets.recv()).await??;
        assert!(keyframe.is_idr && keyframe.codec_config.is_some());
        assert_eq!(keyframe.raw_revision, Some(1));

        // The stream keeps publishing at a low rate so the viewer receives a heartbeat.
        tokio::time::sleep(Duration::from_secs(1)).await;
        input.write_all(&[1]).await?;
        let still = timeout(packet_timeout, packets.recv()).await??;
        assert_eq!(still.raw_revision, Some(1));

        input.write_all(&full(210)).await?;
        let changed = timeout(packet_timeout, packets.recv()).await??;
        assert_eq!(changed.raw_revision, Some(2));
        assert!(settled.borrow().is_none(), "new pixels must revoke the settled interval");

        // A stale generation, a stale picture, and an expired lease cannot hold repeats.
        for lease in [
            SettledPicture::new(1, 2).unwrap(),
            SettledPicture::new(0, 1).unwrap(),
            SettledPicture { generation: 0, revision: 2, expires_ms: 0 },
        ] {
            settled.send_replace(Some(lease));
            input.write_all(&[1]).await?;
            assert_eq!(timeout(packet_timeout, packets.recv()).await??.raw_revision, Some(2));
        }

        drop(stop);
        timeout(packet_timeout, worker).await???;
        Ok(())
    }

    async fn check_direct_still(codec: Codec) {
        let packet = |latency: &LatencyTracker, revision: Option<u64>, is_idr: bool| {
            let encoded_at = Instant::now();
            VideoPacket {
                codec,
                raw_revision: revision,
                data: Bytes::from_static(if is_idr { b"spsppsidr" } else { b"delta" }),
                generation: 0,
                is_idr,
                seq: latency.on_encoded(encoded_at),
                encoded_at,
                codec_config: is_idr.then(|| Bytes::from_static(b"spspps")),
            }
        };

        async fn read_frame(
            wire: &mut tokio::io::DuplexStream,
            packet: &VideoPacket,
            marked: bool,
        ) {
            let mut size = wire.read_u32().await.unwrap() as usize;
            let mut kind = wire.read_u8().await.unwrap();
            if kind == PACKET_TYPE_CONFIG {
                let mut config = vec![0; size - 1];
                wire.read_exact(&mut config).await.unwrap();
                assert_eq!(Some(config.as_slice()), packet.codec_config.as_deref());
                size = wire.read_u32().await.unwrap() as usize;
                kind = wire.read_u8().await.unwrap();
            }
            assert_eq!(kind, PACKET_TYPE_FRAME);
            assert_eq!(wire.read_u32().await.unwrap(), packet.seq);
            let mut bytes = vec![0; size - 5];
            wire.read_exact(&mut bytes).await.unwrap();
            let mut expected = packet.data.to_vec();
            if marked {
                let offset = packet.codec_config.as_ref().map_or(0, Bytes::len);
                expected.splice(offset..offset, KEEP_PICTURE_SEI.iter().copied());
            }
            assert_eq!(bytes, expected);
        }

        let latency = LatencyTracker::new(0);
        let sessions = VideoSessions::with_latency(latency.clone());
        let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        let (session, reader) = sessions.join(&rx, Viewer::Tablet);
        let mut settled = sessions.settled_pictures();
        let (mut wire, mut writer) = tokio::io::duplex(16);
        let send = StreamServer::send_video(&mut writer, reader, &session);
        let check = async {
            for index in 0..STILL_SETTLED_FRAMES {
                let output = packet(&latency, Some(1), index == 0);
                assert!(tx.send(output.clone()).is_ok());
                read_frame(&mut wire, &output, false).await;
                if index + 1 == STILL_SETTLED_FRAMES {
                    latency.on_decoded(output.seq);
                } else {
                    latency.on_rendered(output.seq, -1, None, None);
                }
            }
            let unconfirmed = packet(&latency, Some(1), true);
            sessions.publish_replay_packet(&tx, unconfirmed.clone());
            read_frame(&mut wire, &unconfirmed, false).await;
            assert!(settled.borrow().is_none(), "decode alone does not grant quiet capture");
            latency.on_rendered(unconfirmed.seq, -1, None, None);

            // The shown picture already has a validated reference chain. The
            // next predicted packet must start the hold without awaiting IDR.
            for is_idr in [false, true] {
                let held = packet(&latency, Some(1), is_idr);
                sessions.publish_replay_packet(&tx, held.clone());
                read_frame(&mut wire, &held, codec == Codec::H264).await;
                {
                    settled.changed().await.unwrap();
                    assert_eq!(settled.borrow_and_update().as_ref().map(|still| still.revision), Some(1));
                }
            }

            // Catch up at a newer IDR without keeping a pre-skip picture.
            for _ in 0..MAX_BACKLOG {
                assert!(tx.send(packet(&latency, Some(1), false)).is_ok());
            }
            let catchup = packet(&latency, Some(1), true);
            assert!(tx.send(catchup.clone()).is_ok());
            read_frame(&mut wire, &catchup, false).await;
            assert!(settled.borrow().is_none(), "skipping the reference chain must end quiet capture");
            for revision in [None, Some(2)] {
                let fresh = packet(&latency, revision, false);
                assert!(tx.send(fresh.clone()).is_ok());
                read_frame(&mut wire, &fresh, false).await;
            }
            drop(tx);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(send, check)
        }).await.unwrap();
        result.unwrap();
    }

    #[test]
    fn late_reader_restores_normal_cadence_with_or_without_replay() {
        for overflow in [false, true] {
            let sessions = VideoSessions::default();
            let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
            let (tablet, _reader) = sessions.join(&rx, Viewer::Tablet);
            let settled = sessions.settled_pictures();
            let mut picture = first_packet(0);
            picture.raw_revision = Some(3);
            sessions.publish_first_vaapi_idr(&tx, picture.clone());
            tablet.renew_settled(&picture, tablet.sole_reader_epoch(&picture).unwrap());
            assert!(settled.borrow().is_some());

            if overflow {
                let delta = VideoPacket {
                    is_idr: false, codec_config: None, data: Bytes::from(vec![0; JOIN_REPLAY_BYTES + 1]),
                    ..picture
                };
                sessions.publish_replay_packet(&tx, delta);
                assert!(settled.borrow().is_none(), "cache eviction must wake capture before a reader joins");
            }
            let (_late, reader) = sessions.join(&rx, Viewer::Mirror);
            assert!(settled.borrow().is_none());
            assert_eq!(reader.replay.front().is_some_and(|frame| frame.is_idr && frame.raw_revision == Some(3)), !overflow);
            assert!(!sessions.restart_if_alone(|| panic!("a new mirror must not restart the encoder")).unwrap());
            assert_eq!(sessions.generation(), 0);
        }
    }

    #[test]
    fn sole_reader_rejects_frames_that_could_have_reached_a_previous_peer() {
        let sessions = VideoSessions::default();
        let (_tx, rx) = broadcast::channel(8);
        let (tablet, _) = sessions.join(&rx, Viewer::Tablet);
        let mut frame = first_packet(0);
        frame.raw_revision = Some(1);
        let original_epoch = tablet.sole_reader_epoch(&frame).expect("only the tablet has joined");

        let (mirror, _) = sessions.join(&rx, Viewer::Mirror);
        assert_eq!(tablet.sole_reader_epoch(&frame), None);
        drop(mirror);
        assert_eq!(tablet.sole_reader_epoch(&frame), None);
        frame.encoded_at = Instant::now();
        let current_epoch = tablet.sole_reader_epoch(&frame).expect("the tablet is alone again");
        assert_ne!(original_epoch, current_epoch);

        drop(tablet);
        let (legacy, _) = sessions.join(&rx, Viewer::Legacy);
        frame.encoded_at = Instant::now();
        assert_eq!(legacy.sole_reader_epoch(&frame), None);
    }

    #[test]
    fn a_still_picture_never_continues_across_a_stream_reset() {
        let latency = LatencyTracker::new(0);
        for (generation, epoch, revision, config_or_resync) in [
            (1, Some(0), Some(1), false),
            (0, Some(1), Some(1), false),
            (0, Some(0), Some(2), false),
            (0, None, Some(1), false),
            (0, Some(0), None, false),
            (0, Some(0), Some(1), true),
        ] {
            let mut state = DirectStillPresentation {
                source: Some((0, 0, 1)),
                retaining: true,
                ..DirectStillPresentation::default()
            };
            let mut packet = first_packet(generation);
            packet.raw_revision = revision;
            packet.data = Bytes::from_static(b"configidr");
            assert_eq!(state.marker_offset(&packet, epoch, config_or_resync, &latency), None);
            assert!(!state.retaining);
        }
    }

    #[test]
    fn the_first_keyframe_for_a_new_scene_is_always_presented() {
        let latency = LatencyTracker::new(0);
        let mut state = DirectStillPresentation::default();
        let mut packet = first_packet(0);
        packet.raw_revision = Some(2);
        packet.is_idr = false;
        for _ in 0..STILL_SETTLED_FRAMES {
            packet.seq = latency.on_encoded(Instant::now());
            assert_eq!(state.marker_offset(&packet, Some(0), false, &latency), None);
            latency.on_rendered(packet.seq, -1, None, None);
        }
        packet.seq = latency.on_encoded(Instant::now());
        packet.is_idr = true;
        packet.data = Bytes::from_static(b"configidr");
        assert_eq!(state.marker_offset(&packet, Some(0), false, &latency), None);
        assert!(state.has_keyframe);
        assert!(!state.retaining);
    }

    #[test]
    fn vaapi_rechecks_live_readers_and_invalidates_stale_packets_once() {
        let sessions = VideoSessions::default();
        let (tx, rx) = broadcast::channel(8);
        let (first, mut first_rx) = sessions.join(&rx, Viewer::Tablet);
        assert!(!sessions.restart_if_alone(|| unreachable!()).unwrap());
        sessions.publish_first_vaapi_idr(&tx, first_packet(0));
        assert_eq!(first_rx.live.try_recv().unwrap().generation, 0);
        drop(first);

        let (joiner, _) = sessions.join(&rx, Viewer::Tablet);
        assert_eq!(sessions.allowed_generation(joiner.id), None);
        let (other, _) = sessions.join(&rx, Viewer::Tablet);
        assert_eq!(sessions.allowed_generation(other.id), Some(0));
        assert!(!sessions.restart_if_alone(|| unreachable!()).unwrap());
        assert_eq!(sessions.allowed_generation(joiner.id), Some(0));

        drop(joiner);
        assert_eq!(sessions.allowed_generation(other.id), None);
        assert!(!sessions.begin_idr(other.id, 0));
        assert!(sessions.restart_if_alone(|| Ok(())).unwrap());
        assert_eq!(sessions.allowed_generation(other.id), Some(1));
        assert!(!sessions.restart_if_alone(|| unreachable!()).unwrap());
    }

    #[tokio::test]
    async fn warm_sole_waiter_replays_when_the_second_reader_prevents_restart() {
        tokio::time::timeout(Duration::from_secs(3), async {
            let sessions = Arc::new(VideoSessions::default());
            let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
            sessions.publish_first_vaapi_idr(&tx, first_packet(0));
            let token = "a".repeat(64);
            let config = StreamConfig { token: Some(token.clone()), ..Default::default() };

            let (mut first, server) = socket_pair().await;
            first.write_all(token.as_bytes()).await.unwrap();
            let first_task = tokio::spawn(StreamServer::handle_client(
                server, rx.resubscribe(), sessions.clone(), config.clone(), Arc::default(),
            ));
            sessions.restart_requested().await;

            let (mut second, server) = socket_pair().await;
            second.write_all(token.as_bytes()).await.unwrap();
            let second_task = tokio::spawn(StreamServer::handle_client(
                server, rx.resubscribe(), sessions.clone(), config, Arc::default(),
            ));
            let entry = b"\0\0\0\x07\0config\0\0\0\x08\x01\0\0\0\0idr";
            let mut first_wire = [0; 23];
            second.read_exact(&mut first_wire).await.unwrap();
            assert_eq!(&first_wire, entry);

            let mut delta = first_packet(0);
            delta.seq = 1;
            delta.is_idr = false;
            delta.codec_config = None;
            delta.data = Bytes::from_static(b"p");
            sessions.publish_replay_packet(&tx, delta.clone());
            let mut next = [0; 10];
            second.read_exact(&mut next).await.unwrap();
            assert_eq!(&next, b"\0\0\0\x06\x01\0\0\0\x01p");
            assert!(matches!(first.try_read(&mut next), Err(error) if error.kind() == io::ErrorKind::WouldBlock));

            assert!(!sessions.restart_if_alone(|| panic!("a second reader still owns the generation")).unwrap());
            assert_eq!(sessions.generation(), 0);
            tokio::time::timeout(Duration::from_secs(1), first.read_exact(&mut first_wire)).await
                .expect("the first reader should receive cached config and IDR without another encoder packet")
                .unwrap();
            assert_eq!(&first_wire, entry);
            first.read_exact(&mut next).await.unwrap();
            assert_eq!(&next, b"\0\0\0\x06\x01\0\0\0\x01p");

            delta.seq = 2;
            sessions.publish_replay_packet(&tx, delta);
            for client in [&mut first, &mut second] {
                client.read_exact(&mut next).await.unwrap();
                assert_eq!(&next, b"\0\0\0\x06\x01\0\0\0\x02p");
            }
            drop(tx);
            first_task.await.unwrap().unwrap();
            second_task.await.unwrap().unwrap();
            assert_eq!(first.read(&mut next).await.unwrap(), 0);
            assert_eq!(second.read(&mut next).await.unwrap(), 0);
        }).await.unwrap();
    }

    #[tokio::test]
    async fn warm_sole_waiter_replays_when_fifo_rotation_fails() {
        tokio::time::timeout(Duration::from_secs(3), async {
            let sessions = Arc::new(VideoSessions::default());
            let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
            sessions.publish_first_vaapi_idr(&tx, first_packet(0));
            let token = "a".repeat(64);
            let config = StreamConfig { token: Some(token.clone()), ..Default::default() };
            let (mut client, server) = socket_pair().await;
            client.write_all(token.as_bytes()).await.unwrap();
            let task = tokio::spawn(StreamServer::handle_client(
                server, rx, sessions.clone(), config, Arc::default(),
            ));

            sessions.restart_requested().await;
            assert!(sessions.restart_if_alone(|| anyhow::bail!("fixture FIFO error")).is_err());
            assert_eq!(sessions.generation(), 0);
            let mut wire = [0; 23];
            tokio::time::timeout(Duration::from_secs(1), client.read_exact(&mut wire)).await
                .expect("failed FIFO rotation must release the cached startup keyframe").unwrap();
            assert_eq!(&wire, b"\0\0\0\x07\0config\0\0\0\x08\x01\0\0\0\0idr");
            assert!(!sessions.restart_if_alone(|| panic!("startup fallback rearmed the restart")).unwrap());
            drop(tx);
            task.await.unwrap().unwrap();
        }).await.unwrap();
    }

    #[cfg(feature = "inproc-encoder")]
    #[tokio::test]
    async fn native_encoder_replays_configured_gop_to_a_late_mirror() -> Result<()> {
        if !crate::preview::x264_available().await {
            return Ok(());
        }
        use std::io::Write;

        let mut input = tempfile::NamedTempFile::new()?;
        input.write_all(&[0])?;
        input.write_all(&vec![128; 64 * 64 * 3 / 2])?;
        input.write_all(&[1])?;
        let sessions = Arc::new(VideoSessions::default());
        let (tx, mut encoded) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        let (direct, _direct_reader) = sessions.join(&encoded, Viewer::Tablet);
        let (stop, wake) = crate::encoder::EncoderStop::channel();
        let writer = tx.clone();
        let worker_sessions = sessions.clone();
        let worker = tokio::task::spawn_blocking(move || {
            crate::encoder::run(
                input.path().to_str().unwrap(), "libx264", 64, 64, 30, 4_000, 16, false, writer,
                &worker_sessions, 0, Arc::new(AtomicBool::new(false)), wake, LatencyTracker::new(0), true,
            )
        });
        tokio::time::timeout(Duration::from_secs(3), worker).await???;
        drop(stop);

        let start = encoded.try_recv()?;
        let delta = encoded.try_recv()?;
        assert!(start.is_idr && start.codec_config.is_some() && !delta.is_idr);
        let (_mirror, mut reader) = sessions.join(&encoded, Viewer::Mirror);
        assert_eq!(reader.replay.len(), 2, "native mirror should start without another picture");
        assert_eq!(reader.replay[0].codec_config, start.codec_config);
        assert_eq!(reader.replay[0].data, start.data);
        assert_eq!(reader.replay[1].data, delta.data);
        assert!(matches!(reader.live.try_recv(), Err(broadcast::error::TryRecvError::Empty)));

        let replay = direct.replay_from_newer_keyframe(&mut reader.live, 0, start.seq.wrapping_sub(1)).unwrap();
        assert_eq!(replay[0].seq, start.seq);
        assert_eq!(replay[1].seq, delta.seq);

        let live_seq = delta.seq.wrapping_add(1);
        sessions.publish_replay_packet(&tx, VideoPacket { seq: live_seq, ..delta });
        assert_eq!(reader.live.try_recv()?.seq, live_seq);

        sessions.close_generation();
        let (_next, after_restart) = sessions.join(&encoded, Viewer::Mirror);
        assert!(after_restart.replay.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn joining_viewer_gets_one_complete_gop_then_live_frames() {
        let sessions = VideoSessions::default();
        let (tx, rx) = broadcast::channel(8);
        let (_source, _) = sessions.join(&rx, Viewer::Tablet);
        let first = first_packet(0);
        sessions.publish_first_vaapi_idr(&tx, first.clone());
        let delta = |seq| VideoPacket {
            codec: Codec::H264,
            raw_revision: None,
            data: Bytes::from_static(b"p"),
            is_idr: false,
            generation: 0,
            encoded_at: Instant::now(),
            codec_config: None,
            seq,
        };
        sessions.publish_replay_packet(&tx, delta(1));
        let (observer, reader) = sessions.join(&rx, Viewer::Tablet);
        sessions.publish_replay_packet(&tx, delta(2));
        assert!(!sessions.restart_if_alone(|| unreachable!()).unwrap());

        drop(tx);

        let mut wire = Vec::new();
        StreamServer::send_video(&mut wire, reader, &observer).await.unwrap();
        assert!(wire.starts_with(
            b"\0\0\0\x07\0config\0\0\0\x08\x01\0\0\0\0idr\0\0\0\x06\x01\0\0\0\x01p\0\0\0\x06\x01\0\0\0\x02p"
        ));
        sessions.close_generation();
        let (_new_generation, cleared) = sessions.join(&rx, Viewer::Tablet);
        assert!(cleared.replay.is_empty());

        let oversized = VideoPacket {
            data: Bytes::from(vec![0; JOIN_REPLAY_BYTES]),
            ..delta(3)
        };
        let mut cache = JoinReplay::default();
        cache.push(&first);
        cache.push(&oversized);
        cache.push(&delta(4));
        assert!(cache.packets.is_empty());
        cache.push(&first);
        assert_eq!(cache.packets.len(), 1);
    }

    #[tokio::test]
    async fn half_closed_reader_remains_active_until_disconnect() {
        use tokio::time::{sleep, timeout, Duration};

        let sessions = Arc::new(VideoSessions::default());
        let (tx, rx) = broadcast::channel(8);
        let (mut client, server) = socket_pair().await;
        let idr = Arc::new(AtomicBool::new(false));
        let token = "a".repeat(64);
        client.write_all(token.as_bytes()).await.unwrap();
        client.shutdown().await.unwrap();
        let task = tokio::spawn(StreamServer::handle_client(
            server,
            rx,
            sessions.clone(),
            StreamConfig { token: Some(token), ..Default::default() },
            idr.clone(),
        ));

        timeout(Duration::from_secs(3), async {
            while !idr.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
            sessions.publish_first_vaapi_idr(&tx, first_packet(0));
            let mut video = [0; 23];
            client.read_exact(&mut video).await.unwrap();
            assert_eq!(&video, b"\0\0\0\x07\0config\0\0\0\x08\x01\0\0\0\0idr");
        })
        .await
        .unwrap();

        let (waiter, _) = sessions.join(&tx.subscribe(), Viewer::Tablet);
        assert!(!sessions.restart_if_alone(|| unreachable!()).unwrap());
        assert_eq!(sessions.allowed_generation(waiter.id), Some(0));

        drop(client);
        timeout(Duration::from_secs(3), async {
            while !task.is_finished() {
                let mut frame = first_packet(0);
                frame.is_idr = false;
                frame.codec_config = None;
                let _ = tx.send(frame);
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert!(task.await.unwrap().is_err());
        assert!(sessions.restart_if_alone(|| Ok(())).unwrap());
    }

    #[tokio::test]
    async fn tcp_reset_retires_authenticated_reader_without_waiting_for_video() {
        use tokio::time::{timeout, Duration};

        let sessions = Arc::new(VideoSessions::default());
        let (_tx, rx) = broadcast::channel(8);
        let (mut client, server) = socket_pair().await;
        let idr = Arc::new(AtomicBool::new(false));
        let token = "a".repeat(64);
        client.write_all(token.as_bytes()).await.unwrap();
        let task = tokio::spawn(StreamServer::handle_client(
            server,
            rx,
            sessions.clone(),
            StreamConfig { token: Some(token), ..Default::default() },
            idr.clone(),
        ));
        timeout(Duration::from_secs(3), async {
            while !idr.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(sessions.state.lock().unwrap().peers.len(), 1);

        client.set_zero_linger().unwrap();
        drop(client);
        let error = timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::ConnectionReset
        );
        assert!(sessions.state.lock().unwrap().peers.is_empty());
    }

    fn with_read_probe(socket: TcpStream) -> (TcpStream, TcpStream) {
        let socket = socket.into_std().unwrap();
        let probe = TcpStream::from_std(socket.try_clone().unwrap()).unwrap();
        (TcpStream::from_std(socket).unwrap(), probe)
    }

    async fn wait_for_fin(probe: TcpStream) {
        // Verify the real TCP event before advancing simulated time.
        let received = tokio::time::timeout(Duration::from_secs(3), probe.peek(&mut [0]))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received, 0);
    }

    #[tokio::test]
    async fn idle_fin_retires_an_admitted_reader_without_an_encoded_frame() {
        let sessions = Arc::new(VideoSessions::default());
        let (_tx, rx) = broadcast::channel(8);
        let (mut client, server) = socket_pair().await;
        let (server, probe) = with_read_probe(server);
        let idr = Arc::new(AtomicBool::new(false));
        let token = "a".repeat(64);
        client.write_all(token.as_bytes()).await.unwrap();

        let task = tokio::spawn(StreamServer::handle_client(
            server,
            rx,
            sessions.clone(),
            StreamConfig { token: Some(token), ..Default::default() },
            idr.clone(),
        ));
        tokio::time::timeout(Duration::from_secs(3), async {
            while !idr.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        drop(client);
        wait_for_fin(probe).await;

        // The helper and the probe have separate I/O registrations. Give the
        // helper time on the real I/O driver between virtual-clock advances.
        for _ in 0..2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            tokio::time::pause();
            tokio::time::advance(HALF_CLOSED_STARTUP_GRACE + Duration::from_secs(1)).await;
            tokio::time::resume();
            if task.is_finished() {
                break;
            }
        }
        let error = tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("an idle peer FIN should not leave a permanent admitted reader")
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::TimedOut,
        );
        assert!(sessions.state.lock().unwrap().peers.is_empty());
    }

    #[tokio::test]
    async fn a_half_closed_reader_keeps_receiving_across_the_idle_deadline() {
        let sessions = Arc::new(VideoSessions::default());
        let (tx, rx) = broadcast::channel(8);
        let (mut client, server) = socket_pair().await;
        let (server, probe) = with_read_probe(server);
        let idr = Arc::new(AtomicBool::new(false));
        let token = "a".repeat(64);
        client.write_all(token.as_bytes()).await.unwrap();
        let task = tokio::spawn(StreamServer::handle_client(
            server,
            rx,
            sessions.clone(),
            StreamConfig { token: Some(token), ..Default::default() },
            idr.clone(),
        ));
        tokio::time::timeout(Duration::from_secs(3), async {
            while !idr.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }).await.unwrap();
        sessions.publish_first_vaapi_idr(&tx, first_packet(0));
        let mut first = [0; 23];
        client.read_exact(&mut first).await.unwrap();
        client.shutdown().await.unwrap();
        wait_for_fin(probe).await;
        tokio::time::pause();

        tokio::time::sleep(HALF_CLOSED_IDLE_GRACE / 2).await;
        let mut next = first_packet(0);
        next.encoded_at = tokio::time::Instant::now().into_std();
        next.is_idr = false;
        next.codec_config = None;
        assert!(tx.send(next).is_ok());
        let mut frame = [0; 12];
        client.read_exact(&mut frame).await.unwrap();
        assert_eq!(&frame[9..], b"idr");

        tokio::time::sleep(HALF_CLOSED_IDLE_GRACE).await;
        assert!(!task.is_finished(), "write progress extended the first grace period");
        let error = tokio::time::timeout(HALF_CLOSED_IDLE_GRACE * 2, task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.downcast_ref::<io::Error>().unwrap().kind(), io::ErrorKind::TimedOut);
        assert!(sessions.state.lock().unwrap().peers.is_empty());
    }

    #[tokio::test]
    async fn socket_that_stops_reading_is_released_after_a_partial_frame() {
        use tokio::time::{timeout, Duration};

        let sessions = Arc::new(VideoSessions::default());
        let (tx, rx) = broadcast::channel(8);
        let (mut client, server) = socket_pair().await;
        let idr = Arc::new(AtomicBool::new(false));
        let token = "a".repeat(64);
        client.write_all(token.as_bytes()).await.unwrap();
        let mut task = tokio::spawn(StreamServer::handle_client(
            server,
            rx,
            sessions.clone(),
            StreamConfig { token: Some(token), ..Default::default() },
            idr.clone(),
        ));
        timeout(Duration::from_secs(2), async {
            while !idr.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut packet = first_packet(0);
        packet.data = Bytes::from(vec![1; 4 * 1024 * 1024]);
        let frame_size = packet.data.len() as u32 + 5;
        assert!(tx.send(packet).is_ok());

        timeout(Duration::from_secs(2), async {
            let mut config = [0; 11];
            client.read_exact(&mut config).await.unwrap();
            assert_eq!(&config, b"\0\0\0\x07\0config");
            assert_eq!(client.read_u32().await.unwrap(), frame_size);
        })
        .await
        .unwrap();
        assert_eq!(sessions.state.lock().unwrap().peers.len(), 1);

        let outcome = timeout(Duration::from_secs(5), &mut task).await;
        if outcome.is_err() {
            task.abort();
        }
        let error = outcome
            .expect("an unwritable video socket held its session open")
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::TimedOut
        );
        assert!(sessions.state.lock().unwrap().peers.is_empty());
        let mut partial = Vec::new();
        let error = timeout(Duration::from_secs(2), client.read_to_end(&mut partial))
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
        assert!(partial.len() < frame_size as usize);
    }

    #[tokio::test]
    async fn slow_frame_survives_as_long_as_writes_make_progress() {
        use tokio::time::{sleep, timeout, Duration};

        let (mut reader, mut writer) = tokio::io::duplex(8);
        let drain = async {
            let mut frame = [0; 23];
            sleep(Duration::from_secs(2)).await;
            reader.read_exact(&mut frame[..8]).await.unwrap();
            sleep(Duration::from_secs(2)).await;
            reader.read_exact(&mut frame[8..]).await.unwrap();
            assert_eq!(&frame, b"\0\0\0\x07\0config\0\0\0\x08\x01\0\0\0\x0aidr");
        };
        let (result, ()) = timeout(Duration::from_secs(7), async {
            tokio::join!(
                StreamServer::write_frame(&mut writer, 10, b"idr", Some(b"config"), None),
                drain
            )
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test]
    async fn bad_video_token_cannot_trigger_restart() {
        let sessions = Arc::new(VideoSessions::default());
        let (tx, rx) = broadcast::channel(8);
        sessions.publish_first_vaapi_idr(&tx, first_packet(0));
        let (mut client, server) = socket_pair().await;
        client.write_all(&[b'a'; 64]).await.unwrap();
        let idr = Arc::new(AtomicBool::new(false));
        StreamServer::handle_client(
            server, rx, sessions.clone(),
            StreamConfig { token: Some("b".repeat(64)), ..Default::default() },
            idr.clone(),
        )
            .await
            .unwrap();
        assert!(!idr.load(Ordering::SeqCst));
        assert!(!sessions.restart_if_alone(|| unreachable!()).unwrap());
        assert!(sessions.state.lock().unwrap().peers.is_empty());
    }

    #[tokio::test]
    async fn sole_mirror_measures_live_video_after_starting_from_a_cached_keyframe() {
        let _samples = crate::latency::enable_latency_sample_tracing();
        let sessions = Arc::new(VideoSessions::default());
        let (tx, rx) = broadcast::channel(8);
        let mut cached = first_packet(0);
        cached.encoded_at = Instant::now() - Duration::from_secs(2);
        sessions.publish_first_vaapi_idr(&tx, cached);
        let (mut client, server) = socket_pair().await;
        let mirrors = MirrorViewers::new(["test".to_owned()].into_iter(), 1).unwrap();
        let viewer = mirrors.iter().next().unwrap().1;
        let latency = viewer.latency.clone();
        let earlier_preview = viewer.latency.begin_mirror_video();
        assert_eq!(earlier_preview.frame_sequence(Some(Instant::now())), 0);
        let token = &viewer.token;
        let request_idr = Arc::new(AtomicBool::new(false));
        client.write_all(token.as_bytes()).await.unwrap();
        let task = tokio::spawn(StreamServer::handle_client(
            server, rx, sessions.clone(),
            StreamConfig {
                token: Some("a".repeat(64)),
                mirrors,
                ..Default::default()
            },
            request_idr.clone(),
        ));
        let mut frame = [0; 23];
        tokio::time::timeout(Duration::from_secs(3), client.read_exact(&mut frame)).await.unwrap().unwrap();
        assert_eq!(&frame, b"\0\0\0\x07\0config\0\0\0\x08\x01\0\0\0\x01idr");
        latency.on_rendered(1, -1, None, None);
        assert!(latency.mirror_sample_values().is_empty(), "replayed GOPs are not live samples");

        let encoded_age = Duration::from_millis(80);
        let live = VideoPacket {
            codec: Codec::H264,
            raw_revision: None,
            data: Bytes::from_static(b"p"),
            generation: 0,
            is_idr: false,
            seq: 42,
            encoded_at: Instant::now() - encoded_age,
            codec_config: None,
        };
        sessions.publish_replay_packet(&tx, live);
        let mut current = [0; 10];
        tokio::time::timeout(Duration::from_secs(3), client.read_exact(&mut current)).await.unwrap().unwrap();
        assert_eq!(&current, b"\0\0\0\x06\x01\0\0\0\x02p");
        latency.on_rendered(2, -1, None, None);
        let samples = latency.mirror_sample_values();
        assert_eq!(samples.len(), 1);
        assert!(u128::from(samples[0]) >= encoded_age.as_micros(), "the mirror preserved the encoder timestamp");
        assert!(!sessions.restart_if_alone(|| unreachable!()).unwrap());
        assert!(!request_idr.load(Ordering::SeqCst));
        drop(tx);
        task.await.unwrap().unwrap();
    }

    async fn check_generation_change_before_replay_starts(overflow: bool) {
        let sessions = VideoSessions::default();
        let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        sessions.publish_replay_packet(&tx, first_packet(0));
        let (session, reader) = sessions.join(&rx, Viewer::Mirror);

        sessions.close_generation();
        let end = if overflow { 20 } else { 12 };
        for seq in 10_u32..=end {
            let mut packet = first_packet(1);
            packet.seq = seq;
            packet.is_idr = seq == 10;
            packet.codec_config = (seq == 10).then(|| Bytes::from_static(b"new"));
            sessions.publish_replay_packet(&tx, packet);
        }
        drop(tx);

        let (mut wire, mut writer) = tokio::io::duplex(1);
        let send = async {
            StreamServer::send_video(&mut writer, reader, &session).await.unwrap();
            drop(writer);
        };
        let receive = async {
            let mut actual = Vec::new();
            wire.read_to_end(&mut actual).await.unwrap();
            let mut expected = b"\0\0\0\x04\0new".to_vec();
            for seq in 10_u32..=end {
                expected.extend_from_slice(b"\0\0\0\x08\x01");
                expected.extend_from_slice(&seq.to_be_bytes());
                expected.extend_from_slice(b"idr");
            }
            // Compare through EOF to catch duplicated IDRs and missing tails.
            assert_eq!(actual, expected);
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(send, receive);
        }).await.unwrap();
    }

    #[tokio::test]
    async fn a_mirror_with_an_empty_cache_wakes_only_the_native_encoder() -> Result<()> {
        for (native, cached) in [(true, false), (true, true), (false, false)] {
            tokio::time::timeout(Duration::from_secs(3), async {
                let sessions = Arc::new(VideoSessions::default());
                let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
                let mut entry = first_packet(0);
                entry.seq = 1;
                sessions.publish_replay_packet(&tx, entry.clone());
                if !cached {
                    // This GOP exceeded the cache limit before the mirror joined.
                    sessions.publish_replay_packet(&tx, VideoPacket {
                        seq: 2, data: Bytes::from(vec![0; JOIN_REPLAY_BYTES + 1]),
                        is_idr: false, codec_config: None, ..entry.clone()
                    });
                }

                let pending = Arc::new(AtomicBool::new(false));
                let (signal, wake) = UnixStream::pair()?;
                signal.set_nonblocking(true)?;
                wake.set_nonblocking(true)?;
                let mut wake = tokio::net::UnixStream::from_std(wake)?;
                if native {
                    sessions.set_native_keyframe_request(0, pending.clone(), Some(Arc::new(signal)));
                }

                let external_request = Arc::new(AtomicBool::new(false));
                let mirrors = MirrorViewers::new(["fixture".into()].into_iter(), 2)?;
                let (mut client, server) = socket_pair().await;
                client.write_all(mirrors.iter().next().unwrap().1.token.as_bytes()).await?;
                let task = tokio::spawn(StreamServer::handle_client(
                    server, rx, sessions.clone(),
                    StreamConfig { token: Some("a".repeat(64)), mirrors, ..Default::default() },
                    external_request.clone(),
                ));

                if !cached {
                    if native {
                        let delivered = tokio::time::timeout(Duration::from_millis(250), wake.read_u8())
                            .await.expect("native mirror did not request an initial keyframe")?;
                        assert_eq!(delivered, 1);
                        assert!(pending.load(Ordering::Relaxed));
                    } else {
                        sessions.wait_for_viewer().await;
                    }
                    sessions.publish_replay_packet(&tx, VideoPacket { seq: 3, ..entry });
                }

                let mut data = [0; 23];
                client.read_exact(&mut data).await?;
                assert_eq!(&data[..11], b"\0\0\0\x07\0config");
                assert_eq!(&data[11..16], b"\0\0\0\x08\x01");
                assert_eq!(&data[20..], b"idr");
                assert_eq!(pending.load(Ordering::Relaxed), native && !cached);
                assert!(!external_request.load(Ordering::SeqCst));

                drop(tx);
                drop(client);
                task.await??;
                Ok::<(), anyhow::Error>(())
            }).await??;
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_codec_change_discards_the_old_gop_and_closes_existing_video_sockets() {
        tokio::time::timeout(Duration::from_secs(3), async {
            let (settings, settings_rx) = watch::channel(EncoderSettings {
                encoder: "h264_vaapi".into(),
                tablet_software_avc: false,
                tablet_hevc_vaapi: true,
                fps: 120,
                fps_choice: 120,
                fps_global_auto: false,
                panel_fps: Some(120),
                bitrate: 44_000,
                width: 1920,
                height: 1200,
                quality: 16,
                width_mm: 0,
                height_mm: 0,
                stream_scale: 1,
                requested_fps: Default::default(),
                requested_bitrate: Default::default(),
            });
            let sessions = Arc::new(VideoSessions::default());
            let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
            sessions.publish_replay_packet(&tx, first_packet(0));
            let mirrors = MirrorViewers::new(["fixture".into()].into_iter(), 2).unwrap();
            let (_, mirror) = mirrors.iter().next().unwrap();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
            let (server, _) = listener.accept().await.unwrap();
            client.write_all(mirror.token.as_bytes()).await.unwrap();
            let task = tokio::spawn(StreamServer::handle_client(
                server, rx, sessions.clone(),
                StreamConfig { token: Some("a".repeat(64)), mirrors, settings: Some(settings_rx), ..Default::default() },
                Arc::new(AtomicBool::new(false)),
            ));
            while sessions.state.lock().unwrap().peers.is_empty() {
                tokio::task::yield_now().await;
            }
            assert!(tokio::time::timeout(Duration::from_millis(25), client.read_u8()).await.is_err());
            sessions.close_generation();
            sessions.publish_replay_packet(&tx, VideoPacket {
                codec: Codec::Hevc,
                codec_config: Some(Bytes::from_static(b"vps")),
                ..first_packet(1)
            });
            let mut config = [0; 8];
            client.read_exact(&mut config).await.unwrap();
            assert_eq!(&config, b"\0\0\0\x04\0vps");
            let mut frame = [0; 12];
            client.read_exact(&mut frame).await.unwrap();
            assert_eq!(&frame, b"\0\0\0\x08\x01\0\0\0\0idr");
            settings.send_modify(|current| current.tablet_hevc_vaapi = false);
            assert_eq!(client.read(&mut frame).await.unwrap(), 0);
            task.await.unwrap().unwrap();
        }).await.unwrap();
    }

    #[tokio::test]
    async fn generation_change_before_replay_starts_sends_new_gop_once() {
        check_generation_change_before_replay_starts(false).await;
    }

    #[tokio::test]
    async fn generation_change_before_replay_starts_recovers_overflowed_gop() {
        check_generation_change_before_replay_starts(true).await;
    }

    #[tokio::test]
    async fn blocked_join_replay_switches_once_to_a_complete_newer_gop() {
        async fn read_frame(wire: &mut tokio::io::DuplexStream, seq: u32) {
            assert_eq!(wire.read_u32().await.unwrap(), 8);
            assert_eq!(wire.read_u8().await.unwrap(), PACKET_TYPE_FRAME);
            assert_eq!(wire.read_u32().await.unwrap(), seq);
            let mut payload = [0; 3];
            wire.read_exact(&mut payload).await.unwrap();
            assert_eq!(&payload, b"idr");
        }

        for (overflow, change_generation, complete) in [
            (false, false, true),
            (true, false, true),
            (true, true, true),
            (false, false, false),
        ] {
            let sessions = VideoSessions::default();
            let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
            let publish = |seq, is_idr, generation, config| {
                let mut packet = first_packet(generation);
                packet.seq = seq;
                packet.is_idr = is_idr;
                packet.codec_config = config;
                sessions.publish_replay_packet(&tx, packet);
            };
            publish(0, true, 0, Some(Bytes::from_static(b"config")));
            publish(1, false, 0, None);
            publish(2, false, 0, None);
            let (session, reader) = sessions.join(&rx, Viewer::Mirror);
            let (mut wire, mut writer) = tokio::io::duplex(1);
            let receive = async {
                // Only one byte of the config length has been written.
                assert_eq!(wire.read_u8().await.unwrap(), 0);
                if change_generation {
                    sessions.close_generation();
                }
                let generation = u64::from(change_generation);
                publish(10, true, generation, complete.then(|| Bytes::from_static(b"new")));
                if change_generation {
                    publish(100, true, 0, Some(Bytes::from_static(b"stale")));
                }
                let end = if overflow { 20 } else { 12 };
                for seq in 11..=end {
                    publish(seq, false, generation, None);
                }
                // The old config and its paired IDR must still finish intact.
                let mut config_tail = [0; 10];
                wire.read_exact(&mut config_tail).await.unwrap();
                assert_eq!(&config_tail, b"\0\0\x07\0config");
                read_frame(&mut wire, 0).await;

                if !complete {
                    // An IDR without codec parameters cannot replace a complete
                    // cached reference chain. Keep its unsent P-frames.
                    for seq in [1, 2, 10, 11, 12] {
                        read_frame(&mut wire, seq).await;
                    }
                    return;
                }

                // Block the replacement too. Further IDRs must not repeatedly
                // replace its replay and starve the reference chain's tail.
                assert_eq!(wire.read_u8().await.unwrap(), 0);
                publish(30, true, generation, Some(Bytes::from_static(b"last")));
                publish(31, false, generation, None);
                let mut new_config_tail = [0; 7];
                wire.read_exact(&mut new_config_tail).await.unwrap();
                assert_eq!(&new_config_tail, b"\0\0\x04\0new");
                for seq in 10..=end {
                    read_frame(&mut wire, seq).await;
                }
                let mut last_config = [0; 9];
                wire.read_exact(&mut last_config).await.unwrap();
                assert_eq!(&last_config, b"\0\0\0\x05\0last");
                read_frame(&mut wire, 30).await;
                read_frame(&mut wire, 31).await;
            };
            let send = async {
                StreamServer::send_video(&mut writer, reader, &session).await.unwrap();
            };
            // The sender remains subscribed after the checked live tail.
            tokio::time::timeout(Duration::from_secs(3), async {
                tokio::select! {
                    _ = send => panic!("sender ended before the live tail"),
                    _ = receive => {},
                }
            }).await.unwrap();
        }
    }

    #[tokio::test]
    async fn blocked_client_rechecks_backlog_after_each_complete_packet() {
        use tokio::time::{timeout, Duration};

        let sessions = VideoSessions::default();
        let (tx, rx) = broadcast::channel(8);
        let (session, rx) = sessions.join(&rx, Viewer::Tablet);
        let (mut wire, mut writer) = tokio::io::duplex(1);
        let publish = |tx: &broadcast::Sender<VideoPacket>, seq, is_idr| {
            let mut packet = first_packet(0);
            packet.seq = seq;
            packet.is_idr = is_idr;
            packet.codec_config = None;
            assert!(tx.send(packet).is_ok());
        };
        publish(&tx, 10, true);
        publish(&tx, 11, false);
        publish(&tx, 12, false);

        let reader = async {
            assert_eq!(wire.read_u8().await.unwrap(), 0);
            // A newer IDR arrives while the first packet is only partly
            // written. Commit that packet, then jump past the stale batch.
            publish(&tx, 13, true);
            publish(&tx, 14, false);
            publish(&tx, 15, false);

            let mut rest_of_first_frame = [0; 11];
            wire.read_exact(&mut rest_of_first_frame).await.unwrap();
            assert_eq!(&rest_of_first_frame, b"\0\0\x08\x01\0\0\0\x0aidr");
            for seq in [13, 14, 15] {
                assert_eq!(wire.read_u32().await.unwrap(), 8);
                assert_eq!(wire.read_u8().await.unwrap(), PACKET_TYPE_FRAME);
                assert_eq!(wire.read_u32().await.unwrap(), seq);
                let mut payload = [0; 3];
                wire.read_exact(&mut payload).await.unwrap();
                assert_eq!(&payload, b"idr");
            }
            drop(tx);
        };

        let (result, ()) = timeout(
            Duration::from_secs(3),
            async { tokio::join!(StreamServer::send_video(&mut writer, rx, &session), reader) },
        )
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn unsent_live_delta_expires_and_does_not_register_a_latency_sample() {
        let latency = LatencyTracker::new(0);
        let sessions = VideoSessions::with_latency(latency.clone());
        let native_keyframe = Arc::new(AtomicBool::new(false));
        sessions.set_native_keyframe_request(0, native_keyframe.clone(), None);
        let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        let (session, rx) = sessions.join(&rx, Viewer::Tablet);
        let (mut wire, mut writer) = tokio::io::duplex(12);
        let publish = |tx: &broadcast::Sender<VideoPacket>, is_idr| {
            let mut packet = first_packet(0);
            packet.seq = latency.video_sequence();
            packet.encoded_at = tokio::time::Instant::now().into_std();
            packet.is_idr = is_idr;
            packet.codec_config = None;
            let seq = packet.seq;
            assert!(tx.send(packet).is_ok());
            seq
        };
        let initial = publish(&tx, true);
        let expired = publish(&tx, false);
        let send = StreamServer::send_video(&mut writer, rx, &session);
        tokio::pin!(send);

        // Keep the initial packet in the socket until the first-byte
        // deadline of the next packet has passed.
        assert!(futures_util::poll!(&mut send).is_pending());
        assert_eq!(session.bytes_written.load(Ordering::Relaxed), 12);
        assert!(!native_keyframe.load(Ordering::Relaxed));
        tokio::time::advance(Duration::from_millis(510)).await;
        assert!(futures_util::poll!(&mut send).is_pending());
        assert_eq!(session.bytes_written.load(Ordering::Relaxed), 12);
        assert!(native_keyframe.swap(false, Ordering::Relaxed),
            "an expired delta must request a native keyframe before another picture arrives");
        latency.on_rendered(expired, -1, None, None);
        let stale_sample_registered = latency.presented_directly_in(expired, expired);

        let dependent = publish(&tx, false);
        assert!(futures_util::poll!(&mut send).is_pending());
        assert!(!native_keyframe.load(Ordering::Relaxed), "one resync request per overrun");
        let resumed = publish(&tx, true);
        let next = publish(&tx, false);
        let receive = async {
            for seq in [initial, resumed, next] {
                let mut frame = [0; 12];
                wire.read_exact(&mut frame).await.unwrap();
                assert_eq!(&frame[..5], b"\0\0\0\x08\x01");
                assert_eq!(u32::from_be_bytes(frame[5..9].try_into().unwrap()), seq,
                    "expired {expired} and dependent {dependent} must be skipped");
                assert_eq!(&frame[9..], b"idr");
            }
            assert!(!stale_sample_registered);
            drop(tx);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(&mut send, receive)
        }).await.unwrap();
        result.unwrap();
    }

    #[test]
    fn native_resync_requires_a_sole_direct_reader_and_the_active_generation() {
        let sessions = VideoSessions::default();
        let (_, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        let old_keyframe = Arc::new(AtomicBool::new(false));
        let (sender, mut wake) = UnixStream::pair().unwrap();
        sender.set_nonblocking(true).unwrap();
        wake.set_nonblocking(true).unwrap();
        sessions.set_native_keyframe_request(0, old_keyframe.clone(), Some(Arc::new(sender)));
        let (mirror, _) = sessions.join(&rx, Viewer::Mirror);
        assert!(!mirror.request_resync(0, false));
        let (direct, _) = sessions.join(&rx, Viewer::Tablet);
        assert!(!direct.request_resync(0, false));
        assert!(!old_keyframe.load(Ordering::Relaxed));
        drop(mirror);
        assert!(direct.request_resync(0, false));
        assert!(direct.request_resync(0, false));
        let mut bytes = [0; 2];
        assert_eq!(std::io::Read::read(&mut wake, &mut bytes).unwrap(), 1);
        assert_eq!(bytes[0], 1, "concurrent requests share one wake");
        assert!(old_keyframe.swap(false, Ordering::Relaxed));

        sessions.close_generation();
        sessions.set_native_keyframe_request(0, old_keyframe.clone(), None);
        assert!(!direct.request_resync(0, false));
        assert!(!direct.request_resync(1, false));
        assert!(!old_keyframe.load(Ordering::Relaxed));
        let new_keyframe = Arc::new(AtomicBool::new(false));
        sessions.set_native_keyframe_request(1, new_keyframe.clone(), None);
        assert!(direct.request_resync(1, false));
        assert!(new_keyframe.load(Ordering::Relaxed));
    }

    async fn check_blocked_live_keyframe(viewer: Viewer, shared: bool) {
        async fn read_config(wire: &mut tokio::io::DuplexStream, config: &[u8]) {
            assert_eq!(wire.read_u32().await.unwrap() as usize, 1 + config.len(), "codec config length");
            assert_eq!(wire.read_u8().await.unwrap(), PACKET_TYPE_CONFIG);
            let mut payload = vec![0; config.len()];
            wire.read_exact(&mut payload).await.unwrap();
            assert_eq!(payload, config);
        }

        async fn read_frame(wire: &mut tokio::io::DuplexStream, seq: u32, data: &[u8]) {
            assert_eq!(wire.read_u32().await.unwrap() as usize, 5 + data.len(), "frame {seq} length");
            assert_eq!(wire.read_u8().await.unwrap(), PACKET_TYPE_FRAME);
            assert_eq!(wire.read_u32().await.unwrap(), seq);
            let mut payload = vec![0; data.len()];
            wire.read_exact(&mut payload).await.unwrap();
            assert_eq!(payload, data);
        }

        for (config_started, stalls) in [(false, false), (true, false), (false, true)] {
            let sessions = VideoSessions::default();
            let (tx, subscription) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
            let (slow, reader) = sessions.join(&subscription, viewer);
            let _other = shared.then(|| sessions.join(&subscription, Viewer::Mirror));
            let capacity = 23 + usize::from(config_started);
            let (mut wire, mut writer) = tokio::io::duplex(capacity);
            let mut first = first_packet(0);
            first.encoded_at = tokio::time::Instant::now().into_std();
            sessions.publish_first_vaapi_idr(&tx, first.clone());

            let send = StreamServer::send_video(&mut writer, reader, &slow);
            tokio::pin!(send);
            assert!(futures_util::poll!(&mut send).is_pending());
            assert_eq!(slow.bytes_written.load(Ordering::Relaxed), 23);

            let obsolete = Bytes::from(vec![b'o'; 64 * 1024]);
            sessions.publish_replay_packet(&tx, VideoPacket {
                seq: 1, data: obsolete.clone(), codec_config: Some(Bytes::from_static(b"obsolete-config")),
                ..first.clone()
            });
            assert!(futures_util::poll!(&mut send).is_pending());
            assert_eq!(slow.bytes_written.load(Ordering::Relaxed), capacity as u64);

            if stalls {
                tokio::time::advance(VIDEO_WRITE_STALL_TIMEOUT - Duration::from_millis(1)).await;
            }
            let encoded_at = tokio::time::Instant::now().into_std();
            sessions.publish_replay_packet(&tx, VideoPacket { seq: 2, encoded_at, ..first.clone() });
            let delta = VideoPacket { seq: 3, encoded_at, is_idr: false, codec_config: None, ..first };
            sessions.publish_replay_packet(&tx, delta.clone());
            if stalls {
                tokio::time::advance(Duration::from_millis(1)).await;
                let error = tokio::time::timeout(Duration::from_millis(100), &mut send).await
                    .expect("a fresh cached keyframe must not extend an expired socket stall")
                    .unwrap_err();
                assert_eq!(error.downcast_ref::<io::Error>().unwrap().kind(), io::ErrorKind::TimedOut);
                assert_eq!(slow.bytes_written.load(Ordering::Relaxed), capacity as u64);
                continue;
            }

            let receive = async {
                read_config(&mut wire, b"config").await;
                read_frame(&mut wire, 0, b"idr").await;
                if config_started {
                    read_config(&mut wire, b"obsolete-config").await;
                    read_frame(&mut wire, 1, &obsolete).await;
                    read_config(&mut wire, b"config").await;
                }
                read_frame(&mut wire, 2, b"idr").await;
                read_frame(&mut wire, 3, b"idr").await;
                sessions.publish_replay_packet(&tx, VideoPacket { seq: 4, ..delta });
                read_frame(&mut wire, 4, b"idr").await;
                drop(tx);
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(&mut send, receive)
            }).await.unwrap();
            result.unwrap();
            // The unstarted candidate skipped both its config and its frame.
            let expected = 23 + 3 * 12 + if config_started { 20 + 9 + obsolete.len() + 11 } else { 0 };
            assert_eq!(slow.bytes_written.load(Ordering::Relaxed), expected as u64);
            assert!(sessions.state.lock().unwrap().requested.is_none());
            eprintln!("blocked keyframe, config started: {config_started}, wire bytes: {expected}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_live_keyframe_uses_a_newer_cached_gop_before_its_first_byte() {
        check_blocked_live_keyframe(Viewer::Tablet, true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn sole_tablet_replaces_a_blocked_unsent_keyframe_from_cache() {
        check_blocked_live_keyframe(Viewer::Tablet, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn sole_mirror_replaces_a_blocked_unsent_keyframe_from_cache() {
        check_blocked_live_keyframe(Viewer::Mirror, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn stale_short_video_backlog_starts_at_a_fresh_keyframe() {
        let sessions = VideoSessions::default();
        let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        let (session, rx) = sessions.join(&rx, Viewer::Tablet);
        let (mut wire, mut writer) = tokio::io::duplex(23);
        let publish = |seq| {
            let mut packet = first_packet(0);
            packet.seq = seq;
            packet.encoded_at = tokio::time::Instant::now().into_std();
            assert!(tx.send(packet).is_ok());
        };
        publish(10);
        let send = StreamServer::send_video(&mut writer, rx, &session);
        tokio::pin!(send);
        assert!(futures_util::poll!(&mut send).is_pending());
        assert_eq!(session.bytes_written.load(Ordering::Relaxed), 23);
        publish(11);
        tokio::time::advance(MAX_UNSENT_FRAME_AGE + Duration::from_millis(1)).await;
        publish(12);
        drop(tx);

        let receive = async {
            let mut frames = [0; 35];
            wire.read_exact(&mut frames).await.unwrap();
            assert_eq!(&frames, b"\0\0\0\x07\0config\0\0\0\x08\x01\0\0\0\x0aidr\0\0\0\x08\x01\0\0\0\x0cidr");
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(&mut send, receive)
        }).await.unwrap();
        result.unwrap();
        assert_eq!(session.bytes_written.load(Ordering::Relaxed), 35);
    }

    #[tokio::test(start_paused = true)]
    async fn hevc_start_waits_for_a_keyframe_with_codec_configuration() {
        let sessions = VideoSessions::default();
        let (tx, subscription) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        let (mut viewer, reader) = sessions.join(&subscription, Viewer::Tablet);
        viewer.codec = Some(Codec::Hevc);
        let (mut wire, mut writer) = tokio::io::duplex(128);
        let send = StreamServer::send_video(&mut writer, reader, &viewer);
        tokio::pin!(send);
        for generation in 0..=1 {
            if generation > 0 {
                sessions.close_generation();
            }
            let first_seq = 10 + generation as u32 * 3;
            let mut first = first_packet(generation);
            first.codec = Codec::Hevc;
            first.seq = first_seq;
            let before = viewer.bytes_written.load(Ordering::Relaxed);
            for missing in [None, Some(Bytes::new())] {
                sessions.publish_replay_packet(&tx, VideoPacket {
                    codec_config: missing, ..first.clone()
                });
                assert!(futures_util::poll!(&mut send).is_pending());
                assert_eq!(viewer.bytes_written.load(Ordering::Relaxed), before,
                    "an unconfigured HEVC keyframe must not reach a fresh decoder");
            }
            sessions.publish_replay_packet(&tx, VideoPacket {
                seq: first_seq + 1, is_idr: false, codec_config: None, ..first.clone()
            });
            assert!(futures_util::poll!(&mut send).is_pending());
            assert_eq!(viewer.bytes_written.load(Ordering::Relaxed), before);

            sessions.publish_replay_packet(&tx, VideoPacket { seq: first_seq + 2, ..first });
            assert!(futures_util::poll!(&mut send).is_pending());
            let mut packet = [0; 23];
            wire.read_exact(&mut packet).await.unwrap();
            assert_eq!(&packet[..16], b"\0\0\0\x07\0config\0\0\0\x08\x01");
            assert_eq!(&packet[16..20], &(first_seq + 2).to_be_bytes());
            assert_eq!(&packet[20..], b"idr");
        }
        let mut recovery = first_packet(1);
        recovery.codec = Codec::Hevc;
        recovery.codec_config = None;
        sessions.publish_replay_packet(&tx, VideoPacket {
            seq: 20,
            is_idr: false,
            encoded_at: tokio::time::Instant::now().into_std() - MAX_UNSENT_FRAME_AGE,
            ..recovery.clone()
        });
        assert!(futures_util::poll!(&mut send).is_pending());
        sessions.publish_replay_packet(&tx, VideoPacket { seq: 21, ..recovery });
        assert!(futures_util::poll!(&mut send).is_pending());
        let mut packet = [0; 12];
        wire.read_exact(&mut packet).await.unwrap();
        assert_eq!(&packet, b"\0\0\0\x08\x01\0\0\0\x15idr");
        drop(tx);
        send.await.unwrap();
    }

    #[derive(Debug, PartialEq, Eq)]
    enum CachedRecovery {
        Fresh,
        ExpiredIdr,
        AlreadyWrittenIdr,
        ExpiresDuringWrite,
    }

    async fn check_cached_recovery(case: CachedRecovery, viewer: Viewer, shared: bool) {
        async fn read_frame(wire: &mut tokio::io::DuplexStream, seq: u32) {
            let mut frame = [0; 12];
            wire.read_exact(&mut frame).await.unwrap();
            assert_eq!(frame[..5], *b"\0\0\0\x08\x01");
            assert_eq!(frame[5..9], seq.to_be_bytes());
        }

        let sessions = VideoSessions::default();
        let (tx, subscription) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        let (slow, slow_rx) = sessions.join(&subscription, viewer);
        let healthy = shared.then(|| sessions.join(&subscription, Viewer::Tablet));
        let (mut slow_wire, mut slow_writer) = tokio::io::duplex(1);
        let (mut healthy_wire, mut healthy_writer) = tokio::io::duplex(128);
        let publish = |seq, idr| {
            let mut packet = first_packet(0);
            packet.seq = seq;
            packet.is_idr = idr;
            packet.encoded_at = tokio::time::Instant::now().into_std();
            if seq == 2 && case == CachedRecovery::ExpiredIdr {
                packet.encoded_at -= MAX_UNSENT_FRAME_AGE + Duration::from_millis(1);
            }
            if !idr {
                packet.codec_config = None;
            }
            sessions.publish_replay_packet(&tx, packet);
        };
        sessions.publish_first_vaapi_idr(&tx, first_packet(0));

        let receive = async {
            for wire in std::iter::once(&mut slow_wire).chain(shared.then_some(&mut healthy_wire)) {
                let mut config = [0; 11];
                wire.read_exact(&mut config).await.unwrap();
                assert_eq!(&config, b"\0\0\0\x07\0config");
                read_frame(wire, 0).await;
            }
            publish(1, false);
            assert_eq!(slow_wire.read_u8().await.unwrap(), 0);
            if shared {
                read_frame(&mut healthy_wire, 1).await;
            }

            let last = 2 + VIDEO_QUEUE_CAPACITY as u32 + 1;
            for seq in 2..=last {
                publish(seq, seq == 2 && case != CachedRecovery::AlreadyWrittenIdr);
                if shared {
                    read_frame(&mut healthy_wire, seq).await;
                }
            }
            let mut remainder = [0; 11];
            slow_wire.read_exact(&mut remainder).await.unwrap();
            assert_eq!(&remainder, b"\0\0\x08\x01\0\0\0\x01idr");
            match case {
                CachedRecovery::Fresh | CachedRecovery::ExpiresDuringWrite => {
                    tokio::time::timeout(Duration::from_millis(100), read_frame(&mut slow_wire, 2))
                        .await
                        .expect("the lagged reader did not recover the complete cached GOP");
                    if case == CachedRecovery::Fresh {
                        for seq in 3..=last {
                            read_frame(&mut slow_wire, seq).await;
                        }
                    } else {
                        assert_eq!(slow_wire.read_u8().await.unwrap(), 0);
                        tokio::time::advance(MAX_UNSENT_FRAME_AGE + Duration::from_millis(1)).await;
                        slow_wire.read_exact(&mut remainder).await.unwrap();
                        assert_eq!(&remainder, b"\0\0\x08\x01\0\0\0\x03idr");
                    }
                }
                CachedRecovery::ExpiredIdr | CachedRecovery::AlreadyWrittenIdr => {}
            }

            if case != CachedRecovery::Fresh {
                let unexpected = tokio::time::timeout(Duration::from_millis(100), slow_wire.read_u8()).await;
                assert!(unexpected.is_err(), "{case:?} unexpected slow wire result: {unexpected:?}");
            }
            publish(last + 1, case != CachedRecovery::Fresh);
            read_frame(&mut slow_wire, last + 1).await;
            if shared {
                read_frame(&mut healthy_wire, last + 1).await;
            }
            let state = sessions.state.lock().unwrap();
            assert!(state.requested.is_none());
            assert_eq!(state.generation, 0);
        };

        let serve_healthy = async {
            if let Some((session, rx)) = healthy {
                StreamServer::send_video(&mut healthy_writer, rx, &session).await
            } else {
                std::future::pending().await
            }
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                _ = StreamServer::send_video(&mut slow_writer, slow_rx, &slow) => panic!("slow reader left"),
                _ = serve_healthy => panic!("healthy reader left"),
                _ = receive => {},
            }
        }).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn live_reader_recovers_a_fresh_cached_idr_after_its_ring_overruns() {
        check_cached_recovery(CachedRecovery::Fresh, Viewer::Tablet, true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn sole_tablet_recovers_a_fresh_cached_idr_after_its_ring_overruns() {
        check_cached_recovery(CachedRecovery::Fresh, Viewer::Tablet, false).await;
    }

    #[tokio::test(start_paused = true)]
    async fn mirror_recovers_a_fresh_cached_idr_after_its_ring_overruns() {
        for case in [CachedRecovery::Fresh, CachedRecovery::ExpiredIdr, CachedRecovery::ExpiresDuringWrite] {
            check_cached_recovery(case, Viewer::Mirror, true).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn live_reader_rejects_an_expired_or_already_written_cached_idr() {
        check_cached_recovery(CachedRecovery::ExpiredIdr, Viewer::Tablet, true).await;
        check_cached_recovery(CachedRecovery::AlreadyWrittenIdr, Viewer::Tablet, true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn live_reader_finishes_one_partial_frame_before_dropping_an_expired_replay() {
        check_cached_recovery(CachedRecovery::ExpiresDuringWrite, Viewer::Tablet, true).await;
    }

    #[tokio::test(start_paused = true)]
    async fn cached_frame_deadline_drops_zero_bytes_and_preserves_a_started_config() {
        for socket_full in [true, false] {
            let (mut reader, mut writer) = tokio::io::duplex(1);
            let bytes_written = AtomicU64::new(0);
            let deadline = tokio::time::Instant::now() + MAX_UNSENT_FRAME_AGE;
            if socket_full {
                writer.write_all(b"X").await.unwrap();
            }
            let send = StreamServer::write_frame_parts(
                &mut writer, 2, b"idr", Some(b"config"), None, Some(&bytes_written),
                Some(FirstWrite::Video {
                    expires_at: Some(deadline), timing: None, encoded_at: Instant::now(), replace_if_blocked: None,
                }),
            );
            let receive = async {
                if socket_full {
                    tokio::task::yield_now().await;
                    tokio::time::advance(MAX_UNSENT_FRAME_AGE + Duration::from_millis(1)).await;
                    assert_eq!(reader.read_u8().await.unwrap(), b'X');
                    let unexpected = tokio::time::timeout(Duration::from_millis(100), reader.read_u8()).await;
                    assert!(unexpected.is_err(), "unexpected write after deadline: {unexpected:?}");
                } else {
                    assert_eq!(reader.read_u8().await.unwrap(), 0);
                    tokio::time::advance(MAX_UNSENT_FRAME_AGE + Duration::from_millis(1)).await;
                    let mut remainder = [0; 22];
                    reader.read_exact(&mut remainder).await.unwrap();
                    assert_eq!(&remainder, b"\0\0\x07\0config\0\0\0\x08\x01\0\0\0\x02idr");
                }
            };
            let (committed, ()) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(send, receive)
            }).await.unwrap();
            assert_eq!(committed.unwrap(), !socket_full);
            assert_eq!(bytes_written.load(Ordering::Relaxed), if socket_full { 0 } else { 23 });
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_expired_first_write_cannot_use_new_socket_capacity() {
        let (mut reader, mut writer) = tokio::io::duplex(1);
        writer.write_all(b"X").await.unwrap();
        let bytes_written = AtomicU64::new(0);
        let deadline = tokio::time::Instant::now() + MAX_UNSENT_FRAME_AGE;
        let send = StreamServer::write_frame_parts(
            &mut writer, 2, b"idr", Some(b"config"), None, Some(&bytes_written),
            Some(FirstWrite::Video {
                expires_at: Some(deadline), timing: None, encoded_at: Instant::now(), replace_if_blocked: None,
            }),
        );
        tokio::pin!(send);
        assert!(futures_util::poll!(&mut send).is_pending());
        tokio::time::advance(MAX_UNSENT_FRAME_AGE + Duration::from_millis(1)).await;
        assert_eq!(reader.read_u8().await.unwrap(), b'X');
        assert!(!send.await.unwrap());
        assert_eq!(bytes_written.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn sole_vaapi_reader_requests_a_fresh_keyframe_after_losing_its_chain() {
        use tokio::time::{timeout, Duration};

        let sessions = VideoSessions::default();
        let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        let (session, rx) = sessions.join(&rx, Viewer::Tablet);
        let (mut wire, mut writer) = tokio::io::duplex(1);
        sessions.publish_first_vaapi_idr(&tx, first_packet(0));

        let reader = async {
            let mut video = [0; 23];
            wire.read_exact(&mut video).await.unwrap();
            assert_eq!(&video, b"\0\0\0\x07\0config\0\0\0\x08\x01\0\0\0\0idr");
            // A full broadcast ring of dependent frames remains after a
            // blocked write. There is no decodable frame left in it.
            for _ in 0..=VIDEO_QUEUE_CAPACITY {
                let mut packet = first_packet(0);
                packet.is_idr = false;
                packet.codec_config = None;
                assert!(tx.send(packet).is_ok());
            }

            timeout(Duration::from_secs(1), sessions.restart_requested())
                .await
                .expect("receiver waited for the regular GOP after dropping pictures");
            // A viewer that joined in the meantime still gets to keep
            // the current generation until they disconnect.
            let (other, _) = sessions.join(&tx.subscribe(), Viewer::Tablet);
            assert!(!sessions.restart_if_alone(|| unreachable!()).unwrap());
            drop(other);
            assert!(sessions.restart_if_alone(|| Ok(())).unwrap());
            let mut restart = first_packet(1);
            restart.seq = 19;
            sessions.publish_first_vaapi_idr(&tx, restart);
            wire.read_exact(&mut video).await.unwrap();
            assert_eq!(&video, b"\0\0\0\x07\0config\0\0\0\x08\x01\0\0\0\x13idr");
            drop(tx);
        };

        let (result, ()) = timeout(Duration::from_secs(3), async {
            tokio::join!(StreamServer::send_video(&mut writer, rx, &session), reader)
        })
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test]
    async fn sole_vaapi_reader_can_resync_after_healthy_delivery() {
        use tokio::time::{sleep, timeout};

        async fn read_frame(wire: &mut tokio::io::DuplexStream, seq: u32) {
            let mut len = wire.read_u32().await.unwrap();
            let mut kind = wire.read_u8().await.unwrap();
            if kind == PACKET_TYPE_CONFIG {
                assert_eq!(len, 7);
                let mut config = [0; 6];
                wire.read_exact(&mut config).await.unwrap();
                assert_eq!(&config, b"config");
                len = wire.read_u32().await.unwrap();
                kind = wire.read_u8().await.unwrap();
            }
            assert_eq!(len, 8);
            assert_eq!(kind, PACKET_TYPE_FRAME);
            assert_eq!(wire.read_u32().await.unwrap(), seq);
            let mut payload = [0; 3];
            wire.read_exact(&mut payload).await.unwrap();
            assert_eq!(&payload, b"idr");
        }

        let sessions = VideoSessions::default();
        let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        let (session, rx) = sessions.join(&rx, Viewer::Tablet);
        let (mut wire, mut writer) = tokio::io::duplex(1);
        let packet = |generation, seq, is_idr| {
            let mut packet = first_packet(generation);
            packet.seq = seq;
            packet.is_idr = is_idr;
            if !is_idr {
                packet.codec_config = None;
            }
            packet
        };
        sessions.publish_first_vaapi_idr(&tx, packet(0, 0, true));

        let reader = async {
            let burst = |generation| {
                for seq in 100..=100 + VIDEO_QUEUE_CAPACITY as u32 {
                    assert!(tx.send(packet(generation, seq, false)).is_ok());
                }
            };
            read_frame(&mut wire, 0).await;
            burst(0);
            sessions.restart_requested().await;
            assert!(sessions.restart_if_alone(|| Ok(())).unwrap());
            sessions.publish_first_vaapi_idr(&tx, packet(1, 1, true));
            read_frame(&mut wire, 1).await;

            // Waiting alone does not prove the client is draining frames.
            // A natural IDR can still resume playback after another overrun.
            sleep(Duration::from_millis(1050)).await;
            burst(1);
            assert!(timeout(Duration::from_millis(75), sessions.restart_requested())
                .await
                .is_err());
            assert!(tx.send(packet(1, 2, true)).is_ok());
            read_frame(&mut wire, 2).await;

            // Prove the same connection regularly drains complete frames.
            for seq in 3..11 {
                sleep(Duration::from_millis(150)).await;
                assert!(tx.send(packet(1, seq, false)).is_ok());
                read_frame(&mut wire, seq).await;
            }
            sleep(Duration::from_millis(25)).await;
            burst(1);
            timeout(Duration::from_secs(1), sessions.restart_requested())
                .await
                .expect("another overrun after healthy delivery must be recoverable");
            assert!(sessions.restart_if_alone(|| Ok(())).unwrap());
            sessions.publish_first_vaapi_idr(&tx, packet(2, 11, true));
            read_frame(&mut wire, 11).await;
            drop(tx);
        };
        let (result, ()) = timeout(
            Duration::from_secs(5),
            async { tokio::join!(StreamServer::send_video(&mut writer, rx, &session), reader) },
        )
        .await
        .unwrap();
        result.unwrap();
    }

    #[tokio::test]
    async fn uses_one_vectored_write_per_video_frame_with_a_ready_socket() {
        use std::io::{self, IoSlice};
        use std::pin::Pin;
        use std::task::{Context, Poll};

        #[derive(Default)]
        struct ReadyWriter {
            calls: usize,
            wire: Vec<u8>,
        }

        impl AsyncWrite for ReadyWriter {
            fn poll_write(
                mut self: Pin<&mut Self>, _: &mut Context<'_>, bytes: &[u8],
            ) -> Poll<io::Result<usize>> {
                self.calls += 1;
                self.wire.extend_from_slice(bytes);
                Poll::Ready(Ok(bytes.len()))
            }

            fn poll_write_vectored(
                mut self: Pin<&mut Self>, _: &mut Context<'_>, chunks: &[IoSlice<'_>],
            ) -> Poll<io::Result<usize>> {
                assert!(chunks.len() <= 6 && chunks.iter().all(|chunk| !chunk.is_empty()));
                self.calls += 1;
                let start = self.wire.len();
                for chunk in chunks {
                    self.wire.extend_from_slice(chunk);
                }
                Poll::Ready(Ok(self.wire.len() - start))
            }

            fn is_write_vectored(&self) -> bool {
                true
            }

            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let sessions = VideoSessions::default();
        let (tx, rx) = broadcast::channel(8);
        let (session, rx) = sessions.join(&rx, Viewer::Tablet);
        let idr = first_packet(0);
        let mut next = idr.clone();
        next.seq = 1;
        next.is_idr = false;
        next.data = Bytes::from_static(b"p");
        assert!(tx.send(idr).is_ok());
        assert!(tx.send(next).is_ok());
        drop(tx);

        let mut writer = ReadyWriter::default();
        StreamServer::send_video(&mut writer, rx, &session).await.unwrap();
        assert_eq!(
            writer.wire,
            b"\0\0\0\x07\0config\0\0\0\x08\x01\0\0\0\0idr\0\0\0\x06\x01\0\0\0\x01p"
        );
        assert_eq!(writer.calls, 2);
    }

    #[tokio::test]
    async fn generation_change_during_config_write_keeps_the_keyframe_pair() {
        let sessions = VideoSessions::default();
        let (tx, rx) = broadcast::channel(8);
        let (session, rx) = sessions.join(&rx, Viewer::Tablet);
        let (mut wire, mut writer) = tokio::io::duplex(1);
        let latency = crate::latency::LatencyTracker::new(0);

        let mut first = first_packet(0);
        first.codec_config = Some(Bytes::from_static(b"old"));
        first.seq = latency.on_encoded(first.encoded_at);
        assert!(tx.send(first).is_ok());
        let reader = async {
            // Leave the rest of the old config write blocked while the
            // capture manager switches encoder generations.
            assert_eq!(wire.read_u8().await.unwrap(), 0);
            let mut stale = first_packet(0);
            stale.seq = latency.on_encoded(stale.encoded_at);
            assert!(tx.send(stale).is_ok());
            sessions.close_generation();
            let mut next = first_packet(1);
            next.codec_config = Some(Bytes::from_static(b"new"));
            next.seq = latency.on_encoded(next.encoded_at);
            assert!(tx.send(next).is_ok());
            drop(tx);

            let mut rest_of_old_config = [0; 7];
            wire.read_exact(&mut rest_of_old_config).await.unwrap();
            assert_eq!(&rest_of_old_config, b"\0\0\x04\0old");
            assert_eq!(wire.read_u32().await.unwrap(), 8);
            assert_eq!(wire.read_u8().await.unwrap(), PACKET_TYPE_FRAME);
            assert_eq!(wire.read_u32().await.unwrap(), 0);
            let mut old_idr = [0; 3];
            wire.read_exact(&mut old_idr).await.unwrap();
            assert_eq!(&old_idr, b"idr");

            assert_eq!(wire.read_u32().await.unwrap(), 4);
            assert_eq!(wire.read_u8().await.unwrap(), PACKET_TYPE_CONFIG);
            let mut config = [0; 3];
            wire.read_exact(&mut config).await.unwrap();
            assert_eq!(&config, b"new");
            assert_eq!(wire.read_u32().await.unwrap(), 8);
            assert_eq!(wire.read_u8().await.unwrap(), PACKET_TYPE_FRAME);
            assert_eq!(wire.read_u32().await.unwrap(), 2);
            let mut next_idr = [0; 3];
            wire.read_exact(&mut next_idr).await.unwrap();
            assert_eq!(&next_idr, b"idr");
        };
        let sender = async {
            let result = StreamServer::send_video(&mut writer, rx, &session).await;
            drop(writer);
            result
        };
        let (result, ()) = tokio::join!(sender, reader);
        result.unwrap();
    }
}
