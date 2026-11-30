use crate::capture::VideoPacket;
use anyhow::Result;
use bytes::{Buf, Bytes};
use std::collections::{HashMap, VecDeque};
use std::io;
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt, Interest};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, watch, Notify};
use tokio::task::JoinSet;
use tracing::{error, info, info_span, warn, Instrument};

const PACKET_TYPE_CONFIG: u8 = 0;
const PACKET_TYPE_FRAME: u8 = 1;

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
    pub mirrors: Vec<Arc<crate::mirror::Mirror>>,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self { video_port: 8890, token: None, mirrors: Vec::new() }
    }
}

/// How long a client gets to present the token before the socket is closed.
const AUTH_TIMEOUT: Duration = Duration::from_secs(3);

/// Allow slow readers to finish a frame while the socket can still accept bytes.
const VIDEO_WRITE_STALL_TIMEOUT: Duration = Duration::from_secs(3);

/// Require sustained delivery before granting another midstream restart.
const RESYNC_REARM_DELAY: Duration = Duration::from_secs(1);

// On an idle display the encoder emits only keepalives, so waiting for the
// next periodic IDR can take tens of seconds. A small complete GOP lets a
// second reader join without restarting the encoder for its existing viewer.
const JOIN_REPLAY_BYTES: usize = 1024 * 1024;
const JOIN_REPLAY_FRAMES: usize = 256;

/// Authentication, restart decisions and first-IDR publication are serialized
/// per display. A session registered during startup can use the initial IDR.
#[derive(Default)]
pub struct VideoSessions {
    state: Mutex<VideoSessionState>,
    cache_for_joiners: bool,
    restart: Notify,
    #[cfg(not(feature = "inproc-encoder"))]
    viewer_joined: Notify,
}

#[derive(Default)]
struct VideoSessionState {
    /// Each connected reader and the generation it can request a restart in
    /// while it waits for a decodable keyframe.
    peers: HashMap<u64, Option<u64>>,
    next_peer: u64,
    requested: Option<u64>,
    generation: u64,
    vaapi_ready: bool,
    gop: JoinReplay,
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
}

// Live packets received during a credit wait stay separate from the bounded
// replay tail. Losing live references invalidates only the subsequent live
// chain; a still-complete replay can finish in order after its ACK.
fn bound_live_pending(pending: &mut VecDeque<VideoPacket>) -> bool {
    let bytes: usize = pending.iter().map(|packet| {
        9 + packet.data.len() + packet.codec_config.as_ref().map_or(0, |config| 5 + config.len())
    }).sum();
    let single_idr = pending.len() == 1 && pending[0].is_idr;
    if pending.len() > VIDEO_QUEUE_CAPACITY || (bytes > JOIN_REPLAY_BYTES && !single_idr) {
        pending.clear();
        true
    } else { false }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Viewer {
    Legacy,
    Tablet,
    Mirror,
}

struct VideoSession<'a> {
    sessions: &'a VideoSessions,
    id: u64,
    joined: Instant,
    can_restart: bool,
}

impl VideoSession<'_> {
    fn request_resync(&self, generation: u64) -> bool {
        if !self.can_restart {
            return false;
        }
        let mut state = self.sessions.state.lock().unwrap();
        if !state.vaapi_ready || state.generation != generation || state.peers.len() != 1 {
            return false;
        }
        state.peers.insert(self.id, Some(generation));
        self.sessions.request_if_sole(&mut state);
        true
    }
}

impl Drop for VideoSession<'_> {
    fn drop(&mut self) {
        let mut state = self.sessions.state.lock().unwrap();
        state.peers.remove(&self.id);
        if state.requested == Some(self.id) {
            state.requested = None;
        }
        self.sessions.request_if_sole(&mut state);
    }
}

impl VideoSessions {
    pub fn new(cache_for_joiners: bool) -> Self {
        Self { cache_for_joiners, ..Self::default() }
    }

    fn join(
        &self,
        video_rx: &broadcast::Receiver<VideoPacket>,
        viewer: Viewer,
    ) -> (VideoSession<'_>, VideoReader) {
        let joined = Instant::now();
        let mut state = self.state.lock().unwrap();
        let live = video_rx.resubscribe();
        let replay = if viewer == Viewer::Mirror || (viewer == Viewer::Tablet && !state.peers.is_empty()) {
            state.gop.packets.clone()
        } else {
            VecDeque::new()
        };
        let id = state.next_peer;
        state.next_peer += 1;
        let can_restart = viewer == Viewer::Tablet;
        let restart_generation = (can_restart && state.vaapi_ready).then_some(state.generation);
        state.peers.insert(id, restart_generation);
        #[cfg(not(feature = "inproc-encoder"))]
        self.viewer_joined.notify_one();
        self.request_if_sole(&mut state);
        (
            VideoSession {
                sessions: self,
                id,
                joined,
                can_restart,
            },
            VideoReader { live, replay },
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

    #[cfg(not(feature = "inproc-encoder"))]
    pub(crate) async fn wait_for_viewer(&self) {
        while self.state.lock().unwrap().peers.is_empty() {
            self.viewer_joined.notified().await;
        }
    }

    /// Recheck occupancy immediately before rotating the FIFO. Once rotation
    /// is committed, newly authenticated readers wait for the replacement.
    pub fn restart_if_alone(&self, rotate_fifo: impl FnOnce() -> Result<()>) -> Result<bool> {
        let mut state = self.state.lock().unwrap();
        let Some(requester) = state.requested.take() else {
            return Ok(false);
        };
        let generation = state.generation;
        if state.peers.len() != 1 || state.peers.get(&requester) != Some(&Some(generation)) {
            return Ok(false);
        }
        state.peers.insert(requester, None);
        rotate_fifo()?;
        state.generation += 1;
        state.vaapi_ready = false;
        state.gop.clear();
        Ok(true)
    }

    pub fn close_generation(&self) {
        let mut state = self.state.lock().unwrap();
        state.generation += 1;
        state.vaapi_ready = false;
        state.requested = None;
        state.gop.clear();
    }

    pub fn generation(&self) -> u64 {
        self.state.lock().unwrap().generation
    }

    pub fn publish_first_vaapi_idr(
        &self,
        tx: &broadcast::Sender<VideoPacket>,
        packet: VideoPacket,
    ) {
        let mut state = self.state.lock().unwrap();
        if packet.generation == state.generation {
            state.vaapi_ready = true;
            if self.cache_for_joiners {
                state.gop.push(&packet);
            }
            let _ = tx.send(packet);
        }
    }

    pub fn publish_vaapi_packet(&self, tx: &broadcast::Sender<VideoPacket>, packet: VideoPacket) {
        if self.cache_for_joiners {
            // Publish and subscribe under the same lock so the replay ends
            // exactly where the new reader's live subscription begins.
            let mut state = self.state.lock().unwrap();
            if packet.generation == state.generation {
                state.gop.push(&packet);
                let _ = tx.send(packet);
            }
        } else {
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

    pub async fn run(&self, video_rx: broadcast::Receiver<VideoPacket>, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        // Loopback only. The tablet reaches us through `adb reverse`, where the
        // adb server on this machine opens the connection locally — binding all
        // interfaces would put an unauthenticated live view of the screen on
        // the LAN for anyone who cares to connect.
        let addr = format!("127.0.0.1:{}", self.config.video_port);
        let listener = TcpListener::bind(&addr).await?;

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
        let mut mirror = None;
        let viewer = if let Some(expected) = config.token.as_deref() {
            let mut buf = [0u8; 64];
            let read = tokio::time::timeout(AUTH_TIMEOUT, socket.read_exact(&mut buf)).await;
            let presented = matches!(read, Ok(Ok(_))).then(|| std::str::from_utf8(&buf).ok()).flatten();
            if presented.is_some_and(|token| crate::runtime::token_matches(expected, token)) {
                Viewer::Tablet
            } else if let Some(matched) = config.mirrors.iter().find(|mirror| {
                presented.is_some_and(|token| crate::runtime::token_matches(&mirror.token, token))
            })
            {
                mirror = Some(matched.video_at(config.video_port)?);
                Viewer::Mirror
            } else {
                warn!("Video client did not present a valid session token — dropped. \
                       An app older than 1.1.0 cannot authenticate: update it.");
                return Ok(());
            }
        } else {
            Viewer::Legacy
        };

        let (session, rx) = sessions.join(&rx, viewer);
        // The in-process encoder handles its own keyframe requests.
        if viewer != Viewer::Mirror {
            idr_wanted.store(true, Ordering::SeqCst);
        }

        // Cap the kernel send buffer. Linux auto-tunes this into the megabytes,
        // which on a link slower than the encoder means frames sit invisibly in
        // the socket instead of surfacing as backpressure — the skip-ahead
        // logic below never sees them, and the delay lands on screen instead.
        // A small buffer makes a slow link show up immediately as a blocked
        // write, which is exactly what the backlog handling needs to react to.
        Self::set_send_buffer(&socket, SEND_BUFFER_BYTES);
        // A FIN only closes the peer's write half. A pending socket error
        // does retire it, including resets between two idle keepalive frames.
        let result = {
            let (reader, mut writer) = socket.split();
            let socket = reader.as_ref();
            tokio::select! {
                error = socket.async_io(Interest::ERROR, || {
                    socket.take_error()?.ok_or_else(|| io::ErrorKind::WouldBlock.into())
                }) => Err(error?.into()),
                result = async {
                    if let Some(credit) = &mirror {
                        tokio::select! {
                            result = credit.retired() => result,
                            result = Self::send_video_with_credit(&mut writer, rx, &session, Some(credit)) => result,
                        }
                    } else {
                        Self::send_video(&mut writer, rx, &session).await
                    }
                } => result,
            }
        };
        if (result.is_err() && mirror.as_ref().is_some_and(|credit| credit.limited()))
            || result.as_ref().is_err_and(|error| {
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

    async fn send_video(
        socket: &mut (impl AsyncWrite + Unpin),
        reader: VideoReader,
        session: &VideoSession<'_>,
    ) -> Result<()> {
        Self::send_video_with_credit(socket, reader, session, None).await
    }

    async fn send_video_with_credit(
        socket: &mut (impl AsyncWrite + Unpin),
        reader: VideoReader,
        session: &VideoSession<'_>,
        credit: Option<&crate::mirror::VideoCredit>,
    ) -> Result<()> {
        let credit = credit.filter(|credit| credit.limited());
        let VideoReader { live: mut rx, mut replay } = reader;
        if !replay.is_empty() {
            info!(frames = replay.len(), "New viewer starting from cached keyframe");
        }
        let mut last_generation = None;
        let mut last_sent_config: Option<Bytes> = None;
        let mut first_idr_sent = false;
        let mut replay_origin = replay.front().map(|packet| (packet.generation, packet.seq));

        // New clients can only start decoding at an IDR
        let mut wait_for_idr = true;
        let mut dropped: u64 = 0;
        let mut resync_requested = false;
        let mut healthy_delivery = None;

        let mut pending: VecDeque<VideoPacket> = VecDeque::new();
        let mut credit_wait = false;
        let mut last_committed = None;
        let mut held: Option<VideoPacket> = None;
        let mut live_gap = false;
        let mut live_closed = false;
        loop {
            // A credit wait must not force replay of an obsolete private GOP.
            // Use the same publication lock/cache as join recovery, preserving
            // every dependent frame after the newer complete entry point.
            if credit_wait {
                let state = session.sessions.state.lock().unwrap();
                let frontier = held.as_ref().or_else(|| pending.front())
                    .map(|packet| (packet.generation, packet.seq)).or(last_committed);
                if let (Some(start), Some((generation, seq))) = (state.gop.packets.front(), frontier) {
                    let distance = start.seq.wrapping_sub(seq);
                    if start.is_idr && start.codec_config.is_some()
                        && start.generation == state.generation
                        && (start.generation != generation || (distance > 0 && distance < (1 << 31)))
                    {
                        pending.clear();
                        held = None;
                        replay = state.gop.packets.clone();
                        rx = rx.resubscribe();
                        live_gap = false;
                        live_closed = false;
                        replay_origin = None;
                        wait_for_idr = true;
                        healthy_delivery = None;
                    }
                }
            }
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
            let retry = held.take();
            if retry.is_none() {
                if let Some(packet) = replay.pop_front() {
                    pending.push_front(packet);
                } else {
                    if live_gap {
                        wait_for_idr = true;
                        live_gap = false;
                    }
                    if pending.is_empty() {
                        if live_closed { break; }
                        match rx.recv().await {
                            Ok(packet) => pending.push_back(packet),
                            Err(broadcast::error::RecvError::Lagged(n)) => {
                                warn!("Client lagged {} frames, resuming at next IDR", n);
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
                                wait_for_idr = true;
                                dropped += n + pending.len() as u64;
                                pending.clear();
                            }
                            Err(_) => break,
                        }
                    }

                    let generation = session.sessions.allowed_generation(session.id);
                    pending.retain(|packet| Some(packet.generation) == generation);
                    if pending.len() > MAX_BACKLOG {
                        if let Some(pos) = pending
                            .iter()
                            .rposition(|packet| packet.is_idr)
                            .filter(|&pos| pos > 0)
                        {
                            dropped += pos as u64;
                            pending.drain(..pos);
                            healthy_delivery = None;
                        }
                    }
                    // Keep the private queue as shallow as the broadcast ring. If
                    // pictures must be discarded, wait for an independent entry point.
                    if pending.len() > VIDEO_QUEUE_CAPACITY {
                        let excess = pending.len() - VIDEO_QUEUE_CAPACITY;
                        pending.drain(..excess);
                        dropped += excess as u64;
                        wait_for_idr = true;
                    }
                    if credit.is_some() && bound_live_pending(&mut pending) {
                        wait_for_idr = true;
                    }
                }
            }

            let Some(packet) = retry.or_else(|| pending.pop_front()) else {
                continue;
            };
            if session.sessions.allowed_generation(session.id) != Some(packet.generation) {
                continue;
            }
            if last_generation != Some(packet.generation) {
                last_generation = Some(packet.generation);
                last_sent_config = None;
                wait_for_idr = true;
            }
            if wait_for_idr {
                healthy_delivery = None;
                if !packet.is_idr {
                    dropped += 1;
                    // Give a sole VAAPI reader a fresh start after losing
                    // its reference chain. Rearm only after healthy delivery.
                    if first_idr_sent
                        && !resync_requested
                        && !pending.iter().any(|packet| packet.is_idr)
                        && rx.is_empty()
                    {
                        resync_requested = session.request_resync(packet.generation);
                    }
                    continue;
                }
                if !session.sessions.begin_idr(session.id, packet.generation) {
                    continue;
                }
                if dropped > 0 {
                    info!("Resumed at IDR after dropping {} frames", dropped);
                    dropped = 0;
                }
                wait_for_idr = false;
            }
            let config = packet
                .codec_config
                .clone()
                .filter(|config| last_sent_config.as_ref() != Some(config));
            let wire_bytes = 9 + packet.data.len() + config.as_ref().map_or(0, |config| 5 + config.len());
            // Reserve this packet, then release the lock before any I/O. Its
            // deadline and early-ACK slot stay observable throughout the write.
            if let Some(credit) = credit {
                let changed = credit.mirror.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let reserved = credit.ledger.lock().await.reserve(packet.seq, wire_bytes, packet.is_idr);
                if reserved { credit.mirror.changed.notify_waiters(); }
                if !reserved {
                    if wire_bytes > crate::mirror::WINDOW && !packet.is_idr {
                        wait_for_idr = true;
                        dropped += 1;
                        continue;
                    }
                    held = Some(packet);
                    credit_wait = true;
                    tokio::select! {
                        _ = changed => {},
                        next = rx.recv(), if !live_closed => match next {
                            Ok(packet) => {
                                pending.push_back(packet);
                                live_gap |= bound_live_pending(&mut pending);
                            }
                            Err(broadcast::error::RecvError::Lagged(n)) => {
                                dropped += n + pending.len() as u64;
                                pending.clear();
                                live_gap = true;
                            }
                            Err(broadcast::error::RecvError::Closed) => live_closed = true,
                        }
                    }
                    continue;
                }
            }
            credit_wait = false;
            if let Some(config) = &config {
                info!("Sending codec config to client ({} bytes)", config.len());
            }
            // Once a config write starts, finish its paired IDR even if the
            // encoder changes generation before the write resumes.
            let written = Self::write_frame(socket, packet.seq, &packet.data, config.as_deref()).await;
            if let Some(credit) = credit {
                let mut ledger = credit.ledger.lock().await;
                if written.is_ok() { ledger.commit(packet.seq); }
                else { ledger.abort(); }
                credit.mirror.changed.notify_waiters();
            }
            written?;
            last_committed = Some((packet.generation, packet.seq));
            if config.is_some() {
                last_sent_config = config;
            }
            socket.flush().await?;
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
                    seq = packet.seq,
                    elapsed_ms = session.joined.elapsed().as_millis() as u64,
                    "First IDR sent after opening video session"
                );
            }
        }

        Ok(())
    }

    /// Best-effort: a kernel that refuses the hint is not a reason to fail the
    /// connection, it just means latency behaves as it did before.
    fn set_send_buffer(socket: &TcpStream, bytes: libc::c_int) {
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
    async fn write_frame(
        socket: &mut (impl AsyncWrite + Unpin),
        seq: u32,
        payload: &[u8],
        config: Option<&[u8]>,
    ) -> Result<()> {
        let mut frame_header = [0; 9];
        frame_header[..4].copy_from_slice(&((payload.len() + 5) as u32).to_be_bytes());
        frame_header[4] = PACKET_TYPE_FRAME;
        frame_header[5..].copy_from_slice(&seq.to_be_bytes());

        let mut config_header = [0; 5];
        let config_prefix: &[u8] = if let Some(config) = config {
            config_header[..4].copy_from_slice(&((config.len() + 1) as u32).to_be_bytes());
            config_header[4] = PACKET_TYPE_CONFIG;
            &config_header
        } else {
            &[]
        };

        // Let TCP send the slices together. The buffer chain tracks partial
        // writes without copying the encoded frame, including under backpressure.
        let mut wire = Buf::chain(config_prefix, config.unwrap_or_default())
            .chain(frame_header.as_slice())
            .chain(payload);
        while wire.has_remaining() {
            let written = tokio::time::timeout(VIDEO_WRITE_STALL_TIMEOUT, socket.write_buf(&mut wire))
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "video socket made no write progress")
                })??;
            if written == 0 {
                return Err(io::Error::from(io::ErrorKind::WriteZero).into());
            }
        }
        Ok(())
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
            data: Bytes::from_static(b"idr"),
            generation,
            is_idr: true,
            seq: 0,
            codec_config: Some(Bytes::from_static(b"config")),
        }
    }

    async fn read_wire_frame(client: &mut (impl tokio::io::AsyncRead + Unpin)) -> (u32, usize) {
        let mut bytes = 0;
        loop {
            let len = client.read_u32().await.unwrap() as usize;
            let mut packet = vec![0; len];
            client.read_exact(&mut packet).await.unwrap();
            bytes += len + 4;
            if packet[0] == PACKET_TYPE_FRAME {
                return (u32::from_be_bytes(packet[1..5].try_into().unwrap()), bytes);
            }
            assert_eq!(packet[0], PACKET_TYPE_CONFIG);
        }
    }

    async fn no_wire_bytes(client: &mut (impl tokio::io::AsyncRead + Unpin)) {
        assert!(tokio::time::timeout(Duration::from_millis(40), client.read_u8()).await.is_err());
    }

    #[tokio::test]
    async fn pan_render_credit_stops_wire_and_resumes_at_latest_complete_idr() {
        let mirror = crate::mirror::Mirror::new("b".repeat(64));
        mirror.set_pan(true);
        let control = mirror.control();
        let unrelated = crate::mirror::Mirror::new("c".repeat(64));
        let unrelated_control = unrelated.control();
        let sessions = Arc::new(VideoSessions::new(true));
        let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        let mut first = first_packet(0);
        first.data = Bytes::from(vec![0; crate::mirror::WINDOW - 20]);
        sessions.publish_first_vaapi_idr(&tx, first);
        let (session, reader) = sessions.join(&rx, Viewer::Mirror);
        let video = mirror.video().unwrap();
        let (mut client, mut writer) = tokio::io::duplex(1024);
        let receive = async {
        assert_eq!(read_wire_frame(&mut client).await, (0, crate::mirror::WINDOW));
        let delta = VideoPacket { seq: 1, is_idr: false, codec_config: None, ..first_packet(0) };
        sessions.publish_vaapi_packet(&tx, delta.clone());
        no_wire_bytes(&mut client).await;
        control.rendered(99).await;
        unrelated_control.rendered(0).await;
        no_wire_bytes(&mut client).await;
        sessions.publish_vaapi_packet(&tx, VideoPacket { seq: 2, ..first_packet(0) });
        for seq in 3..=20 {
            sessions.publish_vaapi_packet(&tx, VideoPacket { seq, ..delta.clone() });
        }
        no_wire_bytes(&mut client).await;
        control.rendered(0).await;
        tokio::time::timeout(Duration::from_secs(1), async {
            assert_eq!(read_wire_frame(&mut client).await, (2, 12));
            for seq in 3..=20 {
                assert_eq!(read_wire_frame(&mut client).await, (seq, 12));
            }
        }).await.unwrap();
        drop(tx);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(StreamServer::send_video_with_credit(&mut writer, reader, &session, Some(&video)), receive)
        }).await.unwrap();
        result.unwrap();
    }

    #[tokio::test]
    async fn one_large_idr_is_complete_and_only_pan_waits_for_its_ack() {
        // PAN mirror, Wi-Fi/USB mirror, and ordinary tablet video path.
        for path in 0..3 {
            let mirror = crate::mirror::Mirror::new("b".repeat(64));
            mirror.set_pan(path == 0);
            let control = mirror.control();
            let sessions = Arc::new(VideoSessions::new(true));
            let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
            let viewer = if path == 2 { Viewer::Tablet } else { Viewer::Mirror };
            let (session, reader) = sessions.join(&rx, viewer);
            let video = mirror.video().unwrap();
            let (mut client, mut writer) = tokio::io::duplex(1024);
            let receive = async {
            let mut first = first_packet(0);
            first.data = Bytes::from(vec![0; crate::mirror::WINDOW + 16 * 1024]);
            sessions.publish_first_vaapi_idr(&tx, first);
            assert_eq!(read_wire_frame(&mut client).await, (0, crate::mirror::WINDOW + 16 * 1024 + 20));
            sessions.publish_vaapi_packet(&tx, VideoPacket {
                seq: 1, is_idr: false, codec_config: None, ..first_packet(0)
            });
            if path == 0 {
                no_wire_bytes(&mut client).await;
                control.rendered(0).await;
            }
            tokio::time::timeout(Duration::from_secs(1), async {
                assert_eq!(read_wire_frame(&mut client).await, (1, 12));
            }).await.unwrap();
            drop(tx);
            };
            let credit = (path != 2).then_some(&video);
            let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(StreamServer::send_video_with_credit(&mut writer, reader, &session, credit), receive)
            }).await.unwrap();
            result.unwrap();
        }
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
    async fn pan_credit_preserves_replay_tail_when_live_queue_overflows() {
        let mirror = crate::mirror::Mirror::new("b".repeat(64));
        mirror.set_pan(true);
        let control = mirror.control();
        let video = mirror.video().unwrap();
        let sessions = VideoSessions::new(true);
        let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        let mut idr = first_packet(0);
        idr.data = Bytes::from(vec![0; crate::mirror::WINDOW - 20]);
        sessions.publish_first_vaapi_idr(&tx, idr);
        let delta = |seq| VideoPacket { seq, is_idr: false, codec_config: None, ..first_packet(0) };
        for seq in 1..=12 { sessions.publish_vaapi_packet(&tx, delta(seq)); }
        let (session, reader) = sessions.join(&rx, Viewer::Mirror);
        assert_eq!(reader.replay.len(), 13);
        let (mut wire, mut writer) = tokio::io::duplex(1024);
        let receive = async {
            assert_eq!(read_wire_frame(&mut wire).await, (0, crate::mirror::WINDOW));
            no_wire_bytes(&mut wire).await;
            // Overflow the live ring and the shared GOP's frame-count budget
            // while retaining the private, already complete replay tail.
            for seq in 13..=512 { sessions.publish_vaapi_packet(&tx, delta(seq)); }
            no_wire_bytes(&mut wire).await;
            control.rendered(0).await;
            for seq in 1..=12 { assert_eq!(read_wire_frame(&mut wire).await, (seq, 12)); }
            no_wire_bytes(&mut wire).await; // lost live dependencies are not sent
            sessions.publish_vaapi_packet(&tx, VideoPacket { seq: 600, ..first_packet(0) });
            sessions.publish_vaapi_packet(&tx, delta(601));
            assert_eq!(read_wire_frame(&mut wire).await, (600, 12));
            assert_eq!(read_wire_frame(&mut wire).await, (601, 12));
            drop(tx);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(StreamServer::send_video_with_credit(&mut writer, reader, &session, Some(&video)), receive)
        }).await.unwrap();
        result.unwrap();
    }

    #[test]
    fn credit_wait_live_queue_is_bounded_by_count_and_bytes() {
        let mut pending = VecDeque::new();
        for seq in 1..=1000 {
            pending.push_back(VideoPacket { seq, is_idr: false, ..first_packet(0) });
            bound_live_pending(&mut pending);
            assert!(pending.len() <= VIDEO_QUEUE_CAPACITY);
        }
        pending.clear();
        pending.push_back(VideoPacket {
            is_idr: false, data: Bytes::from(vec![0; JOIN_REPLAY_BYTES + 1]), ..first_packet(0)
        });
        assert!(bound_live_pending(&mut pending));
        assert!(pending.is_empty());
        // A single oversized independent packet remains the explicit exception.
        pending.push_back(VideoPacket { data: Bytes::from(vec![0; JOIN_REPLAY_BYTES + 1]), ..first_packet(0) });
        assert!(!bound_live_pending(&mut pending));
        pending.push_back(first_packet(0));
        assert!(bound_live_pending(&mut pending));
    }

    #[tokio::test]
    async fn pan_progressing_write_does_not_block_previous_ack_or_retirement() {
        let mirror = crate::mirror::Mirror::new("b".repeat(64));
        mirror.set_pan(true);
        let control = mirror.control();
        let video = mirror.video().unwrap();
        let sessions = VideoSessions::default();
        let (tx, rx) = broadcast::channel(8);
        let (session, reader) = sessions.join(&rx, Viewer::Mirror);
        sessions.publish_first_vaapi_idr(&tx, first_packet(0));
        sessions.publish_vaapi_packet(&tx, VideoPacket {
            seq: 1, is_idr: false, codec_config: None, data: Bytes::from(vec![0; 2048]), ..first_packet(0)
        });
        drop(tx);
        let (mut wire, mut writer) = tokio::io::duplex(1);
        let receive = async {
            assert_eq!(read_wire_frame(&mut wire).await, (0, 23));
            wire.read_u8().await.unwrap(); // second packet is in flight
            tokio::time::timeout(Duration::from_millis(100), control.rendered(0)).await.unwrap();
            assert!(!video.ledger.lock().await.allows(crate::mirror::WINDOW, false));
            let mut progress = 0;
            loop {
                tokio::time::sleep(Duration::from_millis(20)).await;
                if wire.read_u8().await.is_err() { break; }
                progress += 1;
            }
            assert!(progress > 10); // continuous progress, not a stalled write
        };
        let send = async {
            let result = tokio::select! {
                result = video.retired() => result,
                result = StreamServer::send_video_with_credit(&mut writer, reader, &session, Some(&video)) => result,
            };
            drop(writer); // never append another packet after this partial write
            assert!(result.unwrap_err().to_string().contains("timed out"));
        };
        tokio::time::timeout(Duration::from_secs(6), async { tokio::join!(send, receive); }).await.unwrap();
    }

    #[tokio::test]
    async fn pan_partial_frame_is_not_charged_and_early_ack_is_buffered() {
        for fail in [false, true] {
            let mirror = crate::mirror::Mirror::new("b".repeat(64));
            mirror.set_pan(true);
            let control = mirror.control();
            let video = mirror.video().unwrap();
            let sessions = VideoSessions::default();
            let (tx, rx) = broadcast::channel(8);
            let (session, reader) = sessions.join(&rx, Viewer::Mirror);
            sessions.publish_first_vaapi_idr(&tx, first_packet(0));
            drop(tx);
            let (mut wire, mut writer) = tokio::io::duplex(1);
            let receive = async {
                assert_eq!(wire.read_u8().await.unwrap(), 0);
                assert!(video.ledger.try_lock().is_ok());
                // An actual render callback may arrive before write_frame's
                // final await has returned on another runtime worker.
                tokio::time::timeout(Duration::from_millis(100), control.rendered(0)).await.unwrap();
                assert!(!video.ledger.lock().await.allows(1, false));
                if fail {
                    drop(wire);
                } else {
                    let mut tail = [0; 22];
                    wire.read_exact(&mut tail).await.unwrap();
                }
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(1), async {
                tokio::join!(StreamServer::send_video_with_credit(&mut writer, reader, &session, Some(&video)), receive)
            }).await.unwrap();
            assert_eq!(result.is_err(), fail);
            assert!(video.ledger.lock().await.allows(crate::mirror::WINDOW, false));
        }
    }

    #[tokio::test]
    async fn joining_viewer_gets_one_complete_gop_then_live_frames() {
        let sessions = VideoSessions::new(true);
        let (tx, rx) = broadcast::channel(8);
        let (_source, _) = sessions.join(&rx, Viewer::Tablet);
        let first = first_packet(0);
        sessions.publish_first_vaapi_idr(&tx, first.clone());
        let delta = |seq| VideoPacket {
            data: Bytes::from_static(b"p"),
            is_idr: false,
            generation: 0,
            codec_config: None,
            seq,
        };
        sessions.publish_vaapi_packet(&tx, delta(1));
        let (observer, reader) = sessions.join(&rx, Viewer::Tablet);
        sessions.publish_vaapi_packet(&tx, delta(2));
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
                StreamServer::write_frame(&mut writer, 10, b"idr", Some(b"config")),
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
    async fn mirror_video_token_cannot_select_another_source_port() {
        let mirror = crate::mirror::Mirror::new("b".repeat(64));
        mirror.set_source(Some(8892));
        let sessions = Arc::new(VideoSessions::new(true));
        let (_tx, rx) = broadcast::channel(8);
        let (mut client, server) = socket_pair().await;
        client.write_all(mirror.token.as_bytes()).await.unwrap();
        let result = StreamServer::handle_client(server, rx, sessions.clone(),
            StreamConfig { token: Some("a".repeat(64)), mirrors: vec![mirror], ..Default::default() },
            Arc::new(AtomicBool::new(false))).await;
        assert!(result.unwrap_err().to_string().contains("source"));
        assert!(sessions.state.lock().unwrap().peers.is_empty());
        let mut wire = Vec::new();
        client.read_to_end(&mut wire).await.unwrap();
        assert!(wire.is_empty());
    }

    #[tokio::test]
    async fn sole_mirror_starts_from_cached_video_without_restarting_the_source() {
        let sessions = Arc::new(VideoSessions::new(true));
        let (tx, rx) = broadcast::channel(8);
        sessions.publish_first_vaapi_idr(&tx, first_packet(0));
        let (mut client, server) = socket_pair().await;
        let token = "b".repeat(64);
        let mirror = crate::mirror::Mirror::new(token.clone());
        mirror.set_source(Some(8890));
        let request_idr = Arc::new(AtomicBool::new(false));
        client.write_all(token.as_bytes()).await.unwrap();
        let task = tokio::spawn(StreamServer::handle_client(
            server, rx, sessions.clone(),
            StreamConfig {
                token: Some("a".repeat(64)),
                mirrors: vec![mirror],
                ..Default::default()
            },
            request_idr.clone(),
        ));
        let mut frame = [0; 23];
        tokio::time::timeout(Duration::from_secs(3), client.read_exact(&mut frame)).await.unwrap().unwrap();
        assert_eq!(&frame, b"\0\0\0\x07\0config\0\0\0\x08\x01\0\0\0\0idr");
        assert!(!sessions.restart_if_alone(|| unreachable!()).unwrap());
        assert!(!request_idr.load(Ordering::SeqCst));
        drop(tx);
        task.await.unwrap().unwrap();
    }

    async fn check_generation_change_before_replay_starts(overflow: bool) {
        let sessions = VideoSessions::new(true);
        let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
        sessions.publish_vaapi_packet(&tx, first_packet(0));
        let (session, reader) = sessions.join(&rx, Viewer::Mirror);

        sessions.close_generation();
        let end = if overflow { 20 } else { 12 };
        for seq in 10_u32..=end {
            let mut packet = first_packet(1);
            packet.seq = seq;
            packet.is_idr = seq == 10;
            packet.codec_config = (seq == 10).then(|| Bytes::from_static(b"new"));
            sessions.publish_vaapi_packet(&tx, packet);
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
            let sessions = VideoSessions::new(true);
            let (tx, rx) = broadcast::channel(VIDEO_QUEUE_CAPACITY);
            let publish = |seq, is_idr, generation, config| {
                let mut packet = first_packet(generation);
                packet.seq = seq;
                packet.is_idr = is_idr;
                packet.codec_config = config;
                sessions.publish_vaapi_packet(&tx, packet);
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
        first.seq = latency.on_encoded();
        assert!(tx.send(first).is_ok());
        let reader = async {
            // Leave the rest of the old config write blocked while the
            // capture manager switches encoder generations.
            assert_eq!(wire.read_u8().await.unwrap(), 0);
            let mut stale = first_packet(0);
            stale.seq = latency.on_encoded();
            assert!(tx.send(stale).is_ok());
            sessions.close_generation();
            let mut next = first_packet(1);
            next.codec_config = Some(Bytes::from_static(b"new"));
            next.seq = latency.on_encoded();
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
