//! Authenticated media sharing between a tablet and local Linux devices.
use anyhow::{bail, Context, Result};
use futures_util::{FutureExt, SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use serde::{de::DeserializeOwned, Deserialize};
use sha2::Sha256;
use std::{
    io,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    sync::{Arc, Mutex as StdMutex, Weak},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpStream,
    process::{Child, Command},
    sync::{watch, Mutex},
    task::JoinHandle,
};
use tokio::time::Instant;
use tokio_tungstenite::{tungstenite::{Error as WebSocketError, Message}, WebSocketStream};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaKind {
    Microphone,
    Camera,
    Speaker,
}

impl MediaKind {
    fn wire_name(self) -> &'static str {
        match self {
            Self::Microphone => "microphone",
            Self::Camera => "camera",
            Self::Speaker => "speaker",
        }
    }

    pub fn from_path(path: &str) -> Option<Self> {
        match path {
            "/media/microphone" => Some(Self::Microphone),
            "/media/camera" => Some(Self::Camera),
            "/media/speaker" => Some(Self::Speaker),
            _ => None,
        }
    }

    fn label(self, instance: u32) -> String {
        let device = match self {
            Self::Microphone => "Microphone",
            Self::Camera => "Camera",
            Self::Speaker => "Speaker",
        };
        match instance {
            0 => format!("UScreen {device}"),
            _ => format!("UScreen {device} {}", instance + 1),
        }
    }

    fn validate_chunk(self, bytes: &[u8]) -> bool {
        !bytes.is_empty() && match self {
            Self::Microphone => bytes.len() <= 4096 && bytes.chunks_exact(2).remainder().is_empty(),
            Self::Camera => bytes.len() <= 32 * 1024,
            Self::Speaker => false,
        }
    }
}


/// Audio policy for the ADB route already committed to this speaker session.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum SpeakerRoute {
    #[default]
    Unspecified,
    BluetoothPan,
    ConfirmedNetwork,
}

impl SpeakerRoute {
    pub(crate) fn is_pan(self) -> bool {
        self == Self::BluetoothPan
    }

    fn buffer_ms(self) -> Option<u64> {
        match self {
            Self::BluetoothPan | Self::ConfirmedNetwork => Some(680),
            Self::Unspecified => None,
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Hello {
    Hello {
        nonce: String,
        #[serde(default)]
        speaker_chunks: bool,
        #[serde(default)]
        speaker_opus: bool,
        #[serde(default)]
        speaker_opus_72: bool,
        #[serde(default)]
        camera_sync: bool,
    },
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Proof {
    Auth {
        proof: String,
        #[serde(default)]
        rotation: u16,
    },
}

struct AuthenticatedMedia {
    rotation: u16,
    speaker: SpeakerFormat,
    camera_sync: bool,
}

mod camera;
mod speaker_opus;
mod speaker_queue;
use speaker_opus::{SpeakerOpusEncoder, SpeakerOpusMode};
use speaker_queue::{Packet as SpeakerPacket, SpeakerQueue, PCM_FRAME_BYTES, PCM_PACKET_BYTES, PCM_RATE};

enum SpeakerFormat {
    Pcm { chunks: bool },
    Opus(SpeakerOpusEncoder),
}

impl SpeakerFormat {
    fn ready_batch_limit(&self, route: SpeakerRoute) -> usize {
        match (route, self) {
            (SpeakerRoute::BluetoothPan, Self::Opus(_))
            | (SpeakerRoute::BluetoothPan | SpeakerRoute::ConfirmedNetwork, Self::Pcm { chunks: true }) => {
                READY_SPEAKER_BATCH_PACKETS
            }
            _ => 1,
        }
    }

    fn negotiate(kind: MediaKind, chunks: bool, opus: bool, opus_72: bool, prefer_opus: bool) -> Self {
        if kind == MediaKind::Speaker && prefer_opus {
            for mode in [opus_72.then_some(SpeakerOpusMode::Pan72), opus.then_some(SpeakerOpusMode::Legacy)]
                .into_iter().flatten()
            {
                match SpeakerOpusEncoder::open(mode) {
                    Ok(encoder) => return Self::Opus(encoder),
                    Err(error) => tracing::debug!("Could not open offered Bluetooth Opus mode: {error:#}"),
                }
            }
        }
        Self::Pcm { chunks: kind == MediaKind::Speaker && chunks }
    }

    fn capability(&self) -> Option<(&'static str, &'static str)> {
        match self {
            Self::Pcm { chunks: true } => Some(("speaker_chunks", ":speaker-chunks")),
            Self::Opus(encoder) => Some(match encoder.mode() {
                SpeakerOpusMode::Legacy => ("speaker_opus", ":speaker-opus-10ms"),
                SpeakerOpusMode::Pan72 => ("speaker_opus_72", ":speaker-opus-10ms-72kbps"),
            }),
            Self::Pcm { chunks: false } => None,
        }
    }
}

#[derive(Default)]
pub struct MediaSessions {
    microphone: Mutex<()>,
    camera: Mutex<()>,
    speaker: Mutex<()>,
}

impl MediaSessions {
    pub(crate) async fn serve_routed(
        &self,
        ws: WebSocketStream<TcpStream>,
        kind: MediaKind,
        instance: u32,
        token: Option<&str>,
        speaker_route: Option<watch::Receiver<SpeakerRoute>>,
        camera_sync_route: Option<watch::Receiver<Option<crate::CameraSyncRoute>>>,
    ) -> Result<()> {
        let Some(mut speaker_route) = speaker_route.filter(|_| kind == MediaKind::Speaker) else {
            return self.serve(ws, kind, instance, token, SpeakerRoute::Unspecified, camera_sync_route).await;
        };
        let route = *speaker_route.borrow_and_update();
        tokio::select! {
            biased;
            _ = speaker_route.changed() => Ok(()),
            result = self.serve(ws, kind, instance, token, route, camera_sync_route) => result,
        }
    }

    pub async fn serve(
        &self,
        mut ws: WebSocketStream<TcpStream>,
        kind: MediaKind,
        instance: u32,
        token: Option<&str>,
        speaker_route: SpeakerRoute,
        camera_sync_route: Option<watch::Receiver<Option<crate::CameraSyncRoute>>>,
    ) -> Result<()> {
        let Ok(settings) = authenticate(&mut ws, kind, token, speaker_route.is_pan()).await else {
            send_error(&mut ws, "Media sharing requires an authenticated UScreen host and tablet", false).await;
            return Ok(());
        };

        let mutex = match kind {
            MediaKind::Microphone => &self.microphone,
            MediaKind::Camera => &self.camera,
            MediaKind::Speaker => &self.speaker,
        };
        let Ok(_lease) = mutex.try_lock() else {
            send_error(&mut ws, "This tablet slot is already sharing this device", kind == MediaKind::Speaker).await;
            return Ok(());
        };

        if let Err(error) = publish(&mut ws, kind, instance, settings, speaker_route, camera_sync_route).await {
            // Drop a stalled speaker socket. Android retries EOF as a transport loss.
            if !error.is::<SpeakerConnectionLost>() {
                send_error(&mut ws, &error.to_string(), false).await;
            }
            tracing::warn!("Tablet {:?} (slot {}): {error:#}", kind, instance + 1);
        }
        Ok(())
    }
}

async fn auth_message<T: DeserializeOwned>(ws: &mut WebSocketStream<TcpStream>) -> Result<T> {
    match tokio::time::timeout(Duration::from_secs(3), ws.next()).await? {
        Some(Ok(Message::Text(text))) => Ok(serde_json::from_str(&text)?),
        _ => bail!("Media authentication message missing"),
    }
}

fn mac_hex(secret: &str, data: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(data.as_bytes());
    mac.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect()
}

async fn authenticate(
    ws: &mut WebSocketStream<TcpStream>,
    kind: MediaKind,
    secret: Option<&str>,
    prefer_opus: bool,
) -> Result<AuthenticatedMedia> {
    let secret = secret.context("Media authentication is disabled")?;
    let Hello::Hello { nonce, speaker_chunks, speaker_opus, speaker_opus_72, camera_sync } =
        auth_message(ws).await?;
    if nonce.len() != 64 || !nonce.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("Invalid media nonce");
    }
    let host_nonce = crate::runtime::random_hex()?;
    let speaker = SpeakerFormat::negotiate(kind, speaker_chunks, speaker_opus, speaker_opus_72, prefer_opus);
    let camera_sync = kind == MediaKind::Camera && camera_sync;
    // Bind the framing mode to both proofs while preserving the legacy transcript.
    let capability = if camera_sync {
        Some(("camera_sync", ":camera-sync"))
    } else {
        speaker.capability()
    };
    let framing = capability.map_or("", |(_, suffix)| suffix);
    let challenge = format!("uscreen-media-v1:{}:{nonce}:{host_nonce}{framing}", kind.wire_name());
    let mut response = serde_json::json!({
        "status": "challenge",
        "nonce": host_nonce,
        "proof": mac_hex(secret, &format!("{challenge}:host")),
    });
    if let Some((key, _)) = capability {
        response[key] = true.into();
    }
    tokio::time::timeout(Duration::from_secs(1), ws.send(Message::Text(response.to_string()))).await??;
    let Proof::Auth { proof, rotation } = auth_message(ws).await?;
    let expected = mac_hex(secret, &format!("{challenge}:tablet:{rotation}"));
    if !crate::runtime::token_matches(&expected, &proof) {
        bail!("Invalid media authentication");
    }
    Ok(AuthenticatedMedia { rotation, speaker, camera_sync })
}

async fn send_error(ws: &mut WebSocketStream<TcpStream>, message: &str, retryable: bool) {
    let mut response = serde_json::json!({"status": "error", "message": message});
    if retryable {
        response["retryable"] = true.into();
    }
    let _ = tokio::time::timeout(Duration::from_secs(1), ws.send(Message::Text(response.to_string()))).await;
}

pub(crate) fn camera_sync_route_current(route: Option<&watch::Receiver<Option<crate::CameraSyncRoute>>>) -> bool {
    route.is_some_and(|route| {
        let binding = route.borrow();
        matches!(route.has_changed(), Ok(false)) && binding.as_ref().is_some_and(crate::CameraSyncRoute::is_current)
    })
}

async fn publish(
    ws: &mut WebSocketStream<TcpStream>,
    kind: MediaKind,
    instance: u32,
    settings: AuthenticatedMedia,
    speaker_route: SpeakerRoute,
    camera_sync_route: Option<watch::Receiver<Option<crate::CameraSyncRoute>>>,
) -> Result<()> {
    let mut camera = None;
    let (mut command, start_error) = match kind {
        MediaKind::Microphone => (microphone_command(instance), "Could not start pw-cat (install PipeWire tools on the host)"),
        MediaKind::Camera => {
            let (command, device) = camera_command(instance, settings.rotation)?;
            camera = camera::Activity::new(&device);
            (command, "Could not start FFmpeg on the host")
        }
        MediaKind::Speaker => return play_on_tablet(ws, instance, settings.speaker, speaker_route).await,
    };
    let mut child = command.stdin(Stdio::piped()).stdout(Stdio::null()).kill_on_drop(true)
        .spawn().context(start_error)?;
    let mut stdin = child.stdin.take().context("Could not open the media publisher's input")?;
    // PipeWire errors, including a missing session daemon, often surface
    // before it accepts any PCM. Give the publisher a chance to report them.
    if kind == MediaKind::Microphone {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if child.try_wait()?.is_some() {
            bail!("Could not create the PipeWire microphone source");
        }
    }
    send_ready(ws, kind, instance, SpeakerRoute::Unspecified).await?;
    let mut deadline = Instant::now() + Duration::from_secs(8);
    let mut camera_sync = settings.camera_sync && !speaker_route.is_pan()
        && camera_sync_route_current(camera_sync_route.as_ref());
    let mut next_camera_sync = Instant::now();
    loop {
        tokio::select! {
            status = child.wait() => bail!("Linux media publisher stopped ({})", status?),
            (pending, reader_woke) = camera::Activity::changed(&mut camera) => {
                if reader_woke && camera_sync && Instant::now() >= next_camera_sync
                    && camera_sync_route_current(camera_sync_route.as_ref())
                {
                    next_camera_sync = Instant::now() + Duration::from_secs(1);
                    // This hint must never hold up incoming media. If it was
                    // queued but could not flush, stop issuing further hints.
                    camera_sync = matches!(
                        ws.send(Message::Text(r#"{"status":"camera_sync"}"#.into())).now_or_never(),
                        Some(Ok(())),
                    );
                }
                camera::write(&mut stdin, pending).await?;
            },
            data = tokio::time::timeout_at(deadline, ws.next()) => match data {
                Ok(Some(Ok(Message::Binary(bytes)))) if kind.validate_chunk(&bytes) => {
                    deadline = Instant::now() + Duration::from_secs(8);
                    if kind == MediaKind::Microphone {
                        // PipeWire suspends idle sources. A Linux pipe write up to
                        // PIPE_BUF (4096 B) is atomic, so drop the whole PCM chunk
                        // when the publisher can't accept it immediately.
                        if let Some(result) = stdin.write_all(&bytes).now_or_never() {
                            result.context("Could not write to the Linux microphone")?;
                        }
                    } else {
                        let bytes = bytes::Bytes::from(bytes);
                        let pending = match &mut camera {
                            Some(state) => state.input(bytes)?,
                            None => vec![bytes],
                        };
                        camera::write(&mut stdin, pending).await?;
                    }
                }
                Ok(Some(Ok(Message::Ping(_)))) => {
                    tokio::time::timeout(Duration::from_secs(1), ws.flush()).await??;
                }
                Ok(Some(Ok(Message::Pong(_)))) => {}
                Ok(Some(Ok(Message::Close(_)))) | Ok(None) | Ok(Some(Err(_))) => break,
                Ok(_) => bail!("Invalid tablet media packet"),
                Err(_) => bail!("No media received from the tablet"),
            }
        }
    }
    Ok(())
}

fn ready_response(kind: MediaKind, instance: u32, speaker_route: SpeakerRoute) -> serde_json::Value {
    let mut response = serde_json::json!({"status": "ready", "device": kind.label(instance)});
    if let Some(milliseconds) = speaker_route.buffer_ms().filter(|_| kind == MediaKind::Speaker) {
        response["speaker_buffer_ms"] = milliseconds.into();
        if speaker_route.is_pan() {
            response["speaker_buffer_profile"] = "bluetooth_pan".into();
        }
    }
    response
}

async fn send_ready(
    ws: &mut WebSocketStream<TcpStream>,
    kind: MediaKind,
    instance: u32,
    speaker_route: SpeakerRoute,
) -> Result<()> {
    let response = ready_response(kind, instance, speaker_route);
    tokio::time::timeout(Duration::from_secs(1), ws.send(Message::Text(response.to_string()))).await??;
    Ok(())
}

async fn play_on_tablet(
    ws: &mut WebSocketStream<TcpStream>,
    instance: u32,
    speaker: SpeakerFormat,
    speaker_route: SpeakerRoute,
) -> Result<()> {
    let mut child = start_speaker_capture(instance)
        .context("Could not start the PipeWire speaker capture")?;
    let stdout = child.stdout.take().context("Could not read the Linux speaker sink")?;
    let _combined_output = AllTabletSpeakers::acquire();
    send_ready(ws, MediaKind::Speaker, instance, speaker_route).await?;

    // A burst of short capture chunks must have the same continuity budget
    // as one of full-sized packets while the network catches up.
    let pcm_chunks = matches!(&speaker, SpeakerFormat::Pcm { chunks: true });
    let audio = SpeakerQueue::new(instance, speaker_route, pcm_chunks);
    let batch_packets = speaker.ready_batch_limit(speaker_route);
    let capture = async {
        match speaker {
            SpeakerFormat::Pcm { chunks } => capture_speaker_pcm(stdout, &audio, chunks, batch_packets).await,
            SpeakerFormat::Opus(encoder) => capture_speaker_opus(stdout, &audio, encoder, batch_packets).await,
        }
    };
    tokio::select! {
        status = child.wait() => bail!("Linux speaker sink stopped ({})", status?),
        result = capture => result,
        result = send_speaker_audio(ws, &audio, instance, speaker_route, batch_packets) => result,
    }
}

const SPEAKER_CAPTURE_IDLE: Duration = Duration::from_millis(40);
const SPEAKER_CAPTURE_BLOCK_FRAMES: usize = 4096;
const READY_SPEAKER_BATCH_PACKETS: usize = 4;

#[derive(Default)]
struct SpeakerCaptureIdle {
    audio_until: Option<Instant>,
}

impl SpeakerCaptureIdle {
    fn observe(&mut self, bytes: usize) {
        let now = Instant::now();
        let start = self.audio_until.unwrap_or(now).max(now);
        let duration = Duration::from_nanos(bytes as u64 * 1_000_000_000 / (PCM_FRAME_BYTES * PCM_RATE) as u64);
        // Cover a 4096-frame graph block without indefinitely deferring the
        // final samples when the pipe delivers a backlog all at once.
        let max_lead = Duration::from_nanos(SPEAKER_CAPTURE_BLOCK_FRAMES as u64 * 1_000_000_000 / PCM_RATE as u64);
        self.audio_until = Some((start + duration).min(now + max_lead));
    }

    fn deadline(&self) -> Instant {
        let minimum = Instant::now() + SPEAKER_CAPTURE_IDLE;
        // Allow one Opus frame of scheduling slack after the captured samples.
        self.audio_until.map_or(minimum, |end| minimum.max(end + Duration::from_millis(10)))
    }
}

async fn peek_speaker_input<'a>(
    source: &'a mut BufReader<impl AsyncRead + Unpin>, idle: Option<&SpeakerCaptureIdle>,
) -> Result<Option<&'a [u8]>> {
    // A buffered graph block already has samples for the next packet.
    let deadline = idle.filter(|_| source.buffer().is_empty()).map(SpeakerCaptureIdle::deadline);
    let read = source.fill_buf();
    let input = if let Some(deadline) = deadline {
        match tokio::time::timeout_at(deadline, read).await {
            Ok(result) => result,
            Err(_) => return Ok(None),
        }
    } else {
        read.await
    }
    .context("Could not read the Linux speaker sink")?;
    if input.is_empty() {
        bail!("Linux speaker sink closed");
    }
    Ok(Some(input))
}

// Pad whole stereo samples. Preserve an incomplete sample for the next packet.
fn pad_speaker_packet(pcm: &mut [u8], buffered: usize) -> ([u8; PCM_FRAME_BYTES - 1], usize) {
    let complete = buffered - buffered % PCM_FRAME_BYTES;
    let remainder = buffered - complete;
    let mut tail = [0; PCM_FRAME_BYTES - 1];
    tail[..remainder].copy_from_slice(&pcm[complete..buffered]);
    pcm[complete..].fill(0);
    (tail, remainder)
}

async fn capture_speaker_opus(
    stdout: impl AsyncRead + Unpin,
    audio: &SpeakerQueue,
    mut encoder: SpeakerOpusEncoder,
    batch_packets: usize,
) -> Result<()> {
    // Read a ready graph block once while still encoding and yielding in
    // Opus packet order. BufReader serves short reads immediately.
    let mut stdout = BufReader::with_capacity(SPEAKER_CAPTURE_BLOCK_FRAMES * PCM_FRAME_BYTES, stdout);
    let mut pcm = [0; speaker_opus::PCM_BYTES];
    let mode = encoder.mode();
    // Keep samples from consecutive PipeWire graph blocks contiguous even
    // when a block spans more than the minimum idle interval.
    let mut idle = SpeakerCaptureIdle::default();
    let mut buffered = 0;
    let mut flush_lookahead = false;
    let mut packets_since_yield = 0;
    loop {
        let idle_wait = (buffered >= PCM_FRAME_BYTES || flush_lookahead).then_some(&idle);
        if let Some(input) = peek_speaker_input(&mut stdout, idle_wait).await? {
            let count = input.len().min(pcm.len() - buffered);
            pcm[buffered..buffered + count].copy_from_slice(&input[..count]);
            stdout.consume(count);
            idle.observe(count);
            buffered += count;
            if buffered < pcm.len() {
                continue;
            }
        } else {
            idle = SpeakerCaptureIdle::default();
        }
        // The encoder retains some of the last samples even after an exact
        // 10 ms input packet. Send one silent packet when capture goes idle.
        flush_lookahead = buffered >= PCM_FRAME_BYTES;
        let (tail, remainder) = pad_speaker_packet(&mut pcm, buffered);
        // Every captured frame advances the source clock, including silence.
        audio.push_opus(encoder.encode(&pcm)?, mode);
        pcm[..remainder].copy_from_slice(&tail[..remainder]);
        buffered = remainder;
        // A single captured quantum can hold several Opus packets. Let the
        // socket drain them together while bounding capture work per poll.
        packets_since_yield += 1;
        if packets_since_yield == batch_packets {
            packets_since_yield = 0;
            tokio::task::yield_now().await;
        }
    }
}

async fn capture_speaker_pcm(
    stdout: impl AsyncRead + Unpin,
    audio: &SpeakerQueue,
    speaker_chunks: bool,
    batch_packets: usize,
) -> Result<()> {
    let mut stdout = BufReader::with_capacity(SPEAKER_CAPTURE_BLOCK_FRAMES * PCM_FRAME_BYTES, stdout);
    // 20 ms of 48 kHz stereo signed 16-bit PCM.
    let mut pcm = [0; PCM_PACKET_BYTES];
    let mut buffered = 0;
    let mut idle = SpeakerCaptureIdle::default();
    let mut packets_since_yield = 0;
    loop {
        let idle_wait = (!speaker_chunks && buffered >= PCM_FRAME_BYTES).then_some(&idle);
        match peek_speaker_input(&mut stdout, idle_wait).await? {
            Some(input) if speaker_chunks && buffered == 0 => {
                let count = input.len().min(pcm.len());
                let complete = count - count % PCM_FRAME_BYTES;
                if complete != 0 {
                    audio.push_pcm(&input[..complete]);
                }
                buffered = count - complete;
                pcm[..buffered].copy_from_slice(&input[complete..count]);
                stdout.consume(count);
                if complete == 0 {
                    continue;
                }
            }
            Some(input) => {
                let count = input.len().min(pcm.len() - buffered);
                pcm[buffered..buffered + count].copy_from_slice(&input[..count]);
                stdout.consume(count);
                if !speaker_chunks {
                    idle.observe(count);
                }
                buffered += count;
                if !speaker_chunks && buffered < pcm.len() {
                    continue;
                }
                let complete = buffered - buffered % PCM_FRAME_BYTES;
                if complete == 0 {
                    continue;
                }
                audio.push_pcm(&pcm[..complete]);
                pcm.copy_within(complete..buffered, 0);
                buffered -= complete;
            }
            None => {
                // A legacy receiver accepts only full 20 ms packets.
                idle = SpeakerCaptureIdle::default();
                let (tail, remainder) = pad_speaker_packet(&mut pcm, buffered);
                audio.push_pcm(&pcm);
                pcm[..remainder].copy_from_slice(&tail[..remainder]);
                buffered = remainder;
            }
        }
        // A pending pipe read already gives the socket a turn. Bound the
        // work when several chunks are buffered in one capture block.
        packets_since_yield += 1;
        if packets_since_yield == batch_packets {
            packets_since_yield = 0;
            tokio::task::yield_now().await;
        }
    }
}

#[derive(Debug)]
struct SpeakerConnectionLost;

impl std::fmt::Display for SpeakerConnectionLost {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Lost the tablet speaker connection")
    }
}

impl std::error::Error for SpeakerConnectionLost {}

fn speaker_socket_error(error: WebSocketError) -> anyhow::Error {
    let disconnected = matches!(error,
        WebSocketError::Io(_) | WebSocketError::ConnectionClosed | WebSocketError::AlreadyClosed
    );
    let error = anyhow::Error::new(error);
    if disconnected { error.context(SpeakerConnectionLost) } else { error }
}

#[derive(Default)]
struct SpeakerWriteWindow {
    start: Option<Instant>,
    frames: usize,
    packets: usize,
    flushes: usize,
    max_queue: Duration,
    max_write: Duration,
}

impl SpeakerWriteWindow {
    fn record(&mut self, frames: usize, packets: usize, queued: Instant, started: Instant, finished: Instant) -> Option<(Duration, Self)> {
        self.frames += frames;
        self.packets += packets;
        self.flushes += 1;
        self.max_queue = self.max_queue.max(started - queued);
        self.max_write = self.max_write.max(finished - started);
        let duration = finished - *self.start.get_or_insert(started);
        if duration < Duration::from_secs(5) {
            return None;
        }
        let report = std::mem::take(self);
        self.start = Some(finished);
        Some((duration, report))
    }
}

async fn write_speaker_batch(
    ws: &mut WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
    audio: &SpeakerQueue,
    mut packet: SpeakerPacket,
    batch_packets: usize,
) -> std::result::Result<(usize, usize), WebSocketError> {
    let mut frames = 0;
    let mut packets = 0;
    loop {
        frames += packet.frames;
        packets += 1;
        ws.feed(Message::Binary(packet.bytes)).await?;
        if packets >= batch_packets {
            break;
        }
        // Keep the original message boundaries. Share the socket write
        // only when another complete, unexpired message is already queued.
        let Some(next) = audio.try_recv() else { break };
        packet = next;
    }
    ws.flush().await?;
    Ok((frames, packets))
}

async fn send_speaker_audio(
    ws: &mut WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
    audio: &SpeakerQueue,
    instance: u32,
    route: SpeakerRoute,
    batch_packets: usize,
) -> Result<()> {
    let mut window = (route != SpeakerRoute::Unspecified).then(SpeakerWriteWindow::default);
    loop {
        tokio::select! {
            packet = audio.recv() => {
                let started = window.as_ref().map(|_| Instant::now());
                let queued = packet.queued;
                let (frames, packets) = tokio::time::timeout(Duration::from_secs(2),
                    write_speaker_batch(ws, audio, packet, batch_packets))
                    .await.context(SpeakerConnectionLost)
                    .context("Tablet speaker connection stopped accepting audio")?
                    .map_err(speaker_socket_error)?;
                if let (Some(window), Some(started)) = (&mut window, started) {
                    // This ends at the local WebSocket write, before ADB and Android playout.
                    if let Some((duration, report)) = window.record(frames, packets, queued, started, Instant::now()) {
                        tracing::info!(slot = instance + 1, ?route, window_ms = duration.as_millis() as u64,
                            sent_frames = report.frames, sent_packets = report.packets,
                            socket_flushes = report.flushes, queue_max_us = report.max_queue.as_micros() as u64,
                            write_max_us = report.max_write.as_micros() as u64, "Tablet speaker local socket counters");
                    }
                }
            },
            data = ws.next() => match data {
                Some(Ok(Message::Ping(_))) => {
                    tokio::time::timeout(Duration::from_secs(1), ws.flush())
                        .await.context(SpeakerConnectionLost).context("Could not flush tablet speaker pong")?
                        .map_err(speaker_socket_error)?;
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Err(error @ WebSocketError::Io(_))) => return Err(speaker_socket_error(error)),
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return Ok(()),
                _ => bail!("Invalid tablet speaker message"),
            }
        }
    }
}

/// Keeps the shared PipeWire sink available while a tablet shares its speaker.
struct AllTabletSpeakers {
    task: JoinHandle<()>,
}

impl Drop for AllTabletSpeakers {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl AllTabletSpeakers {
    fn acquire() -> Option<Arc<Self>> {
        static OUTPUT: StdMutex<Weak<AllTabletSpeakers>> = StdMutex::new(Weak::new());
        let mut output = OUTPUT.lock().ok()?;
        if let Some(active) = output.upgrade().filter(|owner| !owner.task.is_finished()) {
            return Some(active);
        }
        let task = tokio::spawn(Self::maintain());
        let sink = Arc::new(Self { task });
        *output = Arc::downgrade(&sink);
        Some(sink)
    }

    async fn maintain() {
        let mut delay = Duration::from_secs(1);
        let max_delay = Duration::from_secs(30);
        loop {
            let started = Instant::now();
            if let Some(process) = Self::start() {
                match Self::wait_for_exit(process).await {
                    Ok(status) => tracing::warn!("Play on all Tablets stopped ({status}); reopening the PipeWire sink"),
                    Err(error) => tracing::warn!("Play on all Tablets failed ({error}). Reopening the PipeWire sink"),
                }
            }
            if started.elapsed() >= max_delay {
                delay = Duration::from_secs(1);
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(max_delay);
        }
    }

    async fn wait_for_exit(mut process: Child) -> Result<ExitStatus> {
        let stderr = process.stderr.take().context("Missing pw-cli diagnostics")?;
        let mut diagnostics = BufReader::new(stderr);
        let load_error = async {
            let mut line = Vec::new();
            while diagnostics.read_until(b'\n', &mut line).await? != 0 {
                // pw-cli -m stays alive after a failed load-module command.
                if line.trim_ascii() == br#"Error: "Could not load module""# {
                    bail!("Could not load the PipeWire combine-stream module");
                }
                eprint!("{}", String::from_utf8_lossy(&line));
                line.clear();
            }
            std::future::pending().await
        };
        tokio::select! {
            status = process.wait() => Ok(status?),
            error = load_error => {
                let _ = process.kill().await;
                error
            }
        }
    }

    fn start() -> Option<Child> {
        // Let linked playback clients drive the graph. A virtual speaker
        // that asks for a driver can keep the fan-out running after playback.
        let arguments = r#"{
            combine.mode = sink
            node.name = uscreen-speaker-all
            node.description = "Play on all Tablets"
            combine.props = { audio.position = [ FL FR ] priority.session = 1 node.want-driver = false }
            stream.props = { node.dont-reconnect = true node.want-driver = false }
            stream.rules = [
                { matches = [ {
                    media.class = "Audio/Sink"
                    node.name = "~^uscreen-speaker-[0-9][0-9]*$"
                } ] actions = { create-stream = {} } }
            ]
        }"#;
        let process = Command::new("pw-cli")
            .args(["-m", "load-module", "libpipewire-module-combine-stream", arguments])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn();
        match process {
            Ok(process) => Some(process),
            Err(error) => {
                tracing::warn!("Could not start Play on all Tablets: {error}");
                None
            }
        }
    }
}

fn start_speaker_capture(instance: u32) -> io::Result<Child> {
    let node = format!("uscreen-speaker-{}", instance + 1);
    let label = MediaKind::Speaker.label(instance);
    if let Ok(executable) = std::env::current_exe() {
        let helper = executable.with_file_name("uscreen-speaker-capture");
        match Command::new(helper)
            .args([&node, &label])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
        {
            Ok(child) => return Ok(child),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    // Allow cargo-only builds to use the existing PipeWire capture command.
    let props = format!(
        "{{ node.name = {node} node.description = \"{label}\" media.class = Audio/Sink priority.session = 1 }}",
    );
    let spawn = |command: &mut Command| {
        command.args(["--record", "--raw", "--target", "0", "--rate", "48000", "--channels", "2",
                      "--format", "s16", "--latency", "20ms", "--properties", &props, "-"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
    };
    // pw-cat writes raw PCM through stdio. Flush every PipeWire chunk to the pipe.
    match spawn(Command::new("stdbuf").args(["-o0", "--", "pw-cat"])) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => spawn(&mut Command::new("pw-cat")),
        result => result,
    }
}

fn microphone_command(instance: u32) -> Command {
    let mut command = Command::new("pw-cat");
    let props = format!(
        "{{ media.class = \"Audio/Source\" node.name = \"uscreen-mic-{}\" node.description = \"{}\" node.virtual = true priority.session = 1 }}",
        instance + 1, MediaKind::Microphone.label(instance)
    );
    // Target 0 explicitly forbids connecting this stream to a playback sink.
    command.args(["--playback", "--raw", "--target=0", "--rate=48000", "--channels=1",
                  "--format=s16", "--latency=40ms", "--properties", &props, "-"]);
    command
}

fn camera_command(instance: u32, rotation: u16) -> Result<(Command, PathBuf)> {
    let filter = match rotation {
        0 => None,
        90 => Some("transpose=clock"),
        180 => Some("hflip,vflip"),
        270 => Some("transpose=cclock"),
        _ => bail!("Invalid tablet camera rotation"),
    };
    let label = MediaKind::Camera.label(instance);
    let device = loopback_device(&label).with_context(|| {
        format!("No V4L2 loopback device named {label}; set up v4l2loopback on the host")
    })?;
    Ok((camera::command(&device, filter), device))
}

fn loopback_device(label: &str) -> Result<PathBuf> {
    // A physically attached camera can also be named by udev. Only use
    // virtual video devices, never a physical webcam or a user-supplied path.
    let mut matches = std::fs::read_dir("/sys/devices/virtual/video4linux")?
        .flatten()
        .filter(|entry| {
            entry.file_name().to_str().is_some_and(|name| {
                name.strip_prefix("video").is_some_and(|index| index.parse::<u32>().is_ok())
            }) && std::fs::read_to_string(entry.path().join("name"))
                .is_ok_and(|name| name.trim_end() == label)
        });
    let device = matches.next().context("No matching virtual video device")?;
    if matches.next().is_some() {
        bail!("Multiple virtual cameras use the same label");
    }
    Ok(PathBuf::from("/dev").join(device.file_name()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn speaker_write_windows_separate_queue_wait_from_local_socket_time() {
        let mut window = SpeakerWriteWindow::default();
        let start = Instant::now();
        let queued = start + Duration::from_secs(5) - Duration::from_millis(80);
        assert!(window.record(480, 1, start, start, start + Duration::from_millis(1)).is_none());
        let (duration, report) = window.record(960, 2, queued, start + Duration::from_secs(5),
            start + Duration::from_secs(5) + Duration::from_millis(20)).unwrap();
        assert_eq!(duration, Duration::from_millis(5020));
        assert_eq!(report.frames, 1440);
        assert_eq!(report.packets, 3);
        assert_eq!(report.flushes, 2);
        assert_eq!(report.max_queue, Duration::from_millis(80));
        assert_eq!(report.max_write, Duration::from_millis(20));
        let resumed = start + Duration::from_secs(6);
        assert!(window.record(480, 1, resumed, resumed, resumed).is_none());
        assert_eq!(window.frames, 480);
        assert_eq!(window.max_write, Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn speaker_batches_ready_audio_without_waiting_or_changing_message_boundaries() {
        use std::{io, pin::Pin, task::{Context, Poll}};
        use tokio_tungstenite::tungstenite::{protocol::Role, WebSocket};

        #[derive(Default)]
        struct Writes(Vec<Vec<u8>>);
        impl AsyncRead for Writes {
            fn poll_read(self: Pin<&mut Self>, _: &mut Context<'_>, _: &mut tokio::io::ReadBuf<'_>) -> Poll<io::Result<()>> {
                Poll::Pending
            }
        }
        impl AsyncWrite for Writes {
            fn poll_write(mut self: Pin<&mut Self>, _: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
                self.0.push(data.to_vec());
                Poll::Ready(Ok(data.len()))
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let chunks = SpeakerFormat::Pcm { chunks: true };
        let legacy = SpeakerFormat::Pcm { chunks: false };
        for (opus, limit, expected_groups) in [
            (Some(SpeakerOpusMode::Pan72), 1, vec![1; 5]),
            (Some(SpeakerOpusMode::Pan72), READY_SPEAKER_BATCH_PACKETS, vec![4, 1]),
            (None, chunks.ready_batch_limit(SpeakerRoute::BluetoothPan), vec![4, 1]),
            (None, legacy.ready_batch_limit(SpeakerRoute::BluetoothPan), vec![1; 5]),
            (None, chunks.ready_batch_limit(SpeakerRoute::ConfirmedNetwork), vec![4, 1]),
            (None, legacy.ready_batch_limit(SpeakerRoute::ConfirmedNetwork), vec![1; 5]),
            (None, chunks.ready_batch_limit(SpeakerRoute::Unspecified), vec![1; 5]),
        ] {
            let frames_per_packet = if opus.is_some() { 480 } else { 512 };
            let packet_bytes = opus.map_or(frames_per_packet * PCM_FRAME_BYTES, SpeakerOpusMode::packet_bytes);
            let audio = SpeakerQueue::new(0, SpeakerRoute::Unspecified, false);
            for marker in 1..=5 {
                let bytes = vec![marker; packet_bytes];
                if let Some(mode) = opus {
                    audio.push_opus(bytes, mode);
                } else {
                    audio.push_pcm(&bytes);
                }
            }
            let mut ws = WebSocketStream::from_raw_socket(Writes::default(), Role::Server, None).await;
            let started = Instant::now();
            let mut observed = Vec::new();
            while let Some(first) = audio.try_recv() {
                let (frames, packets) = write_speaker_batch(&mut ws, &audio, first, limit).await.unwrap();
                assert_eq!(frames, packets * frames_per_packet);
                observed.push(packets);
            }
            assert_eq!(started.elapsed(), Duration::ZERO);
            assert_eq!(observed, expected_groups);
            let writes = &ws.get_ref().0;
            assert_eq!(writes.len(), expected_groups.len());
            let bytes = writes.concat();
            let mut tablet = WebSocket::from_raw_socket(io::Cursor::new(bytes), Role::Client, None);
            for marker in 1..=5 {
                assert_eq!(tablet.read().unwrap(), Message::Binary(vec![marker; packet_bytes]));
            }
        }
    }

    #[tokio::test]
    async fn network_speaker_capture_releases_a_bounded_batch_of_ready_pcm() {
        use std::{future::{Future, poll_fn}, task::Poll};

        let audio = SpeakerQueue::new(0, SpeakerRoute::ConfirmedNetwork, true);
        let limit = SpeakerFormat::Pcm { chunks: true }.ready_batch_limit(SpeakerRoute::ConfirmedNetwork);
        let pcm: Vec<_> = (1u8..=5).flat_map(|marker| [marker; PCM_PACKET_BYTES]).collect();
        let capture = capture_speaker_pcm(pcm.as_slice(), &audio, true, limit);
        tokio::pin!(capture);
        poll_fn(|cx| {
            assert!(capture.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        }).await;
        // Both the aligned PCM and the per-message order survive the batch.
        for marker in 1..=4 {
            let packet = audio.try_recv().expect("ready network PCM was not batched");
            assert_eq!(packet.bytes, vec![marker; PCM_PACKET_BYTES]);
            assert_eq!(packet.frames, PCM_PACKET_BYTES / PCM_FRAME_BYTES);
        }
        assert!(audio.try_recv().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn network_speaker_preserves_packets_during_short_write_stalls() {
        use tokio_tungstenite::tungstenite::protocol::Role;

        for (route, opus, packet_ms) in [
            (SpeakerRoute::ConfirmedNetwork, None, 20),
            (SpeakerRoute::BluetoothPan, Some(SpeakerOpusMode::Pan72), 10),
        ] {
            let (server, tablet) = tokio::io::duplex(1);
            let mut ws = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
            let mut tablet = WebSocketStream::from_raw_socket(tablet, Role::Client, None).await;
            let audio = Arc::new(SpeakerQueue::new(0, route, opus.is_none()));
            let outgoing = audio.clone();
            let sender = tokio::spawn(async move {
                send_speaker_audio(&mut ws, &outgoing, 0, route, READY_SPEAKER_BATCH_PACKETS).await
            });

            let packet_bytes = opus.map_or(PCM_PACKET_BYTES, SpeakerOpusMode::packet_bytes);
            let packets = (400 / packet_ms) as u8;
            for marker in 1..=packets {
                let bytes = vec![marker; packet_bytes];
                if let Some(mode) = opus {
                    audio.push_opus(bytes, mode);
                } else {
                    audio.push_pcm(&bytes);
                }
                tokio::time::advance(Duration::from_millis(packet_ms)).await;
            }

            tokio::time::timeout(Duration::from_secs(1), async {
                for marker in 1..=packets {
                    let message = tablet.next().await.unwrap().unwrap();
                    assert!(
                        matches!(message, Message::Binary(bytes)
                            if bytes.len() == packet_bytes && bytes.iter().all(|&byte| byte == marker)),
                        "short network stall discarded speaker packet {marker} on {route:?}",
                    );
                }
            }).await.unwrap();
            sender.abort();
            assert!(sender.await.unwrap_err().is_cancelled());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_speaker_write_is_a_retriable_connection_loss() {
        let (server, _tablet) = tokio::io::duplex(1);
        let mut ws = WebSocketStream::from_raw_socket(
            server, tokio_tungstenite::tungstenite::protocol::Role::Server, None,
        ).await;
        let audio = SpeakerQueue::new(0, SpeakerRoute::BluetoothPan, true);
        audio.push_pcm(&[1; PCM_FRAME_BYTES]);

        let started = Instant::now();
        let error = send_speaker_audio(&mut ws, &audio, 0, SpeakerRoute::BluetoothPan, 1).await.unwrap_err();
        assert_eq!(started.elapsed(), Duration::from_secs(2));
        assert!(error.is::<SpeakerConnectionLost>(), "{error:#}");
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_speaker_pong_is_a_retriable_connection_loss() {
        use tokio_tungstenite::tungstenite::protocol::Role;
        let (server, tablet) = tokio::io::duplex(1);
        let mut ws = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut tablet = WebSocketStream::from_raw_socket(tablet, Role::Client, None).await;
        let audio = SpeakerQueue::new(0, SpeakerRoute::Unspecified, false);

        let started = Instant::now();
        let (ping, result) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(tablet.send(Message::Ping(vec![])), send_speaker_audio(&mut ws, &audio, 0, SpeakerRoute::Unspecified, 1))
        }).await.unwrap();
        ping.unwrap();
        let error = result.unwrap_err();
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        assert!(error.is::<SpeakerConnectionLost>(), "{error:#}");
    }

    #[test]
    fn speaker_socket_error_marks_connection_io_without_marking_other_failures() {
        let write_error = speaker_socket_error(WebSocketError::Io(io::Error::from(io::ErrorKind::BrokenPipe)));
        assert!(write_error.is::<SpeakerConnectionLost>());
        assert!(!speaker_socket_error(WebSocketError::Utf8).is::<SpeakerConnectionLost>());
    }

    #[test]
    fn media_routes_and_pcm_limits_are_distinct_from_input() {
        assert_eq!(MediaKind::from_path("/"), None);
        assert_eq!(MediaKind::from_path("/media/camera"), Some(MediaKind::Camera));
        let mic = MediaKind::from_path("/media/microphone").unwrap();
        assert_eq!(mic.label(2), "UScreen Microphone 3");
        assert!(mic.validate_chunk(&[0; 1920]));
        assert!(!mic.validate_chunk(&[0; 3]));
        assert!(!mic.validate_chunk(&[0; 4098]));
        assert!(MediaKind::Camera.validate_chunk(&[0; 32768]));
        assert!(!MediaKind::Camera.validate_chunk(&[0; 32769]));
        let speaker = MediaKind::from_path("/media/speaker").unwrap();
        assert_eq!(speaker.label(2), "UScreen Speaker 3");
        assert!(!speaker.validate_chunk(&[0; 3840]));
    }

    #[test]
    fn hmac_sha256_matches_a_known_vector() {
        assert_eq!(
            mac_hex("key", "The quick brown fox jumps over the lazy dog"),
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
    }

    #[test]
    fn only_confirmed_wireless_speaker_ready_carries_the_buffer_hint() {
        for kind in [MediaKind::Speaker, MediaKind::Microphone, MediaKind::Camera] {
            for route in [SpeakerRoute::Unspecified, SpeakerRoute::BluetoothPan, SpeakerRoute::ConfirmedNetwork] {
                let ready = ready_response(kind, 0, route);
                assert_eq!(ready["status"], "ready");
                assert_eq!(ready["device"], kind.label(0));
                if kind == MediaKind::Speaker && route != SpeakerRoute::Unspecified {
                    assert_eq!(ready["speaker_buffer_ms"].as_u64(), Some(680));
                } else {
                    assert!(ready.get("speaker_buffer_ms").is_none());
                }
                let pan = kind == MediaKind::Speaker && route.is_pan();
                assert_eq!(
                    ready.get("speaker_buffer_profile").and_then(serde_json::Value::as_str),
                    pan.then_some("bluetooth_pan"),
                );
            }
        }
    }

    #[tokio::test]
    async fn camera_sync_is_bound_to_both_proofs_without_changing_legacy_media() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::{accept_async, client_async};

        for (kind, offer_sync, strip_client_suffix, offer_audio) in [
            (MediaKind::Camera, false, false, false),
            (MediaKind::Camera, true, false, false),
            (MediaKind::Camera, true, false, true),
            (MediaKind::Camera, true, true, false),
            (MediaKind::Microphone, true, false, true),
            (MediaKind::Speaker, true, false, false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let secret = "camera-sync-test";
            let selected = kind == MediaKind::Camera && offer_sync;
            let host = async {
                let (socket, _) = listener.accept().await.unwrap();
                let mut ws = accept_async(socket).await.unwrap();
                assert_eq!(
                    authenticate(&mut ws, kind, Some(secret), offer_audio).await.is_ok(),
                    !strip_client_suffix,
                );
            };
            let tablet = async {
                let socket = TcpStream::connect(address).await.unwrap();
                let (mut ws, _) = client_async(format!("ws://{address}"), socket).await.unwrap();
                let nonce = "a".repeat(64);
                let mut hello = serde_json::json!({"type": "hello", "nonce": nonce});
                if offer_sync {
                    hello["camera_sync"] = true.into();
                }
                if offer_audio {
                    hello["speaker_chunks"] = true.into();
                    hello["speaker_opus"] = true.into();
                    hello["speaker_opus_72"] = true.into();
                }
                ws.send(Message::Text(hello.to_string())).await.unwrap();
                let reply: serde_json::Value = auth_message(&mut ws).await.unwrap();
                assert_eq!(reply["camera_sync"].as_bool(), selected.then_some(true));
                assert!(reply.get("speaker_chunks").is_none());
                assert!(reply.get("speaker_opus").is_none());
                assert!(reply.get("speaker_opus_72").is_none());
                let host_nonce = reply["nonce"].as_str().unwrap();
                let legacy = format!("uscreen-media-v1:{}:{nonce}:{host_nonce}", kind.wire_name());
                let negotiated = if selected { format!("{legacy}:camera-sync") } else { legacy.clone() };
                assert_eq!(reply["proof"], mac_hex(secret, &format!("{negotiated}:host")));
                let transcript = if strip_client_suffix { &legacy } else { &negotiated };
                let proof = mac_hex(secret, &format!("{transcript}:tablet:0"));
                let auth = serde_json::json!({"type": "auth", "proof": proof});
                ws.send(Message::Text(auth.to_string())).await.unwrap();
            };
            tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(host, tablet) })
                .await.unwrap();
        }
    }

    #[tokio::test]
    async fn only_an_authenticated_busy_speaker_response_allows_retry() {
        use tokio::net::TcpListener;
        use tokio_tungstenite::{accept_async, client_async};

        let sessions = MediaSessions::default();
        let _speaker = sessions.speaker.lock().await;
        let _microphone = sessions.microphone.lock().await;
        let legacy_opus_available = SpeakerOpusEncoder::open(SpeakerOpusMode::Legacy).is_ok();
        let pan_72_available = SpeakerOpusEncoder::open(SpeakerOpusMode::Pan72).is_ok();
        use SpeakerRoute::{BluetoothPan as Pan, ConfirmedNetwork as Network, Unspecified};
        for (kind, valid_proof, retryable, route, chunks, opus, opus_72) in [
            (MediaKind::Speaker, false, false, Network, true, true, false),
            (MediaKind::Speaker, false, false, Pan, true, true, false),
            (MediaKind::Speaker, true, true, Pan, false, false, false),
            (MediaKind::Speaker, true, true, Unspecified, true, true, true),
            (MediaKind::Speaker, true, true, Network, true, true, true),
            (MediaKind::Speaker, true, true, Pan, true, true, false),
            (MediaKind::Speaker, true, true, Pan, true, true, true),
            (MediaKind::Speaker, false, false, Pan, true, true, true),
            (MediaKind::Microphone, true, false, Pan, true, true, true),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let secret = "media-session-test";
            let host = async {
                let (socket, _) = listener.accept().await.unwrap();
                let ws = accept_async(socket).await.unwrap();
                sessions.serve(ws, kind, 0, Some(secret), route, None).await.unwrap();
            };
            let tablet = async {
                let socket = TcpStream::connect(address).await.unwrap();
                let (mut ws, _) = client_async(format!("ws://{address}"), socket).await.unwrap();
                let nonce = "a".repeat(64);
                let mut hello = serde_json::json!({"type": "hello", "nonce": nonce});
                if chunks { hello["speaker_chunks"] = true.into(); }
                if opus { hello["speaker_opus"] = true.into(); }
                if opus_72 { hello["speaker_opus_72"] = true.into(); }
                if opus_72 { hello["camera_sync"] = true.into(); }
                ws.send(Message::Text(hello.to_string())).await.unwrap();
                let challenge: serde_json::Value = auth_message(&mut ws).await.unwrap();
                assert_eq!(challenge["status"], "challenge");
                assert!(challenge.get("speaker_buffer_ms").is_none());
                assert!(challenge.get("camera_sync").is_none());
                let host_nonce = challenge["nonce"].as_str().unwrap();
                let can_use_opus = kind == MediaKind::Speaker && route.is_pan();
                let agreed_72 = can_use_opus && pan_72_available && opus_72;
                let agreed_opus = can_use_opus && legacy_opus_available && opus && !agreed_72;
                let agreed_chunks = kind == MediaKind::Speaker && chunks && !agreed_opus && !agreed_72;
                assert_eq!(challenge["speaker_opus_72"].as_bool(), agreed_72.then_some(true));
                assert_eq!(challenge["speaker_opus"].as_bool(), agreed_opus.then_some(true));
                assert_eq!(challenge["speaker_chunks"].as_bool(), agreed_chunks.then_some(true));
                let framing = if agreed_72 { ":speaker-opus-10ms-72kbps" }
                    else if agreed_opus { ":speaker-opus-10ms" }
                    else if agreed_chunks { ":speaker-chunks" } else { "" };
                let transcript = format!("uscreen-media-v1:{}:{nonce}:{host_nonce}{framing}", kind.wire_name());
                assert_eq!(challenge["proof"], mac_hex(secret, &format!("{transcript}:host")));
                let proof = if valid_proof {
                    mac_hex(secret, &format!("{transcript}:tablet:0"))
                } else if agreed_72 {
                    let old_transcript = transcript.replace(":speaker-opus-10ms-72kbps", ":speaker-opus-10ms");
                    mac_hex(secret, &format!("{old_transcript}:tablet:0"))
                } else {
                    "0".repeat(64)
                };
                let auth = serde_json::json!({"type": "auth", "proof": proof});
                ws.send(Message::Text(auth.to_string())).await.unwrap();
                let response: serde_json::Value = auth_message(&mut ws).await.unwrap();
                assert_eq!(response["status"], "error");
                assert!(response.get("speaker_buffer_ms").is_none());
                assert_eq!(response.get("retryable").and_then(serde_json::Value::as_bool), retryable.then_some(true));
            };
            tokio::time::timeout(Duration::from_secs(2), async { tokio::join!(host, tablet) })
                .await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn opus_preserves_pipewire_samples_with_one_source_read_per_capture_block() {
        use SpeakerOpusMode::{Legacy, Pan72};
        use std::{pin::Pin, sync::atomic::{AtomicUsize, Ordering}, task::{Context, Poll}};
        use tokio::io::ReadBuf;

        struct CountReads<R> {
            reader: R,
            reads: Arc<AtomicUsize>,
        }

        impl<R: AsyncRead + Unpin> AsyncRead for CountReads<R> {
            fn poll_read(
                mut self: Pin<&mut Self>, cx: &mut Context<'_>, output: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                let before = output.filled().len();
                let read = Pin::new(&mut self.reader).poll_read(cx, output);
                if matches!(read, Poll::Ready(Ok(()))) && output.filled().len() > before {
                    self.reads.fetch_add(1, Ordering::Relaxed);
                }
                read
            }
        }

        let quanta = [
            (Legacy, 512usize), (Legacy, 1024), (Legacy, 2048), (Legacy, 4096),
            (Pan72, 512), (Pan72, 1024), (Pan72, 2048), (Pan72, 4096),
        ];
        let mut read_counts = Vec::new();
        for (mode, quantum_frames) in quanta {
            let block = vec![27; quantum_frames * PCM_FRAME_BYTES];
            let (mut writer, reader) = tokio::io::duplex(block.len() * 2);
            let reads = Arc::new(AtomicUsize::new(0));
            let reader = CountReads { reader, reads: reads.clone() };
            let packets = Arc::new(SpeakerQueue::new(0, SpeakerRoute::Unspecified, false));
            let audio = packets.clone();
            let Ok(encoder) = SpeakerOpusEncoder::open(mode) else { continue };
            let batch_packets = if matches!(mode, Pan72) { READY_SPEAKER_BATCH_PACKETS } else { 1 };
            let mut capture = tokio::spawn(async move { capture_speaker_opus(reader, &audio, encoder, batch_packets).await });

            // Both inputs contain a whole number of 480-sample Opus frames.
            let blocks = 15;
            let source_packets = blocks * block.len() / speaker_opus::PCM_BYTES;
            let period = Duration::from_secs_f64(quantum_frames as f64 / PCM_RATE as f64);
            let source = tokio::spawn(async move {
                let start = Instant::now();
                for index in 0..blocks {
                    tokio::time::sleep_until(start + period * index as u32).await;
                    writer.write_all(&block).await.unwrap();
                }
                // Leave the source open long enough to flush the codec
                // lookahead without treating PipeWire shutdown as inactivity.
                tokio::time::sleep(Duration::from_millis(100)).await;
                drop(writer);
            });

            let mut count = 0;
            loop {
                tokio::select! {
                    biased;
                    packet = packets.recv() => {
                        assert_eq!(packet.bytes.len(), mode.packet_bytes());
                        assert_eq!(packet.frames, 480);
                        count += 1;
                    }
                    result = &mut capture => {
                        assert_eq!(result.unwrap().unwrap_err().to_string(), "Linux speaker sink closed");
                        break;
                    }
                }
            }
            source.await.unwrap();
            assert_eq!(count, source_packets + 1, "quantum size: {quantum_frames}");
            read_counts.push((mode.packet_bytes(), quantum_frames, reads.load(Ordering::Relaxed), blocks));
        }
        assert!(read_counts.iter().all(|(_, _, reads, blocks)| reads == blocks),
            "expected one source read per block (packet bytes, frames, reads, blocks): {read_counts:?}");
    }

    #[tokio::test]
    async fn opus_sends_a_short_speaker_burst_when_pipewire_goes_idle() {
        let mode = SpeakerOpusMode::Legacy;
        let Ok(encoder) = SpeakerOpusEncoder::open(mode) else { return };
        let (mut writer, reader) = tokio::io::duplex(16);
        let packets = Arc::new(SpeakerQueue::new(0, SpeakerRoute::Unspecified, false));
        let audio = packets.clone();
        let capture = tokio::spawn(async move { capture_speaker_opus(reader, &audio, encoder, 1).await });
        writer.write_all(&[1, 2, 3, 4, 5]).await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(1), packets.recv()).await.unwrap();
        assert_eq!(first.bytes.len(), mode.packet_bytes());
        writer.write_all(&[6, 7, 8]).await.unwrap();
        let second = tokio::time::timeout(Duration::from_secs(1), packets.recv()).await.unwrap();
        assert_eq!(second.bytes.len(), mode.packet_bytes());
        let lookahead = tokio::time::timeout(Duration::from_secs(1), packets.recv()).await.unwrap();
        assert_eq!(lookahead.bytes.len(), mode.packet_bytes());
        assert!(tokio::time::timeout(Duration::from_millis(40), packets.recv()).await.is_err());
        drop(writer);
        assert!(capture.await.unwrap().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn opus_preserves_source_silence_and_stops_when_capture_goes_idle() {
        let mode = SpeakerOpusMode::Legacy;
        let Ok(encoder) = SpeakerOpusEncoder::open(mode) else { return };
        let mut reference = SpeakerOpusEncoder::open(mode).unwrap();
        let (mut writer, reader) = tokio::io::duplex(speaker_opus::PCM_BYTES);
        let packets = Arc::new(SpeakerQueue::new(0, SpeakerRoute::Unspecified, false));
        let audio = packets.clone();
        let capture = tokio::spawn(async move { capture_speaker_opus(reader, &audio, encoder, 1).await });

        async fn receive(packets: &SpeakerQueue) -> Vec<u8> {
            tokio::time::timeout(Duration::from_millis(100), packets.recv()).await
                .expect("a captured Opus frame must retain its place in the source timeline").bytes
        }

        let tone = [27; speaker_opus::PCM_BYTES];
        let silence = [0; speaker_opus::PCM_BYTES];
        assert!(tokio::time::timeout(Duration::from_secs(1), packets.recv()).await.is_err());
        writer.write_all(&tone).await.unwrap();
        assert_eq!(receive(&packets).await, reference.encode(&tone).unwrap());

        // Keep a 300 ms pause in the source even while the track is buffered.
        for _ in 0..30 {
            writer.write_all(&silence).await.unwrap();
            assert_eq!(receive(&packets).await, reference.encode(&silence).unwrap());
        }
        let next_tone = [61; speaker_opus::PCM_BYTES];
        writer.write_all(&next_tone).await.unwrap();
        assert_eq!(receive(&packets).await, reference.encode(&next_tone).unwrap());

        // Drain the encoder's lookahead once. An incomplete stereo sample
        // must wait for its remaining byte, even when the pipe stays open.
        writer.write_all(&[0, 0, 1]).await.unwrap();
        assert_eq!(receive(&packets).await, reference.encode(&silence).unwrap());
        assert!(tokio::time::timeout(Duration::from_secs(1), packets.recv()).await.is_err());
        writer.write_all(&[0]).await.unwrap();
        let mut quiet = silence;
        quiet[2] = 1;
        assert_eq!(receive(&packets).await, reference.encode(&quiet).unwrap());
        assert_eq!(receive(&packets).await, reference.encode(&silence).unwrap());

        assert!(tokio::time::timeout(Duration::from_secs(1), packets.recv()).await.is_err());
        drop(writer);
        assert_eq!(capture.await.unwrap().unwrap_err().to_string(), "Linux speaker sink closed");
    }

    #[tokio::test]
    async fn speaker_chunks_send_short_audio_without_splitting_stereo_frames() {
        let (mut writer, reader) = tokio::io::duplex(3);
        let packets = Arc::new(SpeakerQueue::new(0, SpeakerRoute::Unspecified, true));
        let audio = packets.clone();
        let capture = tokio::spawn(async move { capture_speaker_pcm(reader, &audio, true, 1).await });
        writer.write_all(&[1, 2, 3, 4, 5, 6, 7, 8]).await.unwrap();
        let received = tokio::time::timeout(Duration::from_secs(1), async {
            let mut received = Vec::new();
            while received.len() < 8 {
                let packet = packets.recv().await.bytes;
                assert_eq!(packet.len() % PCM_FRAME_BYTES, 0);
                received.extend(packet);
            }
            received
        }).await.unwrap();
        assert_eq!(received, [1, 2, 3, 4, 5, 6, 7, 8]);
        drop(writer);
        assert!(capture.await.unwrap().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn speaker_chunks_hold_a_partial_frame_after_sending_ready_pcm() {
        let (mut writer, reader) = tokio::io::duplex(16);
        let packets = SpeakerQueue::new(0, SpeakerRoute::Unspecified, true);
        let verify = async {
            writer.write_all(&[1, 2, 3, 4, 5, 6, 7]).await.unwrap();
            let first = tokio::time::timeout(Duration::from_millis(5), packets.recv()).await.unwrap();
            assert_eq!(first.bytes, [1, 2, 3, 4]);
            assert!(packets.try_recv().is_none());
            writer.write_all(&[8, 9, 10, 11, 12]).await.unwrap();
            let second = tokio::time::timeout(Duration::from_millis(5), packets.recv()).await.unwrap();
            assert_eq!(second.bytes, [5, 6, 7, 8, 9, 10, 11, 12]);
            drop(writer);
        };
        let (capture, ()) = tokio::join!(capture_speaker_pcm(reader, &packets, true, 1), verify);
        assert_eq!(capture.unwrap_err().to_string(), "Linux speaker sink closed");
    }

    #[tokio::test(start_paused = true)]
    async fn legacy_pcm_releases_an_idle_clip_without_splitting_stereo_samples() {
        let (mut writer, reader) = tokio::io::duplex(16);
        let packets = Arc::new(SpeakerQueue::new(0, SpeakerRoute::Unspecified, false));
        let audio = packets.clone();
        let capture = tokio::spawn(async move { capture_speaker_pcm(reader, &audio, false, 1).await });

        writer.write_all(&[1, 2, 3]).await.unwrap();
        assert!(tokio::time::timeout(Duration::from_millis(80), packets.recv()).await.is_err());
        for (input, sample) in [([4, 5, 6], [1, 2, 3, 4]), ([7, 8, 9], [5, 6, 7, 8])] {
            writer.write_all(&input).await.unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(20), packets.recv()).await.is_err());
            let packet = tokio::time::timeout(Duration::from_millis(30), packets.recv()).await
                .expect("legacy PCM must emit the held samples when capture goes idle");
            assert_eq!(packet.bytes.len(), PCM_PACKET_BYTES);
            assert_eq!(packet.frames, PCM_PACKET_BYTES / PCM_FRAME_BYTES);
            assert_eq!(&packet.bytes[..PCM_FRAME_BYTES], &sample);
            assert!(packet.bytes[PCM_FRAME_BYTES..].iter().all(|&byte| byte == 0));
        }
        assert!(tokio::time::timeout(Duration::from_millis(120), packets.recv()).await.is_err());
        drop(writer);
        assert_eq!(capture.await.unwrap().unwrap_err().to_string(), "Linux speaker sink closed");
    }

    #[tokio::test(start_paused = true)]
    async fn legacy_pcm_does_not_pad_between_capture_quanta() {
        let (mut writer, reader) = tokio::io::duplex(PCM_PACKET_BYTES);
        let packets = Arc::new(SpeakerQueue::new(0, SpeakerRoute::Unspecified, false));
        let audio = packets.clone();
        let capture = tokio::spawn(async move { capture_speaker_pcm(reader, &audio, false, 1).await });
        let expected = [23, 51, 82].repeat(PCM_PACKET_BYTES / 3);
        let mut quanta = expected.chunks_exact(PCM_PACKET_BYTES / 3);
        for quantum in quanta.by_ref().take(2) {
            writer.write_all(quantum).await.unwrap();
            assert!(tokio::time::timeout(Duration::from_millis(25), packets.recv()).await.is_err());
        }
        writer.write_all(quanta.next().unwrap()).await.unwrap();
        let whole = tokio::time::timeout(Duration::from_millis(5), packets.recv()).await
            .expect("a full legacy packet must be forwarded immediately");
        assert_eq!(whole.bytes, expected);
        assert!(tokio::time::timeout(Duration::from_millis(80), packets.recv()).await.is_err());
        drop(writer);
        assert!(capture.await.unwrap().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn legacy_pcm_does_not_pad_between_large_capture_quanta() {
        let quantum_frames = 2048;
        let quantum_bytes = quantum_frames as usize * PCM_FRAME_BYTES;
        let quantum_period = Duration::from_secs_f64(f64::from(quantum_frames) / PCM_RATE as f64);
        let input: Vec<_> = (1..=15 * quantum_frames).flat_map(i32::to_le_bytes).collect();
        let (mut writer, reader) = tokio::io::duplex(quantum_bytes);
        let packets = SpeakerQueue::new(0, SpeakerRoute::Unspecified, false);
        let source = async {
            let start = Instant::now();
            for (index, quantum) in input.chunks_exact(quantum_bytes).enumerate() {
                tokio::time::sleep_until(start + quantum_period * index as u32).await;
                writer.write_all(quantum).await.unwrap();
            }
            drop(writer);
        };
        let verify = async {
            for expected in input.chunks_exact(PCM_PACKET_BYTES) {
                let packet = tokio::time::timeout(Duration::from_millis(100), packets.recv()).await.unwrap();
                assert!(packet.bytes == expected, "PCM was padded between PipeWire blocks");
            }
            assert!(packets.try_recv().is_none());
        };
        let (_, capture, ()) = tokio::join!(source, capture_speaker_pcm(reader, &packets, false, 1), verify);
        assert_eq!(capture.unwrap_err().to_string(), "Linux speaker sink closed");
    }

    #[tokio::test]
    async fn speaker_pcm_keeps_several_pipewire_quanta_while_the_sender_stalls() {
        let (mut writer, reader) = tokio::io::duplex(8192);
        let packets = Arc::new(SpeakerQueue::new(0, SpeakerRoute::Unspecified, true));
        let audio = packets.clone();
        let capture = tokio::spawn(async move { capture_speaker_pcm(reader, &audio, true, 1).await });
        let input: Vec<_> = (0..6 * 1024u32).flat_map(u32::to_le_bytes).collect();
        let received = tokio::time::timeout(Duration::from_secs(1), async {
            for quantum in input.chunks(1024 * PCM_FRAME_BYTES) {
                writer.write_all(quantum).await.unwrap();
                tokio::task::yield_now().await;
            }
            drop(writer);
            assert!(capture.await.unwrap().is_err());

            let mut received = Vec::new();
            while received.len() < input.len() {
                let packet = packets.recv().await.bytes;
                assert!(packet.len() <= PCM_PACKET_BYTES);
                assert_eq!(packet.len() % PCM_FRAME_BYTES, 0);
                received.extend(packet);
            }
            received
        }).await.unwrap();
        assert_eq!(received, input);
    }

}
