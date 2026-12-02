use super::speaker_opus;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

pub(super) const PCM_FRAME_BYTES: usize = 4;
pub(super) const PCM_PACKET_BYTES: usize = 3840;
const PCM_RATE: usize = 48_000;
const BACKLOG_MS: usize = 240;
const BACKLOG_FRAMES: usize = PCM_RATE * BACKLOG_MS / 1000;
const BACKLOG_AGE: Duration = Duration::from_millis(BACKLOG_MS as u64);
const PCM_PACKET_DURATION: Duration = Duration::from_millis(20);
const LOSS_REPORT_INTERVAL: Duration = Duration::from_secs(5);

pub(super) struct Packet {
    pub(super) bytes: Vec<u8>,
    pub(super) frames: usize,
    pub(super) queued: Instant,
    pcm: bool,
}

#[derive(Default)]
struct Backlog {
    packets: VecDeque<Packet>,
    frames: usize,
    unreported_loss: usize,
    last_loss_report: Option<Instant>,
}

impl Backlog {
    fn discard_front(&mut self) {
        if let Some(packet) = self.packets.pop_front() {
            self.frames -= packet.frames;
            self.unreported_loss += packet.frames;
        }
    }

    fn discard_expired(&mut self, now: Instant) {
        while self
            .packets
            .front()
            .is_some_and(|packet| now.saturating_duration_since(packet.queued) >= BACKLOG_AGE)
        {
            self.discard_front();
        }
    }

    fn push(&mut self, mut packet: Packet, now: Instant) {
        self.discard_expired(now);
        while self.frames + packet.frames > BACKLOG_FRAMES {
            self.discard_front();
        }
        self.frames += packet.frames;
        // An arbitrary pipe read may be as short as one stereo frame. Pack
        // adjacent pending PCM reads into one legal WebSocket message so the
        // backlog is governed by audio duration even with tiny source chunks.
        if let Some(tail) = self.packets.back_mut().filter(|tail| {
            packet.pcm
                && tail.pcm
                && tail.bytes.len() + packet.bytes.len() <= PCM_PACKET_BYTES
                && now.saturating_duration_since(tail.queued) < PCM_PACKET_DURATION
        }) {
            tail.frames += packet.frames;
            tail.bytes.append(&mut packet.bytes);
        } else {
            self.packets.push_back(packet);
        }
    }

    fn pop(&mut self, now: Instant) -> Option<Packet> {
        self.discard_expired(now);
        let packet = self.packets.pop_front()?;
        self.frames -= packet.frames;
        Some(packet)
    }

    fn loss_report(&mut self, now: Instant) -> Option<usize> {
        if self.unreported_loss == 0
            || self
                .last_loss_report
                .is_some_and(|last| now.saturating_duration_since(last) < LOSS_REPORT_INTERVAL)
        {
            return None;
        }
        self.last_loss_report = Some(now);
        Some(std::mem::take(&mut self.unreported_loss))
    }
}

/// One capture source and one socket share an ordered, bounded audio backlog.
pub(super) struct SpeakerQueue {
    instance: u32,
    backlog: Mutex<Backlog>,
    available: Notify,
}

impl SpeakerQueue {
    pub(super) fn new(instance: u32) -> Self {
        Self {
            instance,
            backlog: Mutex::default(),
            available: Notify::new(),
        }
    }

    pub(super) fn push_pcm(&self, bytes: Vec<u8>) {
        debug_assert!(!bytes.is_empty() && bytes.len() <= PCM_PACKET_BYTES);
        debug_assert_eq!(bytes.len() % PCM_FRAME_BYTES, 0);
        let frames = bytes.len() / PCM_FRAME_BYTES;
        self.push(bytes, frames, true);
    }

    pub(super) fn push_opus(&self, bytes: Vec<u8>, mode: speaker_opus::SpeakerOpusMode) {
        debug_assert_eq!(bytes.len(), mode.packet_bytes());
        self.push(bytes, speaker_opus::PCM_BYTES / PCM_FRAME_BYTES, false);
    }

    fn push(&self, bytes: Vec<u8>, frames: usize, pcm: bool) {
        let now = Instant::now();
        let loss = {
            let mut queue = self.backlog.lock().unwrap();
            queue.push(Packet { bytes, frames, queued: now, pcm }, now);
            queue.loss_report(now)
        };
        self.report_loss(loss);
        self.available.notify_one();
    }

    pub(super) async fn recv(&self) -> Packet {
        loop {
            let now = Instant::now();
            let (packet, loss) = {
                let mut queue = self.backlog.lock().unwrap();
                (queue.pop(now), queue.loss_report(now))
            };
            self.report_loss(loss);
            if let Some(packet) = packet {
                return packet;
            }
            self.available.notified().await;
        }
    }

    fn report_loss(&self, loss: Option<usize>) {
        if let Some(discarded_frames) = loss {
            tracing::warn!(
                slot = self.instance + 1,
                discarded_frames,
                "Tablet speaker backlog discarded late audio"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pcm(frames: usize, marker: u8, queued: Instant) -> Packet {
        Packet {
            bytes: vec![marker; frames * PCM_FRAME_BYTES],
            frames,
            queued,
            pcm: true,
        }
    }

    #[test]
    fn short_pcm_reads_coalesce_without_reordering_or_splitting_frames() {
        let now = Instant::now();
        let mut backlog = Backlog::default();
        for marker in 0..100u8 {
            backlog.push(pcm(3, marker, now), now);
        }
        let packet = backlog.pop(now).unwrap();
        assert_eq!(packet.frames, 300);
        assert!(packet.bytes.chunks_exact(12).enumerate()
            .all(|(marker, bytes)| bytes == [marker as u8; 12]));
        assert!(backlog.pop(now).is_none());
    }

    #[test]
    fn an_overflow_keeps_the_newest_bounded_source_audio() {
        let now = Instant::now();
        let mut backlog = Backlog::default();
        for marker in 0..15u8 {
            backlog.push(pcm(960, marker, now), now);
        }
        assert_eq!(backlog.frames, BACKLOG_FRAMES);
        assert_eq!(backlog.loss_report(now), Some(3 * 960));
        for marker in 3..15u8 {
            assert_eq!(backlog.pop(now).unwrap().bytes, vec![marker; PCM_PACKET_BYTES]);
        }
        assert!(backlog.pop(now).is_none());
    }

    #[test]
    fn a_quiet_capture_does_not_replay_stale_audio_after_a_long_stall() {
        let start = Instant::now();
        let mut backlog = Backlog::default();
        backlog.push(pcm(32, 1, start), start);
        let current = start + Duration::from_millis(225);
        backlog.push(pcm(32, 2, current), current);
        let resumed = start + Duration::from_millis(245);
        assert_eq!(backlog.pop(resumed).unwrap().bytes, vec![2; 128]);
        assert_eq!(backlog.loss_report(resumed), Some(32));
        assert!(backlog.pop(resumed).is_none());
    }
}
