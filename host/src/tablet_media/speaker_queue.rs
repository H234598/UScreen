use super::{speaker_opus, SpeakerRoute};
use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

pub(super) const PCM_FRAME_BYTES: usize = 4;
pub(super) const PCM_PACKET_BYTES: usize = 3840;
pub(super) const PCM_RATE: usize = 48_000;
const STANDARD_BACKLOG_MS: u64 = 240;
const PCM_PACKET_DURATION: Duration = Duration::from_millis(20);
const LOSS_REPORT_INTERVAL: Duration = Duration::from_secs(5);

pub(super) struct Packet {
    pub(super) bytes: Vec<u8>,
    pub(super) frames: usize,
    pub(super) queued: Instant,
    pcm: bool,
}

impl Packet {
    fn compact_pcm(&mut self) {
        // The live PCM frames are always the suffix of the stored bytes.
        let discarded_bytes = self.bytes.len() - self.frames * PCM_FRAME_BYTES;
        if discarded_bytes != 0 {
            drop(self.bytes.drain(..discarded_bytes));
        }
    }
}

struct Backlog {
    max_frames: usize,
    max_age: Duration,
    pcm_chunks: bool,
    packets: VecDeque<Packet>,
    frames: usize,
    unreported_loss: usize,
    last_loss_report: Option<Instant>,
}

impl Backlog {
    fn new(max_ms: u64, pcm_chunks: bool) -> Self {
        Self {
            max_frames: PCM_RATE * max_ms as usize / 1000,
            max_age: Duration::from_millis(max_ms),
            pcm_chunks,
            packets: VecDeque::new(),
            frames: 0,
            unreported_loss: 0,
            last_loss_report: None,
        }
    }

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
            .is_some_and(|packet| now.saturating_duration_since(packet.queued) >= self.max_age)
        {
            self.discard_front();
        }
    }

    fn push(&mut self, bytes: Cow<'_, [u8]>, frames: usize, pcm: bool, now: Instant) {
        self.discard_expired(now);
        while self.frames + frames > self.max_frames {
            let excess = self.frames + frames - self.max_frames;
            if let Some(front) = self.packets.front_mut()
                .filter(|front| self.pcm_chunks && front.pcm && excess < front.frames)
            {
                // Only chunked PCM can play a packet suffix. Track its
                // remaining frames without shifting it on every capture read.
                front.frames -= excess;
                self.frames -= excess;
                self.unreported_loss += excess;
                break;
            }
            self.discard_front();
        }
        self.frames += frames;
        // An arbitrary pipe read may be as short as one stereo frame. Pack
        // adjacent pending PCM reads into one legal WebSocket message so the
        // backlog is governed by audio duration even with tiny source chunks.
        if let Some(tail) = self.packets.back_mut().filter(|tail| {
            pcm && tail.pcm
                && tail.frames * PCM_FRAME_BYTES + bytes.len() <= PCM_PACKET_BYTES
                && now.saturating_duration_since(tail.queued) < PCM_PACKET_DURATION
        }) {
            if tail.bytes.len() + bytes.len() > PCM_PACKET_BYTES {
                tail.compact_pcm();
            }
            tail.frames += frames;
            tail.bytes.extend_from_slice(&bytes);
        } else {
            self.packets.push_back(Packet { bytes: bytes.into_owned(), frames, queued: now, pcm });
        }
    }

    fn pop(&mut self, now: Instant) -> Option<Packet> {
        self.discard_expired(now);
        let mut packet = self.packets.pop_front()?;
        self.frames -= packet.frames;
        if packet.pcm {
            packet.compact_pcm();
        }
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
    pub(super) fn new(instance: u32, route: SpeakerRoute, pcm_chunks: bool) -> Self {
        // A confirmed network receiver can absorb the backlog when its link
        // recovers. This cap never waits to fill before sending ready packets.
        let backlog_ms = route.buffer_ms().unwrap_or(STANDARD_BACKLOG_MS);
        Self {
            instance,
            backlog: Mutex::new(Backlog::new(backlog_ms, pcm_chunks)),
            available: Notify::new(),
        }
    }

    pub(super) fn push_pcm(&self, bytes: &[u8]) {
        debug_assert!(!bytes.is_empty() && bytes.len() <= PCM_PACKET_BYTES);
        debug_assert_eq!(bytes.len() % PCM_FRAME_BYTES, 0);
        let frames = bytes.len() / PCM_FRAME_BYTES;
        self.push(Cow::Borrowed(bytes), frames, true);
    }

    pub(super) fn push_opus(&self, bytes: Vec<u8>, mode: speaker_opus::SpeakerOpusMode) {
        debug_assert_eq!(bytes.len(), mode.packet_bytes());
        self.push(Cow::Owned(bytes), speaker_opus::PCM_BYTES / PCM_FRAME_BYTES, false);
    }

    fn push(&self, bytes: Cow<'_, [u8]>, frames: usize, pcm: bool) {
        let now = Instant::now();
        let loss = {
            let mut queue = self.backlog.lock().unwrap();
            queue.push(bytes, frames, pcm, now);
            queue.loss_report(now)
        };
        self.report_loss(loss);
        self.available.notify_one();
    }

    pub(super) fn try_recv(&self) -> Option<Packet> {
        let now = Instant::now();
        let (packet, loss) = {
            let mut queue = self.backlog.lock().unwrap();
            (queue.pop(now), queue.loss_report(now))
        };
        self.report_loss(loss);
        packet
    }

    pub(super) async fn recv(&self) -> Packet {
        loop {
            if let Some(packet) = self.try_recv() {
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

    fn push_pcm(backlog: &mut Backlog, frames: usize, marker: u8, now: Instant) {
        let bytes = vec![marker; frames * PCM_FRAME_BYTES];
        backlog.push(Cow::Borrowed(&bytes), frames, true, now);
    }

    #[test]
    fn short_pcm_reads_coalesce_without_reordering_or_splitting_frames() {
        let now = Instant::now();
        let mut backlog = Backlog::new(STANDARD_BACKLOG_MS, true);
        for marker in 0..100u8 {
            let queued = now + Duration::from_micros(u64::from(marker) * 100);
            push_pcm(&mut backlog, 3, marker, queued);
        }
        let received = now + Duration::from_millis(10);
        let packet = backlog.pop(received).unwrap();
        assert_eq!(packet.frames, 300);
        assert_eq!(packet.queued, now);
        assert!(packet.bytes.chunks_exact(12).enumerate()
            .all(|(marker, bytes)| bytes == [marker as u8; 12]));
        assert!(backlog.pop(received).is_none());
    }

    #[test]
    fn an_overflow_keeps_the_newest_bounded_source_audio() {
        let now = Instant::now();
        let mut backlog = Backlog::new(STANDARD_BACKLOG_MS, false);
        for marker in 0..15u8 {
            push_pcm(&mut backlog, 960, marker, now);
        }
        assert_eq!(backlog.frames, 12 * 960);
        assert_eq!(backlog.loss_report(now), Some(3 * 960));
        for marker in 3..15u8 {
            assert_eq!(backlog.pop(now).unwrap().bytes, vec![marker; PCM_PACKET_BYTES]);
        }
        assert!(backlog.pop(now).is_none());
    }

    #[test]
    fn a_quiet_capture_does_not_replay_stale_audio_after_a_long_stall() {
        let start = Instant::now();
        let mut backlog = Backlog::new(STANDARD_BACKLOG_MS, true);
        push_pcm(&mut backlog, 32, 1, start);
        let current = start + Duration::from_millis(225);
        push_pcm(&mut backlog, 32, 2, current);
        let resumed = start + Duration::from_millis(245);
        assert_eq!(backlog.pop(resumed).unwrap().bytes, vec![2; 128]);
        assert_eq!(backlog.loss_report(resumed), Some(32));
        assert!(backlog.pop(resumed).is_none());
    }

    #[test]
    fn wireless_backlog_is_limited_by_both_audio_duration_and_age() {
        let now = Instant::now();
        let audio = SpeakerQueue::new(0, SpeakerRoute::ConfirmedNetwork, false);
        let mut backlog = audio.backlog.lock().unwrap();
        for marker in 0..35u8 {
            push_pcm(&mut backlog, 960, marker, now);
        }
        assert_eq!(backlog.frames, 34 * 960);
        assert_eq!(backlog.loss_report(now), Some(960));
        assert_eq!(backlog.pop(now + Duration::from_millis(679)).unwrap().bytes[0], 1);
        assert!(backlog.pop(now + Duration::from_millis(680)).is_none());
    }

    #[test]
    fn pcm_chunk_overflow_discards_only_the_excess_stereo_frames() {
        let start = Instant::now();
        let timestamp = start + Duration::from_millis(5);
        for max_ms in [STANDARD_BACKLOG_MS, 680] {
            let mut queue = Backlog::new(max_ms, true);
            let max_frames = queue.max_frames;
            let pcm: Vec<_> = (0..=max_frames as u32).flat_map(u32::to_le_bytes).collect();
            for packet in pcm[..max_frames * PCM_FRAME_BYTES].chunks(PCM_PACKET_BYTES) {
                queue.push(Cow::Borrowed(packet), packet.len() / PCM_FRAME_BYTES, true, start);
            }
            queue.push(Cow::Borrowed(&pcm[max_frames * PCM_FRAME_BYTES..]), 1, true, timestamp);

            assert_eq!(queue.loss_report(timestamp), Some(1), "chunked PCM overflow lost more than one stereo frame");
            let first = queue.pop(timestamp).unwrap();
            assert_eq!(first.queued, start);
            assert_eq!(first.frames, PCM_PACKET_BYTES / PCM_FRAME_BYTES - 1);
            let mut recovered = first.bytes;
            while let Some(packet) = queue.pop(timestamp) {
                recovered.extend_from_slice(&packet.bytes);
            }
            assert_eq!(recovered, pcm[PCM_FRAME_BYTES..]);
        }
    }

    #[test]
    fn repeated_pcm_overflow_keeps_the_prefix_in_place_until_dequeue() {
        let start = Instant::now();
        let later = start + Duration::from_millis(12);
        for max_ms in [STANDARD_BACKLOG_MS, 680] {
            let mut queue = Backlog::new(max_ms, true);
            let kept = queue.max_frames;
            let trimmed = 576;
            let pcm: Vec<_> = (0..(kept + trimmed) as u32).flat_map(u32::to_le_bytes).collect();
            for packet in pcm[..kept * PCM_FRAME_BYTES].chunks(PCM_PACKET_BYTES) {
                queue.push(Cow::Borrowed(packet), packet.len() / PCM_FRAME_BYTES, true, start);
            }
            for frame in pcm[kept * PCM_FRAME_BYTES..].chunks_exact(PCM_FRAME_BYTES) {
                queue.push(Cow::Borrowed(frame), 1, true, later);
            }

            let first = queue.packets.front().unwrap();
            assert_eq!(first.frames, PCM_PACKET_BYTES / PCM_FRAME_BYTES - trimmed);
            assert_eq!(first.bytes.len(), PCM_PACKET_BYTES, "overflow must not repeatedly move the PCM suffix");
            assert_eq!(queue.loss_report(later), Some(trimmed));
            let first = queue.pop(later).unwrap();
            assert_eq!(first.queued, start);
            let mut recovered = first.bytes;
            while let Some(packet) = queue.pop(later) {
                recovered.extend_from_slice(&packet.bytes);
            }
            assert_eq!(recovered, pcm[trimmed * PCM_FRAME_BYTES..]);
        }
    }

    #[test]
    fn a_trimmed_pcm_tail_can_fill_a_packet_again() {
        let now = Instant::now();
        let mut queue = Backlog::new(20, true);
        push_pcm(&mut queue, 960, 1, now);
        push_pcm(&mut queue, 4, 2, now);

        assert_eq!(queue.packets.len(), 1);
        assert_eq!(queue.loss_report(now), Some(4));
        let packet = queue.pop(now).unwrap();
        assert_eq!(packet.frames, 960);
        assert_eq!(packet.bytes.len(), PCM_PACKET_BYTES);
        assert_eq!(&packet.bytes[..956 * PCM_FRAME_BYTES], &[1; 956 * PCM_FRAME_BYTES]);
        assert_eq!(&packet.bytes[956 * PCM_FRAME_BYTES..], &[2; 4 * PCM_FRAME_BYTES]);
    }
}
