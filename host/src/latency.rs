//! End-to-end latency measurement.
//!
//! Every access unit leaving the encoder gets a sequence number and a host
//! timestamp. The tablet echoes the sequence number back over the existing
//! input WebSocket once the frame has actually been rendered, so the round trip
//! is measured entirely on the host's clock — no clock synchronisation between
//! the two machines, which is what makes naive "timestamp in the stream"
//! approaches useless.
//!
//! The host measures `encoder output → render acknowledgement`, including
//! queuing and delivery in both directions. The tablet reports how much of
//! that time was between video arrival and its render callback. The decoder
//! output release is measured on the tablet's monotonic clock. The codec's
//! render timestamp is an estimate and can differ from compositor presentation.
//! The helper reports capture→FIFO separately.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Instant;
use tokio::sync::{watch, Notify};
use tracing::{debug, info};

const PREVIEW_CREDIT_TARGET: &str = "uscreen::preview_credit";

use crate::{capture::Codec, tablet_media::SpeakerRoute};

/// How many in-flight frames to remember. At 60 fps this is ~4s of history,
/// far more than any sane round trip, and bounded so a tablet that stops
/// reporting cannot grow this without limit.
const MAX_TRACKED: usize = 256;

/// Samples kept for the percentile report. One report covers ~5s.
const MAX_SAMPLES: usize = 1024;

struct PendingFrame {
    seq: u32,
    encoded_at: Instant,
    queue_us: Option<u32>,
    stream: Option<u64>,
}

#[derive(Default)]
struct PreviewWindow {
    last_acknowledged: Option<tokio::time::Instant>,
    has_presented: bool,
    refinement: Option<PreviewRefinement>,
    sent: VecDeque<(u32, usize)>,
    tracked_wire_bytes: u64,
    room_changed: Arc<Notify>,
    control: Option<u64>,
    credit_report: Option<PreviewCreditReport>,
}

#[derive(Default)]
struct PreviewCreditReport {
    ack_seen: bool,
    tracked_frames: usize,
    tracked_bytes: u64,
    peak_tracked_frames: usize,
    peak_tracked_bytes: u64,
    registered_frames: usize,
    registered_wire_bytes: u64,
    max_frame_bytes: usize,
    credit_waits: usize,
    cancelled_credit_waits: usize,
    credit_wait_total_us: u64,
    max_credit_wait_us: u64,
    expired_at_credit_gate: usize,
}

struct PreviewRefinement {
    seq: u32,
    presented: bool,
    released_at: Option<tokio::time::Instant>,
    traced_content: Option<u64>,
}

#[derive(Clone, Copy)]
pub(crate) enum PreviewRefinementTarget {
    HighQuality,
    Constrained(u64),
}

impl PreviewWindow {
    fn track(&mut self, seq: u32, wire_bytes: usize) {
        // Old clients may never acknowledge video. Keep enough history to
        // recognize their first ACK without growing the queue indefinitely.
        if self.last_acknowledged.is_none() && self.sent.len() == MAX_TRACKED {
            if let Some((_, bytes)) = self.sent.pop_front() {
                self.tracked_wire_bytes -= bytes as u64;
            }
        }
        self.sent.push_back((seq, wire_bytes));
        self.tracked_wire_bytes += wire_bytes as u64;
        if let Some(report) = self.credit_report.as_mut() {
            report.peak_tracked_frames = report.peak_tracked_frames.max(self.sent.len());
            report.peak_tracked_bytes = report.peak_tracked_bytes.max(self.tracked_wire_bytes);
            report.registered_frames += 1;
            report.registered_wire_bytes += wire_bytes as u64;
            report.max_frame_bytes = report.max_frame_bytes.max(wire_bytes);
        }
    }

    fn take_credit_report(&mut self) -> Option<PreviewCreditReport> {
        let report = self.credit_report.as_mut()?;
        if report.registered_frames == 0 && report.credit_waits == 0 && report.expired_at_credit_gate == 0 {
            return None;
        }
        let mut completed = std::mem::take(report);
        completed.ack_seen = self.last_acknowledged.is_some();
        completed.tracked_frames = self.sent.len();
        completed.tracked_bytes = self.tracked_wire_bytes;
        // The next window starts with any credit still held by these frames.
        report.peak_tracked_frames = completed.tracked_frames;
        report.peak_tracked_bytes = completed.tracked_bytes;
        Some(completed)
    }

    fn acknowledge(&mut self, position: usize) {
        self.last_acknowledged = Some(tokio::time::Instant::now());
        self.tracked_wire_bytes -= self.sent.drain(..=position).map(|(_, bytes)| bytes as u64).sum::<u64>();
        self.room_changed.notify_waiters();
    }

    fn byte_credit(&self, max_frames: usize, max_bytes: usize) -> Option<usize> {
        // Once the tablet acknowledges frames, bound all later writes. An
        // empty window still admits one frame so even a large IDR can progress.
        if self.last_acknowledged.is_none() || self.sent.is_empty() {
            return Some(usize::MAX);
        }
        if self.sent.len() >= max_frames {
            return None;
        }
        max_bytes.checked_sub(usize::try_from(self.tracked_wire_bytes).ok()?)
    }
}

#[derive(Default)]
struct Inner {
    /// The wire sequence belongs to the display, including encoder restarts.
    next_seq: u32,
    /// Access units awaiting acknowledgement, in registration order.
    sent: VecDeque<PendingFrame>,
    /// Remember direct writes after acknowledgement so overlapping sockets
    /// cannot register the same access unit again.
    direct_writes: Option<Box<[Option<(u32, Instant)>; MAX_TRACKED]>>,
    video_generation: u64,
    /// Flow control must survive eviction from the separate telemetry history.
    preview_windows: HashMap<u64, PreviewWindow>,
    control_generation: u64,
    preview_control: Option<PreviewControl>,
    output: ReportWindow,
    last_direct_rendered: Option<u32>,
    /// Two sources can overlap while a mirror switches. Keep their samples separate.
    mirror_reports: HashMap<u64, ReportWindow>,
}

struct PreviewControl {
    generation: u64,
    route: watch::Receiver<SpeakerRoute>,
    codec: watch::Receiver<Option<Codec>>,
    proven: bool,
    failed: bool,
}

impl PreviewControl {
    fn is_current(&self) -> bool {
        matches!(self.route.has_changed(), Ok(false)) && matches!(self.codec.has_changed(), Ok(false))
    }
}

#[derive(Default)]
struct ReportWindow {
    presented: bool,
    /// Round-trip latencies in microseconds, for the current report window.
    samples: Vec<u32>,
    /// Paired tablet and remainder samples, calculated from the same ACK.
    tablet_samples: Vec<u32>,
    remainder_samples: Vec<u32>,
    release_samples: Vec<u32>,
    after_release_samples: Vec<u32>,
    codec_estimates: Vec<u32>,
    after_codec_timestamp_samples: Vec<u32>,
    queue_samples: Vec<u32>,
    /// Time after the mirror's local write starts, excluding tablet processing.
    transport_samples: Vec<u32>,
    retained: u64,
    /// Frames aged out before an acknowledgement arrived.
    lost: u64,
    last_report: Option<Instant>,
}

impl Inner {
    fn next_sequence(&mut self) -> u32 {
        let seq = self.next_seq;
        self.next_seq = seq.wrapping_add(1);
        seq
    }

    fn track(&mut self, frame: PendingFrame) {
        self.report_mut(frame.stream).last_report.get_or_insert_with(Instant::now);
        self.sent.push_back(frame);
        while self.sent.len() > MAX_TRACKED {
            if let Some(frame) = self.sent.pop_front() {
                self.report_mut(frame.stream).lost += 1;
            }
        }
    }

    fn track_direct_write(&mut self, seq: u32, encoded_at: Instant) {
        // A live reader can be slower than another reader of the same stream.
        // Restrict registration to the newest bounded set of wire sequences
        // so older writes cannot reuse a slot in the deduplication history.
        if !(1..=MAX_TRACKED as u32).contains(&self.next_seq.wrapping_sub(seq)) {
            return;
        }
        let writes = self.direct_writes.get_or_insert_with(|| Box::new([None; MAX_TRACKED]));
        let entry = &mut writes[seq as usize % MAX_TRACKED];
        if *entry == Some((seq, encoded_at)) {
            return;
        }
        *entry = Some((seq, encoded_at));
        self.track(PendingFrame { seq, encoded_at, queue_us: None, stream: None });
    }

    fn report_mut(&mut self, stream: Option<u64>) -> &mut ReportWindow {
        match stream {
            Some(id) => self.mirror_reports.get_mut(&id).expect("open mirror report window"),
            None => &mut self.output,
        }
    }
}

impl ReportWindow {
    fn record_sample(
        &mut self,
        total_us: u32,
        callback_us: i64,
        codec_us: Option<i64>,
        release_us: Option<i64>,
        queue_us: Option<u32>,
    ) {
        if self.samples.len() == MAX_SAMPLES {
            return;
        }
        self.samples.push(total_us);
        self.queue_samples.extend(queue_us);
        if let Ok(tablet_us) = u32::try_from(callback_us) {
            if (1..=total_us).contains(&tablet_us) {
                let remainder = total_us - tablet_us;
                self.tablet_samples.push(tablet_us);
                self.remainder_samples.push(remainder);
                // Pair all three durations for the same frame. The remainder
                // includes time spent in the local write and ACK delivery.
                self.transport_samples
                    .extend(queue_us.and_then(|us| remainder.checked_sub(us)));
                let bounded = |sample: Option<i64>| sample.and_then(|us| u32::try_from(us).ok())
                    .filter(|&us| us <= tablet_us);
                let release_us = bounded(release_us);
                if let Some(release_us) = release_us {
                    self.release_samples.push(release_us);
                    self.after_release_samples.push(tablet_us - release_us);
                }
                if let Some(codec_us) = bounded(codec_us).filter(|&us| release_us.is_none_or(|release| release <= us)) {
                    let after_timestamp = tablet_us - codec_us;
                    self.codec_estimates.push(total_us - after_timestamp);
                    self.after_codec_timestamp_samples.push(after_timestamp);
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct LatencyTracker {
    inner: Arc<Mutex<Inner>>,
    slot: Option<u32>,
    mirror: Option<u32>,
}

impl LatencyTracker {
    pub fn new(instance: u32) -> Self {
        Self {
            inner: Arc::default(),
            slot: Some(instance + 1),
            mirror: None,
        }
    }

    pub fn for_mirror(instance: u32) -> Self {
        Self { inner: Arc::default(), slot: None, mirror: Some(instance + 1) }
    }

    pub fn begin_mirror_video(&self) -> MirrorVideoTiming {
        self.begin_mirror(false, false)
    }

    pub fn begin_mirror_preview(&self) -> MirrorVideoTiming {
        self.begin_mirror(true, false)
    }

    pub(crate) fn begin_constrained_preview(&self) -> MirrorVideoTiming {
        self.begin_mirror(true, true)
    }

    pub(crate) fn begin_mirror_control(&self, mut route: watch::Receiver<SpeakerRoute>,
        mut codec: watch::Receiver<Option<Codec>>, supports_video_restart: bool) -> MirrorControlTiming {
        let pan = route.borrow_and_update().is_pan();
        let avc = *codec.borrow_and_update() == Some(Codec::H264);
        let mut g = self.inner.lock().unwrap();
        g.control_generation = g.control_generation.wrapping_add(1);
        let generation = g.control_generation;
        if let Some(old) = &g.preview_control {
            for window in g.preview_windows.values().filter(|w| w.control == Some(old.generation)) {
                window.room_changed.notify_waiters();
            }
        }
        g.preview_control = (pan && avc && supports_video_restart).then_some(PreviewControl {
            generation, route, codec, proven: false, failed: false,
        });
        MirrorControlTiming { tracker: self.clone(), generation }
    }

    fn begin_mirror(&self, preview: bool, constrained: bool) -> MirrorVideoTiming {
        let measure_credit = preview && tracing::enabled!(target: PREVIEW_CREDIT_TARGET, tracing::Level::DEBUG);
        let mut g = self.inner.lock().unwrap();
        g.video_generation = g.video_generation.wrapping_add(1);
        let generation = g.video_generation;
        g.mirror_reports.insert(generation, ReportWindow::default());
        let control = g.preview_control.as_ref().filter(|c| constrained && c.is_current());
        let control_generation = control.map(|c| c.generation);
        let bootstrap = control.filter(|c| c.proven && !c.failed)
            .map(|c| (c.generation, c.route.clone(), c.codec.clone()));
        let preview_room = preview.then(|| {
            let window = PreviewWindow { control: control_generation,
                credit_report: measure_credit.then(PreviewCreditReport::default), ..PreviewWindow::default() };
            let room_changed = Arc::clone(&window.room_changed);
            g.preview_windows.insert(generation, window);
            room_changed
        });
        MirrorVideoTiming { tracker: self.clone(), generation, preview_room, bootstrap }
    }

    /// Allocate the wire sequence independently of any delivery attempt.
    pub(crate) fn video_sequence(&self) -> u32 {
        self.inner.lock().unwrap().next_sequence()
    }

    fn poll_video_frame_start(
        &self, seq: u32, encoded_at: Instant, stream: Option<u64>,
        expires_at: Option<tokio::time::Instant>, write: impl FnOnce() -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<Option<usize>>> {
        // A peer can acknowledge the frame before the writer resumes. Hold
        // the ACK lock across the nonblocking poll and register only progress.
        let mut g = self.inner.lock().unwrap();
        if expires_at.is_some_and(|at| tokio::time::Instant::now() >= at) {
            return Poll::Ready(Ok(None));
        }
        let result = write();
        if matches!(result, Poll::Ready(Ok(bytes)) if bytes > 0) {
            if stream.is_some() {
                g.track(PendingFrame {
                    seq, encoded_at, stream,
                    queue_us: tracing::enabled!(tracing::Level::DEBUG).then(|| elapsed_us(encoded_at)),
                });
            } else {
                g.track_direct_write(seq, encoded_at);
            }
        }
        result.map(|result| result.map(Some))
    }

    pub(crate) fn poll_direct_frame_write(
        &self, seq: u32, encoded_at: Instant, expires_at: Option<tokio::time::Instant>,
        write: impl FnOnce() -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<Option<usize>>> {
        self.poll_video_frame_start(seq, encoded_at, None, expires_at, write)
    }

    #[cfg(test)]
    fn on_direct_frame_write(&self, seq: u32, encoded_at: Instant) {
        self.inner.lock().unwrap().track_direct_write(seq, encoded_at);
    }

    #[cfg(test)]
    pub(crate) fn on_encoded(&self, encoded_at: Instant) -> u32 {
        let seq = self.video_sequence();
        self.on_direct_frame_write(seq, encoded_at);
        seq
    }

    /// The tablet reports that this frame is on screen.
    pub fn on_rendered(&self, seq: u32, callback_us: i64, codec_us: Option<i64>, release_us: Option<i64>) {
        self.acknowledge_frame(seq, Some((callback_us, codec_us, release_us)), None);
    }

    /// Record decoder progress without counting a presentation that did not happen.
    pub fn on_decoded(&self, seq: u32) {
        self.acknowledge_frame(seq, None, None);
    }

    /// Only actual direct presentation can justify retaining a picture.
    /// The caller bounds this to packets it sent within one sole-reader epoch.
    pub(crate) fn presented_directly_in(&self, first: u32, last: u32) -> bool {
        let span = last.wrapping_sub(first);
        span < (1 << 31)
            && self.inner.lock().unwrap().last_direct_rendered
                .is_some_and(|seq| seq.wrapping_sub(first) <= span)
    }

    fn acknowledge_frame(&self, seq: u32, presented: Option<(i64, Option<i64>, Option<i64>)>, control: Option<u64>) {
        let Ok(mut g) = self.inner.lock() else { return };
        let active_owner = g.preview_control.as_ref().filter(|owner| !owner.failed && owner.is_current())
            .map(|owner| owner.generation);
        let foreign = |window: &PreviewWindow| active_owner.is_some()
            && window.control == active_owner && control != active_owner;
        let sent = g.sent.iter().position(|frame| frame.seq == seq);
        // A decoded ACK may have drained the transport window while an
        // earlier presentation is still pending in the telemetry history.
        if sent.and_then(|pos| g.sent[pos].stream)
            .and_then(|stream| g.preview_windows.get(&stream)).is_some_and(&foreign)
        {
            return;
        }
        let mut observed = None;
        for window in g.preview_windows.values_mut() {
            let Some(position) = window.sent.iter().position(|&(pending, _)| pending == seq) else { continue };
            if foreign(window) { return; }
            window.acknowledge(position);
            observed = window.control;
            break;
        }
        if let Some(active) = g.preview_control.as_mut() {
            if control == Some(active.generation) && observed == control && active.is_current() {
                active.proven = true;
            }
        }
        // Everything queued before this frame is now known to be behind it;
        // drop it so the deque tracks only genuinely in-flight frames.
        let Some(pos) = sent else {
            return;
        };
        let Some((callback_us, codec_us, release_us)) = presented else {
            // A discarded output can be acknowledged before Android calls
            // back for an earlier frame actually queued on the surface.
            if let Some(frame) = g.sent.remove(pos) {
                g.report_mut(frame.stream).retained += 1;
            }
            return;
        };
        let frame = &g.sent[pos];
        let sample = tracing::enabled!(tracing::Level::DEBUG)
            .then(|| (elapsed_us(frame.encoded_at), frame.queue_us));
        let stream = frame.stream;
        let mut traced_refinement = None;
        if let Some(stream) = stream {
            if let Some(window) = g.preview_windows.get_mut(&stream) {
                window.has_presented = true;
                if let Some(refinement) = window.refinement.as_mut().filter(|target| target.seq == seq) {
                    if !refinement.presented && control.is_some() && control == active_owner && window.control == control {
                        traced_refinement = refinement.traced_content;
                    }
                    refinement.presented = true;
                }
            }
            if pos == 0 {
                g.sent.pop_front();
            } else {
                let mut index = 0;
                g.sent.retain(|frame| {
                    let keep = index > pos || frame.stream != Some(stream);
                    index += 1;
                    keep
                });
            }
        } else {
            if g.last_direct_rendered.is_none_or(|last| seq.wrapping_sub(last) < (1 << 31)) {
                g.last_direct_rendered = Some(seq);
            }
            // Direct sockets can start writes in a different order from the
            // encoder. Retire direct entries by wire order, not write order.
            g.sent.retain(|frame| {
                frame.stream.is_some() || seq.wrapping_sub(frame.seq) >= (1 << 31)
            });
        }
        let report = g.report_mut(stream);
        report.presented = true;
        if let Some((micros, queue_us)) = sample {
            report.record_sample(micros, callback_us, codec_us, release_us, queue_us);
        }
        drop(g);
        if let (Some(video_generation), Some(content_revision), Some((micros, _))) = (stream, traced_refinement, sample) {
            debug!(mirror = self.mirror, video_generation, wire_seq = seq,
                content_revision, ack_elapsed_us = micros, "Mirror preview refinement presented");
        }
    }

    /// Log percentiles if the report window has elapsed. Cheap to call often.
    pub fn maybe_report(&self) {
        self.report(None, false, None);
    }

    #[cfg(test)]
    pub(crate) fn mirror_sample_values(&self) -> Vec<u32> {
        self.inner.lock().unwrap().mirror_reports.values()
            .flat_map(|report| report.samples.iter().copied()).collect()
    }

    fn report(&self, stream: Option<u64>, flush: bool, closing_credit: Option<PreviewCreditReport>) {
        let Ok(mut g) = self.inner.lock() else { return };
        let report = g.report_mut(stream);
        let Some(last) = report.last_report else { return };
        if !flush && last.elapsed().as_secs() < 5 {
            return;
        }
        let ReportWindow {
            mut samples, tablet_samples: mut tablet, remainder_samples: mut remainder,
            release_samples: mut release, after_release_samples: mut after_release,
            codec_estimates: mut codec, after_codec_timestamp_samples: mut after_codec,
            queue_samples: mut queue, transport_samples: mut transport, lost, retained, presented, ..
        } = std::mem::take(report);
        report.last_report = Some(Instant::now());
        let inflight = g.sent.iter().filter(|frame| frame.stream == stream).count();
        let credit = closing_credit.or_else(|| stream.and_then(|id| g.preview_windows.get_mut(&id))
            .and_then(PreviewWindow::take_credit_report));
        drop(g);

        if let Some(c) = credit {
            debug!(target: PREVIEW_CREDIT_TARGET, video_generation = stream, mirror = self.mirror,
                ack_seen = c.ack_seen, tracked_frames = c.tracked_frames, tracked_bytes = c.tracked_bytes,
                peak_tracked_frames = c.peak_tracked_frames, peak_tracked_bytes = c.peak_tracked_bytes,
                registered_frames = c.registered_frames, registered_wire_bytes = c.registered_wire_bytes,
                max_frame_bytes = c.max_frame_bytes, credit_waits = c.credit_waits,
                cancelled_credit_waits = c.cancelled_credit_waits,
                credit_wait_total_us = c.credit_wait_total_us, max_credit_wait_us = c.max_credit_wait_us,
                expired_at_credit_gate = c.expired_at_credit_gate, "Mirror preview credit");
        }

        if retained > 0 {
            let message = if self.mirror.is_some() {
                "Preview retained its displayed picture"
            } else {
                "Direct video retained its displayed picture"
            };
            debug!(slot = self.slot, video_generation = stream, mirror = self.mirror, retained, aged_out = lost,
                "{message}");
        }
        if !presented {
            if retained > 0 {
                return;
            }
            // Silence here means the tablet never acknowledged anything, which
            // is itself worth saying out loud.
            if self.mirror.is_some() && (lost > 0 || inflight > 0) {
                info!(video_generation = stream, mirror = self.mirror, pending = inflight, aged_out = lost,
                    "Mirror latency: no frames acknowledged by the tablet");
            } else if lost > 0 {
                info!(
                    slot = self.slot,
                    mirror = self.mirror,
                    "Latency: no frames acknowledged by the tablet ({} aged out)",
                    lost
                );
            }
            return;
        }
        if samples.is_empty() || !tracing::enabled!(tracing::Level::DEBUG) {
            return;
        }

        samples.sort_unstable();
        debug!(
            slot = self.slot,
            video_generation = stream,
            mirror = self.mirror,
            "Latency encode→render ACK: p50 {:.1}ms  p95 {:.1}ms  max {:.1}ms  ({} samples, {} in flight, {} aged out)",
            percentile_ms(&samples, 50),
            percentile_ms(&samples, 95),
            percentile_ms(&samples, 100),
            samples.len(),
            inflight,
            lost
        );

        if !queue.is_empty() {
            queue.sort_unstable();
            debug!(video_generation = stream, mirror = self.mirror,
                "Mirror encoder output→write: p50 {:.1}ms  p95 {:.1}ms  ({} acknowledged frames)",
                percentile_ms(&queue, 50), percentile_ms(&queue, 95), queue.len());
        }
        if !transport.is_empty() {
            transport.sort_unstable();
            debug!(video_generation = stream, mirror = self.mirror,
                "Mirror write start→video arrival + callback→host ACK: p50 {:.1}ms  p95 {:.1}ms  ({} paired samples)",
                percentile_ms(&transport, 50), percentile_ms(&transport, 95), transport.len());
        }
        if !tablet.is_empty() {
            tablet.sort_unstable();
            remainder.sort_unstable();
            debug!(
                slot = self.slot,
                video_generation = stream,
                mirror = self.mirror,
                "  of which tablet arrival→callback p50 {:.1}ms  p95 {:.1}ms  remaining p50 {:.1}ms  p95 {:.1}ms  ({} paired samples)",
                percentile_ms(&tablet, 50),
                percentile_ms(&tablet, 95),
                percentile_ms(&remainder, 50),
                percentile_ms(&remainder, 95),
                tablet.len()
            );
        }
        if !release.is_empty() {
            release.sort_unstable();
            after_release.sort_unstable();
            debug!(slot = self.slot, video_generation = stream, mirror = self.mirror,
                "  tablet arrival→output release p50 {:.1}ms  p95 {:.1}ms  output release→callback p50 {:.1}ms  p95 {:.1}ms  ({} paired samples)",
                percentile_ms(&release, 50), percentile_ms(&release, 95),
                percentile_ms(&after_release, 50), percentile_ms(&after_release, 95), release.len());
        }
        if !codec.is_empty() {
            codec.sort_unstable();
            after_codec.sort_unstable();
            debug!(
                slot = self.slot,
                video_generation = stream,
                mirror = self.mirror,
                "Latency encode→codec render timestamp estimate (includes ACK transit): p50 {:.1}ms  p95 {:.1}ms  timestamp→callback p50 {:.1}ms  p95 {:.1}ms  ({} timed samples)",
                percentile_ms(&codec, 50),
                percentile_ms(&codec, 95),
                percentile_ms(&after_codec, 50),
                percentile_ms(&after_codec, 95),
                codec.len()
            );
        }
    }
}

pub(crate) struct MirrorControlTiming {
    tracker: LatencyTracker,
    generation: u64,
}

impl MirrorControlTiming {
    /// Release transport credit at decoder output while keeping the frame's
    /// history and refinement pending until the presentation callback.
    pub(crate) fn release_preview_credit(&self, seq: u32) {
        let Ok(mut g) = self.tracker.inner.lock() else { return };
        if !g.preview_control.as_ref().is_some_and(|active| {
            active.generation == self.generation && !active.failed && active.is_current()
        }) {
            return;
        }
        for window in g.preview_windows.values_mut().filter(|w| w.control == Some(self.generation)) {
            if let Some(position) = window.sent.iter().position(|&(pending, _)| pending == seq) {
                if let Some(refinement) = window.refinement.as_mut().filter(|target| target.seq == seq) {
                    refinement.released_at = Some(tokio::time::Instant::now());
                }
                window.acknowledge(position);
                if let Some(active) = g.preview_control.as_mut() {
                    active.proven = true;
                }
                return;
            }
        }
    }

    pub(crate) fn acknowledge(&self, seq: u32, callback_us: i64, codec_us: Option<i64>, release_us: Option<i64>,
        presented: bool) {
        self.tracker.acknowledge_frame(seq, presented.then_some((callback_us, codec_us, release_us)),
            Some(self.generation));
    }
}

impl Drop for MirrorControlTiming {
    fn drop(&mut self) {
        let mut g = self.tracker.inner.lock().unwrap();
        if g.preview_control.as_ref().is_some_and(|control| control.generation == self.generation) {
            g.preview_control = None;
            for window in g.preview_windows.values().filter(|w| w.control == Some(self.generation)) {
                window.room_changed.notify_waiters();
            }
        }
    }
}

/// Owns a single authenticated mirror video connection. Wire sequences are
/// shared across that tablet's routes. Each connection owns its pending
/// frames, so opening or closing a socket does not clear another's history.
pub struct MirrorVideoTiming {
    tracker: LatencyTracker,
    generation: u64,
    preview_room: Option<Arc<Notify>>,
    bootstrap: Option<(u64, watch::Receiver<SpeakerRoute>, watch::Receiver<Option<Codec>>)>,
}

// timeout_at drops the wait future. Capture blocked time even when room never opens.
struct PreviewCreditWait<'a> {
    timing: &'a MirrorVideoTiming,
    since: Option<tokio::time::Instant>,
    resolved: bool,
}

impl Drop for PreviewCreditWait<'_> {
    fn drop(&mut self) {
        let Some(since) = self.since else { return };
        let wait_us = since.elapsed().as_micros().min(u64::MAX as u128) as u64;
        let Ok(mut g) = self.timing.tracker.inner.lock() else { return };
        if let Some(report) = g.preview_windows.get_mut(&self.timing.generation).and_then(|w| w.credit_report.as_mut()) {
            report.credit_waits += 1;
            report.cancelled_credit_waits += usize::from(!self.resolved);
            report.credit_wait_total_us += wait_us;
            report.max_credit_wait_us = report.max_credit_wait_us.max(wait_us);
        }
    }
}

impl MirrorVideoTiming {
    pub(crate) fn has_bounded_bootstrap(&self) -> bool {
        self.bootstrap.is_some()
    }

    /// Once the same control session has proven preview ACKs, limit the next
    /// attempt after it has sent the full initial decoder prefix.
    pub(crate) async fn wait_for_bootstrap_ack(&self, duration: std::time::Duration) -> anyhow::Result<bool> {
        let (Some((generation, route, codec)), Some(room)) = (&self.bootstrap, &self.preview_room) else {
            return Ok(false);
        };
        let mut route = route.clone();
        let mut codec = codec.clone();
        let mut waited = false;
        let still_waiting = |g: &Inner| {
            g.preview_control.as_ref().is_some_and(|c| c.generation == *generation && !c.failed && c.is_current())
                && g.preview_windows.get(&self.generation).is_some_and(|w| w.last_acknowledged.is_none())
        };
        let wait = async {
            loop {
                let changed = room.notified();
                if !still_waiting(&self.tracker.inner.lock().unwrap()) {
                    return;
                }
                waited = true;
                tokio::select! {
                    _ = changed => {},
                    _ = route.changed() => return,
                    _ = codec.changed() => return,
                }
            }
        };
        if tokio::time::timeout(duration, wait).await.is_err() {
            let mut g = self.tracker.inner.lock().unwrap();
            if still_waiting(&g) {
                // Give an unresponsive or deeper decoder the original start
                // path on the next attempt, until a fresh control session.
                if let Some(control) = g.preview_control.as_mut() {
                    control.failed = true;
                }
                for window in g.preview_windows.values().filter(|w| w.control == Some(*generation)) {
                    window.room_changed.notify_waiters();
                }
                anyhow::bail!("mirror tablet did not acknowledge the preview decoder prefix");
            }
        }
        Ok(waited)
    }

    #[cfg(test)]
    pub fn frame_sequence(&self, encoded_at: Option<Instant>) -> u32 {
        let mut g = self.tracker.inner.lock().unwrap();
        let seq = g.next_sequence();
        if let Some(encoded_at) = encoded_at {
            self.track_frame(&mut g, seq, encoded_at);
        }
        seq
    }

    #[cfg(test)]
    pub fn frame_sequence_for_preview(&self, encoded_at: Instant, wire_bytes: usize) -> u32 {
        let mut g = self.tracker.inner.lock().unwrap();
        let seq = g.next_sequence();
        self.track_preview_write(&mut g, seq, Some(encoded_at), wire_bytes, None);
        seq
    }

    pub(crate) fn reserve_sequence(&self) -> u32 {
        self.tracker.video_sequence()
    }

    pub(crate) fn poll_video_frame_write(
        &self, seq: u32, encoded_at: Instant, expires_at: Option<tokio::time::Instant>,
        write: impl FnOnce() -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<Option<usize>>> {
        self.tracker.poll_video_frame_start(seq, encoded_at, Some(self.generation), expires_at, write)
    }

    pub(crate) fn poll_preview_write(
        &self, seq: u32, encoded_at: Option<Instant>, wire_bytes: usize,
        refinement: Option<PreviewRefinementTarget>, expires_at: tokio::time::Instant,
        write: impl FnOnce() -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<Option<usize>>> {
        // A peer can ACK a complete frame before its writer returns. Share
        // the ACK lock for this nonblocking poll, and register only progress.
        let mut g = self.tracker.inner.lock().unwrap();
        if tokio::time::Instant::now() >= expires_at {
            return Poll::Ready(Ok(None));
        }
        let result = write();
        let traced_content = match result {
            Poll::Ready(Ok(bytes)) if bytes > 0 => self.track_preview_write(&mut g, seq, encoded_at, wire_bytes, refinement),
            _ => None,
        };
        drop(g);
        if let Some(content_revision) = traced_content {
            debug!(mirror = self.tracker.mirror, video_generation = self.generation, wire_seq = seq,
                content_revision, "Mirror preview refinement queued");
        }
        result.map(|result| result.map(Some))
    }

    fn track_preview_write(&self, g: &mut Inner, seq: u32, encoded_at: Option<Instant>, wire_bytes: usize,
        refinement: Option<PreviewRefinementTarget>) -> Option<u64>
    {
        // A warm join replays existing bytes. Track their transport credit
        // normally, without including their cache residency in encode timing.
        if let Some(encoded_at) = encoded_at {
            self.track_frame(g, seq, encoded_at);
        }
        if let Some(window) = g.preview_windows.get_mut(&self.generation) {
            window.track(seq, wire_bytes);
            if let Some(target) = refinement {
                let traced_content = match target {
                    PreviewRefinementTarget::Constrained(revision) if window.control.is_some() => Some(revision),
                    _ => None,
                };
                window.refinement = Some(PreviewRefinement { seq, presented: false, released_at: None, traced_content });
                return traced_content;
            }
        }
        None
    }

    pub(crate) fn preview_refinement_presented(&self) -> bool {
        self.tracker.inner.lock().unwrap().preview_windows.get(&self.generation)
            .and_then(|window| window.refinement.as_ref()).is_some_and(|target| target.presented)
    }

    pub(crate) fn preview_refinement_needs_retry(&self, grace: std::time::Duration) -> bool {
        let g = self.tracker.inner.lock().unwrap();
        let Some(window) = g.preview_windows.get(&self.generation) else { return false };
        // The current controller must have reported a real presentation on
        // this stream and the output release of this exact refinement.
        window.has_presented
            && g.preview_control.as_ref().is_some_and(|control| {
                window.control == Some(control.generation) && !control.failed && control.is_current()
            })
            && window.refinement.as_ref().is_some_and(|target| {
                !target.presented && target.released_at.is_some_and(|at| at.elapsed() >= grace)
            })
    }

    pub(crate) fn extend_preview_deadline(&self, deadline: &mut tokio::time::Instant,
        idle: std::time::Duration, limit: tokio::time::Instant) -> bool
    {
        let g = self.tracker.inner.lock().unwrap();
        let Some(next) = g.preview_windows.get(&self.generation)
            .and_then(|window| window.last_acknowledged).map(|ack| (ack + idle).min(limit)) else { return false };
        if next <= *deadline { return false; }
        *deadline = next;
        true
    }

    /// The connection's single writer waits before recording and sending a frame.
    pub async fn wait_for_preview_room(&self, wire_bytes: usize, max_frames: usize, max_bytes: usize) -> usize {
        let Some(room_changed) = &self.preview_room else {
            return usize::MAX;
        };
        let mut wait = PreviewCreditWait { timing: self, since: None, resolved: false };
        loop {
            // notify_waiters() also wakes a Notified made before it was called
            // but not yet polled. Create it before checking the window.
            let changed = room_changed.notified();
            let credit = {
                let g = self.tracker.inner.lock().unwrap();
                g.preview_windows.get(&self.generation).map_or(Some(usize::MAX), |window| {
                    let credit = window.byte_credit(max_frames, max_bytes).filter(|&bytes| bytes >= wire_bytes);
                    if credit.is_none() && window.credit_report.is_some() {
                        wait.since.get_or_insert_with(tokio::time::Instant::now);
                    }
                    credit
                })
            };
            if let Some(bytes) = credit {
                wait.resolved = true;
                return bytes;
            }
            changed.await;
        }
    }

    pub(crate) fn preview_credit_expired(&self) {
        if tracing::enabled!(target: PREVIEW_CREDIT_TARGET, tracing::Level::DEBUG) {
            let mut g = self.tracker.inner.lock().unwrap();
            if let Some(report) = g.preview_windows.get_mut(&self.generation).and_then(|w| w.credit_report.as_mut()) {
                report.expired_at_credit_gate += 1;
            }
        }
    }

    fn track_frame(&self, g: &mut Inner, seq: u32, encoded_at: Instant) {
        g.track(PendingFrame {
            seq, encoded_at, stream: Some(self.generation),
            queue_us: tracing::enabled!(tracing::Level::DEBUG).then(|| elapsed_us(encoded_at)),
        });
    }

    pub fn maybe_report(&self) {
        self.tracker.report(Some(self.generation), false, None);
    }
}

impl Drop for MirrorVideoTiming {
    fn drop(&mut self) {
        let mut g = self.tracker.inner.lock().unwrap();
        let credit = g.preview_windows.remove(&self.generation).and_then(|mut window| window.take_credit_report());
        let before = g.sent.len();
        g.sent.retain(|frame| frame.stream != Some(self.generation));
        let lost = (before - g.sent.len()) as u64;
        g.report_mut(Some(self.generation)).lost += lost;
        drop(g);
        self.tracker.report(Some(self.generation), true, credit);
        self.tracker.inner.lock().unwrap().mirror_reports.remove(&self.generation);
    }
}

fn elapsed_us(at: Instant) -> u32 {
    at.elapsed().as_micros().min(u32::MAX as u128) as u32
}

fn percentile_ms(sorted: &[u32], percent: usize) -> f64 {
    sorted[((sorted.len() - 1) * percent + 50) / 100] as f64 / 1000.0
}

#[cfg(test)]
pub(crate) fn enable_latency_sample_tracing() -> tracing::subscriber::DefaultGuard {
    tracing::subscriber::set_default(tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG).with_writer(std::io::sink).finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn preview_decoder_output_releases_credit_before_a_batched_render_callback() {
        use std::{pin::pin, time::Duration};

        for early_credit in [false, true] {
            let tracker = LatencyTracker::for_mirror(0);
            let (_route, route) = watch::channel(SpeakerRoute::BluetoothPan);
            let (_codec, codec) = watch::channel(Some(Codec::H264));
            let stale = tracker.begin_mirror_control(route.clone(), codec.clone(), true);
            let owner = tracker.begin_mirror_control(route, codec, true);
            let preview = tracker.begin_constrained_preview();
            let bootstrap = preview.frame_sequence_for_preview(Instant::now(), 4_096);
            owner.acknowledge(bootstrap, 0, None, None, true);

            let refinement = preview.reserve_sequence();
            assert!(matches!(preview.poll_preview_write(
                refinement, Some(Instant::now()), 4_096, Some(PreviewRefinementTarget::Constrained(7)),
                tokio::time::Instant::now() + Duration::from_secs(1), || Poll::Ready(Ok(4_096)),
            ), Poll::Ready(Ok(Some(4_096)))));
            for _ in 0..3 {
                preview.frame_sequence_for_preview(Instant::now(), 4_096);
            }
            let started = tokio::time::Instant::now();
            let mut room = pin!(preview.wait_for_preview_room(4_096, 4, 16_384));
            assert!(futures_util::poll!(room.as_mut()).is_pending());
            stale.release_preview_credit(refinement);
            owner.release_preview_credit(refinement.wrapping_add(100));
            assert!(futures_util::poll!(room.as_mut()).is_pending());

            tokio::time::advance(Duration::from_millis(12)).await;
            if early_credit {
                owner.release_preview_credit(refinement);
                assert!(futures_util::poll!(room.as_mut()).is_ready());
                assert_eq!(started.elapsed(), Duration::from_millis(12));
                assert!(tracker.inner.lock().unwrap().sent.iter().any(|frame| frame.seq == refinement));
            } else {
                assert!(futures_util::poll!(room.as_mut()).is_pending());
            }
            assert!(!preview.preview_refinement_presented());

            tokio::time::advance(Duration::from_millis(488)).await;
            owner.acknowledge(refinement, 0, None, None, true);
            if !early_credit {
                assert!(futures_util::poll!(room.as_mut()).is_ready());
                assert_eq!(started.elapsed(), Duration::from_millis(500));
            }
            assert!(preview.preview_refinement_presented());
            assert!(!tracker.inner.lock().unwrap().sent.iter().any(|frame| frame.seq == refinement));
        }
    }

    #[test]
    fn preview_decoder_output_is_ignored_after_the_transport_changes() {
        let tracker = LatencyTracker::for_mirror(0);
        let (route, route_rx) = watch::channel(SpeakerRoute::BluetoothPan);
        let (_codec, codec_rx) = watch::channel(Some(Codec::H264));
        let owner = tracker.begin_mirror_control(route_rx, codec_rx, true);
        let preview = tracker.begin_constrained_preview();
        let seq = preview.frame_sequence_for_preview(Instant::now(), 4_096);
        route.send_replace(SpeakerRoute::ConfirmedNetwork);
        owner.release_preview_credit(seq);
        let state = tracker.inner.lock().unwrap();
        assert_eq!(state.preview_windows[&preview.generation].tracked_wire_bytes, 4_096);
        assert!(!state.preview_control.as_ref().unwrap().proven);
    }

    #[tokio::test(start_paused = true)]
    async fn preview_credit_report_separates_blocked_wait_from_unacknowledged_startup() {
        use std::io::{Read, Seek};

        let mut log = tempfile::tempfile().unwrap();
        let writer = log.try_clone().unwrap();
        let _subscriber = tracing::subscriber::set_default(tracing_subscriber::fmt()
            .without_time().with_ansi(false).with_max_level(tracing::Level::DEBUG)
            .with_writer(move || writer.try_clone().unwrap()).finish());
        let tracker = LatencyTracker::for_mirror(0);
        let preview = tracker.begin_constrained_preview();
        let legacy = tracker.begin_constrained_preview();
        let encoded_at = Instant::now();

        let first = preview.frame_sequence_for_preview(encoded_at, 9_000);
        let next = preview.frame_sequence_for_preview(encoded_at, 4_000);
        tracker.on_rendered(first, -1, None, None);
        {
            let mut cancelled = std::pin::pin!(preview.wait_for_preview_room(5_000, 4, 8_000));
            assert!(futures_util::poll!(cancelled.as_mut()).is_pending());
            tokio::time::advance(std::time::Duration::from_millis(25)).await;
        }
        {
            let mut credit = std::pin::pin!(preview.wait_for_preview_room(5_000, 4, 8_000));
            assert!(futures_util::poll!(credit.as_mut()).is_pending());
            tokio::time::advance(std::time::Duration::from_millis(125)).await;
            tracker.on_decoded(next);
            credit.await;
        }
        let carried = preview.frame_sequence_for_preview(encoded_at, 5_000);

        legacy.frame_sequence_for_preview(encoded_at, 20_000);
        legacy.wait_for_preview_room(6_000, 4, 8_000).await;
        drop(legacy);
        tracker.report(Some(preview.generation), true, None);
        tracker.on_decoded(carried);
        preview.frame_sequence_for_preview(encoded_at, 100);
        drop(preview);

        log.rewind().unwrap();
        let mut output = String::new();
        log.read_to_string(&mut output).unwrap();
        let reports: Vec<_> = output.lines().filter(|line| line.contains("Mirror preview credit")).collect();
        assert_eq!(reports.len(), 3, "one credit summary per report window and connection: {output}");
        for field in ["ack_seen=true", "tracked_bytes=5000", "peak_tracked_bytes=13000",
            "max_frame_bytes=9000", " credit_waits=2", "cancelled_credit_waits=1",
            "credit_wait_total_us=150000", "max_credit_wait_us=125000"] {
            assert!(reports[1].contains(field), "missing {field}: {}", reports[1]);
        }
        for field in ["ack_seen=false", "tracked_bytes=20000", " credit_waits=0"] {
            assert!(reports[0].contains(field), "missing {field}: {}", reports[0]);
        }
        for field in ["tracked_bytes=100", "peak_tracked_bytes=5000", " credit_waits=0"] {
            assert!(reports[2].contains(field), "missing {field}: {}", reports[2]);
        }
    }

    #[test]
    fn direct_presentation_evidence_ignores_holds_and_mirrors_across_sequence_wrap() {
        let tracker = LatencyTracker::new(0);
        tracker.inner.lock().unwrap().next_seq = u32::MAX;
        let first = tracker.on_encoded(Instant::now());
        let mirror = tracker.begin_mirror_video();
        let mirror_seq = mirror.frame_sequence(Some(Instant::now()));
        tracker.on_rendered(mirror_seq, -1, None, None);
        assert!(!tracker.presented_directly_in(first, mirror_seq));

        let skipped = tracker.on_encoded(Instant::now());
        tracker.on_decoded(skipped);
        assert!(!tracker.presented_directly_in(first, skipped));
        let shown = tracker.on_encoded(Instant::now());
        tracker.on_rendered(shown, -1, None, None);
        assert!(tracker.presented_directly_in(first, shown));
        assert!(!tracker.presented_directly_in(first, skipped));
    }

    #[test]
    fn overlapping_direct_writes_preserve_wire_order_and_do_not_repeat_samples() {
        let _samples = enable_latency_sample_tracing();
        let tracker = LatencyTracker::new(0);
        tracker.inner.lock().unwrap().next_seq = u32::MAX - 1;
        let straggler = tracker.video_sequence();
        let older = tracker.video_sequence();
        let newer = tracker.video_sequence();
        let encoded_at = Instant::now();
        tracker.on_direct_frame_write(newer, encoded_at);
        tracker.on_direct_frame_write(older, encoded_at);

        tracker.on_rendered(older, -1, None, None);
        tracker.on_rendered(newer, -1, None, None);
        assert!(tracker.presented_directly_in(newer, newer));

        tracker.on_direct_frame_write(newer, encoded_at);
        tracker.on_rendered(newer, -1, None, None);
        tracker.on_direct_frame_write(straggler, encoded_at);
        tracker.on_rendered(straggler, -1, None, None);
        assert!(tracker.presented_directly_in(newer, newer));
        let state = tracker.inner.lock().unwrap();
        assert!(state.sent.is_empty());
        assert_eq!(state.output.samples.len(), 3);
    }

    #[test]
    fn mirror_timings_isolate_viewers_and_retire_closed_video_connections() {
        let _samples = enable_latency_sample_tracing();
        let first = LatencyTracker::for_mirror(3);
        let second = LatencyTracker::for_mirror(4);
        let old = first.begin_mirror_video();
        let other = second.begin_mirror_video();
        let old_seq = old.frame_sequence(Some(Instant::now()));
        let other_seq = other.frame_sequence(Some(Instant::now()));
        assert_eq!(old_seq, other_seq);
        first.on_rendered(old_seq, -1, None, None);
        assert_eq!(first.inner.lock().unwrap().mirror_reports[&old.generation].samples.len(), 1);
        assert!(second.mirror_sample_values().is_empty());

        let shared = first.begin_mirror_video();
        let overlapping = old.frame_sequence(Some(Instant::now()));
        let shared_seq = shared.frame_sequence(None);
        first.on_rendered(overlapping, -1, None, None);
        assert_eq!(first.inner.lock().unwrap().mirror_reports[&old.generation].samples.len(), 2);
        assert!(first.inner.lock().unwrap().mirror_reports[&shared.generation].samples.is_empty());

        let stale_seq = old.frame_sequence(Some(Instant::now()));
        let current = first.begin_mirror_video();
        let current_seq = current.frame_sequence(Some(Instant::now()));
        first.on_rendered(current_seq, -1, None, None);
        drop(old);
        drop(shared);
        for seq in [stale_seq, shared_seq] {
            assert_ne!(seq, current_seq);
            first.on_rendered(seq, -1, None, None);
        }
        assert_eq!(first.mirror_sample_values().len(), 1);
        assert_eq!(first.inner.lock().unwrap().mirror_reports[&current.generation].queue_samples.len(), 1);

        let abandoned = current.frame_sequence(Some(Instant::now()));
        drop(current);
        first.on_rendered(abandoned, -1, None, None);
        assert!(first.inner.lock().unwrap().mirror_reports.is_empty());
    }

    #[tokio::test]
    async fn preview_room_only_uses_acks_from_its_own_connection() {
        let tracker = LatencyTracker::for_mirror(0);
        let preview = tracker.begin_mirror_preview();
        let other = tracker.begin_mirror_preview();
        let normal = tracker.begin_mirror_video();
        let encoded_at = Instant::now();

        let first = preview.frame_sequence_for_preview(encoded_at, 150);
        // The large outstanding frame does not gate an older client yet.
        assert!(futures_util::poll!(std::pin::pin!(
            preview.wait_for_preview_room(100, 1, 100)
        ))
        .is_ready());
        let other_seq = other.frame_sequence_for_preview(encoded_at, 50);
        tracker.on_rendered(other_seq, -1, None, None);
        assert!(futures_util::poll!(std::pin::pin!(
            preview.wait_for_preview_room(100, 1, 100)
        ))
        .is_ready());

        tracker.on_rendered(first, -1, None, None);
        preview.wait_for_preview_room(150, 2, 100).await;
        let large = preview.frame_sequence_for_preview(encoded_at, 150);
        assert!(futures_util::poll!(std::pin::pin!(
            preview.wait_for_preview_room(1, 2, 100)
        ))
        .is_pending());
        tracker.on_rendered(large, -1, None, None);

        let earlier = preview.frame_sequence_for_preview(encoded_at, 40);
        let later = preview.frame_sequence_for_preview(encoded_at, 60);
        let mut waiting = Box::pin(preview.wait_for_preview_room(100, 2, 100));
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        let other_later = other.frame_sequence_for_preview(encoded_at, 50);
        tracker.on_rendered(other_later, -1, None, None);
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());

        // Eviction from latency telemetry cannot discard or stall the window.
        for _ in 0..MAX_TRACKED {
            normal.frame_sequence(Some(encoded_at));
        }
        tracker.on_rendered(later, -1, None, None);
        tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .unwrap();
        assert!(futures_util::poll!(std::pin::pin!(
            preview.wait_for_preview_room(100, 2, 100)
        ))
        .is_ready());
        {
            let g = tracker.inner.lock().unwrap();
            assert!(!g.sent.iter().any(|frame| frame.seq == earlier));
            assert!(g.preview_windows.get(&preview.generation).unwrap().sent.is_empty());
        }

        let generation = preview.generation;
        drop(preview);
        let g = tracker.inner.lock().unwrap();
        assert!(!g.preview_windows.contains_key(&generation));
        assert!(g.preview_windows.contains_key(&other.generation));
    }

    #[test]
    fn preview_credit_counts_only_frames_kept_after_eviction_and_acknowledgement() {
        let mut window = PreviewWindow { credit_report: Some(PreviewCreditReport::default()), ..PreviewWindow::default() };
        for seq in 0..=MAX_TRACKED {
            window.track(seq as u32, seq + 1);
        }
        assert_eq!(window.sent.front().map(|&(seq, _)| seq), Some(1));
        assert_eq!(window.byte_credit(4, 1024), Some(usize::MAX));

        window.acknowledge(MAX_TRACKED - 3);
        let remaining_bytes = 2 * MAX_TRACKED + 1;
        assert_eq!(window.byte_credit(4, remaining_bytes - 1), None);
        assert_eq!(window.byte_credit(4, 1024), Some(1024 - remaining_bytes));
        let report = window.take_credit_report().unwrap();
        assert_eq!(report.tracked_frames, 2);
        assert_eq!(report.tracked_bytes, remaining_bytes as u64);
        assert_eq!(report.peak_tracked_frames, MAX_TRACKED);
        assert_eq!(report.peak_tracked_bytes, (2..=MAX_TRACKED as u64 + 1).sum::<u64>());

        window.acknowledge(1);
        assert_eq!(window.byte_credit(4, 1), Some(usize::MAX));
        window.track(MAX_TRACKED as u32 + 1, 200);
        assert_eq!(window.byte_credit(4, 201), Some(1));
    }

    #[tokio::test(start_paused = true)]
    async fn pan_reopen_proof_is_scoped_to_the_current_control_route_and_codec() {
        use std::time::Duration;

        let tracker = LatencyTracker::for_mirror(0);
        let (route, route_rx) = watch::channel(SpeakerRoute::BluetoothPan);
        let (codec, codec_rx) = watch::channel(Some(Codec::H264));
        let register = |restart| tracker.begin_mirror_control(route_rx.clone(), codec_rx.clone(), restart);
        let report_one = |control: &MirrorControlTiming, video: &MirrorVideoTiming| {
            let seq = video.frame_sequence_for_preview(Instant::now(), 1);
            control.acknowledge(seq, 0, None, None, true);
        };

        let legacy = register(false);
        report_one(&legacy, &tracker.begin_constrained_preview());
        assert!(!tracker.begin_constrained_preview().has_bounded_bootstrap());
        let stable = register(true);
        assert!(!tracker.begin_constrained_preview().has_bounded_bootstrap());
        report_one(&stable, &tracker.begin_mirror_preview());
        assert!(!tracker.begin_constrained_preview().has_bounded_bootstrap());
        report_one(&legacy, &tracker.begin_constrained_preview());
        assert!(!tracker.begin_constrained_preview().has_bounded_bootstrap());
        report_one(&stable, &tracker.begin_constrained_preview());
        let ordinary = tracker.begin_mirror_preview();
        assert!(!ordinary.has_bounded_bootstrap());
        report_one(&legacy, &ordinary);
        assert!(tracker.inner.lock().unwrap().preview_windows[&ordinary.generation].last_acknowledged.is_some());
        assert!(!tracker.begin_mirror_video().has_bounded_bootstrap());

        let bounded = tracker.begin_constrained_preview();
        let mut wait = std::pin::pin!(bounded.wait_for_bootstrap_ack(Duration::from_secs(8)));
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        codec.send_replace(Some(Codec::Hevc));
        codec.send_replace(Some(Codec::H264));
        assert!(wait.await.unwrap());
        assert!(!tracker.begin_constrained_preview().has_bounded_bootstrap());

        let current = register(true);
        report_one(&current, &tracker.begin_constrained_preview());
        let bounded = tracker.begin_constrained_preview();
        let mut wait = std::pin::pin!(bounded.wait_for_bootstrap_ack(Duration::from_secs(8)));
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        let replacement = register(true);
        assert!(wait.await.unwrap());
        assert!(!tracker.begin_constrained_preview().has_bounded_bootstrap());
        report_one(&replacement, &tracker.begin_constrained_preview());
        drop(current);
        assert!(tracker.begin_constrained_preview().has_bounded_bootstrap());
        route.send_replace(SpeakerRoute::ConfirmedNetwork);
        route.send_replace(SpeakerRoute::BluetoothPan);
        assert!(!tracker.begin_constrained_preview().has_bounded_bootstrap());
    }

    #[test]
    fn foreign_ack_cannot_consume_bound_presentation_after_decoder_progress() {
        let tracker = LatencyTracker::for_mirror(0);
        let (_route, route) = watch::channel(SpeakerRoute::BluetoothPan);
        let (_codec, codec) = watch::channel(Some(Codec::H264));
        let stale = tracker.begin_mirror_control(route.clone(), codec.clone(), true);
        let owner = tracker.begin_mirror_control(route, codec, true);
        let first = tracker.begin_constrained_preview();
        owner.acknowledge(first.frame_sequence_for_preview(Instant::now(), 1), 0, None, None, true);
        let bounded = tracker.begin_constrained_preview();
        let pending = bounded.frame_sequence_for_preview(Instant::now(), 10);
        let decoded = bounded.frame_sequence_for_preview(Instant::now(), 10);
        owner.acknowledge(decoded, 0, None, None, false);

        stale.acknowledge(pending, 0, None, None, true);
        assert!(tracker.inner.lock().unwrap().sent.iter().any(|frame| frame.seq == pending));
        owner.acknowledge(pending, 0, None, None, true);
        assert!(!tracker.inner.lock().unwrap().sent.iter().any(|frame| frame.seq == pending));
    }

    #[tokio::test(start_paused = true)]
    async fn pan_reopen_without_an_ack_reverts_until_new_control_confirmation() {
        use std::time::Duration;

        let tracker = LatencyTracker::for_mirror(0);
        let (_route, route) = watch::channel(SpeakerRoute::BluetoothPan);
        let (_codec, codec) = watch::channel(Some(Codec::H264));
        let control = tracker.begin_mirror_control(route.clone(), codec.clone(), true);
        let preview = tracker.begin_constrained_preview();
        let seq = preview.frame_sequence_for_preview(Instant::now(), 1);
        control.acknowledge(seq, 0, None, None, true);

        let reopen = tracker.begin_constrained_preview();
        assert!(reopen.has_bounded_bootstrap());
        let start = tokio::time::Instant::now();
        let result = reopen.wait_for_bootstrap_ack(Duration::from_secs(8)).await;
        assert!(result.unwrap_err().to_string().contains("did not acknowledge the preview decoder prefix"));
        assert!((Duration::from_secs(8)..Duration::from_millis(8_002)).contains(&start.elapsed()));
        drop(reopen);
        let fallback = tracker.begin_constrained_preview();
        assert!(!fallback.has_bounded_bootstrap());
        let seq = fallback.frame_sequence_for_preview(Instant::now(), 1);
        control.acknowledge(seq, 0, None, None, true);
        assert!(!tracker.begin_constrained_preview().has_bounded_bootstrap());

        let current = tracker.begin_mirror_control(route, codec, true);
        let preview = tracker.begin_constrained_preview();
        assert!(!preview.has_bounded_bootstrap());
        let seq = preview.frame_sequence_for_preview(Instant::now(), 1);
        current.acknowledge(seq, 0, None, None, false);
        assert!(tracker.begin_constrained_preview().has_bounded_bootstrap());
    }

    #[test]
    fn routine_latency_reports_require_debug_but_missing_acknowledgements_are_visible() {
        use std::io::{Read, Seek};

        for level in [tracing::Level::INFO, tracing::Level::DEBUG] {
            let mut log = tempfile::tempfile().unwrap();
            let writer = log.try_clone().unwrap();
            let subscriber = tracing_subscriber::fmt()
                .without_time().with_ansi(false).with_max_level(level)
                .with_writer(move || writer.try_clone().unwrap()).finish();
            tracing::subscriber::with_default(subscriber, || {
                let tracker = LatencyTracker::new(0);
                let started = Instant::now() - std::time::Duration::from_millis(20);
                let seq = tracker.on_encoded(started);
                tracker.on_rendered(seq, 8_000, None, Some(4_000));
                {
                    let mut state = tracker.inner.lock().unwrap();
                    assert!(state.output.presented);
                    assert_eq!(state.output.samples.len(), usize::from(level == tracing::Level::DEBUG));
                    state.output.lost = 1;
                }
                tracker.report(None, true, None);

                tracker.inner.lock().unwrap().output.lost = 2;
                tracker.report(None, true, None);
            });
            let mut records = String::new();
            log.rewind().unwrap();
            log.read_to_string(&mut records).unwrap();
            let debug = level == tracing::Level::DEBUG;
            assert_eq!(records.contains("Latency encode→render ACK"), debug, "{records}");
            assert_eq!(records.contains("tablet arrival→output release"), debug, "{records}");
            assert_eq!(records.matches("no frames acknowledged by the tablet").count(), 1, "{records}");
            assert!(records.contains("(2 aged out)"), "{records}");
        }
    }

    #[test]
    fn mirror_reports_pair_transport_with_the_same_write_and_tablet_callback() {
        let _samples = enable_latency_sample_tracing();
        let tracker = LatencyTracker::for_mirror(0);
        let video = tracker.begin_mirror_video();
        let track = |queue_us| {
            let mut inner = tracker.inner.lock().unwrap();
            let seq = inner.next_sequence();
            inner.track(PendingFrame {
                seq,
                encoded_at: Instant::now() - std::time::Duration::from_secs(1),
                queue_us,
                stream: Some(video.generation),
            });
            seq
        };
        let paired = track(Some(17_000));
        tracker.on_rendered(paired, 31_000, None, None);
        let invalid = track(Some(u32::MAX));
        tracker.on_rendered(invalid, 330_000, None, None);
        let no_write_time = track(None);
        tracker.on_rendered(no_write_time, 70_000, None, None);
        let legacy = track(Some(23_000));
        tracker.on_rendered(legacy, -1, None, None);

        let (samples, queue_count, tablet_count, transport) = {
            let inner = tracker.inner.lock().unwrap();
            let report = &inner.mirror_reports[&video.generation];
            (report.samples.clone(), report.queue_samples.len(), report.tablet_samples.len(),
             report.transport_samples.clone())
        };
        assert_eq!(samples.len(), 4);
        assert_eq!(queue_count, 3);
        assert_eq!(tablet_count, 3);
        assert_eq!(transport, [samples[0] - 31_000 - 17_000]);
    }

    #[test]
    fn latency_breakdown_pairs_samples_and_keeps_unpaired_totals() {
        let mut history = ReportWindow::default();
        for (total_us, tablet_us) in [(100_000, 1_000), (90_000, 80_000), (11_000, 10_000)] {
            history.record_sample(total_us, tablet_us, None, None, None);
        }
        history.remainder_samples.sort_unstable();
        assert_eq!(percentile_ms(&history.remainder_samples, 50), 10.0);
        assert_eq!(percentile_ms(&history.remainder_samples, 95), 99.0);

        history.record_sample(80_000, -1, None, None, None);
        history.record_sample(20_000, 21_000, None, None, None);
        assert_eq!(history.samples.len(), 5);
        assert_eq!(history.tablet_samples.len(), 3);
        assert_eq!(history.remainder_samples.len(), 3);
    }

    #[test]
    fn codec_estimates_and_output_release_have_independent_validation() {
        let mut history = ReportWindow::default();
        history.record_sample(820_000, 720_000, Some(26_000), Some(12_000), None);
        history.record_sample(80_000, 70_000, Some(70_000), None, None);
        history.record_sample(100_000, 90_000, None, None, None);
        history.record_sample(100_000, 90_000, Some(-1), Some(-1), None);
        history.record_sample(100_000, 90_000, Some(90_001), Some(90_001), None);
        history.record_sample(100_000, 120_000, Some(20_000), None, None);
        history.record_sample(100_000, 90_000, Some(10_000), Some(15_000), None);
        assert_eq!(history.codec_estimates, [126_000, 80_000]);
        assert_eq!(history.after_codec_timestamp_samples, [694_000, 0]);
        assert_eq!(history.release_samples, [12_000, 15_000]);
        assert_eq!(history.after_release_samples, [708_000, 75_000]);
        assert_eq!(history.samples.len(), 7);
        assert_eq!(history.tablet_samples.len(), 6);
    }
}
