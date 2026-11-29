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
//! that time was between video arrival and its render callback. When the
//! tablet also reports a valid arrival-to-surface duration, subtract the
//! delay between surface and callback from the host measurement. The
//! estimate still includes ACK transit. The helper reports capture→FIFO separately.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tracing::info;

/// How many in-flight frames to remember. At 60 fps this is ~4s of history,
/// far more than any sane round trip, and bounded so a tablet that stops
/// reporting cannot grow this without limit.
const MAX_TRACKED: usize = 256;

/// Samples kept for the percentile report. One report covers ~5s.
const MAX_SAMPLES: usize = 1024;

#[derive(Default)]
struct Inner {
    /// The wire sequence belongs to the display, including encoder restarts.
    next_seq: u32,
    /// (seq, time the access unit left the encoder), oldest first.
    sent: VecDeque<(u32, Instant)>,
    /// Round-trip latencies in microseconds, for the current report window.
    samples: Vec<u32>,
    /// Paired tablet and remainder samples, calculated from the same ACK.
    tablet_samples: Vec<u32>,
    remainder_samples: Vec<u32>,
    surface_estimates: Vec<u32>,
    callback_delays: Vec<u32>,
    /// Frames aged out before an acknowledgement arrived.
    lost: u64,
    last_report: Option<Instant>,
}

impl Inner {
    fn record_sample(&mut self, total_us: u32, decode_us: i64, surface_us: Option<i64>) {
        if self.samples.len() == MAX_SAMPLES {
            return;
        }
        self.samples.push(total_us);
        if let Ok(tablet_us) = u32::try_from(decode_us) {
            if (1..=total_us).contains(&tablet_us) {
                self.tablet_samples.push(tablet_us);
                self.remainder_samples.push(total_us - tablet_us);
                if let Some(surface_us) = surface_us.and_then(|us| u32::try_from(us).ok()) {
                    if surface_us <= tablet_us {
                        let callback_delay = tablet_us - surface_us;
                        self.surface_estimates.push(total_us - callback_delay);
                        self.callback_delays.push(callback_delay);
                    }
                }
            }
        }
    }
}

#[derive(Clone)]
pub struct LatencyTracker {
    inner: Arc<Mutex<Inner>>,
    slot: u32,
}

impl LatencyTracker {
    pub fn new(instance: u32) -> Self {
        Self {
            inner: Arc::default(),
            slot: instance + 1,
        }
    }

    /// An access unit just left the encoder.
    pub fn on_encoded(&self) -> u32 {
        let mut g = self.inner.lock().unwrap();
        let seq = g.next_seq;
        g.next_seq = seq.wrapping_add(1);
        if g.last_report.is_none() {
            g.last_report = Some(Instant::now());
        }
        g.sent.push_back((seq, Instant::now()));
        while g.sent.len() > MAX_TRACKED {
            g.sent.pop_front();
            g.lost += 1;
        }
        seq
    }

    /// The tablet reports that this frame is on screen.
    pub fn on_rendered(&self, seq: u32, decode_us: i64, surface_us: Option<i64>) {
        let Ok(mut g) = self.inner.lock() else { return };
        // Everything queued before this frame is now known to be behind it;
        // drop it so the deque tracks only genuinely in-flight frames.
        let Some(pos) = g.sent.iter().position(|(s, _)| *s == seq) else {
            return;
        };
        let (_, at) = g.sent[pos];
        let micros = at.elapsed().as_micros().min(u32::MAX as u128) as u32;
        g.sent.drain(..=pos);
        g.record_sample(micros, decode_us, surface_us);
    }

    /// Log percentiles if the report window has elapsed. Cheap to call often.
    pub fn maybe_report(&self) {
        let Ok(mut g) = self.inner.lock() else { return };
        let Some(last) = g.last_report else { return };
        if last.elapsed().as_secs() < 5 {
            return;
        }
        g.last_report = Some(Instant::now());

        if g.samples.is_empty() {
            // Silence here means the tablet never acknowledged anything, which
            // is itself worth saying out loud.
            if g.lost > 0 {
                info!(
                    slot = self.slot,
                    "Latency: no frames acknowledged by the tablet ({} aged out)",
                    g.lost
                );
                g.lost = 0;
            }
            return;
        }

        let mut s = std::mem::take(&mut g.samples);
        let mut tablet = std::mem::take(&mut g.tablet_samples);
        let mut remainder = std::mem::take(&mut g.remainder_samples);
        let mut surface = std::mem::take(&mut g.surface_estimates);
        let mut callback_delays = std::mem::take(&mut g.callback_delays);
        let lost = std::mem::take(&mut g.lost);
        let inflight = g.sent.len();
        drop(g);

        s.sort_unstable();
        info!(
            slot = self.slot,
            "Latency encode→render ACK: p50 {:.1}ms  p95 {:.1}ms  max {:.1}ms  ({} samples, {} in flight, {} aged out)",
            percentile_ms(&s, 50),
            percentile_ms(&s, 95),
            percentile_ms(&s, 100),
            s.len(),
            inflight,
            lost
        );

        if !tablet.is_empty() {
            tablet.sort_unstable();
            remainder.sort_unstable();
            info!(
                slot = self.slot,
                "  of which tablet arrival→callback p50 {:.1}ms  p95 {:.1}ms  remaining p50 {:.1}ms  p95 {:.1}ms  ({} paired samples)",
                percentile_ms(&tablet, 50),
                percentile_ms(&tablet, 95),
                percentile_ms(&remainder, 50),
                percentile_ms(&remainder, 95),
                tablet.len()
            );
        }
        if !surface.is_empty() {
            surface.sort_unstable();
            callback_delays.sort_unstable();
            info!(
                slot = self.slot,
                "Latency encode→surface estimate (includes ACK transit): p50 {:.1}ms  p95 {:.1}ms  callback delay p50 {:.1}ms  p95 {:.1}ms  ({} timed samples)",
                percentile_ms(&surface, 50),
                percentile_ms(&surface, 95),
                percentile_ms(&callback_delays, 50),
                percentile_ms(&callback_delays, 95),
                surface.len()
            );
        }
    }
}

fn percentile_ms(sorted: &[u32], percent: usize) -> f64 {
    sorted[((sorted.len() - 1) * percent + 50) / 100] as f64 / 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_breakdown_pairs_samples_and_keeps_unpaired_totals() {
        let mut history = Inner::default();
        for (total_us, tablet_us) in [(100_000, 1_000), (90_000, 80_000), (11_000, 10_000)] {
            history.record_sample(total_us, tablet_us, None);
        }
        history.remainder_samples.sort_unstable();
        assert_eq!(percentile_ms(&history.remainder_samples, 50), 10.0);
        assert_eq!(percentile_ms(&history.remainder_samples, 95), 99.0);

        history.record_sample(80_000, -1, None);
        history.record_sample(20_000, 21_000, None);
        assert_eq!(history.samples.len(), 5);
        assert_eq!(history.tablet_samples.len(), 3);
        assert_eq!(history.remainder_samples.len(), 3);
    }

    #[test]
    fn surface_estimate_removes_only_a_valid_paired_callback_delay() {
        let mut history = Inner::default();
        history.record_sample(820_000, 720_000, Some(26_000));
        history.record_sample(80_000, 70_000, Some(70_000));
        history.record_sample(100_000, 90_000, None);
        history.record_sample(100_000, 90_000, Some(-1));
        history.record_sample(100_000, 90_000, Some(90_001));
        history.record_sample(100_000, 120_000, Some(20_000));
        assert_eq!(history.surface_estimates, [126_000, 80_000]);
        assert_eq!(history.callback_delays, [694_000, 0]);
        assert_eq!(history.samples.len(), 6);
        assert_eq!(history.tablet_samples.len(), 5);
    }
}
