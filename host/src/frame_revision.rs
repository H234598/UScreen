use std::collections::VecDeque;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::process::Command;
use tokio::sync::OnceCell;

const MAX_PENDING_FRAMES: usize = 256;
pub(crate) const MUX_STATS_FORMAT: &str = "USCREEN_SLOT {n} {ni} {pts} {dts} {tb}";
pub(crate) const MUX_STATS_DESTINATION: &str = "/proc/self/fd/2";
static MUX_STATS_SUPPORTED: OnceCell<bool> = OnceCell::const_new();

pub(crate) fn warm_mux_stats_probe() {
    if MUX_STATS_SUPPORTED.get().is_none() {
        tokio::spawn(mux_stats_supported());
    }
}

/// Older FFmpeg builds can lack either the mux statistics option or the input
/// frame ordinal. Check the actual sideband before changing any encoder args.
pub(crate) async fn mux_stats_supported() -> bool {
    *MUX_STATS_SUPPORTED.get_or_init(|| async {
        let run = Command::new("ffmpeg")
            .args([
                "-hide_banner", "-loglevel", "error", "-nostdin", "-f", "lavfi", "-i", "color=size=32x32:rate=30",
                "-frames:v", "1", "-c:v", "rawvideo", "-fps_mode", "passthrough",
                "-stats_mux_pre", MUX_STATS_DESTINATION, "-stats_mux_pre_fmt", MUX_STATS_FORMAT,
                "-f", "null", "-",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .output();
        matches!(tokio::time::timeout(Duration::from_secs(3), run).await,
            Ok(Ok(output)) if output.status.success()
                && String::from_utf8_lossy(&output.stderr).lines().any(|line| line == "USCREEN_SLOT 0 0 0 0 1/30"))
    }).await
}

type FifoIdentity = (u64, u64);
pub(crate) type SharedRawRevisions = Arc<Mutex<RawFrameRevisions>>;

#[derive(Default)]
pub(crate) struct RawFrameRevisions {
    fifo: Option<FifoIdentity>,
    frames: VecDeque<(u64, u64)>,
}

impl RawFrameRevisions {
    pub(crate) fn record(&mut self, numbers: &str) {
        let mut values = numbers.split_whitespace();
        let mut number = || values.next().and_then(|value| value.parse::<u64>().ok());
        let (Some(device), Some(inode), Some(ordinal), Some(revision), None) =
            (number(), number(), number(), number(), values.next()) else { return };
        let identity = (device, inode);
        if self.fifo != Some(identity) || self.frames.back().is_some_and(|(last, _)| ordinal <= *last) {
            self.fifo = Some(identity);
            self.frames.clear();
        }
        if self.frames.len() == MAX_PENDING_FRAMES {
            self.frames.pop_front();
        }
        self.frames.push_back((ordinal, revision));
    }

    fn revision(&self, fifo: FifoIdentity, ordinal: u64) -> Option<u64> {
        if self.fifo != Some(fifo) {
            return None;
        }
        self.frames.iter().rev().find_map(|&(frame, revision)| {
            (frame == ordinal && revision != 0).then_some(revision)
        })
    }
}

/// The muxer inserts empty AVI chunks for timestamp gaps, but emits statistics
/// only for the actual packets. Cross-check both counters before using `ni` to
/// look up the complete raw frame on the FIFO for this encoder generation.
pub(crate) struct OutputFrameRevisions {
    raw: SharedRawRevisions,
    fifo: FifoIdentity,
    fps: u32,
    avi_slot: u64,
    mux_packet: u64,
    records: VecDeque<(u64, u64, u64)>,
}

impl OutputFrameRevisions {
    pub(crate) fn new(raw: SharedRawRevisions, fifo: FifoIdentity, fps: u32) -> Self {
        Self { raw, fifo, fps, avi_slot: 0, mux_packet: 0, records: VecDeque::new() }
    }

    pub(crate) fn record(&mut self, numbers: &str) {
        let mut values = numbers.split_whitespace();
        let mut number = || values.next().and_then(|value| value.parse::<u64>().ok());
        let (Some(packet), Some(input), Some(pts), Some(dts), Some(base), None) =
            (number(), number(), number(), number(), values.next(), values.next()) else { return };
        if pts != dts || base.strip_prefix("1/").and_then(|rate| rate.parse::<u32>().ok()) != Some(self.fps)
            || packet < self.mux_packet || self.records.back().is_some_and(|(last, _, _)| packet <= *last)
        {
            return;
        }
        if self.records.len() == MAX_PENDING_FRAMES {
            self.records.pop_front();
        }
        self.records.push_back((packet, input, pts));
    }

    pub(crate) fn resolve_chunk(&mut self, empty: bool) -> Option<u64> {
        let slot = self.avi_slot;
        self.avi_slot += 1;
        if empty {
            return None;
        }
        let packet = self.mux_packet;
        self.mux_packet += 1;
        while self.records.front().is_some_and(|(index, _, _)| *index < packet) {
            self.records.pop_front();
        }
        let &(index, input, pts) = self.records.front()?;
        if index != packet {
            return None;
        }
        self.records.pop_front();
        if pts != slot {
            return None;
        }
        self.raw.lock().unwrap().revision(self.fifo, input)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn avi_gaps_keep_the_raw_ordinal_aligned_and_seeds_are_untrusted() {
        let raw = SharedRawRevisions::default();
        for line in ["1 12 0 0", "1 12 1 5", "1 12 2 6", "1 12 3 6"] {
            raw.lock().unwrap().record(line);
        }
        let mut output = OutputFrameRevisions::new(raw, (1, 12), 30);
        for line in ["0 0 0 0 1/30", "1 1 1 1 1/30", "2 3 3 3 1/30"] {
            output.record(line);
        }
        assert_eq!(output.resolve_chunk(false), None);
        assert_eq!(output.resolve_chunk(false), Some(5));
        assert_eq!(output.resolve_chunk(true), None);
        assert_eq!(output.resolve_chunk(false), Some(6));
        assert_eq!(output.resolve_chunk(false), None);
    }

    #[test]
    fn recent_raw_frames_cannot_cross_fifo_replacement() {
        let raw = SharedRawRevisions::default();
        raw.lock().unwrap().record("1 12 0 5");
        let mut output = OutputFrameRevisions::new(raw.clone(), (1, 12), 30);
        output.record("0 0 0 0 1/30");
        raw.lock().unwrap().record("1 13 0 8");
        assert_eq!(output.resolve_chunk(false), None);
        assert_eq!(raw.lock().unwrap().revision((1, 13), 0), Some(8));
    }

    #[test]
    fn missing_or_inconsistent_mux_metadata_leaves_frames_presentable() {
        let raw = SharedRawRevisions::default();
        for line in ["1 12 0 5", "1 12 1 6", "1 12 2 7", "1 12 3 8"] {
            raw.lock().unwrap().record(line);
        }
        let mut output = OutputFrameRevisions::new(raw, (1, 12), 30);
        output.record("0 0 0 0 1/60");
        output.record("1 1 1 0 1/30");
        output.record("2 2 9 9 1/30");
        output.record("3 3 3 3 1/30");
        assert_eq!(output.resolve_chunk(false), None);
        assert_eq!(output.resolve_chunk(false), None);
        assert_eq!(output.resolve_chunk(false), None);
        assert_eq!(output.resolve_chunk(false), Some(8));
    }
}
