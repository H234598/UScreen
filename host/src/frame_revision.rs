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
const MUX_STATS_QUERY_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) fn warm_mux_stats_probe() {
    if MUX_STATS_SUPPORTED.get().is_none() {
        tokio::spawn(mux_stats_supported());
    }
}

/// Older FFmpeg builds can lack either the mux statistics option or the input
/// frame ordinal. Check the actual sideband before changing any encoder args.
pub(crate) async fn mux_stats_supported() -> bool {
    cached_mux_stats_probe(&MUX_STATS_SUPPORTED, || async {
        let run = Command::new("ffmpeg")
            .env("LC_ALL", "C")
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
        let output = run.await.map_err(|error| anyhow::anyhow!("could not run FFmpeg mux-stat probe: {}", error))?;
        parse_mux_stats_probe(output.status.success(), &String::from_utf8_lossy(&output.stderr), output.status)
    }).await
}

fn parse_mux_stats_probe(success: bool, stderr: &str, status: impl std::fmt::Display) -> anyhow::Result<bool> {
    if success {
        return Ok(stderr.lines().any(|line| line == "USCREEN_SLOT 0 0 0 0 1/30"));
    }
    let unsupported_option = ["stats_mux_pre", "stats_mux_pre_fmt"].iter().any(|option| {
        stderr.contains(&format!("Unrecognized option '{}'", option))
            || stderr.contains(&format!("Option {} not found", option))
    });
    let unsupported_format = stderr.lines().any(|line| matches!(
        line.trim().strip_prefix("Invalid format directive: "),
        Some("n" | "ni" | "pts" | "dts" | "tb"),
    ));
    if unsupported_option || unsupported_format {
        Ok(false)
    } else {
        anyhow::bail!("FFmpeg mux-stat probe exited with {}", status)
    }
}

async fn cached_mux_stats_probe<Fut>(
    supported: &OnceCell<bool>,
    probe: impl FnOnce() -> Fut,
) -> bool
where
    Fut: std::future::Future<Output = anyhow::Result<bool>>,
{
    match tokio::time::timeout(MUX_STATS_QUERY_TIMEOUT, supported.get_or_try_init(probe)).await {
        Ok(Ok(value)) => *value,
        Ok(Err(error)) => {
            tracing::warn!(%error, "Could not query FFmpeg mux-stat support; retrying on next generation");
            false
        }
        Err(_) => {
            tracing::warn!("Timed out waiting for FFmpeg mux-stat probe; retrying on next generation");
            false
        }
    }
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
        let &(latest, latest_revision) = self.frames.back()?;
        let distance = latest.checked_sub(ordinal)?;
        if distance == 0 {
            return (latest_revision != 0).then_some(latest_revision);
        }

        // Consecutive ordinals map directly to the ring index. A missing
        // metadata record moves the match later, often by just one position.
        let end = (self.frames.len() - 1) as u64;
        let expected = end.saturating_sub(distance) as usize;
        for index in expected..=expected + 1 {
            let &(frame, revision) = self.frames.get(index)?;
            match frame.cmp(&ordinal) {
                std::cmp::Ordering::Equal => return (revision != 0).then_some(revision),
                std::cmp::Ordering::Greater => return None,
                std::cmp::Ordering::Less => {}
            }
        }
        let index = self.frames.binary_search_by_key(&ordinal, |&(frame, _)| frame).ok()?;
        let (_, revision) = self.frames[index];
        (revision != 0).then_some(revision)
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
    fn mux_stats_probe_distinguishes_compatibility_from_operational_failure() {
        assert!(!parse_mux_stats_probe(
            false,
            "Unrecognized option 'stats_mux_pre'.\n",
            "exit status: 1",
        ).unwrap());
        assert!(!parse_mux_stats_probe(
            false,
            "Invalid format directive: ni\n",
            "exit status: 1",
        ).unwrap());
        assert!(parse_mux_stats_probe(false, "Error opening input device\n", "exit status: 1").is_err());
        assert!(parse_mux_stats_probe(true, "USCREEN_SLOT 0 0 0 0 1/30\n", "success").unwrap());
        assert!(!parse_mux_stats_probe(true, "", "success").unwrap());
    }

    #[tokio::test]
    async fn mux_stats_probe_retries_transient_error_then_caches_result() {
        use std::cell::Cell;

        let supported = OnceCell::new();
        let calls = Cell::new(0);
        assert!(!cached_mux_stats_probe(&supported, || async {
            calls.set(calls.get() + 1);
            anyhow::bail!("temporary ffmpeg spawn failure")
        }).await);
        assert!(!supported.initialized());
        assert!(cached_mux_stats_probe(&supported, || async {
            calls.set(calls.get() + 1);
            Ok(true)
        }).await);
        assert!(cached_mux_stats_probe(&supported, || async {
            calls.set(calls.get() + 1);
            Ok(false)
        }).await);
        assert_eq!(calls.get(), 2);
    }

    #[tokio::test]
    async fn mux_stats_probe_caches_conclusive_compatibility_absence() {
        use std::cell::Cell;

        let supported = OnceCell::new();
        let calls = Cell::new(0);
        assert!(!cached_mux_stats_probe(&supported, || async {
            calls.set(calls.get() + 1);
            parse_mux_stats_probe(false, "Unrecognized option 'stats_mux_pre'.", "exit status: 1")
        }).await);
        assert!(!cached_mux_stats_probe(&supported, || async {
            calls.set(calls.get() + 1);
            Ok(true)
        }).await);
        assert_eq!(calls.get(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_mux_stats_waiters_timeout_and_allow_retry() {
        let supported = Arc::new(OnceCell::new());
        let started = Arc::new(tokio::sync::Notify::new());
        let owner_cell = Arc::clone(&supported);
        let owner_started = Arc::clone(&started);
        let owner = tokio::spawn(async move {
            cached_mux_stats_probe(&owner_cell, || {
                owner_started.notify_one();
                std::future::pending::<anyhow::Result<bool>>()
            }).await
        });
        started.notified().await;
        let waiter_cell = Arc::clone(&supported);
        let waiter = tokio::spawn(async move {
            cached_mux_stats_probe(&waiter_cell, || std::future::pending::<anyhow::Result<bool>>()).await
        });
        tokio::task::yield_now().await;
        let started_at = tokio::time::Instant::now();
        tokio::time::advance(MUX_STATS_QUERY_TIMEOUT).await;
        assert!(!owner.await.expect("owner task panicked"));
        assert!(!waiter.await.expect("waiter task panicked"));
        assert!(tokio::time::Instant::now() - started_at <= MUX_STATS_QUERY_TIMEOUT);
        assert!(!supported.initialized());
        assert!(cached_mux_stats_probe(&supported, || async { Ok(true) }).await);
        assert!(supported.initialized());
    }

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
    fn raw_lookup_crosses_ring_wrap_and_gaps_without_matching_another_revision() {
        let mut raw = RawFrameRevisions::default();
        for ordinal in 0..400 {
            if ordinal != 300 {
                let revision = if ordinal == 360 { 0 } else { ordinal + 1 };
                raw.record(&format!("1 12 {ordinal} {revision}"));
            }
        }
        let fifo = (1, 12);
        for (frame, revision) in [
            (142, None),
            (143, Some(144)),
            (299, Some(300)),
            (300, None),
            (301, Some(302)),
            (360, None),
            (399, Some(400)),
            (400, None),
            (u64::MAX, None),
        ] {
            assert_eq!(raw.revision(fifo, frame), revision, "frame {frame}");
        }

        raw.record("1 12 0 42");
        assert_eq!(raw.revision(fifo, 0), Some(42));
        assert_eq!(raw.revision(fifo, 399), None);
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
