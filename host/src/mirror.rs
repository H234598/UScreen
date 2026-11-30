//! Per-device credentials and render credit. No Android protocol changes.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

pub const WINDOW: usize = 80 * 1024;
// Measured: 126,415 bytes took 3.22 s over S6 Lite PAN, before decoding.
// Budget about twice that wire time (20 KiB/s) plus 3 s for decoder/callback
// and scheduling. This deadline includes writing; progress cannot renew it.
fn ack_timeout(bytes: usize) -> Duration {
    Duration::from_secs(3) + Duration::from_secs_f64(bytes as f64 / (20.0 * 1024.0))
}

pub struct Mirror {
    pub token: String,
    pan: AtomicBool,
    control_epoch: AtomicU64,
    route: Mutex<(Option<u16>, u64)>,
    video: Arc<Semaphore>,
    ledger: Mutex<Option<Arc<AsyncMutex<Ledger>>>>,
    pub changed: Notify,
}

#[derive(Default)]
pub(crate) struct Ledger {
    control_epoch: u64,
    sent: VecDeque<(u32, usize, Instant)>,
    bytes: usize,
    reserved: Option<Reservation>,
}

struct Reservation {
    seq: u32,
    bytes: usize,
    deadline: Instant,
    acked: bool,
}

impl Ledger {
    pub fn allows(&self, bytes: usize, idr: bool) -> bool {
        self.reserved.is_none()
            && (self.bytes + bytes <= WINDOW || (self.sent.is_empty() && idr))
    }

    #[cfg(test)]
    pub fn sent(&mut self, seq: u32, bytes: usize) {
        self.sent.push_back((seq, bytes, Instant::now() + ack_timeout(self.bytes + bytes)));
        self.bytes += bytes;
    }

    pub fn reserve(&mut self, seq: u32, bytes: usize, idr: bool) -> bool {
        if !self.allows(bytes, idr) { return false; }
        self.reserved = Some(Reservation {
            seq, bytes, deadline: Instant::now() + ack_timeout(self.bytes + bytes), acked: false,
        });
        true
    }

    pub fn commit(&mut self, seq: u32) {
        let reserved = self.reserved.take().expect("video write has a reservation");
        assert_eq!(reserved.seq, seq);
        self.sent.push_back((seq, reserved.bytes, reserved.deadline));
        self.bytes += reserved.bytes;
        if reserved.acked { self.rendered(seq); }
    }

    pub fn abort(&mut self) { self.reserved = None; }

    fn deadline(&self) -> Option<Instant> {
        self.sent.iter().map(|&(_, _, deadline)| deadline)
            .chain(self.reserved.iter().map(|entry| entry.deadline)).min()
    }

    fn rendered(&mut self, seq: u32) {
        if let Some(reserved) = self.reserved.as_mut().filter(|entry| entry.seq == seq) {
            // Only this packet may buffer an early ACK. It grants no credit
            // until the entire config/frame block has actually been written.
            reserved.acked = true;
        }
        // Membership, not numeric ordering: unknown/repeated ACKs cannot mint
        // credit, and the queue order remains valid across u32 wraparound.
        if let Some(index) = self.sent.iter().position(|&(pending, _, _)| pending == seq) {
            for (_, bytes, _) in self.sent.drain(..=index) {
                self.bytes -= bytes;
            }
        }
    }
}

impl Mirror {
    pub fn new(token: String) -> Arc<Self> {
        Arc::new(Self {
            token, pan: AtomicBool::new(false), control_epoch: AtomicU64::new(0),
            route: Mutex::new((None, 0)),
            video: Arc::new(Semaphore::new(1)),
            ledger: Mutex::new(None), changed: Notify::new(),
        })
    }

    /// Called only by adb_monitor for the selected, positively identified route.
    pub fn set_pan(&self, enabled: bool) {
        if self.pan.swap(enabled, Ordering::SeqCst) != enabled {
            // Detect PAN -> Wi-Fi -> PAN even if a reader is not scheduled
            // between the two transitions. Its old lease must not revive.
            let mut route = self.route.lock().unwrap();
            route.1 = route.1.wrapping_add(1);
            self.changed.notify_waiters();
        }
    }

    pub fn set_source(&self, port: Option<u16>) {
        let mut route = self.route.lock().unwrap();
        if route.0 != port {
            route.0 = port;
            route.1 = route.1.wrapping_add(1);
            self.changed.notify_waiters();
        }
    }

    pub fn video_at(self: &Arc<Self>, port: u16) -> anyhow::Result<VideoCredit> {
        let route = self.route.lock().unwrap();
        anyhow::ensure!(route.0 == Some(port), "mirror is not assigned to this video source");
        self.start_video(route.1)
    }

    /// Called only after this mirror's control credential was authenticated.
    pub fn control(self: &Arc<Self>) -> Control {
        // Odd epochs are live. CAS on retirement prevents an old connection's
        // Drop from clearing a concurrently authenticated replacement.
        let previous = self.control_epoch.fetch_update(Ordering::SeqCst, Ordering::SeqCst,
            |epoch| Some((epoch | 1).wrapping_add(2))).unwrap();
        let epoch = (previous | 1).wrapping_add(2);
        self.changed.notify_waiters();
        Control { mirror: self.clone(), epoch }
    }

    #[cfg(test)]
    pub fn video(self: &Arc<Self>) -> anyhow::Result<VideoCredit> {
        self.start_video(self.route.lock().unwrap().1)
    }

    fn start_video(self: &Arc<Self>, route_epoch: u64) -> anyhow::Result<VideoCredit> {
        let pan = self.pan.load(Ordering::SeqCst);
        let epoch = self.control_epoch.load(Ordering::SeqCst);
        anyhow::ensure!(!pan || epoch % 2 == 1, "PAN mirror needs authenticated control");
        // Two video sockets must never share one ACK ledger or byte budget.
        let permit = if pan {
            Some(self.video.clone().try_acquire_owned()
                .map_err(|_| anyhow::anyhow!("mirror already has a video reader"))?)
        } else { None };
        let ledger = Arc::new(AsyncMutex::new(Ledger { control_epoch: epoch, ..Ledger::default() }));
        if pan { *self.ledger.lock().unwrap() = Some(ledger.clone()); }
        Ok(VideoCredit {
            mirror: self.clone(), ledger, pan, epoch, route_epoch, _permit: permit,
        })
    }
}

pub struct Control {
    mirror: Arc<Mirror>,
    epoch: u64,
}

impl Control {
    pub async fn closed(&self) {
        loop {
            let changed = self.mirror.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.mirror.control_epoch.load(Ordering::SeqCst) != self.epoch {
                return;
            }
            changed.await;
        }
    }

    pub async fn rendered(&self, seq: u32) {
        let ledger = self.mirror.ledger.lock().unwrap().clone();
        if let Some(ledger) = ledger {
            let mut ledger = ledger.lock().await;
            if self.mirror.control_epoch.load(Ordering::SeqCst) == self.epoch
                && ledger.control_epoch == self.epoch {
                ledger.rendered(seq);
                self.mirror.changed.notify_waiters();
            }
        }
    }
}

impl Drop for Control {
    fn drop(&mut self) {
        if self.mirror.control_epoch.compare_exchange(self.epoch, self.epoch.wrapping_add(1),
            Ordering::SeqCst, Ordering::SeqCst).is_ok() {
            self.mirror.changed.notify_waiters();
        }
    }
}

pub struct VideoCredit {
    pub mirror: Arc<Mirror>,
    pub ledger: Arc<AsyncMutex<Ledger>>,
    pan: bool,
    epoch: u64,
    route_epoch: u64,
    _permit: Option<OwnedSemaphorePermit>,
}

impl Drop for VideoCredit {
    fn drop(&mut self) {
        // A fresh PAN video ledger requires a fresh authenticated control
        // connection. This prevents delayed callbacks from the old decoder
        // acknowledging replayed sequences on a replacement video socket.
        if (self.pan || self.mirror.pan.load(Ordering::SeqCst))
            && self.mirror.control_epoch.compare_exchange(self.epoch, self.epoch.wrapping_add(1),
            Ordering::SeqCst, Ordering::SeqCst).is_ok() {
            self.mirror.changed.notify_waiters();
        }
    }
}

impl VideoCredit {
    pub fn limited(&self) -> bool { self.pan }

    /// Close rather than refill on missing ACKs, lost/replaced control, or a
    /// route change. A reconnect starts at the existing complete IDR recovery.
    pub async fn retired(&self) -> anyhow::Result<()> {
        loop {
            let changed = self.mirror.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            anyhow::ensure!(self.pan == self.mirror.pan.load(Ordering::SeqCst), "mirror route changed");
            anyhow::ensure!(self.route_epoch == self.mirror.route.lock().unwrap().1, "mirror source changed");
            if self.pan {
                anyhow::ensure!(self.epoch % 2 == 1
                    && self.epoch == self.mirror.control_epoch.load(Ordering::SeqCst), "mirror control lost or replaced");
                let deadline = self.ledger.lock().await.deadline();
                if let Some(deadline) = deadline {
                    tokio::select! {
                        _ = changed => continue,
                        _ = tokio::time::sleep_until(deadline) => anyhow::bail!("mirror render ACK timed out"),
                    }
                } else {
                    changed.await;
                }
            } else {
                changed.await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cumulative_membership_handles_wrap_wrong_old_and_repeated_ack() {
        let mut ledger = Ledger::default();
        for seq in [u32::MAX - 1, u32::MAX, 0, 1] { ledger.sent(seq, WINDOW / 4); }
        assert!(!ledger.allows(1, false));
        for seq in [123, u32::MAX - 2] { ledger.rendered(seq); }
        assert_eq!(ledger.bytes, WINDOW);
        ledger.rendered(0);
        assert_eq!(ledger.bytes, WINDOW / 4);
        ledger.rendered(0);
        ledger.rendered(u32::MAX);
        assert_eq!(ledger.bytes, WINDOW / 4);
        ledger.rendered(1);
        assert_eq!(ledger.bytes, 0);
        assert!(!ledger.allows(WINDOW + 1, false));
        assert!(ledger.allows(WINDOW + 1, true));
        ledger.sent(2, WINDOW + 1);
        assert!(!ledger.allows(1, true));
    }

    #[tokio::test]
    async fn mirrors_and_control_epochs_are_independent() {
        let a = Mirror::new("a".repeat(64));
        let b = Mirror::new("b".repeat(64));
        a.set_pan(true);
        b.set_pan(true);
        assert!(a.video().is_err());
        let old = a.control();
        let other = b.control();
        let video = a.video().unwrap();
        let video_b = b.video().unwrap();
        assert!(a.video().is_err());
        video.ledger.lock().await.sent(7, WINDOW);
        video_b.ledger.lock().await.sent(7, WINDOW);
        other.rendered(7).await;
        assert_eq!(video.ledger.lock().await.bytes, WINDOW);
        assert_eq!(video_b.ledger.lock().await.bytes, 0);
        let replacement = a.control();
        old.rendered(7).await;
        replacement.rendered(7).await;
        assert_eq!(video.ledger.lock().await.bytes, WINDOW);
        assert!(video.retired().await.is_err());
        drop(old);
        drop(video);
        assert!(tokio::time::timeout(Duration::from_millis(10), replacement.closed()).await.is_err());
        let new_video = a.video().unwrap();
        new_video.ledger.lock().await.sent(8, WINDOW);
        replacement.rendered(7).await;
        assert_eq!(new_video.ledger.lock().await.bytes, WINDOW);
        drop(new_video);
        replacement.closed().await;
        assert!(a.video().is_err());
    }

    #[tokio::test]
    async fn route_changes_retire_old_credit_without_limiting_wifi_or_usb() {
        let mirror = Mirror::new("a".repeat(64));
        let control = mirror.control();
        let wifi = mirror.video().unwrap();
        let second = mirror.video().unwrap();
        assert!(!wifi.limited());
        assert!(!second.limited());
        mirror.set_pan(true);
        assert!(wifi.retired().await.unwrap_err().to_string().contains("route"));
        drop(wifi);
        drop(second);
        control.closed().await;
        assert!(mirror.video().is_err());
        let _control = mirror.control();
        let pan = mirror.video().unwrap();
        assert!(pan.limited());
        mirror.set_pan(false);
        assert!(pan.retired().await.unwrap_err().to_string().contains("route"));
    }

    #[tokio::test]
    async fn source_port_is_authorized_and_old_routes_never_revive() {
        let mirror = Mirror::new("a".repeat(64));
        assert!(mirror.video_at(8890).is_err());
        mirror.set_source(Some(8890));
        let wifi = mirror.video_at(8890).unwrap();
        assert!(mirror.video_at(8892).is_err());
        mirror.set_source(Some(8892));
        assert!(wifi.retired().await.unwrap_err().to_string().contains("source"));
        let replacement = mirror.video_at(8892).unwrap();
        assert!(!replacement.limited());
        assert!(mirror.video_at(8890).is_err());
        mirror.set_source(Some(8890));
        assert!(wifi.retired().await.is_err());
        assert!(replacement.retired().await.is_err());
        mirror.set_source(None);
        assert!(mirror.video_at(8890).is_err());
    }

    #[tokio::test]
    async fn wifi_reader_does_not_wait_for_an_unreachable_old_pan_reader() {
        let mirror = Mirror::new("a".repeat(64));
        mirror.set_source(Some(8890));
        mirror.set_pan(true);
        let _control = mirror.control();
        let pan = mirror.video_at(8890).unwrap();
        mirror.set_pan(false);
        let wifi = mirror.video_at(8890).unwrap();
        let second_wifi = mirror.video_at(8890).unwrap();
        assert!(!wifi.limited() && !second_wifi.limited());
        assert!(pan.retired().await.is_err());
        mirror.set_pan(true);
        assert!(pan.retired().await.is_err()); // same mode, newer transport lease
    }

    #[tokio::test]
    async fn early_ack_and_previous_ack_do_not_wait_for_an_inflight_write() {
        let mirror = Mirror::new("a".repeat(64));
        mirror.set_pan(true);
        let control = mirror.control();
        let video = mirror.video().unwrap();
        let mut ledger = video.ledger.lock().await;
        ledger.sent(10, WINDOW / 2);
        assert!(ledger.reserve(11, WINDOW / 2, false));
        assert_eq!(ledger.bytes, WINDOW / 2); // reserved bytes are not committed
        drop(ledger);
        control.rendered(10).await;
        assert_eq!(video.ledger.lock().await.bytes, 0);
        control.rendered(99).await;
        control.rendered(11).await;
        let mut ledger = video.ledger.lock().await;
        assert!(!ledger.allows(1, false)); // early ACK does not release a reservation
        ledger.commit(11);
        assert!(ledger.sent.is_empty());
        assert_eq!(ledger.bytes, 0);
    }

    #[tokio::test]
    async fn measured_large_idr_allows_delayed_ack_but_missing_ack_expires() {
        let bytes = 126_415 + 20;
        let budget = ack_timeout(bytes);
        assert!(budget > Duration::from_millis(3220) * 2 + Duration::from_secs(2));
        assert!(ack_timeout(bytes * 2) > budget);
        let mirror = Mirror::new("a".repeat(64));
        mirror.set_pan(true);
        let control = mirror.control();
        let video = mirror.video().unwrap();
        assert!(video.ledger.lock().await.reserve(7, bytes, true));
        video.ledger.lock().await.commit(7);
        let delayed_ack = async {
            tokio::time::sleep(Duration::from_millis(3300)).await;
            control.rendered(7).await;
        };
        tokio::select! {
            result = video.retired() => panic!("valid delayed ACK was cut off: {result:?}"),
            _ = delayed_ack => {},
        }
        assert!(video.ledger.lock().await.allows(WINDOW, false));
        // A second reserved packet receives no ACK and never commits. The
        // timer must still finish by its original packet deadline, without
        // polling or allowing write progress to renew the grace period.
        assert!(video.ledger.lock().await.reserve(8, bytes, true));
        let error = tokio::time::timeout(budget + Duration::from_secs(1), video.retired())
            .await.unwrap().unwrap_err();
        assert!(error.to_string().contains("timed out"));
        assert!(!video.ledger.lock().await.allows(1, false));
    }

    #[tokio::test]
    async fn missing_ack_or_control_retires_instead_of_refilling() {
        let mirror = Mirror::new("a".repeat(64));
        mirror.set_pan(true);
        let control = mirror.control();
        let video = mirror.video().unwrap();
        video.ledger.lock().await.sent.push_back((0, WINDOW, Instant::now()));
        video.ledger.lock().await.bytes = WINDOW;
        assert!(video.retired().await.unwrap_err().to_string().contains("timed out"));
        assert_eq!(video.ledger.lock().await.bytes, WINDOW);
        drop(control);
        assert!(video.retired().await.unwrap_err().to_string().contains("control"));
    }
}
