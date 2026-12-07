//! Follow the host's DPMS state without changing the RandR layout.

use std::collections::HashMap;
use std::time::Duration;
use tokio::{sync::watch, task::JoinSet, time::Instant};
use x11rb::protocol::dpms::{ConnectionExt, DPMSMode};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Power {
    #[default]
    Unknown,
    Awake,
    Asleep,
}

pub(crate) fn supported() -> bool {
    std::env::var("XDG_SESSION_TYPE").is_ok_and(|session| session == "x11")
        && std::env::var_os("DISPLAY").is_some()
}

fn dpms_power(enabled: bool, mode: DPMSMode) -> Power {
    match (enabled, mode) {
        (_, DPMSMode::ON) | (false, _) => Power::Awake,
        (true, DPMSMode::STANDBY | DPMSMode::SUSPEND | DPMSMode::OFF) => Power::Asleep,
        _ => Power::Unknown,
    }
}

#[derive(Clone)]
pub(crate) struct HostPower(watch::Receiver<Power>);

impl HostPower {
    pub(crate) fn start() -> Option<Self> {
        if !supported() {
            return None;
        }
        let (raw, observed) = watch::channel(Power::Unknown);
        let (tx, rx) = watch::channel(Power::Unknown);
        std::thread::Builder::new()
            .name("uscreen-dpms".into())
            .spawn(move || {
                let mut connection = None;
                while !raw.is_closed() {
                    if connection.is_none() {
                        connection = x11rb::connect(None).ok().map(|(conn, _)| conn);
                    }
                    let info = connection
                        .as_ref()
                        .and_then(|conn| conn.dpms_info().ok()?.reply().ok());
                    let power = if let Some(info) = info {
                        dpms_power(info.state, info.power_level)
                    } else {
                        connection = None;
                        Power::Unknown
                    };
                    raw.send_if_modified(|previous| std::mem::replace(previous, power) != power);
                    std::thread::sleep(Duration::from_millis(if connection.is_some() {
                        500
                    } else {
                        2000
                    }));
                }
            })
            .ok()?;
        tokio::spawn(follow_dpms(
            observed,
            crate::x11::output_changes(),
            tx,
            || async {
                crate::x11::desktop_regions()
                    .await
                    .map(|outputs| !outputs.is_empty())
            },
        ));
        Some(Self(rx))
    }

    pub(crate) async fn changed(host: &mut Option<Self>) {
        if let Some(host) = host {
            if host.0.changed().await.is_ok() {
                return;
            }
        }
        std::future::pending::<()>().await;
    }

    fn current(&self) -> Power {
        *self.0.borrow()
    }
}

async fn follow_dpms<F: std::future::Future<Output = Option<bool>>>(
    mut observed: watch::Receiver<Power>,
    mut layout: Option<watch::Receiver<()>>,
    tx: watch::Sender<Power>,
    mut has_physical_output: impl FnMut() -> F,
) {
    loop {
        let dpms = *observed.borrow_and_update();
        let checking_layout = dpms == Power::Asleep;
        let physical = if checking_layout {
            if let Some(changes) = &mut layout {
                changes.borrow_and_update();
            }
            // An awake DPMS state does not depend on RandR. Drop the
            // standby-only query if DPMS changes while it is in flight.
            tokio::select! {
                biased;
                _ = tx.closed() => break,
                change = observed.changed() => {
                    if change.is_err() { break; }
                    continue;
                }
                physical = has_physical_output() => physical,
            }
        } else {
            None
        };
        let layout_changed = checking_layout
            && layout
                .as_ref()
                .is_some_and(|changes| changes.has_changed().unwrap_or(false));
        if !observed.has_changed().unwrap_or(true) && !layout_changed {
            let power = match (dpms, physical) {
                // Release tablets put to sleep by UScreen when they become
                // the only active displays, even if X11 still reports Off.
                (Power::Asleep, Some(false)) => Power::Awake,
                (Power::Asleep, None) => Power::Unknown,
                _ => dpms,
            };
            tx.send_if_modified(|previous| std::mem::replace(previous, power) != power);
        }
        let retry = checking_layout && (layout.is_none() || physical.is_none());
        tokio::select! {
            _ = tx.closed() => break,
            change = observed.changed() => if change.is_err() { break; },
            change = async {
                match &mut layout {
                    Some(changes) => changes.changed().await,
                    None => std::future::pending().await,
                }
            }, if checking_layout => {
                if change.is_err() {
                    layout = None;
                }
            },
            _ = tokio::time::sleep(Duration::from_secs(2)), if retry => {}
        }
    }
}

pub(crate) struct Route<'a> {
    pub(crate) serial: &'a str,
    pub(crate) hardware: &'a str,
    pub(crate) transport_id: Option<u64>,
    pub(crate) consent: Option<crate::input::DisplayStandbyConsent>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Action {
    Sleep,
    Wake(u64),
}

impl Action {
    fn host_power(self) -> Power {
        match self {
            Self::Sleep => Power::Asleep,
            Self::Wake(_) => Power::Awake,
        }
    }
}

#[derive(Default)]
struct Tablet {
    tried_sleep: bool,
    slept_at: Option<u64>,
    in_flight: bool,
    retry_after: Option<Instant>,
}

impl Tablet {
    fn action(&self, power: Power, opted_in: bool, now: Instant) -> Option<Action> {
        if self.in_flight || self.retry_after.is_some_and(|deadline| now < deadline) {
            return None;
        }
        match power {
            Power::Asleep if opted_in && !self.tried_sleep && self.slept_at.is_none() => {
                Some(Action::Sleep)
            }
            Power::Awake => self.slept_at.map(Action::Wake),
            _ => None,
        }
    }
}

struct Completion {
    hardware: String,
    action: Action,
    result: anyhow::Result<Option<u64>>,
}

#[derive(Default)]
pub(crate) struct Controller {
    tablets: HashMap<String, Tablet>,
    jobs: JoinSet<Completion>,
}

impl Controller {
    pub(crate) fn wants_routes(&self, host: &HostPower) -> bool {
        host.current() == Power::Asleep || !self.tablets.is_empty()
    }

    pub(crate) fn keeps_session(&self, hardware: &str) -> bool {
        self.tablets
            .get(hardware)
            .is_some_and(|tablet| tablet.in_flight || tablet.slept_at.is_some())
    }

    pub(crate) fn reconcile<'a>(
        &mut self,
        host: &HostPower,
        package: &str,
        routes: impl Iterator<Item = Route<'a>>,
    ) {
        // A host power event can win the race with a completed ADB job.
        // Apply its result before deciding which tablets can switch power.
        self.drain_completed();
        let power = host.current();
        if power == Power::Awake {
            self.tablets
                .retain(|_, tablet| tablet.in_flight || tablet.slept_at.is_some());
            for tablet in self.tablets.values_mut() {
                tablet.tried_sleep = false;
            }
        }
        let now = Instant::now();
        for route in routes {
            let opted_in = route.consent.is_some();
            if !(power == Power::Asleep && opted_in) && !self.tablets.contains_key(route.hardware) {
                continue;
            }
            let tablet = self.tablets.entry(route.hardware.to_owned()).or_default();
            let Some(action) = tablet.action(power, opted_in, now) else {
                continue;
            };
            tablet.in_flight = true;
            tablet.retry_after = None;
            let serial = route.serial.to_owned();
            let hardware = route.hardware.to_owned();
            let transport_id = route.transport_id;
            let package = package.to_owned();
            let host = host.clone();
            let consent = route.consent;
            self.jobs.spawn(async move {
                let result = apply(
                    &host,
                    &serial,
                    &hardware,
                    transport_id,
                    &package,
                    action,
                    consent.as_ref(),
                )
                .await;
                Completion {
                    hardware,
                    action,
                    result,
                }
            });
        }
    }

    pub(crate) async fn wait_for_work(&mut self) {
        let retry = self.tablets.values().filter_map(|tablet| tablet.retry_after).min();
        let wait_for_retry = async {
            match retry {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::select! {
            Some(result) = self.jobs.join_next() => {
                self.record_completion(result);
                self.drain_completed();
            }
            _ = wait_for_retry => {
                // Consume each elapsed deadline once, including for
                // tablets without a route in the next reconciliation.
                let now = Instant::now();
                for tablet in self.tablets.values_mut() {
                    if tablet.retry_after.is_some_and(|deadline| deadline <= now) {
                        tablet.retry_after = None;
                    }
                }
            }
        }
    }

    fn drain_completed(&mut self) {
        while let Some(result) = self.jobs.try_join_next() {
            self.record_completion(result);
        }
    }

    fn record_completion(&mut self, result: Result<Completion, tokio::task::JoinError>) {
        let Ok(job) = result else {
            return;
        };
        let Some(tablet) = self.tablets.get_mut(&job.hardware) else {
            return;
        };
        tablet.in_flight = false;
        match (job.action, job.result) {
            (Action::Sleep, Ok(stamp)) => {
                tablet.tried_sleep = true;
                tablet.slept_at = stamp;
                tablet.retry_after = None;
            }
            (Action::Wake(_), Ok(_)) => {
                tablet.slept_at = None;
                tablet.retry_after = None;
            }
            (_, Err(error)) => {
                tablet.retry_after = Some(Instant::now() + Duration::from_secs(5));
                tracing::debug!("Tablet display standby command deferred: {error:#}");
            }
        }
    }
}

fn android_power(report: &str) -> Option<(bool, u64)> {
    let mut awake = None;
    let mut wake_time = None;
    for line in report.lines().map(str::trim) {
        if let Some(state) = line
            .strip_prefix("mWakefulness=")
            .or_else(|| line.strip_prefix("getWakefulnessLocked()="))
        {
            awake = match state {
                "Awake" | "Dreaming" => Some(true),
                "Asleep" | "Dozing" => Some(false),
                _ => None,
            };
        }
        if let Some(time) = line.strip_prefix("mLastWakeTime=") {
            wake_time = time
                .split_whitespace()
                .next()
                .and_then(|time| time.parse().ok());
        }
    }
    Some((awake?, wake_time?))
}

fn foreground_uscreen(report: &str, package: &str) -> bool {
    report
        .lines()
        .find_map(|line| line.trim().strip_prefix("mCurrentFocus="))
        .and_then(|focus| focus.strip_prefix("Window{"))
        // Some Android builds append attributes after the window descriptor.
        .and_then(|focus| focus.split_once('}'))
        .and_then(|(window, _)| window.split_whitespace().next_back())
        .and_then(|component| component.split_once('/'))
        .is_some_and(|(app, activity)| app == package && activity == "com.uscreen.MainActivity")
}

fn android_key(action: Action, awake: bool, stamp: u64) -> Option<&'static str> {
    match action {
        Action::Sleep if awake => Some("KEYCODE_SLEEP"),
        Action::Wake(expected) if !awake && stamp == expected => Some("KEYCODE_WAKEUP"),
        _ => None,
    }
}

async fn apply(
    host: &HostPower,
    serial: &str,
    hardware: &str,
    transport_id: Option<u64>,
    package: &str,
    action: Action,
    consent: Option<&crate::input::DisplayStandbyConsent>,
) -> anyhow::Result<Option<u64>> {
    // Keep the command tied to the same hardware even if a transport is
    // reassigned between the status queries and the key event.
    if hardware.is_empty()
        || !hardware
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Ok(None);
    }
    let query = |args: &[&str]| {
        let mut command = crate::adb_server::command();
        match transport_id {
            Some(id) => {
                command.args(["-t", &id.to_string()]);
            }
            None => {
                command.args(["-s", serial]);
            }
        }
        command.arg("shell").args(args);
        command
    };
    let mut power = query(&["dumpsys", "power"]);
    let result = crate::adb_output_with_timeout(&mut power, Duration::from_secs(4)).await?;
    anyhow::ensure!(result.status.success(), "ADB power state unavailable");
    let Some((awake, stamp)) = android_power(&String::from_utf8_lossy(&result.stdout)) else {
        return Ok(None);
    };
    let Some(key) = android_key(action, awake, stamp) else {
        return Ok(None);
    };
    if action == Action::Sleep {
        let mut window = query(&["dumpsys", "window"]);
        let result = crate::adb_output_with_timeout(&mut window, Duration::from_secs(4)).await?;
        anyhow::ensure!(result.status.success(), "ADB foreground window unavailable");
        if !foreground_uscreen(&String::from_utf8_lossy(&result.stdout), package)
            || !consent.is_some_and(crate::input::DisplayStandbyConsent::is_current)
        {
            return Ok(None);
        }
    }
    anyhow::ensure!(
        host.current() == action.host_power(),
        "Host display changed power state"
    );
    let shell = format!("[ \"$(getprop ro.serialno)\" = '{hardware}' ] && input keyevent {key}");
    let result =
        crate::adb_output_with_timeout(&mut query(&[&shell]), Duration::from_secs(4)).await?;
    anyhow::ensure!(
        result.status.success(),
        "Tablet did not accept the display power key"
    );
    Ok((action == Action::Sleep).then_some(stamp))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn monitor_hotplug_releases_standby_with_dpms_still_off() {
        let (dpms, observed) = watch::channel(Power::Asleep);
        let (layout, changes) = watch::channel(());
        let (physical, present) = watch::channel(Some(true));
        let (tx, mut state) = watch::channel(Power::Unknown);
        let worker = tokio::spawn(follow_dpms(observed, Some(changes), tx, move || {
            std::future::ready(*present.borrow())
        }));
        state.changed().await.unwrap();
        assert_eq!(*state.borrow(), Power::Asleep);
        let tablet = Tablet {
            tried_sleep: true,
            slept_at: Some(123),
            ..Tablet::default()
        };

        physical.send_replace(Some(false));
        layout.send_replace(());
        tokio::time::timeout(Duration::from_secs(1), state.changed())
            .await
            .expect("physical hotplug must update standby without a DPMS event")
            .unwrap();
        assert_eq!(*dpms.borrow(), Power::Asleep);
        let power = *state.borrow();
        assert_eq!(power, Power::Awake);
        assert_eq!(
            tablet.action(power, true, Instant::now()),
            Some(Action::Wake(123))
        );
        assert_eq!(Tablet::default().action(power, true, Instant::now()), None);

        physical.send_replace(Some(true));
        layout.send_replace(());
        state.changed().await.unwrap();
        assert_eq!(*state.borrow(), Power::Asleep);
        drop(state);
        worker.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn dpms_wake_interrupts_a_pending_layout_probe() {
        let (dpms, observed) = watch::channel(Power::Asleep);
        let (layout, changes) = watch::channel(());
        let (physical, present) = watch::channel(Some(true));
        let (started, mut probing) = watch::channel(false);
        let (tx, mut state) = watch::channel(Power::Unknown);
        let worker = tokio::spawn(follow_dpms(observed, Some(changes), tx, move || {
            let result = *present.borrow();
            let started = started.clone();
            async move {
                if result.is_none() {
                    started.send_replace(true);
                    std::future::pending::<()>().await;
                }
                result
            }
        }));
        state.changed().await.unwrap();
        assert_eq!(*state.borrow(), Power::Asleep);

        physical.send_replace(None);
        layout.send_replace(());
        probing.wait_for(|pending| *pending).await.unwrap();
        let wake = tokio::time::Instant::now();
        dpms.send_replace(Power::Awake);
        tokio::time::timeout(Duration::from_millis(100), state.wait_for(|p| *p == Power::Awake))
            .await
            .expect("an observed DPMS wake must not wait for the pending RandR probe")
            .unwrap();
        assert_eq!(wake.elapsed(), Duration::ZERO);
        drop(state);
        worker.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn retries_an_unreadable_or_unsubscribed_layout_while_dpms_is_off() {
        let (_dpms, observed) = watch::channel(Power::Asleep);
        let (layout, changes) = watch::channel(());
        let (physical, present) = watch::channel(None);
        let (first_probe, mut probed) = watch::channel(false);
        let (tx, mut state) = watch::channel(Power::Unknown);
        let worker = tokio::spawn(follow_dpms(observed, Some(changes), tx, move || {
            let result = *present.borrow();
            first_probe.send_replace(true);
            std::future::ready(result)
        }));
        probed.changed().await.unwrap();
        assert_eq!(*state.borrow(), Power::Unknown);

        // A temporary query failure may clear without producing another event.
        physical.send_replace(Some(true));
        tokio::time::timeout(Duration::from_secs(3), state.wait_for(|p| *p == Power::Asleep))
            .await
            .expect("an unreadable RandR layout must be retried")
            .unwrap();
        drop(layout);
        physical.send_replace(Some(false));
        tokio::time::timeout(Duration::from_secs(3), state.wait_for(|p| *p == Power::Awake))
            .await
            .expect("a closed RandR subscription must fall back to polling")
            .unwrap();
        drop(state);
        worker.await.unwrap();
    }

    #[test]
    fn only_a_tablet_that_followed_standby_should_be_awakened() {
        let mut controller = Controller::default();
        let mut tablet = Tablet::default();
        let now = Instant::now();
        assert_eq!(tablet.action(Power::Asleep, false, now), None);
        assert_eq!(tablet.action(Power::Unknown, true, now), None);
        assert_eq!(tablet.action(Power::Awake, true, now), None);
        assert_eq!(tablet.action(Power::Asleep, true, now), Some(Action::Sleep));
        tablet.slept_at = Some(123);
        tablet.tried_sleep = true;
        assert_eq!(tablet.action(Power::Asleep, true, now), None);
        assert_eq!(
            tablet.action(Power::Awake, false, now),
            Some(Action::Wake(123))
        );
        controller.tablets.insert("pad".into(), tablet);
        assert!(controller.keeps_session("pad"));
        assert!(!controller.keeps_session("other"));
    }

    #[tokio::test]
    async fn applies_all_ready_standby_completions_in_one_pass() {
        for power_event in [false, true] {
            let mut controller = Controller::default();
            let mut jobs = Vec::new();
            for stamp in 1..=8 {
                let hardware = format!("tablet-{stamp}");
                controller.tablets.insert(
                    hardware.clone(),
                    Tablet { in_flight: true, ..Tablet::default() },
                );
                jobs.push(controller.jobs.spawn(async move {
                    Completion { hardware, action: Action::Sleep, result: Ok(Some(stamp)) }
                }));
            }
            for job in jobs {
                while !job.is_finished() {
                    tokio::task::yield_now().await;
                }
            }

            if power_event {
                let (_power, observed) = watch::channel(Power::Awake);
                controller.reconcile(&HostPower(observed), "test.package", std::iter::empty());
            } else {
                controller.wait_for_work().await;
            }
            for stamp in 1..=8 {
                let tablet = &controller.tablets[&format!("tablet-{stamp}")];
                assert_eq!(
                    tablet.action(Power::Awake, true, Instant::now()),
                    Some(Action::Wake(stamp)),
                    "job {stamp} still held back after the first pass, power_event={power_event}"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn standby_retry_wakes_the_monitor_when_its_delay_expires() {
        let start = tokio::time::Instant::now();
        let mut controller = Controller::default();
        controller.tablets.insert(
            "tablet".into(),
            Tablet { slept_at: Some(12), in_flight: true, ..Tablet::default() },
        );
        controller.record_completion(Ok(Completion {
            hardware: "tablet".into(),
            action: Action::Wake(12),
            result: Err(anyhow::anyhow!("ADB temporarily unavailable")),
        }));
        assert!(controller.tablets["tablet"].action(Power::Awake, true, Instant::now()).is_none());

        tokio::time::timeout(Duration::from_secs(6), controller.wait_for_work())
            .await
            .expect("an elapsed standby retry must wake the monitor without an ADB completion");
        assert_eq!(start.elapsed(), Duration::from_secs(5));
        assert_eq!(
            controller.tablets["tablet"].action(Power::Awake, true, Instant::now()),
            Some(Action::Wake(12))
        );

        // A detached tablet can have no route when the monitor reconciles.
        // Its elapsed deadline must not keep the monitor awake in a loop.
        let retry = controller.wait_for_work();
        tokio::pin!(retry);
        assert!(futures_util::poll!(&mut retry).is_pending());
    }

    #[test]
    fn reads_legacy_and_samsung_power_reports_and_exact_focused_activity() {
        assert_eq!(
            android_power("  mWakefulness=Awake\r\n  mLastWakeTime=88 (4 ms ago)\r\n"),
            Some((true, 88))
        );
        assert_eq!(
            android_power("  getWakefulnessLocked()=Dozing\n  mLastWakeTime=33"),
            Some((false, 33))
        );
        assert_eq!(
            android_power("  mWakefulnessChanging=false\n  mLastWakeTime=33"),
            None
        );
        assert!(foreground_uscreen(
            " mCurrentFocus=Window{201 u0 com.uscreen.media/com.uscreen.MainActivity}",
            "com.uscreen.media"
        ));
        assert!(!foreground_uscreen(
            " mCurrentFocus=Window{201 u0 com.uscreen.media.extra/com.uscreen.MainActivity}",
            "com.uscreen.media"
        ));
        assert!(!foreground_uscreen(
            " mCurrentFocus=null\n Window{201 u0 com.uscreen.media/com.uscreen.MainActivity}",
            "com.uscreen.media"
        ));
    }

    #[test]
    fn reads_pad_foreground_activity_before_vendor_window_attributes() {
        let package = "com.uscreen.media";
        assert!(foreground_uscreen(
            "  mCurrentFocus=Window{201 u0 com.uscreen.media/com.uscreen.MainActivity}, [type=1, isChildWindow=false]-[Surface(name=*Title#12)/@0x14]",
            package
        ));
        assert!(!foreground_uscreen(
            "  mCurrentFocus=Window{202 u0 com.android.settings/com.android.settings.Settings}, [title=com.uscreen.media/com.uscreen.MainActivity]",
            package
        ));
        assert!(!foreground_uscreen(
            "  mCurrentFocus=Window{201 u0 com.uscreen.media/com.uscreen.MainActivity",
            package
        ));
    }

    #[test]
    fn a_manual_wake_or_a_device_reboot_releases_the_original_sleep_cycle() {
        assert_eq!(android_key(Action::Sleep, false, 42), None);
        assert_eq!(android_key(Action::Sleep, true, 42), Some("KEYCODE_SLEEP"));
        assert_eq!(
            android_key(Action::Wake(42), false, 42),
            Some("KEYCODE_WAKEUP")
        );
        assert_eq!(android_key(Action::Wake(42), true, 42), None);
        assert_eq!(android_key(Action::Wake(42), false, 101), None);
        assert_eq!(android_key(Action::Wake(42), false, 7), None);
    }

    #[test]
    fn only_enabled_native_dpms_modes_sleep() {
        assert_eq!(dpms_power(false, DPMSMode::OFF), Power::Awake);
        assert_eq!(dpms_power(true, DPMSMode::ON), Power::Awake);
        for mode in [DPMSMode::STANDBY, DPMSMode::SUSPEND, DPMSMode::OFF] {
            assert_eq!(dpms_power(true, mode), Power::Asleep);
        }
    }
}
