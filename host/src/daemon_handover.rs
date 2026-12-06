use crate::capture::{CaptureEndpointIdentity, CaptureExport, EncoderSettings, PreparedCapture};
use crate::input::handover as input;
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::os::fd::OwnedFd;
use std::path::Path;

pub(crate) struct ServerOptions {
    pub(crate) video_port: Option<u16>,
    pub(crate) input_port: Option<u16>,
    pub(crate) pen_only: bool,
}

impl ServerOptions {
    pub(crate) fn resolve(&self, config: &crate::config::FileConfig, cards: usize) -> ServerSettings {
        let video_port = self.video_port.unwrap_or(config.video_port);
        let input_port = self.input_port.unwrap_or(config.input_port);
        ServerSettings {
            video_port,
            input_port,
            slots: config.max_tablets.capacity(cards, video_port, input_port),
            pen_only: self.pen_only || config.pen_only,
            require_token: config.require_token,
            pointer_handoff: config.pointer_handoff,
            ten_bit: config.ten_bit,
            inproc_encoder: cfg!(feature = "inproc-encoder"),
        }
    }
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ServerSettings {
    pub(crate) video_port: u16,
    pub(crate) input_port: u16,
    pub(crate) slots: u32,
    pub(crate) pen_only: bool,
    pub(crate) require_token: bool,
    pub(crate) pointer_handoff: bool,
    pub(crate) ten_bit: bool,
    pub(crate) inproc_encoder: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Display {
    pub(crate) instance: u32,
    pub(crate) card: u32,
    pub(crate) hardware: String,
    pub(crate) serial: String,
    pub(crate) settings: EncoderSettings,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Snapshot {
    pub(crate) server: ServerSettings,
    pub(crate) app_package: String,
    pub(crate) token: Option<String>,
    pub(crate) media_token: Option<String>,
    pub(crate) displays: Vec<Display>,
    pub(crate) captures: Vec<CaptureEndpointIdentity>,
    pub(crate) inputs: Vec<input::SlotRecord>,
    #[serde(default)]
    pub(crate) has_reply: bool,
}

pub(crate) struct Startup<'a> {
    pub(crate) server: ServerSettings,
    pub(crate) app_package: &'a str,
    pub(crate) cards: &'a [u32],
    pub(crate) helper: &'a Path,
    pub(crate) input_owners: &'a [input::Owner],
    pub(crate) new_mirrors: usize,
}

pub(crate) struct ActiveDisplay {
    pub(crate) display: Display,
    pub(crate) capture: PreparedCapture,
}

pub(crate) struct Prepared {
    pub(crate) token: Option<String>,
    pub(crate) media_token: Option<String>,
    pub(crate) displays: HashMap<u32, ActiveDisplay>,
    pub(crate) inputs: input::Prepared,
    pub(crate) reply: Option<tokio::net::UnixStream>,
}

impl Snapshot {
    /// Keep the inherited slot indices even when a new mirror's hardware ID
    /// sorts before an established one. A rollback restores the old roster.
    pub(crate) fn mirror_order(&self, desired: Vec<String>, rollback: bool) -> Result<(Vec<String>, usize)> {
        let mut existing: Vec<_> = self.inputs.iter().filter_map(|record| match &record.owner {
            input::Owner::Mirror { hardware, instance } => Some((*instance, hardware.clone())),
            input::Owner::Display { .. } => None,
        }).collect();
        existing.sort_unstable_by_key(|(instance, _)| *instance);
        let first = self.server.slots.max(1) as usize;
        let mut unassigned: HashSet<_> = desired.iter().collect();
        for (index, (instance, hardware)) in existing.iter().enumerate() {
            ensure!(*instance as usize == first + index && unassigned.remove(hardware),
                "Invalid inherited mirror inventory");
        }
        let added: Vec<_> = if rollback {
            Vec::new()
        } else {
            desired.iter().filter(|hardware| unassigned.contains(hardware)).cloned().collect()
        };
        let new_mirrors = added.len();
        Ok((existing.into_iter().map(|(_, hardware)| hardware).chain(added).collect(), new_mirrors))
    }

    /// Validate the complete inventory before any helper or input device gets
    /// an active owner. The inherited envelope keeps custody through rollback.
    pub(crate) async fn prepare(self, startup: Startup<'_>, descriptors: &[OwnedFd]) -> Result<Prepared> {
        self.check_configuration(&startup)?;
        let (reply, descriptors) = if self.has_reply {
            let (fd, inventory) = descriptors.split_last().context("Missing inherited reload reply")?;
            (Some(crate::live_rates::inherit_reply(fd.try_clone()?)?), inventory)
        } else {
            (None, descriptors)
        };
        let capture_slots: Vec<_> = self.displays.iter().map(|display| (display.instance, display.card)).collect();
        let count = self.captures.len() * 2;
        ensure!(count <= descriptors.len(), "Incomplete capture descriptors");
        let (capture_fds, input_fds) = descriptors.split_at(count);
        let retained = startup.input_owners.len().checked_sub(startup.new_mirrors)
            .context("New mirrors exceed the input inventory")?;
        let (retained, added) = startup.input_owners.split_at(retained);
        ensure!(added.iter().all(|owner| matches!(owner, input::Owner::Mirror { .. })),
            "Only a mirror can be added to the inherited input inventory");
        if !added.is_empty() {
            input::validate_owners(startup.input_owners)?;
        }
        let inputs = input::Prepared::validate(retained, &self.inputs, input_fds)
            .context("Validate the inherited input inventory")?;
        let inherited = CaptureExport {
            records: self.captures,
            descriptors: capture_fds.iter().map(OwnedFd::try_clone).collect::<std::io::Result<_>>()?,
        }.into_inherited()?;
        let captures = if inherited.is_empty() && capture_slots.is_empty() {
            Vec::new()
        } else {
            PreparedCapture::prepare_batch(&capture_slots, inherited, startup.helper)
                .await.context("Validate the inherited capture inventory")?
        };
        let mut displays: HashMap<_, _> = self.displays.into_iter().map(|display| (display.instance, display)).collect();
        let mut active = HashMap::with_capacity(captures.len());
        for capture in captures {
            let instance = capture.instance();
            let display = displays.remove(&instance).context("No tablet binding for inherited capture")?;
            capture.check_stream_scale(display.settings.stream_scale)?;
            active.insert(instance, ActiveDisplay { display, capture });
        }
        Ok(Prepared { token: self.token, media_token: self.media_token, displays: active, inputs, reply })
    }

    fn check_configuration(&self, startup: &Startup<'_>) -> Result<()> {
        ensure!(self.server == startup.server && self.app_package == startup.app_package,
            "The host configuration changed before handover");
        ensure!(self.server.require_token == self.token.is_some()
            && self.token.as_deref().is_none_or(valid_token)
            && self.media_token.as_deref().is_none_or(valid_token)
            && (self.media_token.is_none() || self.token.is_some()),
            "Invalid inherited session credentials");
        ensure!(!self.server.pen_only || self.displays.is_empty(),
            "Pen-only mode cannot inherit active capture displays");

        let mirrors: HashSet<_> = startup.input_owners.iter().filter_map(|owner| match owner {
            input::Owner::Mirror { hardware, .. } => Some(hardware),
            input::Owner::Display { .. } => None,
        }).collect();
        let mut serials = HashSet::new();
        let mut hardware_ids = HashSet::new();
        let mut instances = HashSet::new();
        for display in &self.displays {
            let instance = display.instance;
            let correct_card = if startup.server.slots == 1 {
                startup.cards.contains(&display.card)
            } else {
                startup.cards.get(instance as usize) == Some(&display.card)
            };
            ensure!(instance < startup.server.slots && instances.insert(instance) && correct_card,
                "Inherited display does not occupy its configured EVDI slot");
            ensure!(!display.serial.is_empty() && !display.hardware.is_empty()
                && serials.insert(&display.serial) && hardware_ids.insert(&display.hardware)
                && !mirrors.contains(&display.hardware)
                && (crate::is_network_serial(&display.serial) || display.serial == display.hardware),
                "Invalid inherited tablet binding");
            let settings = &display.settings;
            ensure!(settings.width > 0 && settings.height > 0 && (1..=4).contains(&settings.stream_scale),
                "Invalid inherited capture geometry");
        }
        Ok(())
    }
}

fn valid_token(secret: &str) -> bool {
    secret.len() == 64 && secret.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(crate) fn arguments() -> Vec<std::ffi::OsString> {
    std::env::args_os().filter(|arg| {
        !arg.as_encoded_bytes().starts_with(crate::reexec::FD_ARGUMENT_PREFIX.as_bytes())
    }).collect()
}

pub(crate) fn replacement_image() -> Result<crate::reexec::Executable> {
    use std::os::unix::ffi::OsStrExt;
    let exe = std::env::current_exe().context("Identify the running executable")?;
    let path = exe.as_os_str().as_bytes();
    let installed = Path::new(std::ffi::OsStr::from_bytes(path.strip_suffix(b" (deleted)").unwrap_or(path)));
    crate::reexec::Executable::pin(installed).context("Open the installed UScreen executable")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{capture::{CaptureConfig, CaptureManager}, helper_process::HelperIdentity};
    use std::os::fd::AsFd;
    use std::process::{Child, Command, Stdio};

    struct Fixture(Child);

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn settings(fps: u32) -> EncoderSettings {
        EncoderSettings {
            encoder: "h264_vaapi".into(),
            tablet_software_avc: false,
            tablet_hevc_vaapi: fps == 120,
            fps,
            fps_choice: fps,
            fps_global_auto: false,
            panel_fps: None,
            bitrate: 4000,
            width: 1920,
            height: 1200,
            quality: 16,
            width_mm: 170,
            height_mm: 110,
            stream_scale: 2,
            requested_fps: Default::default(),
            requested_bitrate: Default::default(),
        }
    }

    #[tokio::test]
    async fn startup_rejects_mismatched_inventory_before_resuming_all_display_gates() -> Result<()> {
        let server = ServerSettings {
            video_port: 8890, input_port: 8891, slots: 3, pen_only: false, require_token: true,
            pointer_handoff: false, ten_bit: false, inproc_encoder: false,
        };
        let helper = Path::new("/bin/bash");
        let cards = [32, 33, 34];
        let owners = crate::handover_input_owners(3, &["mirror".to_owned()]);
        let slots: Vec<_> = (0..owners.len() as u32).map(crate::input::InputDeviceSlot::new).collect();
        let slot_refs: Vec<_> = owners.iter().zip(&slots).collect();
        let inputs = input::Export::quiesce(&slot_refs).await?;
        let children: Vec<_> = cards.iter().map(|card| {
            Command::new(helper).env("LC_ALL", "C").args(["-c", r#"
                while IFS= read -n 1 -r byte; do
                    if [[ $byte == $'\xf3' ]]; then
                        printf 'PREVIEW_FIFO_REPEAT_V1 card%s\n' "$1"
                        printf 'CAPTURE_STATE %s 1920 1200 120 960 600 120\n' "$1"
                    fi
                done
            "#, "fixture", &card.to_string()])
                .stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().map(Fixture)
        }).collect::<std::io::Result<_>>()?;
        let records = children.iter().zip(cards).enumerate().map(|(slot, (child, card))| {
            Ok(CaptureEndpointIdentity {
                instance: slot as u32, card,
                helper: HelperIdentity::for_parent(child.0.id(), std::process::id())?,
            })
        }).collect::<std::io::Result<Vec<_>>>()?;
        let mut fds = Vec::new();
        for child in &children {
            fds.push(child.0.stdin.as_ref().unwrap().as_fd().try_clone_to_owned()?);
            fds.push(child.0.stdout.as_ref().unwrap().as_fd().try_clone_to_owned()?);
        }
        let snapshot = Snapshot {
            server,
            app_package: "com.uscreen.media".into(),
            token: Some("a".repeat(64)),
            media_token: Some("b".repeat(64)),
            displays: cards.into_iter().enumerate().map(|(slot, card)| Display {
                instance: slot as u32, card,
                hardware: format!("tablet-{slot}"),
                serial: format!("tablet-{slot}"),
                settings: settings(if slot == 0 { 30 } else { 120 }),
            }).collect(),
            captures: records.clone(),
            inputs: inputs.records,
            has_reply: false,
        };
        let wire = serde_json::to_value(snapshot)?;
        let startup = || Startup {
            server, app_package: "com.uscreen.media", helper, cards: &cards, input_owners: &owners,
            new_mirrors: 0,
        };

        let mut duplicate: Snapshot = serde_json::from_value(wire.clone())?;
        duplicate.displays[1].hardware = duplicate.displays[0].hardware.clone();
        assert!(duplicate.prepare(startup(), &fds).await.is_err());
        let mut wrong_scale: Snapshot = serde_json::from_value(wire.clone())?;
        wrong_scale.displays[0].settings.stream_scale = 3;
        assert!(wrong_scale.prepare(startup(), &fds).await.is_err());
        let incomplete = Startup { input_owners: &owners[..3], ..startup() };
        let snapshot: Snapshot = serde_json::from_value(wire.clone())?;
        assert!(snapshot.prepare(incomplete, &fds).await.is_err());
        let snapshot: Snapshot = serde_json::from_value(wire.clone())?;
        let configured = vec!["earlier".to_owned(), "mirror".to_owned()];
        assert!(snapshot.mirror_order(vec!["earlier".to_owned()], false).is_err());
        assert_eq!(snapshot.mirror_order(configured.clone(), true)?, (vec!["mirror".to_owned()], 0));
        let (ordered, new_mirrors) = snapshot.mirror_order(configured, false)?;
        assert_eq!(ordered, ["mirror", "earlier"]);
        let expanded = crate::handover_input_owners(3, &ordered);
        assert_eq!(&expanded[..owners.len()], owners);
        let added = Startup { input_owners: &expanded, new_mirrors, ..startup() };
        let adopted = snapshot.prepare(added, &fds).await?;
        assert_eq!(adopted.inputs.into_slots().len(), owners.len());
        let conflicting = crate::handover_input_owners(3, &["mirror".to_owned(), "tablet-0".to_owned()]);
        let added = Startup { input_owners: &conflicting, new_mirrors, ..startup() };
        let snapshot: Snapshot = serde_json::from_value(wire.clone())?;
        assert!(snapshot.prepare(added, &fds).await.is_err());
        for (child, record) in children.iter().zip(records) {
            assert_eq!(HelperIdentity::for_parent(child.0.id(), std::process::id())?, record.helper);
        }

        let snapshot: Snapshot = serde_json::from_value(wire)?;
        let prepared = snapshot.prepare(startup(), &fds).await?;
        assert_eq!(prepared.token.as_deref(), Some("a".repeat(64).as_str()));
        assert_eq!(prepared.inputs.into_slots().len(), owners.len());
        assert_eq!(prepared.displays.len(), cards.len());
        for (index, card) in cards.into_iter().enumerate() {
            let active = &prepared.displays[&(index as u32)];
            assert_eq!(active.display.card, card);
            assert_eq!(active.capture.instance(), index as u32);
            assert_eq!(active.display.serial, format!("tablet-{index}"));
            let mut cfg = CaptureConfig::default();
            CaptureManager::seed_capture_settings(&mut cfg, &active.display.settings);
            assert_eq!((cfg.width, cfg.height, cfg.stream_scale), (1920, 1200, 2));
            assert_eq!(cfg.fps, if index == 0 { 30 } else { 120 });
            let (_tablet, tablet) = tokio::sync::watch::channel(true);
            let (_mode, mode) = tokio::sync::watch::channel(false);
            let (gate, task) = crate::display_gate(tablet, mode);
            assert!(*gate.borrow(), "a resumed gate is active before its background task runs");
            task.abort();
        }
        Ok(())
    }
}
