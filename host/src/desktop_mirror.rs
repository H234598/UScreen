use crate::preview::{DesktopDeduplication, PreviewServer};
use crate::stream::MirrorViewers;
use crate::x11::DesktopRegion;
use anyhow::Result;
use std::collections::HashMap;
use tokio::sync::watch;

pub struct DesktopMirror {
    pub number: u16,
    region: DesktopRegion,
    full: u16,
    preview: u16,
    // Dropping this sender shuts down both listeners and their encoders.
    _lifetime: watch::Sender<bool>,
}

impl DesktopMirror {
    fn start(number: u16, region: DesktopRegion, deduplicate: watch::Receiver<DesktopDeduplication>, mirrors: &MirrorViewers,
        viewers: usize, admission: crate::admission::Admission) -> Result<Self> {
        let (lifetime, shutdown) = watch::channel(false);
        let (full, _) =
            PreviewServer::start_desktop(region, false, deduplicate.clone(), mirrors, viewers, shutdown.clone(), admission.clone())?;
        let (preview, _) = PreviewServer::start_desktop(region, true, deduplicate, mirrors, viewers, shutdown, admission)?;
        Ok(Self {
            number,
            region,
            full,
            preview,
            _lifetime: lifetime,
        })
    }

    pub fn port(&self, preview: bool) -> u16 {
        if preview {
            self.preview
        } else {
            self.full
        }
    }
}

pub struct DesktopMirrors {
    pub active: HashMap<String, DesktopMirror>,
    numbers: HashMap<String, u16>,
    next_number: Option<u16>,
    changes: Option<watch::Receiver<()>>,
    deduplicate: watch::Receiver<DesktopDeduplication>,
    admission: crate::admission::Admission,
    dirty: bool,
}

impl DesktopMirrors {
    pub fn new(first_number: Option<u16>, enabled: bool, deduplicate: watch::Receiver<DesktopDeduplication>,
        admission: crate::admission::Admission) -> Self {
        Self {
            active: HashMap::new(),
            numbers: HashMap::new(),
            next_number: first_number,
            changes: enabled.then(crate::x11::output_changes).flatten(),
            deduplicate,
            admission,
            dirty: true,
        }
    }

    pub async fn wait_for_change(&mut self) {
        let Some(changes) = &mut self.changes else {
            return std::future::pending().await;
        };
        if changes.changed().await.is_err() {
            self.changes = None;
        }
        self.dirty = true;
    }

    pub async fn refresh(&mut self, mirrors: &MirrorViewers, viewers: usize, periodic: bool) {
        if !(self.dirty || self.changes.is_none() && periodic) {
            return;
        }
        let Some(outputs) = crate::x11::desktop_regions().await else {
            return;
        };
        self.dirty = false;
        self.active.retain(|name, mirror| {
            outputs
                .iter()
                .any(|(output, region)| output == name && *region == mirror.region)
        });
        for (name, region) in outputs {
            if self.active.contains_key(&name) {
                continue;
            }
            let number = match self.numbers.get(&name) {
                Some(&number) => number,
                None => {
                    let Some(number) = self.next_number else {
                        continue;
                    };
                    self.next_number = number.checked_add(1);
                    self.numbers.insert(name.clone(), number);
                    number
                }
            };
            match DesktopMirror::start(number, region, self.deduplicate.clone(), mirrors, viewers, self.admission.clone()) {
                Ok(mirror) => {
                    tracing::info!(
                        monitor = %name,
                        number,
                        full_port = mirror.full,
                        preview_port = mirror.preview,
                        "Physical X11 mirror source ready"
                    );
                    self.active.insert(name, mirror);
                }
                Err(error) => {
                    tracing::warn!(monitor = %name, "Could not start the physical mirror source: {error:#}");
                    self.dirty = true;
                }
            }
        }
    }
}
