use std::path::PathBuf;

use serde::Deserialize;

use super::Output;

#[derive(Deserialize)]
pub(super) struct MonitorStore {
    #[serde(rename = "@version")]
    version: u8,
    #[serde(rename = "configuration", default)]
    layouts: Vec<Layout>,
}

#[derive(Deserialize)]
struct Layout {
    #[serde(rename = "logicalmonitor", default)]
    screens: Vec<Screen>,
}

impl Layout {
    fn can_project(&self) -> bool {
        // Clone groups and transforms need more geometry than a position.
        self.screens.iter().all(|screen| {
            screen.monitors.len() == 1
                && screen.scale == 1.0
                && screen.transform.as_ref().is_none_or(|transform| {
                    transform.rotation == "normal" && transform.flipped == "no"
                })
        })
    }
}

#[derive(Deserialize)]
struct Screen {
    x: i32,
    y: i32,
    scale: f64,
    transform: Option<Transform>,
    #[serde(rename = "monitor")]
    monitors: Vec<Monitor>,
}

#[derive(Deserialize)]
struct Transform {
    rotation: String,
    flipped: String,
}

#[derive(Deserialize)]
struct Monitor {
    monitorspec: MonitorSpec,
    mode: Mode,
}

#[derive(Deserialize, PartialEq)]
struct MonitorSpec {
    connector: String,
    vendor: String,
    product: String,
    serial: String,
}

#[derive(Deserialize)]
struct Mode {
    width: u16,
    height: u16,
}

impl MonitorSpec {
    fn from_output(output: &Output) -> Option<Self> {
        // Muffin uses the EDID names when present, with numeric fallbacks.
        let edid = output.edid.get(..128)?;
        let vendor = u16::from_be_bytes([edid[8], edid[9]]);
        let descriptor = |tag| {
            edid[54..126].chunks_exact(18)
                .find(|block| block[..5] == [0, 0, 0, tag, 0])
                .and_then(|block| std::str::from_utf8(&block[5..]).ok())
                .map(|value| value.split(['\n', '\0']).next().unwrap_or_default().trim())
                .filter(|value| !value.is_empty())
                .map(str::to_owned)
        };
        Some(Self {
            connector: output.name.clone(),
            vendor: [10, 5, 0].into_iter()
                .map(|shift| char::from(b'@' + ((vendor >> shift) & 31) as u8))
                .collect(),
            product: descriptor(0xfc).unwrap_or_else(|| {
                format!("0x{:04x}", u16::from_le_bytes([edid[10], edid[11]]))
            }),
            serial: descriptor(0xff).unwrap_or_else(|| {
                format!("0x{:08x}", u32::from_le_bytes([edid[12], edid[13], edid[14], edid[15]]))
            }),
        })
    }

    fn is_tablet(&self) -> bool {
        self.vendor == "USC" && self.product == "UScreen"
    }
}

fn preferred_size(output: &Output) -> Option<(i64, i64)> {
    let timing = output.edid.get(54..72)?;
    if timing[..2] == [0, 0] {
        return None;
    }
    let width = i64::from(timing[2]) | (i64::from(timing[4] & 0xf0) << 4);
    let height = i64::from(timing[5]) | (i64::from(timing[7] & 0xf0) << 4);
    Some((width, height))
}

pub(super) async fn saved_layout() -> Option<MonitorStore> {
    let desktop = std::env::var("XDG_CURRENT_DESKTOP").ok()?;
    if !desktop.split(':').any(|name| {
        name.eq_ignore_ascii_case("X-Cinnamon") || name.eq_ignore_ascii_case("Cinnamon")
    }) {
        return None;
    }
    let config_dir = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| Some(PathBuf::from(std::env::var_os("HOME")?).join(".config")))?;
    let xml = tokio::fs::read_to_string(config_dir.join("cinnamon-monitors.xml")).await.ok()?;
    let store: MonitorStore = quick_xml::de::from_str(&xml).ok()?;
    (store.version == 2).then_some(store)
}

pub(super) fn has_saved_tablet(store: &MonitorStore, target: &Output) -> bool {
    let Some(spec) = MonitorSpec::from_output(target).filter(MonitorSpec::is_tablet) else {
        return false;
    };
    store.layouts.iter().filter(|layout| layout.can_project()).any(|layout| {
        layout.screens.iter().any(|screen| screen.monitors[0].monitorspec == spec)
    })
}

pub(super) fn saved_position(store: &MonitorStore, outputs: &[Output], target: &Output) -> Option<(i64, i64)> {
    let target_spec = MonitorSpec::from_output(target)?;
    if store.version != 2 || !target_spec.is_tablet() {
        return None;
    }
    let (width, height) = target.geometry.map(|(w, h, _, _)| (w, h))
        .or_else(|| preferred_size(target))?;
    let active: Vec<_> = outputs.iter()
        .filter(|output| output.name != target.name)
        .filter_map(|output| Some((MonitorSpec::from_output(output), output.geometry?)))
        .collect();

    let mut best = None;
    let mut ambiguous = false;
    for layout in store.layouts.iter().filter(|layout| layout.can_project()) {
        let saved = |spec: &MonitorSpec| layout.screens.iter().find_map(|screen| {
            let monitor = &screen.monitors[0];
            (&monitor.monitorspec == spec).then_some((
                i64::from(monitor.mode.width), i64::from(monitor.mode.height),
                i64::from(screen.x), i64::from(screen.y),
            ))
        });
        let Some((saved_width, saved_height, tx, ty)) = saved(&target_spec) else { continue };
        if (saved_width, saved_height) != (width, height) {
            continue;
        }
        let saved_physical = layout.screens.iter()
            .filter(|screen| !screen.monitors[0].monitorspec.is_tablet())
            .count();
        let active_physical = active.iter().filter(|(spec, _)| {
            !spec.as_ref().is_some_and(MonitorSpec::is_tablet)
        });
        if active_physical.clone().count() != saved_physical {
            continue;
        }
        // All physical monitors must agree on a single shift of the origin.
        // RandR renormalizes it when an output above or to the left disappears.
        let mut offsets = active_physical.map(|(spec, (w, h, x, y))| {
            let (sw, sh, sx, sy) = saved(spec.as_ref()?)?;
            ((*w, *h) == (sw, sh)).then_some((x - sx, y - sy))
        });
        let Some(Some((dx, dy))) = offsets.next() else { continue };
        if !offsets.all(|offset| offset == Some((dx, dy))) {
            continue;
        }
        let (x, y) = (tx + dx, ty + dy);
        if active.iter().any(|(_, (w, h, ox, oy))| {
            x < ox + w && x + width > *ox && y < oy + h && y + height > *oy
        }) {
            continue;
        }
        // Honor existing positions first. Among compatible layouts keep the
        // larger arrangement so removing a tablet does not reshuffle its peers.
        let agreeing_tablets = active.iter().filter(|(spec, (w, h, ox, oy))| {
            spec.as_ref().filter(|s| s.is_tablet()).and_then(saved)
                == Some((*w, *h, ox - dx, oy - dy))
        }).count();
        let score = (agreeing_tablets, layout.screens.len());
        let position = (x, y);
        match best {
            Some((previous, _)) if score < previous => {}
            Some((previous, other)) if score == previous => ambiguous |= other != position,
            _ => {
                best = Some((score, position));
                ambiguous = false;
            }
        }
    }
    best.filter(|_| !ambiguous).map(|(_, position)| position)
}
