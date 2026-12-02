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

    fn geometry(&self, spec: &MonitorSpec) -> Option<Geometry> {
        self.screens.iter().find_map(|screen| {
            let monitor = &screen.monitors[0];
            (&monitor.monitorspec == spec).then_some((
                i64::from(monitor.mode.width), i64::from(monitor.mode.height),
                i64::from(screen.x), i64::from(screen.y),
            ))
        })
    }
}

#[derive(Deserialize)]
struct Screen {
    x: i32,
    y: i32,
    scale: f64,
    transform: Option<Transform>,
    primary: Option<String>,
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

    fn tablet_slot(&self) -> Option<u32> {
        if !self.is_tablet() {
            return None;
        }
        u32::from_str_radix(self.serial.strip_prefix("0x")?, 16).ok()?.checked_sub(1)
    }
}

pub(super) type Geometry = (i64, i64, i64, i64);
type ActiveMonitor = (Option<MonitorSpec>, Geometry);

fn physical_shift(layout: &Layout, active: &[ActiveMonitor]) -> Option<(i64, i64)> {
    let saved_physical = layout.screens.iter()
        .filter(|screen| !screen.monitors[0].monitorspec.is_tablet())
        .count();
    let physical = active.iter().filter(|(spec, _)| !spec.as_ref().is_some_and(MonitorSpec::is_tablet));
    if physical.clone().count() != saved_physical {
        return None;
    }
    // The physical monitors must agree on one shift of the RandR origin.
    let mut offsets = physical.map(|(spec, (w, h, x, y))| {
        let (sw, sh, sx, sy) = layout.geometry(spec.as_ref()?)?;
        ((*w, *h) == (sw, sh)).then_some((x - sx, y - sy))
    });
    let offset = offsets.next()??;
    offsets.all(|other| other == Some(offset)).then_some(offset)
}

fn overlaps((w, h, x, y): Geometry, (ow, oh, ox, oy): Geometry) -> bool {
    x < ox + ow && x + w > ox && y < oy + oh && y + h > oy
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

pub(super) fn active() -> bool {
    std::env::var("XDG_CURRENT_DESKTOP").is_ok_and(|desktop| desktop.split(':').any(|name| {
        name.eq_ignore_ascii_case("X-Cinnamon") || name.eq_ignore_ascii_case("Cinnamon")
    }))
}

fn saved_path() -> Option<PathBuf> {
    if !active() {
        return None;
    }
    let config_dir = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .or_else(|| Some(PathBuf::from(std::env::var_os("HOME")?).join(".config")))?;
    Some(config_dir.join("cinnamon-monitors.xml"))
}

pub(super) async fn saved_layout() -> Option<MonitorStore> {
    let xml = tokio::fs::read_to_string(saved_path()?).await.ok()?;
    parse_saved_layout(&xml)
}

pub(super) fn parse_saved_layout(xml: &str) -> Option<MonitorStore> {
    let store: MonitorStore = quick_xml::de::from_str(xml).ok()?;
    (store.version == 2).then_some(store)
}

pub(super) fn saved_layout_bytes() -> Option<Vec<u8>> {
    std::fs::read(saved_path()?).ok()
}

pub(super) fn is_tablet_output(output: &Output) -> bool {
    MonitorSpec::from_output(output).is_some_and(|spec| spec.is_tablet())
}

pub(super) fn matches_complete_layout(store: &MonitorStore, outputs: &[Output]) -> bool {
    store.layouts.iter().filter(|layout| layout.can_project() && layout.screens.len() == outputs.len())
        .any(|layout| outputs.iter().all(|active| {
            let Some(spec) = MonitorSpec::from_output(active) else { return false; };
            let mut matching = layout.screens.iter().filter(|saved| {
                saved.monitors[0].monitorspec == spec && active.geometry == Some((
                    i64::from(saved.monitors[0].mode.width), i64::from(saved.monitors[0].mode.height),
                    i64::from(saved.x), i64::from(saved.y),
                )) && active.primary == (saved.primary.as_deref() == Some("yes"))
            });
            matching.next().is_some() && matching.next().is_none()
        }))
}

pub(super) fn has_saved_tablet(store: &MonitorStore, target: &Output) -> bool {
    let Some(spec) = MonitorSpec::from_output(target).filter(MonitorSpec::is_tablet) else {
        return false;
    };
    store.layouts.iter().filter(|layout| layout.can_project()).any(|layout| {
        layout.screens.iter().any(|screen| screen.monitors[0].monitorspec == spec)
    })
}

pub(super) fn active_tablet_slots(outputs: &[Output]) -> Vec<u32> {
    let mut slots: Vec<_> = outputs.iter().filter(|output| output.geometry.is_some())
        .filter_map(|output| MonitorSpec::from_output(output)?.tablet_slot()).collect();
    slots.sort_unstable();
    slots
}

/// Project the configuration for the assigned tablet slots. During startup
/// some of those slots may still be off. Move the visible tablets together so
/// a tablet can take a position that its sibling is about to leave.
pub(super) fn exact_positions<'a>(
    store: &MonitorStore,
    outputs: &'a [Output],
    requested: impl Fn(&Output) -> bool,
    slots: &[u32],
) -> Option<Vec<(&'a Output, Geometry)>> {
    if slots.is_empty() {
        return None;
    }
    let active: Vec<_> = outputs.iter()
        .filter_map(|output| Some((MonitorSpec::from_output(output), output.geometry?)))
        .collect();
    let mut tablets = Vec::new();
    let mut occupied = Vec::new();
    for output in outputs {
        let enabling = requested(output);
        if !enabling && output.geometry.is_none() {
            continue;
        }
        let spec = MonitorSpec::from_output(output);
        if let Some(spec) = spec.filter(|spec| spec.tablet_slot().is_some_and(|slot| slots.contains(&slot))) {
            let size = output.geometry.map(|(w, h, _, _)| (w, h)).or_else(|| preferred_size(output))?;
            tablets.push((output, spec, size));
        } else if enabling {
            return None;
        } else if let Some(geometry) = output.geometry {
            occupied.push(geometry);
        }
    }
    if tablets.is_empty() {
        return None;
    }

    let mut best: Option<(usize, Vec<(&Output, Geometry)>)> = None;
    let mut ambiguous = false;
    for layout in store.layouts.iter().filter(|layout| layout.can_project()) {
        let saved_tablets = layout.screens.iter().map(|screen| &screen.monitors[0].monitorspec)
            .filter(|spec| spec.is_tablet());
        let mut saved_slots: Vec<_> = saved_tablets.map(MonitorSpec::tablet_slot).collect();
        saved_slots.sort_unstable();
        if !saved_slots.into_iter().eq(slots.iter().copied().map(Some)) {
            continue;
        }
        let Some((dx, dy)) = physical_shift(layout, &active) else { continue };
        let positions: Option<Vec<_>> = tablets.iter().map(|(output, spec, size)| {
            let (w, h, x, y) = layout.geometry(spec)?;
            ((w, h) == *size).then_some((*output, (w, h, x + dx, y + dy)))
        }).collect();
        let Some(positions) = positions else { continue };
        if positions.iter().enumerate().any(|(index, (_, geometry))| {
            occupied.iter().any(|other| overlaps(*geometry, *other))
                || positions[..index].iter().any(|(_, other)| overlaps(*geometry, *other))
        }) {
            continue;
        }
        let score = positions.iter().filter(|(output, geometry)| output.geometry == Some(*geometry)).count();
        match &best {
            Some((previous, _)) if score < *previous => {}
            Some((previous, other)) if score == *previous => {
                ambiguous |= positions.iter().map(|(_, g)| g)
                    .ne(other.iter().map(|(_, g)| g));
            }
            _ => {
                best = Some((score, positions));
                ambiguous = false;
            }
        }
    }
    best.filter(|_| !ambiguous).map(|(_, positions)| positions)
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
        let Some((saved_width, saved_height, tx, ty)) = layout.geometry(&target_spec) else { continue };
        if (saved_width, saved_height) != (width, height) {
            continue;
        }
        let Some((dx, dy)) = physical_shift(layout, &active) else { continue };
        let (x, y) = (tx + dx, ty + dy);
        if active.iter().any(|(_, geometry)| overlaps((width, height, x, y), *geometry)) {
            continue;
        }
        // Honor existing positions first. Among compatible layouts keep the
        // larger arrangement so removing a tablet does not reshuffle its peers.
        let agreeing_tablets = active.iter().filter(|(spec, (w, h, ox, oy))| {
            spec.as_ref().filter(|s| s.is_tablet()).and_then(|spec| layout.geometry(spec))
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
