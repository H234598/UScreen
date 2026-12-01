//! Discovery of the EVDI virtual display through sysfs.

/// DRM card indices backed by the EVDI driver, read from sysfs.
///
/// Matching on the connector name alone ("contains DVI") is not safe: a real
/// DVI monitor on a dock produces exactly the same name pattern, and acting on
/// it would enable/move the user's physical screen instead of ours.
pub fn evdi_cards() -> Vec<u32> {
    evdi_cards_in(std::path::Path::new("/sys/devices/platform"))
}

fn evdi_cards_in(platform: &std::path::Path) -> Vec<u32> {
    let mut cards = Vec::new();
    let Ok(entries) = std::fs::read_dir(platform) else {
        return Vec::new();
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(instance) = name.to_str().and_then(|name| name.strip_prefix("evdi."))
            .and_then(|index| index.parse::<u32>().ok()) else {
            continue;
        };
        let Ok(drm) = std::fs::read_dir(entry.path().join("drm")) else {
            continue;
        };
        for card in drm.flatten() {
            if let Some(idx) = card
                .file_name()
                .to_str()
                .and_then(|n| n.strip_prefix("card"))
                .and_then(|n| n.parse::<u32>().ok())
            {
                cards.push((instance, idx));
            }
        }
    }
    // A newly registered device can reuse a low DRM card number. Its EVDI
    // platform instance still follows the existing virtual displays.
    cards.sort_unstable();
    let mut seen = std::collections::HashSet::new();
    cards.into_iter().map(|(_, card)| card).filter(|card| seen.insert(*card)).collect()
}

/// A DRM connector belonging to an EVDI card, e.g. `DVI-I-1`.
/// The name is exactly what KWin/kscreen-doctor calls the output.
pub struct EvdiConnector {
    pub name: String,
    pub card: u32,
    pub connected: bool,
    /// The EDID the kernel holds for this connector (ours, written by the
    /// helper); empty when it cannot be read. X11 names the same output
    /// differently (`DVI-I-1-1`), so this is what identifies it there.
    pub edid: Vec<u8>,
}

/// Enumerate the connectors of every EVDI card. Used to address the virtual
/// display unambiguously instead of guessing from the output name.
pub fn evdi_connectors() -> Vec<EvdiConnector> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir("/sys/class/drm") else {
        return out;
    };
    let cards = evdi_cards();
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else { continue };
        // Entries look like "card2-DVI-I-1"; the part after the dash is the
        // connector name the compositor uses.
        let Some((card_part, connector)) = name.split_once('-') else {
            continue;
        };
        let Some(idx) = card_part
            .strip_prefix("card")
            .and_then(|n| n.parse::<u32>().ok())
        else {
            continue;
        };
        if !cards.contains(&idx) {
            continue;
        }
        let connected = std::fs::read_to_string(entry.path().join("status"))
            .map(|s| s.trim() == "connected")
            .unwrap_or(false);
        let edid = std::fs::read(entry.path().join("edid")).unwrap_or_default();
        out.push(EvdiConnector {
            name: connector.to_string(),
            card: idx,
            connected,
            edid,
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reused_drm_card_number_does_not_move_existing_displays() {
        let platform = tempfile::tempdir().unwrap();
        for (instance, card) in [(2, 3), (0, 1), (10, 9), (3, 0), (1, 2)] {
            std::fs::create_dir_all(platform.path().join(format!("evdi.{instance}/drm/card{card}"))).unwrap();
        }
        std::fs::create_dir_all(platform.path().join("other.0/drm/card4")).unwrap();
        assert_eq!(evdi_cards_in(platform.path()), [1, 2, 3, 0, 9]);
    }
}
