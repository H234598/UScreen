use super::{is_fake_serial, is_network_serial, AdbDevice};
use std::collections::{HashMap, HashSet};
use std::{fs, path::Path};

/// A lost ADB server can miss a USB tablet which never left its port.
/// Physical presence can retain a slot, but does not make the tablet ADB-ready.
#[derive(Default)]
pub(super) struct UsbSlotPresence {
    last_ready_paths: HashMap<String, String>,
    held_paths: HashMap<String, String>,
}

impl UsbSlotPresence {
    pub(super) fn record_listing<'a>(
        &mut self,
        devices: &[AdbDevice],
        eligible_slots: impl Iterator<Item = &'a str>,
    ) {
        let slots: HashSet<_> = eligible_slots
            .filter(|serial| !is_network_serial(serial) && !is_fake_serial(serial)).collect();
        self.last_ready_paths.retain(|serial, _| slots.contains(serial.as_str()));
        self.held_paths.retain(|serial, _| slots.contains(serial.as_str()));
        for serial in slots {
            let mut rows = devices.iter().filter(|device| device.serial == serial);
            let Some(device) = rows.next() else {
                // A replacement may list devices before the tracker sees the old server EOF.
                continue;
            };
            if let Some(path) = device.usb_path.as_deref()
                .filter(|path| valid_usb_path(path) && rows.next().is_none())
            {
                self.last_ready_paths.insert(serial.to_owned(), path.to_owned());
            } else {
                self.last_ready_paths.remove(serial);
            }
        }
    }

    pub(super) fn remembered_usb_present(&self, sysfs: &Path, serial: &str) -> bool {
        self.last_ready_paths.get(serial).is_some_and(|path| usb_device_present(sysfs, path, serial))
    }

    pub(super) fn server_lost(&mut self, eligible: impl Fn(&str) -> bool) {
        self.held_paths.retain(|serial, _| eligible(serial));
        self.held_paths.extend(self.last_ready_paths.drain().filter(|(serial, _)| eligible(serial)));
    }

    pub(super) fn retain_present(
        &mut self,
        sysfs: &Path,
        mut needs_hold: impl FnMut(&str) -> bool,
        mut physically_missing: impl FnMut(&str),
    ) {
        self.held_paths.retain(|serial, path| {
            if !needs_hold(serial) {
                return false;
            }
            let present = usb_device_present(sysfs, path, serial);
            if !present {
                physically_missing(serial);
            }
            present
        });
    }

    pub(super) fn holds(&self, serial: &str) -> bool {
        self.held_paths.contains_key(serial)
    }
}

fn valid_usb_path(path: &str) -> bool {
    let positive_number = |part: &str| {
        part.as_bytes().first().is_some_and(|&byte| matches!(byte, b'1'..=b'9'))
            && part.bytes().all(|byte| byte.is_ascii_digit())
    };
    path.split_once('-').is_some_and(|(bus, ports)| {
        positive_number(bus) && ports.split('.').all(positive_number)
    })
}

pub(super) fn denied_usb_serial(row: &str) -> Option<&str> {
    let mut fields = row.split_whitespace();
    let serial = fields.next()?;
    let denied = matches!(
        (fields.next(), fields.next()),
        (Some("unauthorized"), _) | (Some("no"), Some("permissions"))
    );
    (denied && !is_network_serial(serial)).then_some(serial)
}

#[cfg(test)]
pub(super) fn role_usb_present(sysfs: &Path, path: &str, serial: &str) -> bool {
    valid_usb_path(path) && usb_device_present(sysfs, path, serial)
}

fn usb_device_present(sysfs: &Path, path: &str, serial: &str) -> bool {
    let device = sysfs.join(path);
    let matches_attr = |path: &Path, name: &str, expected: &str| {
        fs::read_to_string(path.join(name))
            .is_ok_and(|value| value.strip_suffix('\n').unwrap_or(&value) == expected)
    };
    if !matches_attr(&device, "serial", serial) || !matches_attr(&device, "authorized", "1") {
        return false;
    }
    // ADB's USB interface has vendor class ff, subclass 42, protocol 01.
    // An MTP-only or deauthorized reconfiguration must not retain the slot.
    let prefix = format!("{path}:");
    fs::read_dir(&device).is_ok_and(|children| children.filter_map(Result::ok).any(|entry| {
        if !entry.file_name().to_str().is_some_and(|name| name.starts_with(&prefix)) {
            return false;
        }
        let interface = entry.path();
        matches_attr(&interface, "bInterfaceClass", "ff")
            && matches_attr(&interface, "bInterfaceSubClass", "42")
            && matches_attr(&interface, "bInterfaceProtocol", "01")
            && matches_attr(&interface, "authorized", "1")
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ready_adb_device;

    fn usb_device(root: &Path, path: &str, serial: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        let device = root.join(path);
        let interface = device.join(format!("{path}:1.0"));
        fs::create_dir_all(&interface).unwrap();
        fs::write(device.join("serial"), format!("{serial}\n")).unwrap();
        fs::write(device.join("authorized"), "1\n").unwrap();
        fs::write(interface.join("bInterfaceClass"), "ff\n").unwrap();
        fs::write(interface.join("bInterfaceSubClass"), "42\n").unwrap();
        fs::write(interface.join("bInterfaceProtocol"), "01\n").unwrap();
        fs::write(interface.join("authorized"), "1\n").unwrap();
        (device, interface)
    }

    #[test]
    fn physical_presence_requires_exact_usb_path_serial_and_authorization() {
        let sysfs = tempfile::tempdir().unwrap();
        let root = sysfs.path();
        let (device, interface) = usb_device(root, "5-2.2", "PAD");
        assert!(usb_device_present(root, "5-2.2", "PAD"));
        assert!(!usb_device_present(root, "5-2.1", "PAD"));
        assert!(!usb_device_present(root, "5-2.2", "OTHER"));
        fs::write(device.join("serial"), "PAD \n").unwrap();
        assert!(!usb_device_present(root, "5-2.2", "PAD"));
        fs::write(device.join("serial"), "PAD\n").unwrap();
        fs::write(interface.join("bInterfaceClass"), "06\n").unwrap();
        assert!(!usb_device_present(root, "5-2.2", "PAD"));
        fs::write(interface.join("bInterfaceClass"), "ff\n").unwrap();
        fs::write(interface.join("authorized"), "0\n").unwrap();
        assert!(!usb_device_present(root, "5-2.2", "PAD"));
        fs::write(interface.join("authorized"), "1\n").unwrap();
        fs::write(device.join("authorized"), "0\n").unwrap();
        assert!(!usb_device_present(root, "5-2.2", "PAD"));
    }

    #[test]
    fn only_a_previously_ready_usb_slot_survives_server_loss_until_physical_unplug() {
        let sysfs = tempfile::tempdir().unwrap();
        let (device, _) = usb_device(sysfs.path(), "5-2.2", "PAD");
        let mut presence = UsbSlotPresence::default();
        let rows = ["PAD device usb:5-2.2", "UNASSIGNED device usb:5-2.3",
            "192.0.2.1:5555 device usb:5-2.4", "BAD device usb:../../other",
            "AMBIGUOUS device usb:5-2.5 usb:5-2.6"];
        let listing: Vec<_> = rows.into_iter().map(|row| ready_adb_device(row).unwrap()).collect();
        let slots = ["PAD", "192.0.2.1:5555", "BAD", "AMBIGUOUS", "FAKE"];
        presence.record_listing(&listing, slots.into_iter());
        assert!(!presence.holds("PAD"));
        presence.server_lost(|serial| slots.contains(&serial) || serial == "UNASSIGNED");
        presence.record_listing(&[], slots.into_iter());
        presence.retain_present(sysfs.path(), |_| true, |_| panic!("the prior USB tablet is connected"));
        assert!(presence.holds("PAD"));
        assert_eq!(presence.held_paths.len(), 1);
        fs::remove_dir_all(device).unwrap();
        let mut unplug_count = 0;
        for _ in 0..2 {
            presence.retain_present(sysfs.path(), |_| true, |serial| {
                assert_eq!(serial, "PAD");
                unplug_count += 1;
            });
        }
        assert_eq!(unplug_count, 1);
        assert!(!presence.holds("PAD"));
    }

    #[test]
    fn incomplete_listings_before_server_loss_keep_the_assigned_usb_path() {
        let sysfs = tempfile::tempdir().unwrap();
        usb_device(sysfs.path(), "5-2.2", "PAD");
        let mut presence = UsbSlotPresence::default();
        presence.record_listing(&[ready_adb_device("PAD device usb:5-2.2").unwrap()], std::iter::once("PAD"));
        presence.record_listing(&[], std::iter::once("PAD"));
        presence.record_listing(&[ready_adb_device("OTHER device usb:5-2.3").unwrap()], std::iter::once("PAD"));
        assert!(presence.remembered_usb_present(sysfs.path(), "PAD"));
        assert!(!presence.holds("PAD"));
        presence.server_lost(|serial| serial == "PAD");
        presence.retain_present(sysfs.path(), |_| true, |_| panic!("the prior USB tablet is connected"));
        assert!(presence.holds("PAD"));
    }

    #[test]
    fn contradictory_ready_rows_and_slot_retirement_erase_prior_usb_proof() {
        let sysfs = tempfile::tempdir().unwrap();
        let (_, interface) = usb_device(sysfs.path(), "5-2.2", "PAD");
        let rows = |text| [ready_adb_device(text).unwrap()];
        let eligible = || std::iter::once("PAD");
        let mut presence = UsbSlotPresence::default();
        presence.record_listing(&rows("PAD device usb:5-2.2"), eligible());
        assert!(presence.remembered_usb_present(sysfs.path(), "PAD"));
        fs::write(interface.join("authorized"), "0\n").unwrap();
        assert!(!presence.remembered_usb_present(sysfs.path(), "PAD"));
        fs::write(interface.join("authorized"), "1\n").unwrap();
        presence.record_listing(&rows("PAD device usb:5-2.3"), eligible());
        assert!(!presence.remembered_usb_present(sysfs.path(), "PAD"));
        usb_device(sysfs.path(), "5-2.3", "PAD");
        assert!(presence.remembered_usb_present(sysfs.path(), "PAD"));
        presence.record_listing(&rows("PAD device"), eligible());
        assert!(!presence.remembered_usb_present(sysfs.path(), "PAD"));
        presence.record_listing(&rows("PAD device usb:5-2.2"), eligible());
        presence.record_listing(&[], std::iter::empty());
        presence.server_lost(|serial| serial == "PAD");
        assert!(!presence.holds("PAD"));
    }

    #[test]
    fn reappearance_handoff_or_app_stop_cancels_the_hold_without_new_grace() {
        let row = ready_adb_device("PAD device usb:5-2.2").unwrap();
        let sysfs = tempfile::tempdir().unwrap();
        let mut presence = UsbSlotPresence::default();
        presence.record_listing(&[row], std::iter::once("PAD"));
        presence.server_lost(|serial| serial == "PAD");
        assert!(presence.holds("PAD"));
        presence.retain_present(sysfs.path(), |_| false, |_| panic!("the slot no longer needs a hold"));
        assert!(!presence.holds("PAD"));
    }

    #[test]
    fn another_server_loss_does_not_keep_an_ineligible_held_slot() {
        let row = ready_adb_device("PAD device usb:5-2.2").unwrap();
        let mut presence = UsbSlotPresence::default();
        presence.record_listing(&[row], std::iter::once("PAD"));
        presence.server_lost(|serial| serial == "PAD");
        assert!(presence.holds("PAD"));
        presence.server_lost(|_| false);
        assert!(!presence.holds("PAD"));
    }

    #[test]
    fn adb_denial_is_separate_from_ready_or_temporarily_offline() {
        assert_eq!(denied_usb_serial("PAD\tunauthorized usb:5-2.2"), Some("PAD"));
        assert_eq!(denied_usb_serial("PAD\tno permissions (udev)"), Some("PAD"));
        assert_eq!(denied_usb_serial("PAD\toffline usb:5-2.2"), None);
        assert_eq!(denied_usb_serial("PAD\tdevice usb:5-2.2"), None);
        assert_eq!(denied_usb_serial("192.0.2.1:5555\tunauthorized"), None);
    }
}
