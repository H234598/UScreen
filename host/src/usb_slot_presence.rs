use super::{is_fake_serial, is_network_serial, AdbDevice};
use std::{collections::HashMap, fs, path::Path};

/// A lost ADB server can miss a USB tablet which never left its port.
/// Physical presence can retain a slot, but does not make the tablet ADB-ready.
#[derive(Default)]
pub(super) struct UsbSlotPresence {
    last_ready_paths: HashMap<String, String>,
    held_paths: HashMap<String, String>,
}

impl UsbSlotPresence {
    pub(super) fn record_listing(&mut self, devices: &[AdbDevice]) {
        self.last_ready_paths.clear();
        self.last_ready_paths.extend(devices.iter().filter_map(|device| {
            let path = device.usb_path.as_deref().filter(|path| valid_usb_path(path))?;
            (!is_network_serial(&device.serial) && !is_fake_serial(&device.serial))
                .then(|| (device.serial.clone(), path.to_owned()))
        }));
    }

    pub(super) fn server_lost<'a>(&mut self, slots: impl Iterator<Item = &'a str>) {
        for serial in slots {
            if let Some(path) = self.last_ready_paths.remove(serial) {
                self.held_paths.insert(serial.to_owned(), path);
            }
        }
        self.last_ready_paths.clear();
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
        presence.record_listing(&listing);
        assert!(!presence.holds("PAD"));
        presence.server_lost(["PAD", "192.0.2.1:5555", "BAD", "AMBIGUOUS", "FAKE"].into_iter());
        presence.record_listing(&[]);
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
    fn reappearance_handoff_or_app_stop_cancels_the_hold_without_new_grace() {
        let row = ready_adb_device("PAD device usb:5-2.2").unwrap();
        let sysfs = tempfile::tempdir().unwrap();
        let mut presence = UsbSlotPresence::default();
        presence.record_listing(&[row]);
        presence.server_lost(std::iter::once("PAD"));
        assert!(presence.holds("PAD"));
        presence.retain_present(sysfs.path(), |_| false, |_| panic!("the slot no longer needs a hold"));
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
