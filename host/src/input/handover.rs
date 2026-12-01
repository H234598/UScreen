use super::{external, DeviceIdentity, InputDeviceSlot, UInputDevice, BUS_VIRTUAL, UINPUT_VENDOR};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs::{self, File};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::Path;

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Owner {
    Display { slot: u32 },
    Mirror { hardware: String, instance: u32 },
}

impl Owner {
    fn instance(&self) -> u32 {
        match self {
            Self::Display { slot } => *slot,
            Self::Mirror { instance, .. } => *instance,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Role {
    Touch,
    Pen,
    Pointer,
    Touchpad,
    Keyboard,
    Mouse,
}

impl Role {
    fn identity(self, owner: &Owner) -> (String, u16) {
        let instance = owner.instance();
        let ident = DeviceIdentity::for_instance(instance);
        match self {
            Self::Touch => (ident.touch, ident.product_touch),
            Self::Pen => (ident.pen, ident.product_pen),
            Self::Pointer => (ident.pointer, ident.product_pointer),
            Self::Touchpad => (ident.touchpad, ident.product_touchpad),
            Self::Keyboard => external::Devices::identities(instance)[0].clone(),
            Self::Mouse => external::Devices::identities(instance)[1].clone(),
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SlotRecord {
    owner: Owner,
    devices: Vec<DeviceRecord>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DeviceRecord {
    role: Role,
    sysname: String,
}

pub(crate) struct Export {
    pub(crate) records: Vec<SlotRecord>,
    pub(crate) descriptors: Vec<OwnedFd>,
}

impl Export {
    /// Keep the original device wrappers alive until exec succeeds. The
    /// caller also keeps input admission stopped while this snapshot is used.
    pub(crate) fn snapshot(slots: &[(&Owner, &InputDeviceSlot)]) -> Result<Self> {
        validate_owners(slots.iter().map(|(owner, _)| *owner))?;
        let mut records = Vec::with_capacity(slots.len());
        let mut descriptors = Vec::new();
        let mut names = HashSet::new();
        for &(owner, slot) in slots {
            let state = slot.0.lock().map_err(|_| anyhow::anyhow!("Input slot lock poisoned"))?;
            let ident = DeviceIdentity::for_instance(owner.instance());
            ensure!(state.mouse_name == ident.touchpad && state.mouse_product == ident.product_touchpad,
                "Input slot is bound to the wrong instance");
            let external = state.external.devices.as_ref();
            let devices = [
                (Role::Touch, state.touch.as_ref()),
                (Role::Pen, state.pen.as_ref()),
                (Role::Pointer, state.pointer.as_ref()),
                (Role::Touchpad, state.mouse.as_ref()),
                (Role::Keyboard, external.map(|pair| &pair.keyboard)),
                (Role::Mouse, external.map(|pair| &pair.mouse)),
            ];
            let mut record = SlotRecord { owner: owner.clone(), devices: Vec::new() };
            for (role, device) in devices.into_iter().filter_map(|(role, device)| device.map(|device| (role, device))) {
                let sysname = validate_device(&device.file, owner, role)?;
                ensure!(names.insert(sysname.clone()), "Input device occurs in multiple slots");
                record.devices.push(DeviceRecord { role, sysname });
                descriptors.push(device.file.try_clone()?.into());
            }
            records.push(record);
        }
        Ok(Self { records, descriptors })
    }
}

struct ValidatedSlot {
    owner: Owner,
    devices: Vec<(Role, File)>,
}

pub(crate) struct Prepared(Vec<ValidatedSlot>);

impl Prepared {
    /// Open-file identity is checked before constructing any Rust device owner.
    /// Failure only closes duplicated FDs and can still use the original bundle
    /// to roll back to the previous daemon without destroying devices.
    pub(crate) fn validate(expected: &[Owner], records: &[SlotRecord], fds: &[OwnedFd]) -> Result<Self> {
        validate_owners(expected)?;
        let declared: HashSet<_> = records.iter().map(|record| &record.owner).collect();
        ensure!(records.len() == expected.len() && declared == expected.iter().collect(),
            "Input slot inventory changed before handover");
        ensure!(records.iter().map(|record| record.devices.len()).sum::<usize>() == fds.len(),
            "Input descriptor count does not match the slot inventory");
        let mut names = HashSet::new();
        for record in records {
            let roles: HashSet<_> = record.devices.iter().map(|device| device.role).collect();
            ensure!(roles.len() == record.devices.len(), "Duplicate input role in one slot");
            ensure!(roles.contains(&Role::Keyboard) == roles.contains(&Role::Mouse),
                "External keyboard and mouse must be transferred together");
            for device in &record.devices {
                ensure!(names.insert(&device.sysname), "Input device occurs in multiple slots");
            }
        }

        let mut descriptors = fds.iter();
        let mut slots = Vec::with_capacity(records.len());
        for record in records {
            let mut devices = Vec::with_capacity(record.devices.len());
            for device in &record.devices {
                let fd = descriptors.next().context("missing input descriptor")?;
                let file = File::from(fd.try_clone()?);
                ensure!(validate_device(&file, &record.owner, device.role)? == device.sysname,
                    "Inherited input descriptor refers to a different kernel device");
                devices.push((device.role, file));
            }
            slots.push(ValidatedSlot { owner: record.owner.clone(), devices });
        }
        Ok(Self(slots))
    }

    /// Only call after every subsystem has passed startup validation and the
    /// new image has committed to taking over the existing devices.
    pub(crate) fn into_slots(self) -> Vec<(Owner, InputDeviceSlot)> {
        self.0.into_iter().map(|slot| {
            let binding = InputDeviceSlot::new(slot.owner.instance());
            let mut state = binding.0.lock().unwrap();
            let (mut keyboard, mut mouse) = (None, None);
            for (role, file) in slot.devices {
                let device = Some(UInputDevice { file });
                match role {
                    Role::Touch => state.touch = device,
                    Role::Pen => state.pen = device,
                    Role::Pointer => state.pointer = device,
                    Role::Touchpad => state.mouse = device,
                    Role::Keyboard => keyboard = device,
                    Role::Mouse => mouse = device,
                }
            }
            if let (Some(keyboard), Some(mouse)) = (keyboard, mouse) {
                state.external.devices = Some(external::Devices { keyboard, mouse });
            }
            drop(state);
            (slot.owner, binding)
        }).collect()
    }
}

fn validate_owners<'a>(owners: impl IntoIterator<Item = &'a Owner>) -> Result<()> {
    let mut instances = HashSet::new();
    let mut mirrors = HashSet::new();
    for owner in owners {
        let instance = owner.instance();
        ensure!(instance <= u32::from(u16::MAX / 16) && instances.insert(instance),
            "Duplicate or out-of-range input instance");
        if let Owner::Mirror { hardware, .. } = owner {
            ensure!(!hardware.is_empty() && mirrors.insert(hardware), "Invalid mirror hardware binding");
        }
    }
    Ok(())
}

fn validate_device(file: &File, owner: &Owner, role: Role) -> Result<String> {
    let metadata = file.metadata()?;
    ensure!(metadata.file_type().is_char_device(), "Inherited input descriptor is not a character device");
    let uinput = fs::metadata("/dev/uinput")?;
    ensure!(uinput.file_type().is_char_device() && metadata.rdev() == uinput.rdev(),
        "Inherited input descriptor is not uinput");
    let fd = file.as_raw_fd();
    let mode = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    ensure!(mode >= 0 && mode & libc::O_ACCMODE == libc::O_WRONLY,
        "Inherited input descriptor must have write access");
    let mut name = [0u8; 80];
    let request = libc::_IOR::<[u8; 80]>(b'U'.into(), 44);
    if unsafe { libc::ioctl(fd, request, name.as_mut_ptr()) } < 0 {
        return Err(std::io::Error::last_os_error()).context("UI_GET_SYSNAME on inherited input device");
    }
    let sysname = std::ffi::CStr::from_bytes_until_nul(&name)?.to_str()?;
    ensure!(sysname.strip_prefix("input").is_some_and(|number| {
        !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
    }), "Invalid uinput sysfs name");
    let path = Path::new("/sys/devices/virtual/input").join(sysname);
    let (expected, product) = role.identity(owner);
    ensure!(fs::read_to_string(path.join("name"))?.trim_end_matches('\n') == expected,
        "Inherited uinput name does not match its slot and role");
    for (field, expected) in [("bustype", BUS_VIRTUAL), ("vendor", UINPUT_VENDOR), ("product", product), ("version", 1)] {
        let value = fs::read_to_string(path.join("id").join(field))?;
        ensure!(u16::from_str_radix(value.trim_end(), 16)? == expected,
            "Inherited uinput {field} does not match its slot and role");
    }
    Ok(sysname.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(owner: &Owner, roles: &[(Role, &str)]) -> SlotRecord {
        SlotRecord {
            owner: owner.clone(),
            devices: roles.iter().map(|(role, sysname)| DeviceRecord {
                role: *role, sysname: (*sysname).to_owned(),
            }).collect(),
        }
    }

    #[test]
    fn input_inventory_rejects_partial_or_conflicting_slots() -> Result<()> {
        let first = Owner::Display { slot: 0 };
        let mirror = Owner::Mirror { hardware: "test-mirror".into(), instance: 3 };
        let expected = [first.clone(), mirror.clone()];
        let records = [record(&mirror, &[]), record(&first, &[])];
        assert!(Prepared::validate(&expected, &records, &[]).is_ok());
        assert!(Prepared::validate(&expected, &records[..1], &[]).is_err());
        assert!(Prepared::validate(&expected, &[record(&first, &[]), record(&first, &[])], &[]).is_err());
        let misplaced = InputDeviceSlot::new(1);
        assert!(Export::snapshot(&[(&first, &misplaced)]).is_err());

        let file: OwnedFd = tempfile::tempfile()?.into();
        let files = [file.try_clone()?, file];
        for roles in [
            [(Role::Mouse, "input0"), (Role::Touch, "input1")],
            [(Role::Touch, "input0"), (Role::Touch, "input1")],
            [(Role::Touch, "input0"), (Role::Pen, "input0")],
            [(Role::Touch, "input0"), (Role::Pen, "input1")],
        ] {
            let records = [record(&first, &[]), record(&mirror, &roles)];
            assert!(Prepared::validate(&expected, &records, &files).is_err());
        }
        Ok(())
    }

    #[test]
    #[ignore = "requires /dev/uinput and Linux sysfs"]
    fn native_input_retains_the_exact_kernel_device() -> Result<()> {
        let owner = Owner::Display { slot: 4095 };
        let create = || -> Result<File> {
            // No key, touch or pointer capabilities. The fixture is never
            // attached to the desktop input seat.
            let file = UInputDevice::open_uinput()?;
            let (name, product) = Role::Touch.identity(&owner);
            unsafe { UInputDevice::dev_setup_and_create(file.as_raw_fd(), &name, product)? };
            Ok(file)
        };
        let original = create()?;
        let substitute = create()?;
        let sysname = validate_device(&original, &owner, Role::Touch)?;
        assert_ne!(sysname, validate_device(&substitute, &owner, Role::Touch)?);
        let path = Path::new("/sys/devices/virtual/input").join(&sysname);
        let expected = std::slice::from_ref(&owner);
        let fds = [original.into()];
        let records = [record(&owner, &[(Role::Touch, &sysname)])];
        assert!(Prepared::validate(expected, &records, &[substitute.into()]).is_err());
        assert!(Prepared::validate(expected, &[record(&owner, &[(Role::Pen, &sysname)])], &fds).is_err());
        assert!(path.exists());

        let prepared = Prepared::validate(expected, &records, &fds)?;
        drop(fds);
        assert!(path.exists());
        let mut slots = prepared.into_slots();
        let (actual_owner, slot) = slots.pop().unwrap();
        assert_eq!(owner, actual_owner);
        let snapshot = Export::snapshot(&[(&owner, &slot)])?;
        assert_eq!(snapshot.records[0].devices[0].sysname, sysname);
        drop(snapshot);
        drop(slot);
        assert!(!path.exists());
        Ok(())
    }
}
