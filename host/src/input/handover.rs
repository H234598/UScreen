use super::{
    external, DeviceIdentity, InjectDevices, InputDeviceSlot, LinuxInputEvent, UInputDevice,
    ABS_MT_PRESSURE, ABS_MT_SLOT, ABS_MT_TRACKING_ID, ABS_PRESSURE, BTN_LEFT, BTN_MIDDLE, BTN_RIGHT,
    BTN_STYLUS, BTN_TOOL_FINGER, BTN_TOOL_PEN, BTN_TOOL_RUBBER, BTN_TOUCH, BUS_VIRTUAL, EV_ABS,
    EV_KEY, EXTERNAL_DEVICE_SETUP, SYN_REPORT_EVENT, TOUCH_SLOT_COUNT, UINPUT_VENDOR,
};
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
    pub(crate) owner: Owner,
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
    _external_setup: Option<tokio::sync::SemaphorePermit<'static>>,
}

impl Export {
    /// Call after stopping input admission and joining input sessions. Hold
    /// this export and the original slots until exec or the decision to resume.
    pub(crate) async fn quiesce(slots: &[(&Owner, &InputDeviceSlot)]) -> Result<Self> {
        // A blocking external-device allocator can outlive its input session.
        let permit = EXTERNAL_DEVICE_SETUP.acquire().await?;
        let mut export = Self::snapshot(slots)?;
        for &(owner, slot) in slots {
            let mut state = slot.0.lock().map_err(|_| anyhow::anyhow!("Input slot lock poisoned"))?;
            neutralize(&mut state, owner).with_context(|| format!("Release input for {owner:?}"))?;
        }
        export._external_setup = Some(permit);
        Ok(export)
    }

    fn snapshot(slots: &[(&Owner, &InputDeviceSlot)]) -> Result<Self> {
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
        Ok(Self { records, descriptors, _external_setup: None })
    }
}

fn neutralize(state: &mut InjectDevices, owner: &Owner) -> Result<()> {
    if let Some(touch) = state.touch.as_mut() {
        let ends = (0..TOUCH_SLOT_COUNT).flat_map(|slot| [
            (EV_ABS, ABS_MT_SLOT, slot),
            (EV_ABS, ABS_MT_PRESSURE, 0),
            (EV_ABS, ABS_MT_TRACKING_ID, -1),
        ]);
        let rest = [
            (EV_ABS, ABS_PRESSURE, 0),
            (EV_KEY, BTN_TOUCH, 0),
            (EV_KEY, BTN_TOOL_FINGER, 0),
            SYN_REPORT_EVENT,
        ];
        let events: Vec<_> = ends.chain(rest).map(LinuxInputEvent::from).collect();
        touch.write_events(&events)?;
    }
    if let Some(pen) = state.pen.as_mut() {
        pen.emit_events([
            (EV_KEY, BTN_STYLUS, 0),
            (EV_KEY, BTN_TOUCH, 0),
            (EV_KEY, BTN_TOOL_PEN, 0),
            (EV_KEY, BTN_TOOL_RUBBER, 0),
            (EV_ABS, ABS_PRESSURE, 0),
            SYN_REPORT_EVENT,
        ])?;
    }
    if let Some(pointer) = state.pointer.as_mut() {
        pointer.emit_events([(EV_KEY, BTN_LEFT, 0), SYN_REPORT_EVENT])?;
    }
    if let Some(mouse) = state.mouse.as_mut() {
        mouse.emit_events([
            (EV_KEY, BTN_LEFT, 0),
            (EV_KEY, BTN_RIGHT, 0),
            (EV_KEY, BTN_MIDDLE, 0),
            SYN_REPORT_EVENT,
        ])?;
    }
    if let Some(external) = state.external.devices.as_mut() {
        external.neutralize()?;
    }
    let mut neutral = InjectDevices::new(&DeviceIdentity::for_instance(owner.instance()));
    neutral.session_generation = state.session_generation.wrapping_add(1);
    neutral.touch = state.touch.take();
    neutral.pen = state.pen.take();
    neutral.pointer = state.pointer.take();
    neutral.mouse = state.mouse.take();
    neutral.external.devices = state.external.devices.take();
    *state = neutral;
    Ok(())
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

pub(crate) fn validate_owners<'a>(owners: impl IntoIterator<Item = &'a Owner>) -> Result<()> {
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
    use super::super::InputRecord;
    use crate::reexec;
    use std::ffi::OsString;
    use std::io::{Read, Seek};
    use std::os::fd::AsFd;
    use std::process::Command;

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

    fn event_sink() -> Result<(UInputDevice, File)> {
        let file = tempfile::tempfile()?;
        let reader = file.try_clone()?;
        Ok((UInputDevice { file }, reader))
    }

    fn read_events(mut file: File) -> Result<Vec<InputRecord>> {
        file.rewind()?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        Ok(bytes.chunks_exact(std::mem::size_of::<LinuxInputEvent>()).map(|event| {
            let payload = &event[event.len() - 8..];
            (
                u16::from_ne_bytes(payload[..2].try_into().unwrap()),
                u16::from_ne_bytes(payload[2..4].try_into().unwrap()),
                i32::from_ne_bytes(payload[4..].try_into().unwrap()),
            )
        }).collect())
    }

    #[test]
    fn handover_releases_even_untracked_input_and_propagates_write_errors() -> Result<()> {
        let owner = Owner::Display { slot: 1 };
        let ident = DeviceIdentity::for_instance(owner.instance());
        let mut state = InjectDevices::new(&ident);
        let (touch, touch_events) = event_sink()?;
        let (pen, pen_events) = event_sink()?;
        let (keyboard, keys) = event_sink()?;
        let (mouse, mouse_events) = event_sink()?;
        state.touch = Some(touch);
        state.pen = Some(pen);
        state.external.devices = Some(external::Devices { keyboard, mouse });
        state.external.enabled = true;
        state.session_generation = 42;
        neutralize(&mut state, &owner)?;
        assert_eq!(state.session_generation, 43);
        assert!(!state.external.enabled && state.external.devices.is_some());
        assert!(state.touch.is_some() && state.pen.is_some());

        let touch_events = read_events(touch_events)?;
        let slots: Vec<_> = touch_events.iter().filter_map(|&(kind, code, value)| {
            (kind == EV_ABS && code == ABS_MT_SLOT).then_some(value)
        }).collect();
        assert_eq!(slots, (0..TOUCH_SLOT_COUNT).collect::<Vec<_>>());
        assert_eq!(touch_events.iter().filter(|&&event| event == (EV_ABS, ABS_MT_TRACKING_ID, -1)).count(),
            TOUCH_SLOT_COUNT as usize);
        assert_eq!(touch_events.last(), Some(&SYN_REPORT_EVENT));
        assert!(read_events(pen_events)?.contains(&(EV_KEY, BTN_TOOL_RUBBER, 0)));
        let keys = read_events(keys)?;
        for code in [29, 42, 47] {
            assert!(keys.contains(&(EV_KEY, code, 0)));
        }
        assert_eq!(keys.last(), Some(&SYN_REPORT_EVENT));
        assert_eq!(read_events(mouse_events)?.len(), 6);

        state.touch = Some(UInputDevice { file: File::open("/dev/null")? });
        assert!(neutralize(&mut state, &owner).is_err());
        assert!(state.touch.is_some());
        assert_eq!(state.session_generation, 43);
        Ok(())
    }

    #[tokio::test]
    async fn export_waits_for_and_holds_the_external_setup_permit() -> Result<()> {
        let owner = Owner::Display { slot: 0 };
        let slot = InputDeviceSlot::new(0);
        let slots = [(&owner, &slot)];
        let existing_setup = EXTERNAL_DEVICE_SETUP.acquire().await?;
        let mut pending = Box::pin(Export::quiesce(&slots));
        assert!(futures_util::poll!(&mut pending).is_pending());
        drop(existing_setup);
        let export = pending.await?;
        assert!(EXTERNAL_DEVICE_SETUP.try_acquire().is_err());
        drop(export);
        Ok(())
    }

    #[test]
    #[ignore = "requires /dev/uinput and Linux sysfs"]
    fn native_input_retains_the_exact_kernel_device() -> Result<()> {
        let owner = Owner::Display { slot: 4095 };
        let original = native_device(&owner, Role::Touch)?;
        let substitute = native_device(&owner, Role::Touch)?;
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

    fn native_device(owner: &Owner, role: Role) -> Result<File> {
        // No key, touch or pointer capabilities. The fixture is never
        // attached to the desktop input seat.
        let file = UInputDevice::open_uinput()?;
        let (name, product) = role.identity(owner);
        unsafe { UInputDevice::dev_setup_and_create(file.as_raw_fd(), &name, product)? };
        Ok(file)
    }

    #[derive(Deserialize, Serialize)]
    struct NativeHandover {
        pid: u32,
        records: Vec<SlotRecord>,
    }

    #[test]
    #[ignore = "requires /dev/uinput and Linux sysfs"]
    fn native_input_survives_exec_and_rollback() -> Result<()> {
        const TEST: &str = "input::handover::tests::native_input_survives_exec_and_rollback";
        const CASE: &str = "USCREEN_TEST_NATIVE_INPUT_HANDOVER";
        let test_exe = std::env::current_exe()?;
        let options = ["--exact", "--ignored", "--nocapture", "--", TEST];
        let Some(case) = std::env::var_os(CASE) else {
            for case in ["candidate", "rollback"] {
                let result = Command::new(&test_exe).args(options).env(CASE, case).output()?;
                let stdout = std::str::from_utf8(&result.stdout)?;
                assert!(result.status.success(), "{stdout}\n{}", String::from_utf8_lossy(&result.stderr));
                let evidence = stdout.lines().find(|line| line.starts_with("Native input adopted "))
                    .context("missing native handover evidence")?;
                assert!(evidence.contains(&format!("stage={case}")));
                println!("{evidence}");
            }
            return Ok(());
        };
        let mut argv = vec![test_exe.into_os_string()];
        argv.extend(options.map(OsString::from));
        let owners = [
            Owner::Display { slot: 4095 },
            Owner::Mirror { hardware: "exec-fixture".into(), instance: 4094 },
        ];
        let inherited_fd = std::env::args().find_map(|arg| {
            arg.strip_prefix(reexec::FD_ARGUMENT_PREFIX).map(str::parse::<i32>)
        }).transpose()?;
        if let Some(fd) = inherited_fd {
            // This descriptor comes from the same process's sealed reexec.
            let mut inherited = unsafe { reexec::receive::<NativeHandover>(fd)? };
            assert_eq!(inherited.payload().pid, std::process::id());
            if case == "rollback" && !inherited.is_rollback() {
                assert!(Prepared::validate(&owners[..1], &inherited.payload().records, inherited.fds()).is_err());
                assert!(inherited.can_rollback());
                return inherited.rollback(&argv).map(|never| match never {}).map_err(Into::into);
            }
            assert_eq!(inherited.is_rollback(), case == "rollback");
            let (handover, fds) = inherited.into_parts();
            let prepared = Prepared::validate(&owners, &handover.records, &fds)?;
            drop(fds);
            let slots = prepared.into_slots();
            let refs: Vec<_> = slots.iter().map(|(owner, slot)| (owner, slot)).collect();
            let export = Export::snapshot(&refs)?;
            assert_eq!(serde_json::to_value(&handover.records)?, serde_json::to_value(&export.records)?);
            let sysnames: Vec<_> = export.records.iter().flat_map(|slot| {
                slot.devices.iter().map(|device| device.sysname.as_str())
            }).collect();
            assert_eq!(sysnames.len(), 3);
            println!("Native input adopted stage={} pid={} devices={sysnames:?}", case.to_string_lossy(), handover.pid);
            return Ok(());
        }

        let display = InputDeviceSlot::new(owners[0].instance());
        display.0.lock().unwrap().touch = Some(UInputDevice { file: native_device(&owners[0], Role::Touch)? });
        let mirror = InputDeviceSlot::new(owners[1].instance());
        mirror.0.lock().unwrap().external.devices = Some(external::Devices {
            keyboard: UInputDevice { file: native_device(&owners[1], Role::Keyboard)? },
            mouse: UInputDevice { file: native_device(&owners[1], Role::Mouse)? },
        });
        let slots = [(&owners[0], &display), (&owners[1], &mirror)];
        let runtime = tokio::runtime::Builder::new_current_thread().build()?;
        let export = runtime.block_on(Export::quiesce(&slots))?;
        let payload = NativeHandover { pid: std::process::id(), records: export.records };
        let descriptors: Vec<_> = export.descriptors.iter().map(AsFd::as_fd).collect();
        let image = reexec::Executable::current()?;
        reexec::exec(&image, &image, &payload, &descriptors, &argv, None)
            .map(|never| match never {})
            .map_err(Into::into)
    }
}
