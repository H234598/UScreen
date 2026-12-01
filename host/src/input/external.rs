use super::{
    BTN_LEFT, EV_KEY, EV_SYN, UI_SET_EVBIT, UI_SET_KEYBIT, UINPUT_DISCOVERY_DELAY,
    UInputDevice,
};
use anyhow::Result;
use serde::Deserialize;
use std::collections::BTreeSet;
use std::os::fd::AsRawFd;

const KEYBOARD_PRODUCT: u16 = 5;
const MOUSE_PRODUCT: u16 = 6;
const MOUSE_BUTTONS: [u16; 5] = [BTN_LEFT, BTN_LEFT + 1, BTN_LEFT + 2, BTN_LEFT + 3, BTN_LEFT + 4];

// Standard physical keyboard keys. Host layout interprets the key position.
// Power, Sleep, SysRq and device-specific controls are outside this allowlist.
fn keyboard_key(code: u16) -> bool {
    matches!(code, 1..=83 | 85..=98 | 100..=111 | 117..=119 | 121..=127 | 139 | 183..=194)
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    Key { code: u16, down: bool },
    Mouse { dx: f64, dy: f64, horizontal: f64, vertical: f64, buttons: u8 },
    Release,
}

pub(super) struct Devices {
    pub(super) keyboard: UInputDevice,
    pub(super) mouse: UInputDevice,
}

impl Devices {
    pub(super) fn identities(instance: u32) -> [(String, u16); 2] {
        let suffix = if instance == 0 { String::new() } else { format!(" {}", instance + 1) };
        let base = (instance as u16) * 16;
        [
            (format!("UScreen Keyboard{suffix}"), base + KEYBOARD_PRODUCT),
            (format!("UScreen Mouse{suffix}"), base + MOUSE_PRODUCT),
        ]
    }

    pub(super) fn create(instance: u32) -> Result<Self> {
        let [(keyboard_name, keyboard_product), (mouse_name, mouse_product)] = Self::identities(instance);
        let keyboard = UInputDevice::open_uinput()?;
        let fd = keyboard.as_raw_fd();
        unsafe {
            UInputDevice::ioctl_val(fd, UI_SET_EVBIT, EV_SYN.into())?;
            UInputDevice::ioctl_val(fd, UI_SET_EVBIT, EV_KEY.into())?;
            for key in (1..=194).filter(|key| keyboard_key(*key)) {
                UInputDevice::ioctl_val(fd, UI_SET_KEYBIT, key.into())?;
            }
            UInputDevice::dev_setup_and_create(fd, &keyboard_name, keyboard_product)?;
        }
        let keyboard = UInputDevice { file: keyboard };
        let mouse = UInputDevice::new_mouse(&mouse_name, mouse_product, &MOUSE_BUTTONS)?;
        // Both devices settle together, on the blocking worker.
        std::thread::sleep(UINPUT_DISCOVERY_DELAY);
        Ok(Self { keyboard, mouse })
    }

    pub(super) fn neutralize(&mut self) -> Result<()> {
        // Include keys such as the paste modifiers, which can be held after
        // an interrupted injection even when the session's state is empty.
        for key in (1..=194).filter(|key| keyboard_key(*key)) {
            self.keyboard.emit(EV_KEY, key, 0)?;
        }
        self.keyboard.syn()?;
        buttons(&mut self.mouse, (1 << MOUSE_BUTTONS.len()) - 1, 0)
    }
}

#[derive(Default)]
pub(super) struct ExternalInput {
    pub(super) devices: Option<Devices>,
    pub(super) enabled: bool,
    keys: BTreeSet<u16>,
    buttons: u8,
    motion_rest: (f64, f64),
    scroll_rest: (i32, i32),
}

pub(super) enum PasteShortcut {
    Standard,
    Terminal,
}

impl ExternalInput {
    pub(super) fn paste(&mut self, shortcut: PasteShortcut) -> Result<()> {
        const LEFT_CTRL: u16 = 29;
        const LEFT_SHIFT: u16 = 42;
        const V: u16 = 47;

        self.release();
        let keyboard = &mut self.devices.as_mut()
            .ok_or_else(|| anyhow::anyhow!("No keyboard for text input"))?.keyboard;
        let keys: &[u16] = match shortcut {
            PasteShortcut::Standard => &[LEFT_CTRL, V],
            PasteShortcut::Terminal => &[LEFT_CTRL, LEFT_SHIFT, V],
        };
        for (key, value) in keys.iter().map(|&key| (key, 1)).chain(keys.iter().rev().map(|&key| (key, 0))) {
            keyboard.emit(EV_KEY, key, value)?;
            keyboard.syn()?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn over_files(keyboard: UInputDevice, mouse: UInputDevice) -> Self {
        Self { devices: Some(Devices { keyboard, mouse }), ..Self::default() }
    }

    pub(super) fn disable(&mut self) {
        self.enabled = false;
        self.release();
    }

    fn release(&mut self) {
        if let Some(devices) = self.devices.as_mut() {
            if !self.keys.is_empty() {
                for key in &self.keys {
                    let _ = devices.keyboard.emit(EV_KEY, *key, 0);
                }
                let _ = devices.keyboard.syn();
            }
            let _ = buttons(&mut devices.mouse, self.buttons, 0);
        }
        self.keys.clear();
        self.buttons = 0;
        self.motion_rest = (0.0, 0.0);
        self.scroll_rest = (0, 0);
    }

    pub(super) fn handle(&mut self, event: Event) -> Result<()> {
        let Some(devices) = self.devices.as_mut().filter(|_| self.enabled) else { return Ok(()) };
        match event {
            Event::Key { code, down } if keyboard_key(code) => {
                if down {
                    if self.keys.insert(code) {
                        devices.keyboard.emit(EV_KEY, code, 1)?;
                        devices.keyboard.syn()?;
                    }
                } else if self.keys.contains(&code) {
                    devices.keyboard.emit(EV_KEY, code, 0)?;
                    devices.keyboard.syn()?;
                    self.keys.remove(&code);
                }
            }
            Event::Key { .. } => {}
            Event::Mouse { dx, dy, horizontal, vertical, buttons: mask } if mask < 32 => {
                let previous = std::mem::replace(&mut self.buttons, mask);
                buttons(&mut devices.mouse, previous, mask)?;
                let x = self.motion_rest.0 + dx.clamp(-4096.0, 4096.0);
                let y = self.motion_rest.1 + dy.clamp(-4096.0, 4096.0);
                self.motion_rest = (x.fract(), y.fract());
                devices.mouse.move_by(x as i32, y as i32)?;
                devices.mouse.scroll_by(
                    (horizontal.clamp(-32.0, 32.0) * 120.0).round() as i32,
                    (vertical.clamp(-32.0, 32.0) * 120.0).round() as i32,
                    &mut self.scroll_rest,
                )?;
            }
            Event::Mouse { .. } => {}
            Event::Release => self.release(),
        }
        Ok(())
    }
}

fn buttons(mouse: &mut UInputDevice, previous: u8, current: u8) -> Result<()> {
    let changed = previous ^ current;
    if changed == 0 {
        return Ok(());
    }
    for (index, code) in MOUSE_BUTTONS.into_iter().enumerate() {
        let bit = 1 << index;
        if changed & bit != 0 {
            mouse.emit(EV_KEY, code, i32::from(current & bit != 0))?;
        }
    }
    mouse.syn()
}
