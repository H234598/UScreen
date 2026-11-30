//! Monitor targeting for text insertion on an X11 desktop.

use anyhow::{Context, Result};
use std::time::{Duration, Instant};
use x11rb::connection::Connection;
use x11rb::protocol::randr::ConnectionExt as _;
use x11rb::protocol::xproto::{Atom, AtomEnum, ClientMessageEvent, ConnectionExt as _, EventMask, MapState, Window};

struct Monitor {
    name: String,
    x: i32,
    y: i32,
    width: i32,
    height: i32,
}

impl Monitor {
    fn contains(&self, x: i32, y: i32) -> bool {
        (self.x..self.x + self.width).contains(&x) && (self.y..self.y + self.height).contains(&y)
    }
}

pub fn supported() -> bool {
    std::env::var_os("DISPLAY").is_some() &&
        (std::env::var("XDG_SESSION_TYPE").as_deref() == Ok("x11") || std::env::var_os("WAYLAND_DISPLAY").is_none())
}

fn monitors(conn: &impl Connection, root: Window) -> Result<Vec<Monitor>> {
    let mut monitors = Vec::new();
    for monitor in conn.randr_get_monitors(root, true)?.reply()?.monitors {
        if monitor.width == 0 || monitor.height == 0 { continue; }
        let name = String::from_utf8(conn.get_atom_name(monitor.name)?.reply()?.name)?;
        monitors.push(Monitor {
            name, x: monitor.x.into(), y: monitor.y.into(), width: monitor.width.into(), height: monitor.height.into(),
        });
    }
    monitors.sort_by(|a, b| (a.y, a.x, &a.name).cmp(&(b.y, b.x, &b.name)));
    Ok(monitors)
}

pub fn list() -> Result<Vec<String>> {
    anyhow::ensure!(supported(), "Monitor targeting requires an X11 desktop");
    let (conn, screen) = x11rb::connect(None)?;
    Ok(monitors(&conn, conn.setup().roots[screen].root)?.into_iter().map(|monitor| monitor.name).collect())
}

fn property(conn: &impl Connection, window: Window, atom: Atom, kind: AtomEnum) -> Option<Vec<u32>> {
    let reply = conn.get_property(false, window, atom, kind, 0, 4096).ok()?.reply().ok()?;
    let values = reply.value32()?;
    Some(values.collect())
}

pub fn focus(monitor_name: &str) -> Result<Window> {
    anyhow::ensure!(supported(), "Monitor targeting requires an X11 desktop");
    let (conn, screen) = x11rb::connect(None)?;
    let root = conn.setup().roots[screen].root;
    let monitor = monitors(&conn, root)?.into_iter().find(|monitor| monitor.name == monitor_name)
        .context("The selected input monitor is unavailable")?;

    let atom = |name: &[u8]| -> Result<Atom> { Ok(conn.intern_atom(false, name)?.reply()?.atom) };
    let active = atom(b"_NET_ACTIVE_WINDOW")?;
    let stacking = atom(b"_NET_CLIENT_LIST_STACKING")?;
    let desktop = atom(b"_NET_CURRENT_DESKTOP")?;
    let window_desktop = atom(b"_NET_WM_DESKTOP")?;
    let window_type = atom(b"_NET_WM_WINDOW_TYPE")?;
    let normal = atom(b"_NET_WM_WINDOW_TYPE_NORMAL")?;
    let dialog = atom(b"_NET_WM_WINDOW_TYPE_DIALOG")?;
    let current = || property(&conn, root, active, AtomEnum::WINDOW).and_then(|windows| windows.first().copied());
    let workspace = || property(&conn, root, desktop, AtomEnum::CARDINAL).and_then(|desktops| desktops.first().copied());
    let original_workspace = workspace();

    let suitable = |window: Window| -> Option<()> {
        let geometry = conn.get_geometry(window).ok()?.reply().ok()?;
        let origin = conn.translate_coordinates(window, root, 0, 0).ok()?.reply().ok()?;
        if !monitor.contains(i32::from(origin.dst_x) + i32::from(geometry.width) / 2,
                             i32::from(origin.dst_y) + i32::from(geometry.height) / 2) { return None; }
        let attributes = conn.get_window_attributes(window).ok()?.reply().ok()?;
        if !origin.same_screen || attributes.override_redirect || attributes.map_state != MapState::VIEWABLE { return None; }
        if let Some(w) = property(&conn, window, window_desktop, AtomEnum::CARDINAL).and_then(|workspaces| workspaces.first().copied()) {
            if w != u32::MAX && original_workspace != Some(w) { return None; }
        }
        if let Some(types) = property(&conn, window, window_type, AtomEnum::ATOM) {
            if !types.is_empty() && !types.iter().any(|value| *value == normal || *value == dialog) { return None; }
        }
        Some(())
    };

    let previously_active = current();
    if let Some(window) = previously_active.filter(|&window| suitable(window).is_some()) { return Ok(window); }
    let target = property(&conn, root, stacking, AtomEnum::WINDOW).unwrap_or_default().into_iter().rev()
        .find(|&window| suitable(window).is_some()).context("No visible window on the selected input monitor")?;
    let request = ClientMessageEvent::new(32, target, active, [2u32, x11rb::CURRENT_TIME, previously_active.unwrap_or(0), 0, 0]);
    conn.send_event(false, root, EventMask::SUBSTRUCTURE_REDIRECT | EventMask::SUBSTRUCTURE_NOTIFY, request)?.check()?;
    let deadline = Instant::now() + Duration::from_millis(500);
    while Instant::now() < deadline {
        if current() == Some(target) && workspace() == original_workspace && suitable(target).is_some() { return Ok(target); }
        std::thread::sleep(Duration::from_millis(20));
    }
    anyhow::bail!("The selected window did not become active");
}
