//! Use an existing Bluetooth PAN for Android's TCP debugging transport.

use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use std::{net::SocketAddr, path::Path, time::Duration};
use tokio::process::Command;

#[derive(Deserialize)]
struct Route {
    dev: String,
    gateway: Option<String>,
}

async fn command(program: &str, args: &[&str]) -> Result<String> {
    let mut command = Command::new(program);
    command.args(args).kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(5), command.output())
        .await
        .with_context(|| format!("{program} timed out"))?
        .with_context(|| format!("run {program}"))?;
    if !output.status.success() {
        bail!(
            "{program}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(String::from_utf8(output.stdout)?)
}

fn valid_interface(name: &str) -> bool {
    !name.is_empty()
        && name.len() < libc::IFNAMSIZ
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

async fn bluetooth_port(path: &Path) -> bool {
    tokio::fs::read_to_string(path.join("uevent"))
        .await
        .is_ok_and(|info| info.lines().any(|line| line == "DEVTYPE=bluetooth"))
}

async fn is_pan_device(net: &Path, interface: &str) -> Result<bool> {
    let device = net.join(interface);
    if bluetooth_port(&device).await {
        return Ok(true);
    }

    // BlueZ's NAP server puts BNEP links in a bridge. Only accept a
    // bridge with a live Bluetooth port and no other forwarding ports.
    let Ok(mut ports) = tokio::fs::read_dir(device.join("brif")).await else {
        return Ok(false);
    };
    let mut has_port = false;
    while let Some(port) = ports.next_entry().await? {
        if !bluetooth_port(&net.join(port.file_name())).await {
            return Ok(false);
        }
        has_port = true;
    }
    Ok(has_port)
}

async fn pan_interface(endpoint: SocketAddr) -> Result<String> {
    if endpoint.port() == 0 || endpoint.ip().is_unspecified() || endpoint.ip().is_loopback() {
        bail!("Use the tablet's Bluetooth PAN address and its ADB connection port");
    }
    if matches!(endpoint, SocketAddr::V6(address) if address.scope_id() != 0) {
        bail!("Use an IPv4 or unscoped IPv6 address for the tablet's Bluetooth PAN");
    }
    let address = endpoint.ip().to_string();
    let port = endpoint.port().to_string();
    let family = if endpoint.is_ipv4() { "-4" } else { "-6" };
    // Match ADB's TCP destination. Linux policy routing can select different
    // interfaces for different ports, even on the same destination address.
    let data = command("ip", &[
        family, "-j", "route", "get", &address, "ipproto", "tcp", "dport", &port,
    ]).await?;
    let routes: Vec<Route> = serde_json::from_str(&data).context("read Linux route lookup")?;
    let [route] = routes.as_slice() else {
        bail!("No unique route to {address}");
    };
    if route.gateway.is_some() || !valid_interface(&route.dev) {
        bail!("{address} must be directly reachable over Bluetooth PAN");
    }
    // The kernel identifies BNEP devices independently of their name.
    if is_pan_device(Path::new("/sys/class/net"), &route.dev).await? {
        return Ok(route.dev.clone());
    }
    bail!(
        "The route to {address} uses {}, which is not a Bluetooth PAN",
        route.dev
    );
}

pub async fn active_interface(endpoint: SocketAddr) -> Option<String> {
    tokio::time::timeout(Duration::from_millis(750), pan_interface(endpoint))
        .await
        .ok()?
        .ok()
}

pub async fn link_is_up(interface: &str) -> bool {
    let net = Path::new("/sys/class/net");
    // ADB can keep reporting an established TCP transport after the
    // underlying Bluetooth link has lost carrier or disappeared.
    tokio::fs::read_to_string(net.join(interface).join("carrier"))
        .await
        .is_ok_and(|carrier| carrier.trim() == "1")
        && is_pan_device(net, interface).await.unwrap_or(false)
}

pub async fn connect(endpoint: SocketAddr) -> Result<()> {
    let interface = pan_interface(endpoint).await?;
    let address = endpoint.to_string();
    let mut status = command("adb", &["connect", &address]).await?;
    let probe = ["-s", &address, "shell", "getprop", "ro.serialno"];
    let mut reply = command("adb", &probe).await;
    if reply.is_err() && status.trim_start().starts_with("already connected to ") {
        // ADB may retain a dead socket after PAN disconnects. Refresh only
        // this endpoint, and only if its route still uses Bluetooth.
        ensure!(pan_interface(endpoint).await? == interface, "Bluetooth PAN route changed");
        command("adb", &["disconnect", &address]).await?;
        status = command("adb", &["connect", &address]).await?;
        reply = command("adb", &probe).await;
    }
    let serial = reply.with_context(|| format!("ADB tablet at {address} did not respond: {}", status.trim()))?;
    ensure!(!serial.trim().is_empty(), "ADB did not return the hardware serial for {address}");
    ensure!(pan_interface(endpoint).await? == interface, "Bluetooth PAN route changed");
    println!("ADB tablet {address} is connected over Bluetooth PAN ({interface}).");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{create_dir, create_dir_all, write};

    #[tokio::test]
    async fn recognizes_renamed_pan_ports_and_bluetooth_only_bridges() {
        let dir = tempfile::tempdir().unwrap();
        let net = dir.path();
        let pan = "enp0s20f0u10";
        create_dir(net.join(pan)).unwrap();
        write(net.join(pan).join("uevent"), "DEVTYPE=bluetooth\n").unwrap();
        create_dir_all(net.join("bridge/brif")).unwrap();
        assert!(is_pan_device(net, pan).await.unwrap());
        assert!(!is_pan_device(net, "bridge").await.unwrap());
        write(net.join("bridge/brif").join(pan), "").unwrap();
        assert!(is_pan_device(net, "bridge").await.unwrap());
        write(net.join("bridge/brif/ethernet"), "").unwrap();
        assert!(!is_pan_device(net, "bridge").await.unwrap());
    }
}
