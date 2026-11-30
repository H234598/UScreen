//! Use an existing Bluetooth PAN for Android's TCP debugging transport.

use anyhow::{bail, Context, Result};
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

async fn bnep(name: &str) -> Result<bool> {
    if !valid_interface(name) {
        bail!("Invalid network interface name");
    }
    let info = command("ethtool", &["-i", name]).await?;
    Ok(info.lines().any(|line| line.trim() == "driver: bnep"))
}

async fn pan_interface(endpoint: SocketAddr) -> Result<String> {
    if endpoint.port() == 0 || endpoint.ip().is_unspecified() || endpoint.ip().is_loopback() {
        bail!("Use the tablet's Bluetooth PAN address and its ADB connection port");
    }
    if matches!(endpoint, SocketAddr::V6(address) if address.scope_id() != 0) {
        bail!("Use an IPv4 or unscoped IPv6 address for the tablet's Bluetooth PAN");
    }
    let address = endpoint.ip().to_string();
    let family = if endpoint.is_ipv4() { "-4" } else { "-6" };
    let data = command("ip", &[family, "-j", "route", "get", &address]).await?;
    let routes: Vec<Route> = serde_json::from_str(&data).context("read Linux route lookup")?;
    let [route] = routes.as_slice() else {
        bail!("No unique route to {address}");
    };
    if route.gateway.is_some() || !valid_interface(&route.dev) {
        bail!("{address} must be directly reachable over Bluetooth PAN");
    }
    if bnep(&route.dev).await? {
        return Ok(route.dev.clone());
    }

    // BlueZ's NAP server puts BNEP links in a bridge. Only accept a
    // bridge with a live BNEP port and no non-Bluetooth forwarding ports.
    let ports = Path::new("/sys/class/net").join(&route.dev).join("brif");
    if let Ok(mut ports) = tokio::fs::read_dir(ports).await {
        let mut has_port = false;
        while let Some(port) = ports.next_entry().await? {
            let name = port.file_name();
            let name = name.to_str().context("Invalid Bluetooth bridge port name")?;
            if !bnep(name).await? {
                bail!(
                    "Interface {} also has non-Bluetooth forwarding ports",
                    route.dev
                );
            }
            has_port = true;
        }
        if has_port {
            return Ok(route.dev.clone());
        }
    }
    bail!(
        "The route to {address} uses {}, which is not a Bluetooth PAN",
        route.dev
    );
}

pub async fn is_pan(endpoint: SocketAddr) -> bool {
    matches!(
        tokio::time::timeout(Duration::from_millis(750), pan_interface(endpoint)).await,
        Ok(Ok(_))
    )
}

pub async fn connect(endpoint: SocketAddr) -> Result<()> {
    let interface = pan_interface(endpoint).await?;
    let address = endpoint.to_string();
    let status = command("adb", &["connect", &address]).await?;
    let state = command("adb", &["-s", &address, "get-state"])
        .await
        .with_context(|| {
            format!(
                "ADB did not connect an authorized tablet at {address}: {}",
                status.trim()
            )
        })?;
    if state.trim() != "device" {
        bail!("ADB did not authorize the tablet at {address}: {}", status.trim());
    }
    println!("ADB tablet {address} is connected over Bluetooth PAN ({interface}).");
    Ok(())
}
