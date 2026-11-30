use std::{fs, os::unix::fs::PermissionsExt, process::Command};

#[test]
fn bluetooth_connect_checks_the_route_before_invoking_adb() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = |name: &str, script: &str| {
        let path = dir.path().join(name);
        fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    };
    fixture("ip", r#"
        case "$*" in
            "-4 -j route get 192.0.2.2 ipproto tcp dport 4242")
                printf '%s\n' '[{"dev":"lo"}]' ;;
            "-4 -j route get 192.0.2.2 ipproto tcp dport 4243")
                printf '%s\n' '[{"dev":"lo","gateway":"192.0.2.1"}]' ;;
            "-6 -j route get 2001:db8::2 ipproto tcp dport 4242")
                printf '%s\n' '[{"dev":"lo"}]' ;;
            *) exit 1 ;;
        esac
    "#);
    fixture("adb", ": > connected");

    for (endpoint, message) in [
        ("192.0.2.2:4242", "uses lo, which is not a Bluetooth PAN"),
        ("192.0.2.2:4243", "must be directly reachable over Bluetooth PAN"),
        ("[2001:db8::2]:4242", "uses lo, which is not a Bluetooth PAN"),
    ] {
        let result = Command::new(env!("CARGO_BIN_EXE_uscreen"))
            .args(["bluetooth", endpoint])
            .current_dir(dir.path())
            .env("PATH", dir.path())
            .output()
            .unwrap();
        assert!(!result.status.success());
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains(message), "{endpoint}: {error}");
        assert!(!dir.path().join("connected").exists());
    }
}
