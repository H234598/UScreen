use std::{fs, os::unix::fs::PermissionsExt, process::Command};

#[test]
fn bluetooth_connect_checks_the_route_before_invoking_adb() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = |name: &str, script: &str| {
        let path = dir.path().join(name);
        fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    };
    fixture("ip", r#"test "$*" = "-4 -j route get 192.0.2.2" && printf '%s\n' "$ROUTE""#);
    fixture("adb", ": > connected");

    for route in [
        r#"[{"dev":"lo"}]"#,
        r#"[{"dev":"lo","gateway":"192.0.2.1"}]"#,
    ] {
        let result = Command::new(env!("CARGO_BIN_EXE_uscreen"))
            .args(["bluetooth", "192.0.2.2:4242"])
            .current_dir(dir.path())
            .env("PATH", dir.path())
            .env("ROUTE", route)
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("Bluetooth PAN"));
        assert!(!dir.path().join("connected").exists());
    }
}
