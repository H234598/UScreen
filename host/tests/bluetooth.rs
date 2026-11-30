use std::{fs, os::unix::fs::PermissionsExt, process::Command};

#[test]
fn bluetooth_connect_requires_a_direct_pan_route_and_an_authorized_tablet() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = |name: &str, script: &str| {
        let path = dir.path().join(name);
        fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    };
    fixture("ip", r#"test "$*" = "-4 -j route get 192.0.2.2" && printf '%s\n' "$ROUTE""#);
    fixture("ethtool", r#"test "$*" = "-i bnep123" && printf 'driver: %s\n' "$DRIVER""#);
    fixture("adb", r#"
case "$*" in
    'connect 192.0.2.2:4242') : > connected ;;
    '-s 192.0.2.2:4242 get-state') printf '%s\n' "$STATE" ;;
    *) exit 1 ;;
esac"#);

    let connect = |route: &str, driver: &str, state: &str| {
        Command::new(env!("CARGO_BIN_EXE_uscreen"))
            .args(["bluetooth", "192.0.2.2:4242"])
            .current_dir(dir.path())
            .env("PATH", dir.path())
            .env("ROUTE", route)
            .env("DRIVER", driver)
            .env("STATE", state)
            .output()
            .unwrap()
    };

    let direct = r#"[{"dev":"bnep123"}]"#;
    let routed = r#"[{"dev":"bnep123","gateway":"192.0.2.1"}]"#;
    let connected = dir.path().join("connected");
    for (route, driver) in [(routed, "bnep"), (direct, "e1000e")] {
        let result = connect(route, driver, "device");
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("Bluetooth PAN"));
        assert!(!connected.exists(), "ADB ran before checking the Bluetooth route");
    }
    assert!(!connect(direct, "bnep", "unauthorized").status.success());
    let result = connect(direct, "bnep", "device");
    assert!(result.status.success(), "{:?}", result);
    assert!(String::from_utf8_lossy(&result.stdout).contains("Bluetooth PAN (bnep123)"));
}
