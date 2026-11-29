use std::process::Command;

#[test]
fn stale_pid_does_not_stop_an_unrelated_process() {
    let home = std::env::temp_dir().join(format!("uscreen-stop-test-{}", std::process::id()));
    let state = home.join(".local/share/uscreen");
    std::fs::create_dir_all(&state).unwrap();
    let mut unrelated = Command::new("sleep").arg("30").spawn().unwrap();
    std::fs::write(state.join("uscreen.pid"), unrelated.id().to_string()).unwrap();

    let status = Command::new(env!("CARGO_BIN_EXE_uscreen"))
        .arg("status").env("HOME", &home).output().unwrap();
    let stop = Command::new(env!("CARGO_BIN_EXE_uscreen"))
        .arg("stop").env("HOME", &home).output().unwrap();
    let still_running = unrelated.try_wait().unwrap().is_none();
    let _ = unrelated.kill();
    unrelated.wait().unwrap();
    std::fs::remove_dir_all(home).unwrap();

    assert!(status.status.success());
    assert_eq!(String::from_utf8_lossy(&status.stdout).trim(), "uscreen is not running");
    assert!(stop.status.success(), "{}", String::from_utf8_lossy(&stop.stderr));
    assert!(still_running, "stop signaled the unrelated process from the stale PID file");
}
