use std::os::unix::{ffi::OsStrExt, fs::MetadataExt};
use std::path::PathBuf;

pub fn uscreen_proc(pid: u32) -> Option<PathBuf> {
    if pid == 0 {
        return None;
    }
    let base = PathBuf::from(format!("/proc/{pid}"));
    if std::fs::metadata(&base).ok()?.uid() != std::fs::metadata("/proc/self").ok()?.uid() {
        return None;
    }
    let exe = std::fs::read_link(base.join("exe")).ok()?;
    // The package may have been updated while the daemon was still running.
    matches!(exe.file_name()?.as_bytes(), b"uscreen" | b"uscreen (deleted)").then_some(base)
}
