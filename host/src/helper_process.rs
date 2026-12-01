use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;
use std::time::Duration;
use tokio::io::unix::AsyncFd;
use tokio::io::Interest;
use tokio::process::Child;

/// Tokio may still be reaping dropped audio or camera children. Do not lose
/// their wait owners in exec. The named EVDI children are transferred instead.
pub(crate) async fn drain_other_children(retained: &[u32]) -> io::Result<()> {
    let task_dir = "/proc/self/task";
    let last = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let mut other = BTreeSet::new();
        for task in std::fs::read_dir(task_dir)? {
            let path = task?.path().join("children");
            let children = match std::fs::read_to_string(path) {
                Ok(children) => children,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            for pid in children.split_ascii_whitespace() {
                let pid: u32 = pid.parse().map_err(|_| invalid_stat())?;
                if !retained.contains(&pid) {
                    other.insert(pid);
                }
            }
        }
        if other.is_empty() {
            return Ok(());
        }
        if tokio::time::Instant::now() >= last {
            return Err(io::Error::other(format!("Background child processes are still active: {other:?}")));
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct HelperIdentity {
    pub pid: u32,
    pub start_ticks: u64,
}

impl HelperIdentity {
    pub(crate) fn for_parent(pid: u32, parent_pid: u32) -> io::Result<Self> {
        let stat = std::fs::read(format!("/proc/{pid}/stat"))?;
        // The parenthesized process name can itself contain spaces and ')'.
        let end = stat
            .iter()
            .rposition(|&byte| byte == b')')
            .ok_or_else(invalid_stat)?;
        let fields = std::str::from_utf8(&stat[end + 1..]).map_err(|_| invalid_stat())?;
        let mut fields = fields.split_ascii_whitespace();
        let state = fields.next().ok_or_else(invalid_stat)?;
        let parent = fields
            .next()
            .and_then(|field| field.parse::<u32>().ok())
            .ok_or_else(invalid_stat)?;
        if matches!(state, "Z" | "X" | "x") || parent != parent_pid {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "helper is not a live child of the expected parent",
            ));
        }
        // Fields 5 through 21 precede the start time in field 22.
        let start_ticks = fields
            .nth(17)
            .and_then(|field| field.parse().ok())
            .ok_or_else(invalid_stat)?;
        Ok(Self { pid, start_ticks })
    }
}

enum WaitOwner {
    Spawned(Child),
    Adopted(AdoptedChild),
}

struct AdoptedChild {
    pidfd: Option<AsyncFd<OwnedFd>>,
    reap_on_drop: bool,
}

impl AdoptedChild {
    fn pidfd(&self) -> &AsyncFd<OwnedFd> {
        self.pidfd
            .as_ref()
            .expect("adopted pidfd is owned until drop")
    }
}

impl Drop for AdoptedChild {
    fn drop(&mut self) {
        if !self.reap_on_drop {
            return;
        }
        let pidfd = self.pidfd.take().expect("adopted pidfd is owned until drop");
        // Even a cancelled graceful stop owns cleanup once it has signalled
        // the child. Keep an uncommitted adoption entirely passive.
        let _ = pidfd_send_signal(pidfd.get_ref(), libc::SIGKILL);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = wait_for_pidfd_exit(&pidfd).await;
            });
        } else {
            let _ = wait_for_exit(pidfd.get_ref(), 0);
        }
    }
}

/// Process ownership stays separate from the capture manager's control pipes.
pub(crate) struct HelperProcess {
    pid: u32,
    owner: WaitOwner,
    exit_status: Option<ExitStatus>,
}

impl HelperProcess {
    /// The caller retains the control and event pipes before passing the child.
    pub(crate) fn from_spawned(child: Child) -> io::Result<Self> {
        let pid = child
            .id()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "helper already reaped"))?;
        Ok(Self {
            pid,
            owner: WaitOwner::Spawned(child),
            exit_status: None,
        })
    }

    /// The new executable must keep the original parent PID, and no other
    /// code may reap this child. Dropping this handle leaves an adopted child
    /// running so a failed handover can return custody to the previous image.
    pub(crate) fn adopt(identity: HelperIdentity) -> io::Result<Self> {
        let pidfd = open_pidfd(identity.pid)?;
        if HelperIdentity::for_parent(identity.pid, std::process::id())? != identity
            || wait_for_exit(&pidfd, libc::WNOWAIT)?.is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "helper identity is no longer live",
            ));
        }
        // Confirm this sandbox permits the signal operation before taking custody.
        pidfd_send_signal(&pidfd, 0)?;
        Ok(Self {
            pid: identity.pid,
            owner: WaitOwner::Adopted(AdoptedChild {
                pidfd: Some(AsyncFd::with_interest(pidfd, Interest::READABLE)?),
                reap_on_drop: false,
            }),
            exit_status: None,
        })
    }

    pub(crate) fn id(&self) -> Option<u32> {
        self.exit_status.is_none().then_some(self.pid)
    }

    pub(crate) fn identity(&self) -> io::Result<HelperIdentity> {
        let pid = self
            .id()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "helper already reaped"))?;
        let identity = HelperIdentity::for_parent(pid, std::process::id())?;
        if let WaitOwner::Adopted(child) = &self.owner {
            if wait_for_exit(child.pidfd().get_ref(), libc::WNOWAIT)?.is_some() {
                return Err(io::Error::new(io::ErrorKind::NotFound, "helper has exited"));
            }
        }
        Ok(identity)
    }

    pub(crate) fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        if self.exit_status.is_none() {
            self.exit_status = match &mut self.owner {
                WaitOwner::Spawned(child) => child.try_wait()?,
                WaitOwner::Adopted(child) => {
                    let status = wait_for_exit(child.pidfd().get_ref(), 0)?;
                    if status.is_some() {
                        child.reap_on_drop = false;
                    }
                    status
                }
            };
        }
        Ok(self.exit_status)
    }

    pub(crate) fn start_kill(&mut self) -> io::Result<()> {
        self.send_signal(libc::SIGKILL)
    }

    pub(crate) async fn wait(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.try_wait()? {
            return Ok(status);
        }
        let status = match &mut self.owner {
            WaitOwner::Spawned(child) => child.wait().await?,
            WaitOwner::Adopted(child) => {
                let status = wait_for_pidfd_exit(child.pidfd()).await?;
                child.reap_on_drop = false;
                status
            }
        };
        self.exit_status = Some(status);
        Ok(status)
    }

    pub(crate) async fn terminate(&mut self) -> io::Result<ExitStatus> {
        if let Some(status) = self.try_wait()? {
            return Ok(status);
        }
        self.send_signal(libc::SIGTERM)?;
        match tokio::time::timeout(Duration::from_millis(1500), self.wait()).await {
            Ok(status) => status,
            Err(_) => {
                self.start_kill()?;
                tokio::time::timeout(Duration::from_millis(500), self.wait())
                    .await
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::TimedOut, "could not reap killed helper")
                    })?
            }
        }
    }

    fn send_signal(&mut self, signal: libc::c_int) -> io::Result<()> {
        if self.exit_status.is_some() {
            return Ok(());
        }
        match &mut self.owner {
            WaitOwner::Adopted(child) => {
                pidfd_send_signal(child.pidfd().get_ref(), signal)?;
                child.reap_on_drop = true;
                Ok(())
            }
            WaitOwner::Spawned(child) => {
                if signal == libc::SIGKILL {
                    return child.start_kill();
                }
                // With an owned Tokio Child, only this handle can reap it.
                // Checking it first therefore keeps the numeric PID safe here.
                if let Some(status) = child.try_wait()? {
                    self.exit_status = Some(status);
                    return Ok(());
                }
                let result = unsafe { libc::kill(self.pid as libc::pid_t, signal) };
                signal_result(result as libc::c_long)
            }
        }
    }
}

fn open_pidfd(pid: u32) -> io::Result<OwnedFd> {
    let pid = libc::pid_t::try_from(pid)
        .ok()
        .filter(|&pid| pid != 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid helper PID"))?;
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0u32) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd as libc::c_int) })
}

fn pidfd_send_signal(pidfd: &OwnedFd, signal: libc::c_int) -> io::Result<()> {
    // The pidfd continues to identify this process even after PID reuse.
    let result = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            pidfd.as_raw_fd(),
            signal,
            std::ptr::null::<libc::siginfo_t>(),
            0u32,
        )
    };
    signal_result(result)
}

fn signal_result(result: libc::c_long) -> io::Result<()> {
    if result == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ESRCH) {
        return Ok(());
    }
    Err(error)
}

async fn wait_for_pidfd_exit(pidfd: &AsyncFd<OwnedFd>) -> io::Result<ExitStatus> {
    loop {
        let mut ready = pidfd.readable().await?;
        if let Some(status) = wait_for_exit(pidfd.get_ref(), 0)? {
            return Ok(status);
        }
        ready.clear_ready();
    }
}

fn invalid_stat() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid helper process stat")
}

fn wait_for_exit(pidfd: &OwnedFd, extra_flags: libc::c_int) -> io::Result<Option<ExitStatus>> {
    // WNOHANG keeps synchronous status probes safe even before readiness.
    let mut info = unsafe { std::mem::zeroed::<libc::siginfo_t>() };
    loop {
        let result = unsafe {
            libc::waitid(
                libc::P_PIDFD,
                pidfd.as_raw_fd() as libc::id_t,
                &mut info,
                libc::WEXITED | libc::WNOHANG | extra_flags,
            )
        };
        if result == 0 {
            break;
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
    if unsafe { info.si_pid() } == 0 {
        return Ok(None);
    }
    let status = unsafe { info.si_status() };
    let raw = match info.si_code {
        libc::CLD_EXITED => status << 8,
        libc::CLD_KILLED => status,
        libc::CLD_DUMPED => status | 0x80,
        _ => return Err(io::Error::other("unexpected helper exit status")),
    };
    Ok(Some(ExitStatus::from_raw(raw)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::process::{Command, Stdio};

    #[tokio::test]
    async fn spawned_helper_stops_and_reaps_with_sigterm() -> io::Result<()> {
        let child = tokio::process::Command::new("sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()?;
        let mut helper = HelperProcess::from_spawned(child)?;
        let identity = helper.identity()?;
        assert_eq!(helper.id(), Some(identity.pid));
        assert_eq!(helper.try_wait()?, None);
        let status = helper.terminate().await?;
        assert_eq!(status.signal(), Some(libc::SIGTERM));
        assert_eq!(helper.id(), None);
        assert!(helper.identity().is_err());
        assert_eq!(helper.try_wait()?, Some(status));
        assert_reaped(identity.pid);
        Ok(())
    }

    #[tokio::test]
    async fn adoption_rejects_mismatches_and_preserves_a_child_on_abort() -> io::Result<()> {
        assert!(HelperProcess::adopt(HelperIdentity { pid: 0, start_ticks: 0 }).is_err());
        assert!(HelperProcess::adopt(HelperIdentity {
            pid: std::process::id(),
            start_ticks: 0,
        })
        .is_err());

        let mut child = Command::new("/bin/sh")
            .args(["-c", "read answer || exit 1; exit 23"])
            .stdin(Stdio::piped())
            .spawn()?;
        let identity = HelperIdentity::for_parent(child.id(), std::process::id())?;
        let mut pipe = child.stdin.take().unwrap();
        // Dismantle the fixture owner without starting Tokio's orphan reaper.
        drop(child);

        assert!(HelperProcess::adopt(HelperIdentity {
            start_ticks: identity.start_ticks + 1,
            ..identity
        })
        .is_err());
        let mut receiver = HelperProcess::adopt(identity)?;
        assert_eq!(receiver.identity()?, identity);
        assert_eq!(receiver.try_wait()?, None);
        drop(receiver);

        let mut adopted = HelperProcess::adopt(identity)?;
        pipe.write_all(b"continue\n")?;
        let status = tokio::time::timeout(Duration::from_secs(2), adopted.wait()).await??;
        assert_eq!(status.code(), Some(23));
        assert_eq!(adopted.try_wait()?, Some(status));
        assert!(HelperProcess::adopt(identity).is_err());
        assert_reaped(identity.pid);
        Ok(())
    }

    #[tokio::test]
    async fn adopted_helper_that_ignores_term_is_killed_and_reaped() -> io::Result<()> {
        let mut helper = term_ignoring_helper()?;
        let identity = helper.identity()?;
        let status = helper.terminate().await?;
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        assert_eq!(helper.wait().await?, status);
        assert_reaped(identity.pid);
        Ok(())
    }

    #[tokio::test]
    async fn adopted_helper_is_reaped_if_dropped_during_stop() -> io::Result<()> {
        for cancel_terminate in [false, true] {
            let mut helper = term_ignoring_helper()?;
            let monitor = open_pidfd(helper.identity()?.pid)?;
            if cancel_terminate {
                let stopped =
                    tokio::time::timeout(Duration::from_millis(20), helper.terminate()).await;
                assert!(stopped.is_err());
            } else {
                helper.start_kill()?;
            }
            drop(helper);

            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    match wait_for_exit(&monitor, libc::WNOWAIT) {
                        Err(error) if error.raw_os_error() == Some(libc::ECHILD) => break Ok(()),
                        Err(error) => break Err(error),
                        Ok(_) => tokio::time::sleep(Duration::from_millis(5)).await,
                    }
                }
            })
            .await??;
        }
        Ok(())
    }

    fn term_ignoring_helper() -> io::Result<HelperProcess> {
        let mut child = Command::new("/bin/sh")
            .args(["-c", "trap '' TERM; printf ready; exec sleep 30"])
            .stdout(Stdio::piped())
            .spawn()?;
        let mut ready = [0u8; 5];
        child.stdout.take().unwrap().read_exact(&mut ready)?;
        assert_eq!(&ready, b"ready");
        let identity = HelperIdentity::for_parent(child.id(), std::process::id())?;
        drop(child);
        HelperProcess::adopt(identity)
    }

    fn assert_reaped(pid: u32) {
        let result = unsafe { libc::waitpid(pid as libc::pid_t, std::ptr::null_mut(), libc::WNOHANG) };
        assert_eq!(result, -1, "helper should no longer have a wait status");
        assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::ECHILD));
    }
}
