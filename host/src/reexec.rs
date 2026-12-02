use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::convert::Infallible;
use std::ffi::{CString, OsString};
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::thread;

pub(crate) const FD_ARGUMENT_PREFIX: &str = "--reexec-fd=";
pub(crate) const VERSION_ARGUMENT: &str = "--handover-version";
const VERSION: u32 = 1;
const MAX_ENVELOPE_BYTES: usize = 1024 * 1024;
const MAX_DESCRIPTORS: usize = 256;
const REQUIRED_SEALS: libc::c_int =
    libc::F_SEAL_SEAL | libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_WRITE;

/// An executable pinned by its open file description, independent of path replacement.
pub(crate) struct Executable(File);

impl Executable {
    pub(crate) fn pin(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)?;
        Self::checked(file)
    }

    pub(crate) fn current() -> io::Result<Self> {
        Self::pin("/proc/self/exe")
    }

    pub(crate) async fn check_protocol(&self) -> anyhow::Result<()> {
        use anyhow::{ensure, Context};
        use tokio::io::AsyncReadExt;
        // Check the pinned image itself. The installation path may be
        // replaced again between the probe and the handover.
        let path = format!("/proc/self/fd/{}", self.0.as_raw_fd());
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            let mut probe = tokio::process::Command::new(path)
                .arg(VERSION_ARGUMENT)
                .stdin(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .stdout(std::process::Stdio::piped())
                .kill_on_drop(true).spawn()?;
            let mut reply = Vec::new();
            probe.stdout.take().context("Read the candidate's handover version")?
                .take(128).read_to_end(&mut reply).await?;
            ensure!(probe.wait().await?.success() && reply == protocol_banner().as_bytes(),
                "The installed image does not accept this host handover protocol");
            Ok(())
        }).await.context("Timed out checking the installed host handover protocol")?
    }

    fn checked(file: File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
            return Err(invalid("reexec image is not an executable regular file"));
        }
        let mut magic = [0; 4];
        file.read_exact_at(&mut magic, 0)?;
        if magic != *b"\x7fELF" {
            return Err(invalid("reexec image is not ELF"));
        }
        Ok(Self(file))
    }
}

pub(crate) fn protocol_banner() -> String {
    format!("uscreen-handover {VERSION}\n")
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
enum Stage {
    Candidate,
    Rollback,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Envelope<T> {
    version: u32,
    source_pid: u32,
    source_parent_pid: libc::pid_t,
    stage: Stage,
    descriptors: Vec<Descriptor>,
    rollback: Option<Descriptor>,
    payload: T,
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Descriptor {
    fd: RawFd,
    device: libc::dev_t,
    inode: libc::ino_t,
    mode: libc::mode_t,
    open_mode: libc::c_int,
}

impl Descriptor {
    fn read(fd: RawFd) -> io::Result<Self> {
        let mut stat: libc::stat = unsafe { std::mem::zeroed() };
        call(unsafe { libc::fstat(fd, &mut stat) })?;
        let flags = call(unsafe { libc::fcntl(fd, libc::F_GETFL) })?;
        Ok(Self {
            fd,
            device: stat.st_dev,
            inode: stat.st_ino,
            mode: stat.st_mode & libc::S_IFMT,
            open_mode: flags & libc::O_ACCMODE,
        })
    }

    fn validate_inherited(&self) -> io::Result<()> {
        if inherited_flags(self.fd)? & libc::FD_CLOEXEC != 0 || Self::read(self.fd)? != *self {
            return Err(invalid("inherited descriptor does not match the envelope"));
        }
        Ok(())
    }
}

/// Received descriptors retain their order from the original capture snapshot.
/// Borrow or clone them during startup, then take ownership via 'into_parts'.
pub(crate) struct Inherited<T> {
    payload: T,
    descriptors: Vec<OwnedFd>,
    stage: Stage,
    rollback: Option<Executable>,
}

impl<T> Inherited<T> {
    pub(crate) fn payload(&self) -> &T {
        &self.payload
    }

    pub(crate) fn fds(&self) -> &[OwnedFd] {
        &self.descriptors
    }

    pub(crate) fn is_rollback(&self) -> bool {
        self.stage == Stage::Rollback
    }

    pub(crate) fn can_rollback(&self) -> bool {
        self.rollback.is_some()
    }

    #[cfg(test)]
    pub(crate) fn into_parts(self) -> (T, Vec<OwnedFd>) {
        (self.payload, self.descriptors)
    }
}

impl<T: Serialize> Inherited<T> {
    /// Attempt the pinned previous image once, even if its exec returns an error.
    pub(crate) fn rollback(&mut self, argv: &[OsString]) -> io::Result<Infallible> {
        let image = self
            .rollback
            .take()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "reexec rollback unavailable"))?;
        let fds: Vec<_> = self.descriptors.iter().map(AsFd::as_fd).collect();
        exec_stage(&image, None, Stage::Rollback, &self.payload, &fds, argv, None)
    }
}

/// Take the handover envelope before starting code that can use these raw FDs.
///
/// # Safety
/// The envelope and its recorded descriptors must be owned exclusively by this
/// startup, obtained from the reexec argument with no existing Rust FD owners.
/// Startup must fail if validation fails. A malformed record cannot confer
/// ownership of the unrelated descriptor numbers it names.
pub(crate) unsafe fn receive<T: DeserializeOwned>(fd: RawFd) -> io::Result<Inherited<T>> {
    let flags = inherited_flags(fd)?;
    let seals = call(unsafe { libc::fcntl(fd, libc::F_GET_SEALS) })?;
    if flags & libc::FD_CLOEXEC != 0 || seals & REQUIRED_SEALS != REQUIRED_SEALS {
        return Err(invalid("reexec envelope must be inherited and fully sealed"));
    }

    let file = File::from(unsafe { OwnedFd::from_raw_fd(fd) });
    set_cloexec(file.as_raw_fd(), true)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_ENVELOPE_BYTES as u64 {
        return Err(invalid("invalid reexec envelope size"));
    }
    let mut bytes = vec![0; metadata.len() as usize];
    file.read_exact_at(&mut bytes, 0)?;
    // A serde type error can include the rejected value. The payload may
    // contain credentials, so callers should only receive a fixed message.
    let envelope: Envelope<T> = serde_json::from_slice(&bytes)
        .map_err(|_| invalid("cannot decode reexec envelope"))?;
    if envelope.version != VERSION {
        return Err(invalid("unsupported reexec envelope version"));
    }
    if envelope.source_pid != std::process::id()
        || envelope.source_parent_pid != unsafe { libc::getppid() }
    {
        return Err(invalid("reexec did not keep its source process and parent"));
    }
    if envelope.descriptors.len() > MAX_DESCRIPTORS
        || (envelope.stage == Stage::Candidate) != envelope.rollback.is_some()
    {
        return Err(invalid("invalid reexec descriptor or rollback count"));
    }

    let mut seen = HashSet::from([fd]);
    for record in envelope.descriptors.iter().chain(envelope.rollback.iter()) {
        if !seen.insert(record.fd) {
            return Err(invalid("duplicate reexec descriptor"));
        }
        record.validate_inherited()?;
    }

    // Only claim the complete, validated descriptor list. Any later error
    // drops all these owned descriptors, including the rollback image.
    let descriptors: Vec<_> = envelope
        .descriptors
        .iter()
        .map(|record| unsafe { OwnedFd::from_raw_fd(record.fd) })
        .collect();
    let rollback = envelope
        .rollback
        .map(|record| unsafe { OwnedFd::from_raw_fd(record.fd) });
    for descriptor in descriptors.iter().chain(rollback.iter()) {
        set_cloexec(descriptor.as_raw_fd(), true)?;
    }
    let rollback = rollback.map(|fd| Executable::checked(fd.into())).transpose()?;
    Ok(Inherited {
        payload: envelope.payload,
        descriptors,
        stage: envelope.stage,
        rollback,
    })
}

/// Execute a new image under the same PID and retain the pinned old image for
/// one rollback. The caller passes a clean argv including argv[0].
pub(crate) fn exec<T: Serialize>(
    candidate: &Executable,
    rollback: &Executable,
    payload: &T,
    fds: &[BorrowedFd<'_>],
    argv: &[OsString],
    adb_libusb: Option<bool>,
) -> io::Result<Infallible> {
    exec_stage(candidate, Some(rollback), Stage::Candidate, payload, fds, argv, adb_libusb)
}

fn exec_stage<T: Serialize>(
    target: &Executable,
    rollback: Option<&Executable>,
    stage: Stage,
    payload: &T,
    fds: &[BorrowedFd<'_>],
    argv: &[OsString],
    adb_libusb: Option<bool>,
) -> io::Result<Infallible> {
    if fds.len() > MAX_DESCRIPTORS {
        return Err(invalid("too many reexec descriptors"));
    }

    // These RAII owners stay in the shared table owned by the calling thread.
    // The worker borrows only their numbers in its private table.
    let duplicates = fds
        .iter()
        .copied()
        .map(duplicate)
        .collect::<io::Result<Vec<_>>>()?;
    let rollback = rollback
        .map(|image| duplicate(image.0.as_fd()))
        .transpose()?;
    let envelope = sealed_envelope(&Envelope {
        version: VERSION,
        source_pid: std::process::id(),
        source_parent_pid: unsafe { libc::getppid() },
        stage,
        descriptors: duplicates
            .iter()
            .map(|fd| Descriptor::read(fd.as_raw_fd()))
            .collect::<io::Result<_>>()?,
        rollback: rollback
            .as_ref()
            .map(|fd| Descriptor::read(fd.as_raw_fd()))
            .transpose()?,
        payload,
    })?;
    let argv = reexec_argv(argv, envelope.as_raw_fd())?;
    let env = exec_environment(std::env::vars_os(), adb_libusb)?;

    in_private_fd_table(|| {
        let argv = c_pointers(&argv);
        let env = c_pointers(&env);
        for fd in duplicates
            .iter()
            .chain(rollback.iter())
            .map(AsRawFd::as_raw_fd)
            .chain(std::iter::once(envelope.as_raw_fd()))
        {
            set_cloexec(fd, false)?;
        }
        // A non-leader exec replaces the thread group but retains its PID.
        unsafe {
            libc::syscall(
                libc::SYS_execveat,
                target.0.as_raw_fd(),
                c"".as_ptr(),
                argv.as_ptr(),
                env.as_ptr(),
                libc::AT_EMPTY_PATH,
            );
        }
        Err(io::Error::last_os_error())
    })
}

fn exec_environment(
    entries: impl Iterator<Item = (OsString, OsString)>,
    adb_libusb: Option<bool>,
) -> io::Result<Vec<CString>> {
    let override_entry = adb_libusb.map(|enabled| {
        (OsString::from("ADB_LIBUSB"), OsString::from(if enabled { "1" } else { "0" }))
    });
    entries
        .filter(|(key, _)| adb_libusb.is_none() || key.as_os_str() != "ADB_LIBUSB")
        .chain(override_entry)
        .map(|(mut key, value)| {
            key.push("=");
            key.push(value);
            CString::new(key.into_encoded_bytes()).map_err(invalid)
        })
        .collect()
}

fn in_private_fd_table<T: Send>(
    operation: impl FnOnce() -> io::Result<T> + Send,
) -> io::Result<T> {
    thread::scope(|scope| {
        thread::Builder::new()
            .name("uscreen-reexec".to_owned())
            .spawn_scoped(scope, move || {
                // Both flags are required. Unsharing alone would keep other
                // inheritable FDs and CLOEXEC alone would touch the shared table.
                let result = unsafe {
                    libc::syscall(
                        libc::SYS_close_range,
                        3u32,
                        u32::MAX,
                        libc::CLOSE_RANGE_UNSHARE | libc::CLOSE_RANGE_CLOEXEC,
                    )
                };
                if result < 0 {
                    let error = io::Error::last_os_error();
                    if matches!(error.raw_os_error(), Some(libc::ENOSYS | libc::EINVAL)) {
                        return Err(io::Error::new(
                            io::ErrorKind::Unsupported,
                            "reexec needs close_range with UNSHARE and CLOEXEC",
                        ));
                    }
                    return Err(error);
                }
                operation()
            })?
            .join()
            .map_err(|_| io::Error::other("reexec worker panicked"))?
    })
}

fn sealed_envelope<T: Serialize>(record: &Envelope<T>) -> io::Result<OwnedFd> {
    let fd = call(unsafe {
        libc::memfd_create(
            c"uscreen-reexec".as_ptr(),
            libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
        )
    })?;
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    // Should the caller have closed a standard descriptor, keep the
    // temporary memfd out of the three slots excluded from close_range.
    let fd = if fd.as_raw_fd() < 3 {
        duplicate(fd.as_fd())?
    } else {
        fd
    };
    let mut writer = SizeBoundWriter {
        file: File::from(fd),
        remaining: MAX_ENVELOPE_BYTES,
    };
    serde_json::to_writer(&mut writer, record)
        .map_err(|_| invalid("cannot encode bounded reexec envelope"))?;
    call(unsafe { libc::fcntl(writer.file.as_raw_fd(), libc::F_ADD_SEALS, REQUIRED_SEALS) })?;
    Ok(writer.file.into())
}

struct SizeBoundWriter {
    file: File,
    remaining: usize,
}

impl Write for SizeBoundWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(invalid("reexec envelope exceeds its byte limit"));
        }
        let count = self.file.write(bytes)?;
        self.remaining -= count;
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

fn reexec_argv(argv: &[OsString], envelope_fd: RawFd) -> io::Result<Vec<CString>> {
    if argv.first().is_none_or(|name| name.is_empty()) {
        return Err(invalid("missing reexec argv[0]"));
    }
    let mut args = Vec::with_capacity(argv.len() + 1);
    for arg in argv {
        let bytes = arg.as_os_str().as_bytes();
        if bytes.starts_with(FD_ARGUMENT_PREFIX.as_bytes()) || bytes == b"--reexec-fd" {
            return Err(invalid("argv already contains a reexec descriptor"));
        }
        args.push(CString::new(bytes).map_err(invalid)?);
    }
    args.push(CString::new(format!("{FD_ARGUMENT_PREFIX}{envelope_fd}")).map_err(invalid)?);
    Ok(args)
}

fn c_pointers(strings: &[CString]) -> Vec<*const libc::c_char> {
    strings
        .iter()
        .map(|value| value.as_ptr())
        .chain(std::iter::once(std::ptr::null()))
        .collect()
}

fn duplicate(fd: BorrowedFd<'_>) -> io::Result<OwnedFd> {
    let fd = call(unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 3) })?;
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn inherited_flags(fd: RawFd) -> io::Result<libc::c_int> {
    if fd < 3 {
        return Err(invalid("reexec descriptor overlaps standard I/O"));
    }
    call(unsafe { libc::fcntl(fd, libc::F_GETFD) })
}

fn set_cloexec(fd: RawFd, enabled: bool) -> io::Result<()> {
    let flags = inherited_flags(fd)?;
    let flags = if enabled {
        flags | libc::FD_CLOEXEC
    } else {
        flags & !libc::FD_CLOEXEC
    };
    call(unsafe { libc::fcntl(fd, libc::F_SETFD, flags) })?;
    Ok(())
}

fn call(result: libc::c_int) -> io::Result<libc::c_int> {
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(result)
}

fn invalid(message: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::IntoRawFd;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn exec_environment_only_overlays_the_requested_adb_usb_backend() -> io::Result<()> {
        let environment = |value: &str| [
            ("ADB_LIBUSB", value),
            ("ADB_LIBUSB_EXTRA", "other"),
            ("USCREEN_FIXTURE", "kept as-is"),
        ].into_iter().map(|(key, value)| (OsString::from(key), OsString::from(value)))
            .collect::<Vec<_>>().into_iter();
        let original = exec_environment(environment("1"), None)?;
        assert!(original.iter().map(CString::as_c_str)
            .eq([c"ADB_LIBUSB=1", c"ADB_LIBUSB_EXTRA=other", c"USCREEN_FIXTURE=kept as-is"]));

        let changed = exec_environment(environment("1"), Some(false))?;
        assert!(changed.iter().map(CString::as_c_str)
            .eq([c"ADB_LIBUSB_EXTRA=other", c"USCREEN_FIXTURE=kept as-is", c"ADB_LIBUSB=0"]));
        assert_eq!(exec_environment(environment("0"), Some(false))?, changed);
        assert!(exec_environment(environment("0"), Some(true))?.iter().map(CString::as_c_str)
            .eq([c"ADB_LIBUSB_EXTRA=other", c"USCREEN_FIXTURE=kept as-is", c"ADB_LIBUSB=1"]));
        Ok(())
    }

    #[test]
    fn isolated_fd_changes_do_not_reach_a_parallel_spawn() -> io::Result<()> {
        let null = File::open("/dev/null")?;
        let raw = call(unsafe { libc::fcntl(null.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 200) })?;
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        let (ready_tx, ready_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();

        thread::scope(|scope| {
            let worker = scope.spawn(move || {
                in_private_fd_table(move || {
                    set_cloexec(raw, false)?;
                    assert_eq!(inherited_flags(raw)? & libc::FD_CLOEXEC, 0);
                    ready_tx.send(()).unwrap();
                    done_rx.recv_timeout(Duration::from_secs(2)).unwrap();
                    Ok(())
                })
            });
            ready_rx.recv_timeout(Duration::from_secs(2)).unwrap();
            assert_ne!(inherited_flags(fd.as_raw_fd())? & libc::FD_CLOEXEC, 0);
            let result = std::process::Command::new("/bin/sh")
                .args(["-c", r#"test ! -e "/proc/self/fd/$1""#, "reexec-test"])
                .arg(raw.to_string())
                .status();
            done_tx.send(()).unwrap();
            worker.join().unwrap()?;
            assert!(result?.success());
            Ok(())
        })
    }

    fn envelope<T>(payload: T) -> Envelope<T> {
        Envelope {
            version: VERSION,
            source_pid: std::process::id(),
            source_parent_pid: unsafe { libc::getppid() },
            stage: Stage::Rollback,
            descriptors: Vec::new(),
            rollback: None,
            payload,
        }
    }

    #[test]
    fn envelope_is_sealed_bounded_and_bound_to_its_source() -> io::Result<()> {
        let data = envelope("capture state");
        let descriptor = sealed_envelope(&data)?;
        let seals = call(unsafe { libc::fcntl(descriptor.as_raw_fd(), libc::F_GET_SEALS) })?;
        assert_eq!(seals & REQUIRED_SEALS, REQUIRED_SEALS);
        let write_result = unsafe { libc::pwrite(descriptor.as_raw_fd(), c"x".as_ptr().cast(), 1, 0) };
        assert_eq!(write_result, -1);
        assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EPERM));
        assert!(sealed_envelope(&envelope("x".repeat(MAX_ENVELOPE_BYTES))).is_err());

        let mut data = data;
        data.source_pid = 0;
        let descriptor = sealed_envelope(&data)?.into_raw_fd();
        set_cloexec(descriptor, false)?;
        assert!(unsafe { receive::<String>(descriptor) }.is_err());

        let mut data = envelope("capture state");
        data.source_parent_pid = 0;
        let descriptor = sealed_envelope(&data)?.into_raw_fd();
        set_cloexec(descriptor, false)?;
        assert!(unsafe { receive::<String>(descriptor) }.is_err());

        let mut data = envelope("capture state");
        data.version += 1;
        let descriptor = sealed_envelope(&data)?.into_raw_fd();
        set_cloexec(descriptor, false)?;
        assert!(unsafe { receive::<String>(descriptor) }.is_err());

        let descriptor = sealed_envelope(&envelope("fixture-secret"))?.into_raw_fd();
        set_cloexec(descriptor, false)?;
        let error = unsafe { receive::<u32>(descriptor) }.err().unwrap();
        assert_eq!(error.to_string(), "cannot decode reexec envelope");
        Ok(())
    }

    #[test]
    fn duplicate_descriptor_numbers_do_not_confer_ownership() -> io::Result<()> {
        let file = duplicate(File::open("/dev/null")?.as_fd())?.into_raw_fd();
        set_cloexec(file, false)?;
        let mut data = envelope("capture state");
        data.descriptors = vec![Descriptor::read(file)?, Descriptor::read(file)?];
        let descriptor = sealed_envelope(&data)?.into_raw_fd();
        set_cloexec(descriptor, false)?;
        assert!(unsafe { receive::<String>(descriptor) }.is_err());
        // The rejected record did not close or modify the descriptor it named.
        assert_eq!(inherited_flags(file)? & libc::FD_CLOEXEC, 0);
        drop(unsafe { OwnedFd::from_raw_fd(file) });
        Ok(())
    }

    #[test]
    fn failed_rollback_consumes_the_pin() -> io::Result<()> {
        let scratch = tempfile::tempdir()?;
        let path = scratch.path().join("old-image");
        std::fs::copy("/proc/self/exe", &path)?;
        let image = Executable::pin(&path)?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))?;

        let mut state = Inherited {
            payload: vec![1, 2, 3],
            descriptors: Vec::new(),
            stage: Stage::Candidate,
            rollback: Some(image),
        };
        let args = ["uscreen-test".into()];
        assert_eq!(
            state.rollback(&args).unwrap_err().raw_os_error(),
            Some(libc::EACCES)
        );
        assert!(!state.can_rollback());
        assert_eq!(state.rollback(&args).unwrap_err().kind(), io::ErrorKind::NotFound);
        assert_eq!(state.payload(), &[1, 2, 3]);
        Ok(())
    }
}
