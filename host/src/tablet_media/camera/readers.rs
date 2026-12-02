use std::{
    fs::{self, File, OpenOptions},
    io,
    mem,
    os::{fd::AsRawFd, unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt}},
    path::{Path, PathBuf},
};
use tokio::io::{unix::AsyncFd, Interest};

// Private v4l2loopback 0.15.4 event. The field is an indication of capture
// STREAMON, rather than a count of open file descriptors.
const CLIENT_USAGE: u32 = 0x0800_0000 + 0x08e0_0000 + 1;
const SEND_INITIAL: u32 = 1;
const VIDEO_CAPTURE: u32 = 1;

#[repr(C)]
struct Capability {
    driver: [u8; 16],
    card: [u8; 32],
    bus_info: [u8; 32],
    version: u32,
    capabilities: u32,
    device_caps: u32,
    reserved: [u32; 3],
}

#[repr(C)]
struct Subscription {
    kind: u32,
    id: u32,
    flags: u32,
    reserved: [u32; 5],
}

#[repr(C)]
struct Event {
    kind: u32,
    data: [u64; 8],
    pending: u32,
    sequence: u32,
    timestamp: libc::timespec,
    id: u32,
    reserved: [u32; 8],
}

fn ioctl<T>(file: &File, direction: u32, number: u32, data: &mut T) -> io::Result<()> {
    // Linux V4L2 _IOR/_IOW on the host's supported architectures.
    let request = ((direction << 30) | (mem::size_of::<T>() as u32) << 16 | (b'V' as u32) << 8 | number) as libc::c_ulong;
    if unsafe { libc::ioctl(file.as_raw_fd(), request, data as *mut T) } < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn read_activity(file: &File) -> io::Result<bool> {
    let mut event: Event = unsafe { mem::zeroed() };
    ioctl(file, 2, 89, &mut event)?; // VIDIOC_DQEVENT
    if event.kind != CLIENT_USAGE {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "Unexpected camera reader event"));
    }
    let count = u32::from_ne_bytes(event.data[0].to_ne_bytes()[..4].try_into().unwrap());
    Ok(count != 0)
}

fn event_readiness(error: io::Error) -> io::Error {
    // The V4L2 core uses ENOENT for an empty nonblocking event queue.
    // AsyncFd needs WouldBlock to clear the previously delivered readiness.
    if error.raw_os_error() == Some(libc::ENOENT) {
        io::ErrorKind::WouldBlock.into()
    } else {
        error
    }
}

pub(super) struct Discovery {
    path: PathBuf,
    state: PathBuf,
    device: libc::dev_t,
}

impl Discovery {
    pub(super) fn new(path: &Path) -> Option<Self> {
        let sysfs = Path::new("/sys/devices/virtual/video4linux").join(path.file_name()?);
        Self::from_sysfs(path, &sysfs)
    }

    fn from_sysfs(path: &Path, sysfs: &Path) -> Option<Self> {
        let max_openers: u32 = fs::read_to_string(sysfs.join("max_openers")).ok()?.trim().parse().ok()?;
        // Reserve room for a publisher, a reader, and this event-only descriptor.
        if max_openers < 3 {
            return None;
        }
        let dev = fs::read_to_string(sysfs.join("dev")).ok()?;
        let (major, minor) = dev.trim().split_once(':')?;
        let state = sysfs.join("state");
        // A pre-existing CAPTURE state can come from keep_format alone.
        // Observe an OUTPUT -> CAPTURE transition by this session's publisher.
        if fs::read_to_string(&state).ok()?.trim() != "output" {
            return None;
        }
        Some(Self { path: path.to_owned(), state, device: libc::makedev(major.parse().ok()?, minor.parse().ok()?) })
    }

    pub(super) fn probe(&self) -> io::Result<Option<Readers>> {
        // Do not open an extra fd until FFmpeg has published its format and
        // claimed its output token. Older drivers keep the continuous path.
        if fs::read_to_string(&self.state)?.trim() != "capture" {
            return Ok(None);
        }
        let file = OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW).open(&self.path)?;
        let metadata = file.metadata()?;
        if !metadata.file_type().is_char_device() || metadata.rdev() != self.device {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "Virtual camera identity changed"));
        }
        let mut cap: Capability = unsafe { mem::zeroed() };
        ioctl(&file, 2, 0, &mut cap)?; // VIDIOC_QUERYCAP
        if !cap.driver.starts_with(b"v4l2 loopback\0") || cap.device_caps & VIDEO_CAPTURE == 0 {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "Virtual camera reader state not available"));
        }
        let mut sub = Subscription { kind: CLIENT_USAGE, id: 0, flags: SEND_INITIAL, reserved: [0; 5] };
        ioctl(&file, 1, 90, &mut sub)?; // VIDIOC_SUBSCRIBE_EVENT
        let active = read_activity(&file)?;
        let file = AsyncFd::with_interest(file, Interest::PRIORITY)?;
        Ok(Some(Readers { file, active }))
    }
}

pub(super) struct Readers {
    file: AsyncFd<File>,
    pub(super) active: bool,
}

impl Readers {
    pub(super) async fn changed(&mut self) -> io::Result<()> {
        loop {
            let mut ready = self.file.ready(Interest::PRIORITY).await?;
            match ready.try_io(|file| read_activity(file.get_ref()).map_err(event_readiness)) {
                Ok(result) => {
                    self.active = result?;
                    return Ok(());
                }
                Err(_) => continue,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn v4l2_kernel_layout_matches_the_uapi() {
        assert_eq!(mem::size_of::<Capability>(), 104);
        assert_eq!(mem::size_of::<Subscription>(), 32);
        assert_eq!(mem::size_of::<Event>(), 136);
        assert_eq!(mem::offset_of!(Event, data), 8);
    }

    #[tokio::test]
    async fn unsupported_virtual_camera_preserves_the_fallback() -> io::Result<()> {
        let sysfs = tempfile::tempdir()?;
        let state = sysfs.path().join("state");
        fs::write(&state, "capture\n")?;
        let discovery = Discovery { path: "/dev/null".into(), state, device: libc::makedev(1, 3) };
        assert_eq!(discovery.probe().err().and_then(|error| error.raw_os_error()), Some(libc::ENOTTY));
        Ok(())
    }

    #[test]
    fn only_a_drained_event_queue_clears_readiness() {
        assert_eq!(event_readiness(io::Error::from_raw_os_error(libc::ENOENT)).kind(),
                   io::ErrorKind::WouldBlock);
        assert_eq!(event_readiness(io::Error::from_raw_os_error(libc::EIO)).raw_os_error(),
                   Some(libc::EIO));
    }

    #[test]
    fn advertised_capture_before_session_cannot_arm_the_gate() -> io::Result<()> {
        let directory = tempfile::tempdir()?;
        let sysfs = directory.path();
        let device = Path::new("/dev/video90");
        fs::write(sysfs.join("dev"), "81:10\n")?;
        fs::write(sysfs.join("max_openers"), "10\n")?;
        fs::write(sysfs.join("state"), "capture\n")?;
        assert!(Discovery::from_sysfs(device, sysfs).is_none());
        fs::write(sysfs.join("state"), "output\n")?;
        assert!(Discovery::from_sysfs(device, sysfs).is_some());
        Ok(())
    }
}
