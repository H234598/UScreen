use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::PathBuf;

/// A lock shared by all writers of the same configuration file.
pub struct ConfigStore {
    path: PathBuf,
    _lock: File,
}

impl ConfigStore {
    pub fn lock(path: PathBuf) -> io::Result<Self> {
        let lock = Self::open_lock(&path)?;
        lock.lock()?;
        Ok(Self { path, _lock: lock })
    }

    #[allow(dead_code)] // Used by the isolated display-role commit actor.
    pub fn try_lock(path: PathBuf) -> io::Result<Self> {
        let lock = Self::open_lock(&path)?;
        lock.try_lock().map_err(|error| match error {
            std::fs::TryLockError::WouldBlock => io::ErrorKind::WouldBlock.into(),
            std::fs::TryLockError::Error(error) => error,
        })?;
        Ok(Self { path, _lock: lock })
    }

    fn open_lock(path: &std::path::Path) -> io::Result<File> {
        let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        fs::create_dir_all(parent)?;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(path.with_extension("toml.lock"))
    }

    pub fn read(&self) -> io::Result<Vec<u8>> {
        fs::read(&self.path)
    }

    pub fn publish(&self, bytes: &[u8]) -> io::Result<()> {
        self.stage(bytes)?.persist(&self.path).map_err(|error| error.error)?;
        Ok(())
    }

    pub fn stage(&self, bytes: &[u8]) -> io::Result<tempfile::NamedTempFile> {
        let parent = self.path.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let mut staged = tempfile::NamedTempFile::new_in(parent)?;
        staged.write_all(bytes)?;
        staged.as_file().sync_all()?;
        Ok(staged)
    }
}
