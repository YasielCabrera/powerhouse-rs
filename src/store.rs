//! Single-writer local checkpoint. Keep the lock separate from the file we replace.
use crate::Replica;
use anyhow::{Context, Result};
use std::{
    fs::{File, OpenOptions},
    io::{BufReader, Write},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

pub struct Store {
    path: PathBuf,
    _lock: File,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let mut name = path.as_os_str().to_owned();
        name.push(".lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(name)?;
        lock.try_lock().context("lock replica file")?;
        Ok(Self {
            path: path.into(),
            _lock: lock,
        })
    }

    pub fn load(&self) -> Result<Replica> {
        let f = File::open(&self.path).context("open replica file")?;
        serde_json::from_reader(BufReader::new(f)).context("invalid replica")
    }

    pub fn create(&self, replica: &Replica) -> Result<()> {
        self.write(replica, true)
    }

    pub fn save(&self, replica: &Replica) -> Result<()> {
        self.write(replica, false)
    }

    fn write(&self, replica: &Replica, first: bool) -> Result<()> {
        let parent = self
            .path
            .parent()
            .filter(|s| !s.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let mut tmp = NamedTempFile::new_in(parent)?;
        serde_json::to_writer_pretty(&mut tmp, replica)?;
        tmp.write_all(b"\n")?;
        tmp.as_file().sync_all()?;
        if first {
            tmp.persist_noclobber(&self.path)
                .context("refusing to replace existing replica")?;
        } else {
            tmp.persist(&self.path)?;
        }
        #[cfg(unix)]
        File::open(parent)?.sync_all()?;
        Ok(())
    }
}
