//! A lock of the operating system beside the SQLite file. The system drops it
//! when the writer ends, however it ends. So the next writer knows after a
//! crash that nobody uses the lease of the old one, and does not wait for its
//! end.
//!
//! The lock never replaces the lease. Each writer that has both leaves its name
//! in the file, and only the lease of that name can be taken early. An older
//! version, a computer that does not see the lock, or a deleted file only cost
//! the wait.
//!
//! The lock says nothing about a processor. The Node process of its handler,
//! or a program that the handler started, can live longer than the server.
use std::{
    fs::{File, TryLockError},
    io::{Read, Result, Seek, Write},
    path::Path,
};

pub(crate) struct Lock(File);
pub(crate) enum Taken {
    Mine(Lock),
    /// Another process has the lock.
    Busy,
    /// This file system does not promise to tell.
    Unknown,
}
impl Lock {
    pub(crate) fn take(path: &Path) -> Result<Taken> {
        let mut options = File::options();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let file = options.open(path)?;
        if !is_local(&file, path)? {
            return Ok(Taken::Unknown);
        }
        match file.try_lock() {
            Ok(()) => Ok(Taken::Mine(Self(file))),
            Err(TryLockError::WouldBlock) => Ok(Taken::Busy),
            Err(TryLockError::Error(error)) => Err(error),
        }
    }
    /// The last writer that had the lock, if it did not give it back.
    pub(crate) fn last(&self) -> Option<String> {
        let mut name = String::new();
        let mut file = &self.0;
        file.rewind().ok()?;
        file.read_to_string(&mut name).ok()?;
        (!name.is_empty()).then_some(name)
    }
    /// This writer has the lease now.
    pub(crate) fn sign(&self, writer: &str) -> Result<()> {
        let mut file = &self.0;
        file.set_len(0)?;
        file.rewind()?;
        file.write_all(writer.as_bytes())
    }
    /// The writer ends in order and gives its lease back itself. A program that
    /// this process starts at the same moment can have a copy of the file, so
    /// closing it is not enough.
    pub(crate) fn give_back(self) -> Result<()> {
        self.0.set_len(0)?;
        self.0.unlock()
    }
}

/// Whether all programs that can open the file see its lock. Network folders
/// and the folders that a virtual machine shares with its host can pretend to
/// lock. So this knows the good ones by name.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn is_local(file: &File, _: &Path) -> Result<bool> {
    const LOCAL: [u32; 8] = [
        0xEF53,      // ext2, ext3 and ext4
        0x5846_5342, // XFS
        0x9123_683E, // Btrfs
        0x2FC1_2FC1, // ZFS
        0xF2F5_2010, // F2FS
        0xCA45_1A4E, // bcachefs
        0x0102_1994, // tmpfs
        0x794C_7630, // overlayfs, the files of a container
    ];
    // The type has another width on some processors.
    Ok(LOCAL.contains(&(rustix::fs::fstatfs(file)?.f_type as u32)))
}
#[cfg(target_vendor = "apple")]
fn is_local(file: &File, _: &Path) -> Result<bool> {
    let system = rustix::fs::fstatfs(file)?;
    let name = system.f_fstypename.iter().map(|&c| c as u8);
    let name: Vec<u8> = name.take_while(|&c| c != 0).collect();
    Ok([&b"apfs"[..], b"hfs"].contains(&&name[..]))
}
#[cfg(windows)]
fn is_local(_: &File, path: &Path) -> Result<bool> {
    use std::path::{Component, Prefix};
    use std::ptr::null_mut;
    use windows_sys::Win32::Storage::FileSystem::{GetDriveTypeW, GetVolumeInformationW};
    const DRIVE_FIXED: u32 = 3;
    // This follows links and mapped drives. A network folder has no letter then.
    let path = path.canonicalize()?;
    let Some(Component::Prefix(prefix)) = path.components().next() else {
        return Ok(false);
    };
    let Prefix::VerbatimDisk(letter) = prefix.kind() else {
        return Ok(false);
    };
    let root = [letter.into(), b':'.into(), b'\\'.into(), 0u16];
    let root = root.as_ptr();
    let mut name = [0u16; 16];
    // A shared folder can look like a fixed drive, but it has another name.
    // SAFETY: `root` is a string that ends with 0 and lives during the calls.
    // `name` has the length that the second one gets, and nothing else is asked.
    let known = unsafe {
        GetDriveTypeW(root) == DRIVE_FIXED
            && GetVolumeInformationW(
                root,
                null_mut(),
                0,
                null_mut(),
                null_mut(),
                null_mut(),
                name.as_mut_ptr(),
                name.len() as u32,
            ) != 0
    };
    let name = String::from_utf16_lossy(&name);
    Ok(known && ["NTFS", "ReFS"].contains(&name.trim_end_matches('\0')))
}
#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_vendor = "apple",
    windows
)))]
fn is_local(_: &File, _: &Path) -> Result<bool> {
    Ok(false)
}

#[cfg(all(test, any(target_os = "linux", target_vendor = "apple")))]
mod tests {
    use super::*;

    #[test]
    fn only_a_writer_that_did_not_give_the_lock_back_leaves_its_name() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("lock");
        let take = || {
            anyhow::Ok(match Lock::take(&path)? {
                Taken::Mine(lock) => Some(lock),
                Taken::Busy => None,
                Taken::Unknown => anyhow::bail!("the tests run on another file system"),
            })
        };
        let first = take()?.unwrap();
        assert!(take()?.is_none());
        assert_eq!(first.last(), None);
        first.sign("a first writer")?;
        drop(first);
        let second = take()?.unwrap();
        assert_eq!(second.last().as_deref(), Some("a first writer"));
        second.sign("second")?;
        assert_eq!(second.last().as_deref(), Some("second"));
        second.give_back()?;
        assert_eq!(take()?.unwrap().last(), None);
        Ok(())
    }
}
