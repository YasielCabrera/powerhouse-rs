//! Files and folders with keys, tokens or documents. Other accounts of the
//! computer cannot open what these functions create. On Unix only the owner
//! can. On Windows these are the account of this process, `SYSTEM` and
//! `Administrators`.
//!
//! Nothing here changes the permissions of a file or folder that exists. A
//! file system without permissions, such as FAT, ignores them, and a warning in
//! the log says so.
use std::{
    collections::BTreeSet,
    fs::File,
    io::{ErrorKind, Result},
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError},
};
use tempfile::{Builder, NamedTempFile, TempDir};

/// Create a folder together with the parents that do not exist. A folder that
/// exists stays as it is.
pub fn create_folder(path: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        if path.as_os_str().is_empty() {
            return Ok(());
        }
        let created = match crate::acl::create_folder(path) {
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let Some(parent) = path.parent() else {
                    return Err(error);
                };
                create_folder(parent)?;
                crate::acl::create_folder(path)
            }
            created => created,
        };
        match created {
            // Another process can create it at the same time.
            Err(_) if path.is_dir() => Ok(()),
            created => created,
        }
    }
    #[cfg(not(windows))]
    {
        let mut folder = std::fs::DirBuilder::new();
        folder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            folder.mode(0o700);
        }
        folder.create(path)
    }
}

/// Create a file for reading and writing. It fails if the file exists.
pub fn create_file(path: &Path) -> Result<File> {
    #[cfg(windows)]
    return crate::acl::open(path, true);
    #[cfg(not(windows))]
    {
        let mut options = File::options();
        options.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(path)
    }
}

/// Open a file to add to its end. A new one is private.
pub fn append(path: &Path) -> Result<File> {
    match create_file(path) {
        Err(error) if error.kind() != ErrorKind::AlreadyExists => return Err(error),
        _ => {}
    }
    File::options().append(true).open(path)
}

/// A temporary file that keeps its permissions under its final name.
pub fn temporary_in(folder: &Path) -> Result<NamedTempFile> {
    temporary(&Builder::new(), folder)
}
/// The same with a name that `builder` chooses.
pub fn temporary(builder: &Builder, folder: &Path) -> Result<NamedTempFile> {
    // On Unix the crate itself gives only the owner access.
    #[cfg(not(windows))]
    return builder.tempfile_in(folder);
    #[cfg(windows)]
    builder.make_in(folder, |path| crate::acl::open(path, true))
}

/// A private folder that goes away with this value.
pub struct TemporaryFolder {
    path: PathBuf,
    _above: TempDir,
}
impl TemporaryFolder {
    pub fn new() -> Result<Self> {
        Self::below(tempfile::tempdir()?)
    }
    pub fn new_in(folder: &Path) -> Result<Self> {
        Self::below(tempfile::tempdir_in(folder)?)
    }
    /// The crate gives its folders the usual permissions.
    fn below(above: TempDir) -> Result<Self> {
        let path = above.path().join("private");
        create_folder(&path)?;
        Ok(Self {
            path,
            _above: above,
        })
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// What to tell a person if every account of this computer can read `what` in
/// this folder, with the command that changes it.
pub fn exposed(folder: &Path, what: &str) -> Option<String> {
    #[cfg(windows)]
    let fix = match crate::acl::readers(folder).ok()? {
        crate::acl::Readers::Chosen => return None,
        crate::acl::Readers::Unlimited => return Some(unlimited(&drive(folder))),
        crate::acl::Readers::Everyone(groups) => crate::acl::command(folder, &groups).ok()?,
    };
    #[cfg(unix)]
    let fix = {
        use std::os::unix::fs::PermissionsExt;
        // The name of a file can follow from its contents, so the right to
        // enter the folder is enough to read one. A folder above can prevent
        // that.
        let open = folder.canonicalize().is_ok_and(|path| {
            path.ancestors().all(|folder| {
                folder
                    .metadata()
                    .is_ok_and(|meta| meta.permissions().mode() & 0o001 != 0)
            })
        });
        if !open {
            return None;
        }
        "chmod 700 on this folder"
    };
    #[cfg(not(any(unix, windows)))]
    return None;
    #[cfg(any(unix, windows))]
    Some(format!(
        "every user of this machine can read {what} in {}. Run {fix} if they should not",
        folder.display()
    ))
}
#[cfg(windows)]
fn unlimited(drive: &Path) -> String {
    format!(
        "the drive {} has no file permissions, so every user who reaches it can read its files. Use a folder on an NTFS drive for keys and documents if they should not",
        drive.display()
    )
}
#[cfg(windows)]
fn drive(path: &Path) -> PathBuf {
    let path = std::path::absolute(path).unwrap_or_else(|_| path.to_owned());
    path.ancestors().last().unwrap_or(&path).to_owned()
}

/// Log [`exposed`], once for a folder and what is below it.
pub fn warn_exposed(folder: &Path, what: &str) {
    if let Some(text) = exposed(folder, what) {
        warn_once(folder, &text);
    }
}
/// Log that this drive has no permissions, once for each drive.
#[cfg(windows)]
pub(crate) fn warn_unlimited(path: &Path) {
    let drive = drive(path);
    warn_once(&drive, &unlimited(&drive));
}
fn warn_once(folder: &Path, text: &str) {
    static WARNED: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());
    let folder = std::path::absolute(folder).unwrap_or_else(|_| folder.to_owned());
    let mut warned = WARNED.lock().unwrap_or_else(PoisonError::into_inner);
    if !folder.ancestors().any(|above| warned.contains(above)) {
        tracing::warn!("{text}");
        warned.insert(folder);
    }
}
