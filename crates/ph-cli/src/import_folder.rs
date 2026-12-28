//! The folders of an import have a copy of a complete store. A process that is
//! killed cannot delete its own, so the next import does it.
use anyhow::Result;
use std::{
    fs::{self, File, Metadata, OpenOptions},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
};
use tempfile::TempDir;

/// The program that owns the folder keeps this file open.
const IN_USE: &str = "in-use";
const NOTE: &str =
    "An import uses this folder. If the import was killed, the next one deletes it.\n";

/// A private folder that goes away with this value.
pub struct ImportFolder {
    // Closed first, because Windows does not delete an open file.
    in_use: File,
    path: PathBuf,
    _above: TempDir,
}
impl ImportFolder {
    /// Also deletes the folders with this prefix that no import uses.
    pub fn new_in(parent: &Path, prefix: &str) -> Result<Self> {
        let above = tempfile::Builder::new().prefix(prefix).tempdir_in(parent)?;
        let mut in_use = open().create_new(true).open(above.path().join(IN_USE))?;
        // Without the note, nobody deletes the folder.
        if in_use.lock().is_ok() {
            in_use.write_all(NOTE.as_bytes())?;
        }
        let path = above.path().join("private");
        ph_identity::private::create_folder(&path)?;
        let own = above.path().symlink_metadata()?;
        let entries = fs::read_dir(parent);
        if let Err(error) = &entries {
            let parent = parent.display();
            eprintln!("could not look for what earlier imports left in {parent}: {error}");
        }
        for entry in entries.into_iter().flatten().filter_map(Result::ok) {
            let found = entry.path();
            let named = entry.file_name().to_string_lossy().starts_with(prefix);
            if !named || found == above.path() {
                continue;
            }
            match use_of(&found, &own) {
                Use::Possible => {}
                Use::Unknown => eprintln!(
                    "{} can be from an import of an earlier version. Delete it if no import runs.",
                    found.display()
                ),
                Use::Ended(file) => {
                    if let Err(error) = delete(&found, file) {
                        let found = found.display();
                        eprintln!(
                            "could not delete {found}, which an earlier import left: {error}"
                        );
                    }
                }
            }
        }
        Ok(Self {
            in_use,
            path,
            _above: above,
        })
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    /// For a program that also uses the folder and can outlive this one. The
    /// folder stays in use as long as one of them has the file open.
    pub fn in_use(&self) -> Result<File> {
        Ok(self.in_use.try_clone()?)
    }
}

enum Use {
    Possible,
    Ended(File),
    /// The folder has no file.
    Unknown,
}

/// The system gives the lock back when the last process with the file ends,
/// however it ends. Windows locks for one process only, so the file cannot be
/// opened a second time there.
fn open() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    #[cfg(windows)]
    std::os::windows::fs::OpenOptionsExt::share_mode(&mut options, 0);
    options
}

fn use_of(folder: &Path, own: &Metadata) -> Use {
    let found = folder.symlink_metadata();
    if !found.is_ok_and(|found| found.is_dir() && same_owner(&found, own)) {
        return Use::Possible;
    }
    let mut file = match open().open(folder.join(IN_USE)) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Use::Unknown,
        Err(_) => return Use::Possible,
    };
    // Without the note, the owner did not lock it yet, or could not.
    let mut note = String::new();
    let ended = file.try_lock().is_ok() && file.read_to_string(&mut note).is_ok();
    if ended && !note.is_empty() {
        Use::Ended(file)
    } else {
        Use::Possible
    }
}
/// The file goes last, so that the next import can continue.
fn delete(folder: &Path, file: File) -> std::io::Result<()> {
    match fs::remove_dir_all(folder.join("private")) {
        Err(error) if error.kind() != ErrorKind::NotFound => return Err(error),
        _ => drop(file),
    }
    fs::remove_dir_all(folder)
}
#[cfg(unix)]
fn same_owner(a: &Metadata, b: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    a.uid() == b.uid()
}
/// Each account has its own temporary folder there.
#[cfg(not(unix))]
fn same_owner(_: &Metadata, _: &Metadata) -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_next_import_deletes_only_what_nobody_uses() -> Result<()> {
        let parent = tempfile::tempdir()?;
        let new = || ImportFolder::new_in(parent.path(), "import-");
        let folder = |name: &str| parent.path().join(name);
        let running = new()?;
        fs::write(running.path().join("copy"), "a")?;
        // What a killed import leaves.
        fs::create_dir_all(folder("import-killed/private/store"))?;
        fs::write(folder("import-killed/in-use"), NOTE)?;
        // One that starts now, one of an earlier version, and something else.
        fs::create_dir(folder("import-new"))?;
        fs::write(folder("import-new/in-use"), "")?;
        fs::create_dir(folder("import-earlier"))?;
        fs::create_dir(folder("other"))?;
        let next = new()?;
        assert!(!folder("import-killed").exists());
        for name in ["import-new", "import-earlier", "other"] {
            assert!(folder(name).exists(), "{name}");
        }
        assert!(running.path().join("copy").exists());

        // Another program still has the file of an import that ended.
        let file = next.in_use()?;
        let left = next.path().parent().expect("a folder").to_owned();
        std::mem::forget(next._above);
        drop(next.in_use);
        drop(new()?);
        assert!(left.exists());
        drop(file);
        // A program that another test starts now can have the file for a moment.
        while left.exists() {
            drop(new()?);
        }
        Ok(())
    }
}
