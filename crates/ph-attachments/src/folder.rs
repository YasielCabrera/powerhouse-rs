//! The folder of a content store on disk. Its files can come from documents
//! that only some accounts may read, so other users of the machine must not
//! read them there.
use anyhow::Result;
use std::path::Path;

/// Create the folder with access for its owner only, together with the parents
/// that do not exist. A folder that exists keeps its permissions. Windows
/// passes on the permissions of the parent.
pub fn create_private(path: &Path) -> Result<()> {
    let mut folder = std::fs::DirBuilder::new();
    folder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        folder.mode(0o700);
    }
    folder.create(path)?;
    Ok(())
}

/// Whether every user of this machine can read files in the folder. A folder
/// above it can prevent that. Always false on Windows.
pub fn is_open_to_others(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // The name of a file follows from its contents, so the right to enter
        // the folder is enough to read one.
        path.canonicalize().is_ok_and(|path| {
            path.ancestors().all(|folder| {
                folder
                    .metadata()
                    .is_ok_and(|meta| meta.permissions().mode() & 0o001 != 0)
            })
        })
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        false
    }
}

/// What to tell an operator about such a folder.
pub fn open_folder_warning(path: &Path) -> String {
    format!(
        "every user of this machine can read the attachments in {}. Run chmod 700 on this folder if they should not",
        path.display()
    )
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::Service;
    use ph_sdk::Reactor;
    use std::{fs, os::unix::fs::PermissionsExt};

    #[test]
    fn a_new_folder_is_private_and_an_existing_one_keeps_its_permissions() -> Result<()> {
        let root = tempfile::tempdir()?;
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let mode = |path: &Path| Ok::<_, anyhow::Error>(fs::metadata(path)?.permissions().mode());
        let folder = root.path().join("volume/files");
        Service::filesystem(reactor.clone(), &folder)?;
        assert_eq!(mode(&folder)? & 0o777, 0o700);
        assert_eq!(mode(folder.parent().unwrap())? & 0o777, 0o700);
        fs::set_permissions(&folder, fs::Permissions::from_mode(0o755))?;
        Service::filesystem(reactor, &folder)?;
        assert_eq!(mode(&folder)? & 0o777, 0o755);
        // The folder above still protects this one.
        assert!(!is_open_to_others(&folder));
        for path in [folder.parent().unwrap(), root.path()] {
            fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
        }
        let above = is_open_to_others(root.path().parent().unwrap());
        assert_eq!(is_open_to_others(&folder), above);
        Ok(())
    }
}
