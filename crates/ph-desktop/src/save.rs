//! Write a file at a path that the user chose in a save dialog.
//!
//! The bytes go to a temporary file in the same folder, and a rename puts it
//! in place. A failure leaves the earlier file and no part of the new one.
use anyhow::{Context, Result, ensure};
use futures::{Stream, TryStreamExt};
use ph_identity::private;
use std::path::{Path, PathBuf};
use tempfile::TempPath;
use tokio::io::AsyncWriteExt;

/// Who can read a new file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Access {
    /// Only this user, also when it replaces a file that others can read.
    Private,
    /// As for any other new file, or as for the file that it replaces.
    Usual,
}

/// A new file that is not in its place yet.
pub(crate) struct Replacement {
    temp: TempPath,
    target: PathBuf,
    access: Access,
}
impl Replacement {
    pub fn new(path: &Path, access: Access) -> Result<Self> {
        // Follow a link, so that the file that it names is replaced.
        let target = dunce::canonicalize(path).unwrap_or_else(|_| path.to_owned());
        ensure!(!target.is_dir(), "{} is a folder", target.display());
        let folder = match target.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        let mut builder = tempfile::Builder::new();
        builder.prefix(".powerhouse-").suffix(".tmp");
        #[cfg(unix)]
        if access == Access::Usual {
            use std::os::unix::fs::PermissionsExt;
            // The process mask still applies.
            builder.permissions(std::fs::Permissions::from_mode(0o666));
        }
        let temp = match access {
            Access::Private => private::temporary(&builder, folder),
            Access::Usual => builder.tempfile_in(folder),
        }
        .with_context(|| format!("cannot write to {}", folder.display()))?
        .into_temp_path();
        Ok(Self {
            temp,
            target,
            access,
        })
    }
    pub fn file(&self) -> Result<std::fs::File> {
        let file = std::fs::OpenOptions::new().write(true).open(&self.temp)?;
        Ok(file)
    }
    pub fn finish(self) -> Result<()> {
        #[cfg(unix)]
        if self.access == Access::Usual
            && let Ok(earlier) = std::fs::metadata(&self.target)
        {
            std::fs::set_permissions(&self.temp, earlier.permissions())?;
        }
        #[cfg(not(unix))]
        let _ = self.access;
        self.temp
            .persist(&self.target)
            .with_context(|| format!("cannot replace {}", self.target.display()))
    }
}

pub(crate) async fn stream<B: AsRef<[u8]>>(
    path: &Path,
    access: Access,
    bytes: impl Stream<Item = Result<B>>,
) -> Result<()> {
    let new = Replacement::new(path, access)?;
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .open(&new.temp)
        .await?;
    let mut bytes = std::pin::pin!(bytes);
    while let Some(chunk) = bytes.try_next().await? {
        file.write_all(chunk.as_ref()).await?;
    }
    file.sync_all().await?;
    drop(file);
    new.finish()
}

/// Copy a finished file. The system keeps its marks, such as the origin of a
/// download.
#[cfg(feature = "webview")]
pub(crate) fn copy(source: &Path, path: &Path) -> Result<()> {
    let new = Replacement::new(path, Access::Usual)?;
    std::fs::copy(source, &new.temp)?;
    std::fs::OpenOptions::new()
        .write(true)
        .open(&new.temp)?
        .sync_all()?;
    new.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream;

    fn names(folder: &Path) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(folder)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn a_failed_write_leaves_the_earlier_file() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("Notes.sprint.phd");
        std::fs::write(&path, "a longer earlier version")?;
        let broken = stream::iter([Ok("new"), Err(anyhow::anyhow!("the disk is full"))]);
        let error = super::stream(&path, Access::Usual, broken)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "the disk is full");
        assert_eq!(std::fs::read_to_string(&path)?, "a longer earlier version");
        assert_eq!(names(dir.path()), ["Notes.sprint.phd"]);

        super::stream(&path, Access::Usual, stream::iter([Ok("new")])).await?;
        assert_eq!(std::fs::read_to_string(&path)?, "new");
        assert_eq!(names(dir.path()), ["Notes.sprint.phd"]);

        // A folder with this name stays as well.
        std::fs::create_dir(dir.path().join("folder"))?;
        let folder = dir.path().join("folder");
        assert!(
            super::stream(&folder, Access::Usual, stream::iter([Ok("new")]))
                .await
                .is_err()
        );
        assert!(folder.is_dir());
        Ok(())
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn a_private_file_is_private_in_a_shared_folder() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let shared = std::process::Command::new("icacls")
            .arg(dir.path())
            .args(["/grant", "*S-1-5-32-545:(OI)(CI)RX"])
            .output()?;
        assert!(shared.status.success(), "{shared:?}");
        let path = dir.path().join("Notes.sprint.phd");
        let open = || private::exposed(&path, "it").is_some();
        super::stream(&path, Access::Usual, stream::iter([Ok("new")])).await?;
        assert!(open());
        super::stream(&path, Access::Private, stream::iter([Ok("secret")])).await?;
        assert!(!open());
        assert_eq!(std::fs::read_to_string(&path)?, "secret");
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_private_file_never_becomes_readable_for_others() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("renown.json");
        std::fs::write(&path, "earlier")?;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))?;
        let mode =
            || Ok::<_, anyhow::Error>(std::fs::metadata(&path)?.permissions().mode() & 0o777);
        super::stream(&path, Access::Usual, stream::iter([Ok("new")])).await?;
        assert_eq!(mode()?, 0o644);
        super::stream(&path, Access::Private, stream::iter([Ok("secret")])).await?;
        assert_eq!(mode()?, 0o600);
        Ok(())
    }
}
