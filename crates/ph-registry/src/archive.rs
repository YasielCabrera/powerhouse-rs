use super::Release;
use anyhow::{Context, Result, ensure};
use flate2::read::GzDecoder;
use serde::Serialize;
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

const MAX_CONTENT: u64 = 512 * 1024 * 1024;
const MAX_FILES: usize = 50_000;
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Receipt {
    pub name: String,
    pub version: String,
    pub integrity: String,
    pub directory: PathBuf,
    pub files: usize,
    pub bytes: u64,
}

fn relative(raw: &str) -> Result<&str> {
    let name = raw
        .strip_prefix("package/")
        .context("expected an npm-shaped tarball")?;
    ensure!(
        name.len() <= 1024
            && name.split('/').all(|part| !part.is_empty()
                && part.len() <= 255
                && !part.ends_with(['.', ' '])
                && !part.contains(['\\', ':'])
                && !part.chars().any(|ch| ch.is_control())
                && ![".git", ".npmrc", ".cargo"]
                    .iter()
                    .any(|x| part.eq_ignore_ascii_case(x))),
        "invalid release path"
    );
    Ok(name)
}

pub(super) fn unpack(release: &Release, bytes: &[u8], destination: &Path) -> Result<Receipt> {
    ensure!(
        !destination.try_exists()? && !destination.is_symlink(),
        "destination already exists"
    );
    let dir = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(dir)?;
    let tmp = tempfile::tempdir_in(dir)?;
    // The decompression limit also covers long path records and padding.
    let mut archive = tar::Archive::new(GzDecoder::new(bytes).take(MAX_CONTENT + 1));
    let mut files = 0;
    let mut total = 0;
    for (index, entry) in archive.entries()?.enumerate() {
        ensure!(index < MAX_FILES, "too many archive entries");
        let entry = entry?;
        let kind = entry.header().entry_type();
        ensure!(
            kind.is_file() || kind.is_dir(),
            "only regular package files and directories are supported"
        );
        let path = entry.path_bytes();
        let raw = std::str::from_utf8(&path)?.trim_end_matches('/');
        if kind.is_dir() && raw == "package" {
            continue;
        }
        let name = relative(raw)?;
        let path = tmp.path().join(name);
        if kind.is_dir() {
            ensure!(entry.size() == 0, "invalid directory");
            fs::create_dir_all(path)?;
            continue;
        }
        let size = entry.size();
        ensure!(
            size <= 128 * 1024 * 1024 && size <= MAX_CONTENT - total,
            "oversized release file"
        );
        if name == "package.json" {
            ensure!(size <= 1024 * 1024, "package.json too large");
        }
        fs::create_dir_all(path.parent().context("invalid package path")?)?;
        let mut file = File::create_new(path)?;
        let n = io::copy(&mut entry.take(size + 1), &mut file)?;
        ensure!(n == size, "truncated package");
        file.flush()?;
        total += n;
        files += 1;
    }
    // Check the gzip trailer and reject non-padding after the tar end marker.
    let mut reader = archive.into_inner();
    let mut page = [0; 8192];
    loop {
        let n = reader.read(&mut page)?;
        if n == 0 {
            break;
        }
        ensure!(page[..n].iter().all(|b| *b == 0), "extra tar content");
    }
    ensure!(reader.limit() > 0, "oversized release");
    let manifest: Value = serde_json::from_slice(
        &fs::read(tmp.path().join("package.json")).context("missing package.json")?,
    )?;
    ensure!(
        manifest["name"] == release.name && manifest["version"] == release.version,
        "package metadata does not match the lock"
    );
    ensure!(
        !destination.try_exists()? && !destination.is_symlink(),
        "destination already exists"
    );
    ph_packages::archive::rename_folder(tmp.path(), destination)?;
    Ok(Receipt {
        name: release.name.clone(),
        version: release.version.clone(),
        integrity: release.integrity.clone(),
        directory: destination.into(),
        files,
        bytes: total,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn require_a_single_portable_package_root() {
        for path in [
            "x.js",
            "package/../../outside",
            "package//server",
            "package/C:/data",
            "package/..\\else",
            "package/foo./bar",
            "package/.git/config",
            "package/.npmrc",
            "package/\0",
        ] {
            assert!(relative(path).is_err(), "{path}");
        }
        assert_eq!(relative("package/dist/index.js").unwrap(), "dist/index.js");
    }
}
