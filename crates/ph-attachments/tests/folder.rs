//! The folder of a content store on disk. Its files can come from documents
//! that only some accounts may read.
use anyhow::Result;
use ph_attachments::Service;
use ph_identity::private::exposed;
use ph_sdk::Reactor;
use std::fs;

#[cfg(unix)]
#[test]
fn a_new_folder_is_private_and_an_existing_one_keeps_its_permissions() -> Result<()> {
    use std::{os::unix::fs::PermissionsExt, path::Path};
    let root = tempfile::tempdir()?;
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let mode = |path: &Path| Ok::<_, anyhow::Error>(fs::metadata(path)?.permissions().mode());
    let is_open_to_others = |path: &Path| exposed(path, "the attachments").is_some();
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

#[cfg(windows)]
#[test]
fn a_new_folder_is_private_and_an_existing_one_keeps_its_permissions() -> Result<()> {
    let root = tempfile::tempdir()?;
    let shared = std::process::Command::new("icacls")
        .arg(root.path())
        .args(["/grant", "*S-1-5-32-545:(OI)(CI)RX"])
        .output()?;
    assert!(shared.status.success(), "{shared:?}");
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let folder = root.path().join("volume/files");
    Service::filesystem(reactor.clone(), &folder)?;
    assert_eq!(exposed(&folder, "it"), None);
    assert_eq!(exposed(folder.parent().unwrap(), "it"), None);
    let folder = root.path().join("own");
    fs::create_dir(&folder)?;
    Service::filesystem(reactor, &folder)?;
    assert!(exposed(&folder, "it").is_some());
    Ok(())
}
