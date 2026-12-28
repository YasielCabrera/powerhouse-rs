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

#[tokio::test]
async fn a_file_that_is_missing_or_wrong_is_unusable() -> Result<()> {
    use ph_attachments::{Header, hash, is_unusable};
    let root = tempfile::tempdir()?;
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let service = Service::filesystem(reactor, root.path().join("files"))?;
    let header: Header = serde_json::from_value(serde_json::json!({
        "hash": hash(b"note"), "mimeType": "text/plain", "fileName": "note.txt",
        "sizeBytes": 4, "extension": "txt", "status": "available", "source": "local",
        "createdAtUtc": "2026-01-01T00:00:00.000Z",
        "lastAccessedAtUtc": "2026-01-01T00:00:00.000Z",
    }))?;
    let file = root.path().join("file");
    let missing = service.adopt(&header, &file).await.unwrap_err();
    assert!(is_unusable(&missing), "{missing:#}");
    fs::write(&file, "else")?;
    let wrong = service.adopt(&header, &file).await.unwrap_err();
    assert!(is_unusable(&wrong), "{wrong:#}");
    fs::write(&file, "note")?;
    assert!(service.adopt(&header, &file).await?);
    Ok(())
}

#[tokio::test]
async fn a_file_that_lost_its_bytes_can_be_uploaded_again() -> Result<()> {
    use ph_attachments::{Error, Options, hash};
    let root = tempfile::tempdir()?;
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let service = Service::filesystem(reactor.clone(), root.path())?;
    let (user, data) = (reactor.subject(), b"a file");
    let hash = hash(data);
    let announce = || Options::new("a.txt", "text/plain").hash_first(&hash, data.len() as u64);
    let id = service.reserve(&user, announce()).await?.reservation_id;
    service.put(&user, &id, data.as_slice().into()).await?;
    let known = service.reserve(&user, announce()).await.unwrap_err();
    assert!(matches!(
        known.downcast_ref(),
        Some(Error::AlreadyExists(_))
    ));

    let header = service.stat(&hash).await?;
    let path = service.path_of(&header).await?.expect("a path");
    fs::File::options()
        .write(true)
        .open(root.path().join(path))?
        .set_len(0)?;
    let id = service.reserve(&user, announce()).await?.reservation_id;
    service.put(&user, &id, data.as_slice().into()).await?;
    let (_, file) = service.get(&hash).await?;
    assert_eq!(&file.bytes().await?[..], data);
    assert!(service.reserve(&user, announce()).await.is_err());
    Ok(())
}
