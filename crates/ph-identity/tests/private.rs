//! What other accounts of the computer can open.
use ph_identity::private;
use std::{fs, path::Path};

/// Let every account of this computer read what is in the folder.
fn share(folder: &Path) {
    #[cfg(windows)]
    run(&format!(
        r#"icacls "{}" /grant "*S-1-5-32-545:(OI)(CI)RX""#,
        folder.display()
    ));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(folder, fs::Permissions::from_mode(0o755)).unwrap();
    }
}
#[cfg(windows)]
fn run(command: &str) {
    use std::os::windows::process::CommandExt;
    let run = std::process::Command::new("cmd")
        .raw_arg(format!(r#"/d /s /c "{command}""#))
        .output()
        .unwrap();
    assert!(run.status.success(), "{command} {run:?}");
}
fn open(path: &Path) -> bool {
    #[cfg(windows)]
    return private::exposed(path, "it").is_some();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path).unwrap().permissions().mode() & 0o077 != 0
    }
}

#[test]
fn a_new_folder_and_its_files_are_private_in_a_shared_folder() {
    let root = tempfile::tempdir().unwrap();
    share(root.path());
    fs::write(root.path().join("shared"), "").unwrap();
    assert!(open(&root.path().join("shared")));

    let folder = root.path().join("above/data");
    private::create_folder(&folder).unwrap();
    assert!(!open(&folder));
    assert!(!open(folder.parent().unwrap()));
    // SQLite creates its files itself, so they follow the folder.
    #[cfg(windows)]
    {
        fs::write(folder.join("store"), "").unwrap();
        assert!(!open(&folder.join("store")));
    }
    private::create_folder(&folder).unwrap();

    let file = root.path().join("events");
    private::create_file(&file).unwrap();
    assert!(!open(&file));
    assert!(private::create_file(&file).is_err());
    use std::io::Write;
    for path in [&file, &root.path().join("log")] {
        private::append(path).unwrap().write_all(b"one ").unwrap();
        private::append(path).unwrap().write_all(b"two").unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "one two");
        assert!(!open(path));
    }
    // The new file takes the place of a shared one.
    let mut new = private::temporary_in(root.path()).unwrap();
    new.write_all(b"new").unwrap();
    new.persist(root.path().join("shared")).unwrap();
    assert!(!open(&root.path().join("shared")));
}

#[test]
fn a_file_in_place_of_a_folder_is_an_error() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    fs::write(&file, "").unwrap();
    assert!(private::create_folder(&file).is_err());
    assert!(private::create_folder(&file.join("below")).is_err());
}

#[test]
fn a_temporary_folder_is_private_and_goes_away() {
    let root = tempfile::tempdir().unwrap();
    share(root.path());
    let folder = private::TemporaryFolder::new_in(root.path()).unwrap();
    let path = folder.path().to_owned();
    fs::write(path.join("documents"), "").unwrap();
    assert!(!open(&path));
    drop(folder);
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
    assert!(!open(private::TemporaryFolder::new().unwrap().path()));
}

/// The warning names a command, and that command is enough.
#[cfg(windows)]
#[test]
fn an_existing_folder_keeps_its_list_until_a_person_runs_the_command() {
    let root = tempfile::tempdir().unwrap();
    // One entry of its own, and one that comes from the folder above.
    let folder = root.path().join("own data");
    fs::create_dir(&folder).unwrap();
    share(root.path());
    share(&folder);
    fs::write(folder.join("store"), "documents").unwrap();
    private::create_folder(&folder).unwrap();
    assert!(open(&folder) && open(&folder.join("store")));

    let warning = private::exposed(&folder, "the documents").unwrap();
    assert!(warning.contains("can read the documents in"), "{warning}");
    let start = warning.find("icacls").unwrap();
    let end = warning.find(" if they should not").unwrap();
    run(&warning[start..end]);
    assert!(!open(&folder) && !open(&folder.join("store")));
    assert_eq!(fs::read(folder.join("store")).unwrap(), b"documents");
    fs::write(folder.join("later"), "").unwrap();
    assert!(!open(&folder.join("later")));
}

/// Windows limits a path without a special prefix to 260 characters.
#[test]
fn a_long_path_works() {
    let root = tempfile::tempdir().unwrap();
    let folder = root.path().join("a".repeat(100)).join("b".repeat(100));
    let folder = folder.join("c".repeat(100));
    private::create_folder(&folder).unwrap();
    private::create_file(&folder.join("file")).unwrap();
    assert!(!open(&folder) && !open(&folder.join("file")));
}
