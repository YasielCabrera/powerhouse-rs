//! The pages of the settings.
use super::*;
use ph_runtime::Approved;
use std::{
    path::Path,
    sync::atomic::{AtomicUsize, Ordering::SeqCst},
};

fn package(dir: &Path, name: &str, version: &str) -> Result<PathBuf> {
    let folder = dir.join(name.replace('/', "-"));
    std::fs::create_dir_all(&folder)?;
    let about = json!({
        "name": name, "version": version, "description": "Boards for a team",
        "publisher": {"name": "Example", "url": "https://example.com/"},
    });
    let about = about.to_string();
    std::fs::write(folder.join("package.json"), &about)?;
    let script = format!("void '{name}'");
    std::fs::write(folder.join("editor.js"), &script)?;
    let artifact = |path: &str, bytes: &str| json!({"path": path, "sha256": ph_packages::sha256(bytes.as_bytes())});
    let manifest = json!({
        "formatVersion": 1, "hostApi": 1, "name": name,
        "artifacts": [artifact("editor.js", &script), artifact("package.json", &about)],
        "extensions": [{"kind": "editor", "path": "editor.js", "export": "Board",
            "options": {"documentTypes": [ph_examples::SPRINT], "editorId": "board"}}],
    });
    let path = folder.join("powerhouse.json");
    std::fs::write(&path, manifest.to_string())?;
    Ok(path)
}

#[test]
fn the_settings_have_the_pages_of_connect_first() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    window.choose("Settings")?;
    let widgets = window.frame(vec![]);
    let all = names(&widgets);
    let start = all.iter().position(|name| *name == "Package Manager");
    assert_eq!(
        all[start.unwrap()..][..8],
        [
            "Package Manager",
            "Default Editors",
            "Danger Zone",
            "About",
            "Account",
            "All documents",
            "Sync",
            "Developer",
        ]
    );
    // It opens with the first one.
    let page = words(&mut window);
    assert!(page.contains("Installed (0)"), "{page}");
    assert!(page.contains("No packages installed."), "{page}");
    window.choose("Available")?;
    let page = words(&mut window);
    assert!(page.contains("No packages available to install."), "{page}");
    window.choose("About")?;
    let page = words(&mut window);
    let version = format!("App version: {}", env!("CARGO_PKG_VERSION"));
    assert!(page.contains(&version), "{page}");
    assert!(page.contains("No connected remote drives."), "{page}");
    window.choose(&version)?;
    assert!(words(&mut window).contains("ph-desktop:"));
    window.close()
}

/// The server is away at first. The page asks again, but not in each frame.
#[test]
fn the_version_of_a_server_loads_when_the_page_opens_again() -> Result<()> {
    static ASKED: AtomicUsize = AtomicUsize::new(0);
    let url = dialogs::stub(|request, _| {
        if !request.starts_with("POST /graphql/system") {
            return Some((500, "{}".into()));
        }
        let system = json!({"data": {"system": {"version": "7.8.9", "gitHash": "0123456789"}}});
        match ASKED.fetch_add(1, SeqCst) {
            0 => Some((503, "{}".into())),
            _ => Some((200, system.to_string())),
        }
    })?;
    let mut window = Window::open(WIDE, async |ws| {
        two_drives(ws).await?;
        let drives = ws.runtime.client.read().find(&Default::default()).await?;
        let drive = drives.iter().find(|doc| doc.header.name == "Studio");
        ws.prefs.peers = vec![ph_runtime::Peer {
            interval_ms: 3_600_000,
            ..ph_runtime::Peer::new(
                "away",
                &format!("{url}/graphql/r"),
                &drive.unwrap().key().document_id,
            )
        }];
        Ok(())
    })?;
    window.choose("Settings")?;
    window.choose("About")?;
    wait_for(&mut window, "Could not load system info")?;
    for _ in 0..20 {
        assert!(words(&mut window).contains("Could not load system info"));
    }
    assert_eq!(ASKED.load(SeqCst), 1);
    window.choose("Sync")?;
    window.choose("About")?;
    wait_for(&mut window, "7.8.9")?;
    // An answer stays.
    window.choose("Sync")?;
    window.choose("About")?;
    assert!(words(&mut window).contains("7.8.9"));
    assert_eq!(ASKED.load(SeqCst), 2);
    window.close()
}

#[cfg(feature = "webview")]
#[test]
fn a_person_installs_only_what_the_configuration_approves() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = Config::in_memory();
    config
        .packages
        .push(package(dir.path(), "example/fixed", "1.0.0")?);
    let mut approved = Approved::local(package(dir.path(), "example/board", "2.1.0")?);
    approved.registry_url = "https://registry.example.com".into();
    config.catalog.push(approved);
    let builder = ph_runtime::Builder::new(config);
    let mut window = Window::with(WIDE, builder, two_drives)?;
    window.choose("Settings")?;
    let page = words(&mut window);
    for part in [
        "Installed (1)",
        "LOCALLY INSTALLED",
        "example/fixed",
        "v1.0.0",
        "Boards for a team",
        "Example",
        "board",
        "The app loads this package at each start.",
    ] {
        assert!(page.contains(part), "no {part}: {page}");
    }
    let widgets = window.frame(vec![]);
    assert!(!names(&widgets).contains(&"Package actions for example/fixed"));

    window.choose("Available")?;
    let page = words(&mut window);
    assert!(
        page.contains("example/board") && !page.contains("example/fixed"),
        "{page}"
    );
    window.click("Package actions for example/board")?;
    window.click("Install")?;
    let page = words(&mut window);
    let question = "This installs example/board in version 2.1.0 from https://registry.example.com. A package runs with the rights of this app";
    assert!(page.contains(question), "{page}");
    window.press(Key::Escape);
    assert_eq!(window.shell.session.packages.len(), 1);
    window.click("Package actions for example/board")?;
    window.click("Install")?;
    window.click("Install")?;
    wait_for(
        &mut window,
        "Package \"example/board\" installed successfully",
    )?;
    // The message comes before the next snapshot, and the dialog closes after it.
    window.until("the end of the dialog", |shell| shell.dialog.is_none())?;
    let page = words(&mut window);
    assert!(page.contains("No packages available to install."), "{page}");
    // Its editor is one of the choices at once.
    window.choose("Default Editors")?;
    let page = words(&mut window);
    assert!(page.contains("Default Editor Selection"), "{page}");
    window.click("Sprint: board · example/fixed")?;
    window.click("board · example/board")?;
    window.until("the choice", |shell| {
        shell.data.prefs.editors.contains_key(ph_examples::SPRINT)
    })?;
    assert!(words(&mut window).contains("board · example/board"));

    window.choose("Package Manager")?;
    window.click("Installed (2)")?;
    assert!(words(&mut window).contains("INSTALLED FROM REGISTRY"));
    window.click("Package actions for example/board")?;
    window.click("Uninstall")?;
    wait_for(
        &mut window,
        "Package \"example/board\" uninstalled successfully",
    )?;
    assert_eq!(window.shell.session.packages.len(), 1);
    // Only the person who runs the app approves a package.
    let install = crate::packages::Change::Install {
        name: "example/other".into(),
        registry: "https://registry.example.com".into(),
    };
    window.shell.send(Command::Package(install));
    wait_for(&mut window, "Couldn't install \"example/other\"")?;
    window.close()
}

#[test]
fn the_danger_zone_says_what_is_lost_and_asks() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let builder = ph_runtime::Builder::new(Config::at(dir.path()));
    let mut window = Window::with(WIDE, builder, two_drives)?;
    window.shell.open_settings();
    window.choose("Danger Zone")?;
    let page = words(&mut window);
    for part in [
        "Modify Drives",
        "Studio",
        "Archive",
        "Local App",
        "Local Storage",
    ] {
        assert!(page.contains(part), "no {part}: {page}");
    }
    window.choose("Clear Storage")?;
    let page = wait_for(
        &mut window,
        "2 drives and 1 document exist only on this computer. Without a server they are gone.",
    )?;
    assert!(page.contains("Are you sure you want to clear the storage? This will remove all previous session data."), "{page}");
    window.press(Key::Escape);
    assert!(window.shell.dialog.is_none());
    window.close()?;

    // Nothing is on the disk here.
    let mut window = Window::open(WIDE, two_drives)?;
    window.shell.open_settings();
    window.choose("Danger Zone")?;
    let page = words(&mut window);
    assert!(
        page.contains("The app cannot clear the storage: this profile exists only in memory."),
        "{page}"
    );
    window.click("Clear Storage")?;
    assert!(window.shell.dialog.is_none());
    window.close()
}
