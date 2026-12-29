//! The dialogs of a drive and of the files that the system opens.
use super::*;
use ph_api::{Api, Host, serve};
use ph_sdk::{Action, Client, Creation, Reactor};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
};

const LOGIN: &str = "This drive requires you to sign in with Renown to view or edit it.";

/// Answer each request with a status and a body, or never without them.
pub(super) fn stub(answer: fn(&str, &str) -> Option<(u16, String)>) -> Result<String> {
    let server = TcpListener::bind("127.0.0.1:0")?;
    let address = format!("http://{}", server.local_addr()?);
    let url = address.clone();
    std::thread::spawn(move || {
        let mut silent = vec![];
        for request in server.incoming() {
            let Ok(mut request) = request else { return };
            let mut bytes = [0; 8192];
            let Ok(size) = request.read(&mut bytes) else {
                continue;
            };
            match answer(&String::from_utf8_lossy(&bytes[..size]), &url) {
                Some((status, body)) => reply(&mut request, status, &body),
                None => silent.push(request),
            }
        }
    });
    Ok(address)
}
fn reply(request: &mut TcpStream, status: u16, body: &str) {
    let length = body.len();
    let _ = write!(
        request,
        "HTTP/1.1 {status} Status\r\ncontent-type: application/json\r\nconnection: close\r\ncontent-length: {length}\r\n\r\n{body}"
    );
}
/// The field with this name gets the focus and this value.
fn fill(window: &mut Window, name: &str, value: &str) -> Result<()> {
    window.click(name)?;
    let key = |key, modifiers| Event::Key {
        key,
        physical_key: None,
        pressed: true,
        repeat: false,
        modifiers,
    };
    window.frame(vec![key(Key::A, Modifiers::COMMAND)]);
    window.frame(vec![key(Key::Backspace, Modifiers::NONE)]);
    window.write(value);
    Ok(())
}

#[test]
fn a_new_drive_needs_a_name_and_opens() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    window.choose("Create New Drive")?;
    let page = words(&mut window);
    for part in ["Drive Name", "Drive App", "Drive Explorer App"] {
        assert!(page.contains(part), "no {part}: {page}");
    }
    // The field has the focus.
    window.press(Key::Enter);
    wait_for(&mut window, "Drive name is required")?;
    window.write("Garden");
    assert!(!words(&mut window).contains("Drive name is required"));
    window.press(Key::Enter);
    // The drive can appear before the answer that closes the dialog.
    window.until("the drive without the dialog", |shell| {
        shell.page() == Page::Drive && shell.dialog.is_none()
    })?;
    // It is the first one, as in Connect.
    assert_eq!(window.shell.data.drives[0].title, "Garden");
    wait_for(&mut window, "New drive successfully added")?;
    // A click outside and Escape leave the dialog without a drive.
    window.choose("Home")?;
    window.until("the start screen", |shell| shell.page() == Page::Home)?;
    window.choose("Create New Drive")?;
    window.write("Nothing");
    window.point(pos2(90., 700.), Some(true));
    window.point(pos2(90., 700.), Some(false));
    assert!(window.shell.dialog.is_none());
    window.choose("Create New Drive")?;
    window.press(Key::Escape);
    assert!(window.shell.dialog.is_none());
    assert_eq!(window.shell.data.drives.len(), 3);
    window.close()
}

#[test]
fn a_wrong_drive_address_has_the_errors_of_connect() -> Result<()> {
    let url = stub(|request, _| {
        let missing = request.starts_with("GET /d/missing");
        missing.then(|| (404, "{}".into()))
    })?;
    let closed = {
        let server = TcpListener::bind("127.0.0.1:0")?;
        format!("http://{}/d/plans", server.local_addr()?)
    };
    let mut window = Window::open(WIDE, two_drives)?;
    window.choose("Create New Drive")?;
    window.choose("Add Drive")?;
    window.write("garden");
    wait_for(&mut window, "This is not the link of a drive.")?;
    let missing = format!("{url}/d/missing");
    fill(&mut window, "Drive URL", &missing)?;
    let error = format!("Failed to resolve drive info from {missing}: HTTP 404");
    wait_for(&mut window, &error)?;
    fill(&mut window, "Drive URL", &closed)?;
    wait_for(&mut window, "Failed to fetch")?;
    // A server that does not answer keeps nobody in the dialog.
    fill(&mut window, "Drive URL", &format!("{url}/d/silent"))?;
    let page = wait_for(&mut window, "Looking for the drive…")?;
    assert!(!page.contains("Failed to"), "{page}");
    window.press(Key::Enter);
    assert!(window.shell.dialog.is_some());
    window.press(Key::Escape);
    assert!(window.shell.dialog.is_none());
    assert!(window.shell.data.prefs.peers.is_empty());
    window.close()
}

#[test]
fn a_drive_without_permission_asks_for_the_account() -> Result<()> {
    let url = stub(|request, url| {
        let body = if request.starts_with("GET /d/team") {
            json!({"id": "team", "name": "Team", "graphqlEndpoint": format!("{url}/graphql/r")})
        } else {
            json!({"errors": [{"message": "Forbidden: insufficient permissions"}]})
        };
        Some((200, body.to_string()))
    })?;
    let mut window = Window::open(WIDE, two_drives)?;
    let add = |window: &mut Window| -> Result<()> {
        window.choose("Create New Drive")?;
        window.choose("Add Drive")?;
        window.write(&format!("{url}/d/team"));
        let end = Instant::now() + Duration::from_secs(20);
        while !words(window).contains("Add new drive") {
            anyhow::ensure!(Instant::now() < end, "{}", words(window));
            window.press(Key::Enter);
            std::thread::sleep(Duration::from_millis(20));
        }
        let page = words(window);
        assert!(page.contains("Team") && page.contains("Location"), "{page}");
        // The button has the focus, because the field is gone.
        window.press(Key::Enter);
        wait_for(window, LOGIN).map(drop)
    };
    add(&mut window)?;
    assert!(words(&mut window).contains("Log in to access this drive"));
    // It stays after a click outside.
    window.point(pos2(90., 700.), Some(true));
    window.point(pos2(90., 700.), Some(false));
    assert!(words(&mut window).contains(LOGIN));
    window.press(Key::Escape);
    assert!(window.shell.dialog.is_none());
    add(&mut window)?;
    window.choose("Log in with Renown")?;
    assert!(!words(&mut window).contains(LOGIN));
    // It goes to the browser at once. This window has no place for an account.
    let error = "This workspace exists only in memory, so nobody can sign in";
    wait_for(&mut window, error)?;
    assert!(window.shell.data.prefs.peers.is_empty());
    assert_eq!(window.shell.data.drives.len(), 2);
    window.close()
}

/// The removal is only for this computer, so the drive on the server must not
/// get the deletion. An exchange after it would send it.
type Live = (tokio::runtime::Runtime, Client, DocumentKey, ph_api::Server);
/// A server with the drive "Live", which has the document "Plan".
fn live() -> Result<Live> {
    let host = tokio::runtime::Runtime::new()?;
    let (client, drive, server) = host.block_on(async {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let client = Client::new(reactor.clone());
        let drive = client.create_named(ph_examples::DRIVE, "Live").await?;
        let space = client.drive(&drive.key());
        space.create(ph_examples::SPRINT, "Plan", None).await?;
        let server = serve(Api::new(Host::open(reactor))?, "127.0.0.1:0".parse()?).await?;
        anyhow::Ok((client, drive.key(), server))
    })?;
    Ok((host, client, drive, server))
}

#[test]
fn an_added_drive_opens_and_its_removal_stays_here() -> Result<()> {
    let (host, client, drive, server) = live()?;
    let link = format!("http://{}/d/{}", server.address, drive.document_id);
    let mut window = Window::open(WIDE, two_drives)?;
    let add = |window: &mut Window| -> Result<()> {
        window.choose("Create New Drive")?;
        window.choose("Add Drive")?;
        window.write(&link);
        let end = Instant::now() + Duration::from_secs(20);
        while !words(window).contains("Add new drive") {
            anyhow::ensure!(Instant::now() < end, "{}", words(window));
            window.press(Key::Enter);
            std::thread::sleep(Duration::from_millis(20));
        }
        window.press(Key::Enter);
        Ok(())
    };
    add(&mut window)?;
    window.until("the drive with its document", |shell| {
        let open = shell.data.prefs.drive.as_ref() == Some(&drive);
        open && shell.data.visible.iter().any(|item| item.title == "Plan")
    })?;
    assert_eq!(window.shell.data.prefs.peers.len(), 1);

    // The document of the server is not a loss.
    window.shell.open(Dialog::ClearStorage);
    let lost =
        "2 drives and 1 document exist only on this computer. Without a server they are gone.";
    let page = wait_for(&mut window, lost)?;
    assert!(!page.contains("no server has yet"), "{page}");
    window.press(Key::Escape);

    window.shell.open_settings();
    window.choose("Danger Zone")?;
    assert!(words(&mut window).contains("Public App"));
    window.click("Actions for Live")?;
    window.click("Delete")?;
    let page = wait_for(&mut window, "Delete \"Live\" drive?")?;
    assert!(page.contains("The server keeps the drive"), "{page}");
    // The wrong name deletes nothing.
    window.write("live");
    window.press(Key::Enter);
    assert!(window.shell.dialog.is_some());
    fill(&mut window, "Enter drive name...", "Live")?;
    window.press(Key::Enter);
    window.until("the removal", |shell| {
        shell.data.drives.len() == 2 && shell.dialog.is_none()
    })?;
    assert!(window.shell.data.prefs.peers.is_empty());
    let plans = window.shell.data.documents.iter();
    let plans = plans.filter(|item| item.title == "Plan");
    assert_eq!(plans.count(), 0);
    wait_for(&mut window, "Drive successfully deleted")?;
    assert_eq!(window.shell.page(), Page::Settings);

    window.press(Key::Escape);
    window.choose("Home")?;
    window.until("the start screen", |shell| shell.page() == Page::Home)?;
    let refused = "You deleted the drive \"Live\" on this computer";
    add(&mut window)?;
    wait_for(&mut window, refused)?;
    window.press(Key::Escape);
    let endpoint = format!("http://{}/graphql/r", server.address);
    let peer = ph_runtime::Peer::new("again", &endpoint, &drive.document_id);
    window.shell.send(Command::Connect(peer));
    window.until("the refusal", |shell| {
        let error = shell.errors.as_ref();
        error.is_some_and(|error| error.contains(refused))
    })?;
    assert!(window.shell.data.prefs.peers.is_empty());
    host.block_on(client.read().require(&drive))
        .context("the server lost its drive")?;
    window.close()?;
    host.block_on(server.stop())
}

/// The menu of a drive and the command of an app of its own delete it only
/// here too.
#[test]
fn no_way_to_delete_a_drive_reaches_its_server() -> Result<()> {
    let (host, client, drive, server) = live()?;
    let mut window = Window::open(WIDE, two_drives)?;
    let endpoint = format!("http://{}/graphql/r", server.address);
    let peer = ph_runtime::Peer::new("live", &endpoint, &drive.document_id);
    window.shell.send(Command::Connect(peer));
    window.until("the document of the drive", |shell| {
        let mut documents = shell.data.documents.iter();
        documents.any(|item| item.title == "Plan")
    })?;
    window.shell.settings = Some(Settings::Documents);
    window.click("Actions for Live")?;
    window.click("Delete…")?;
    wait_for(&mut window, "Delete \"Live\" drive?")?;
    window.press(Key::Escape);

    window.shell.send(Command::Delete(drive.clone()));
    window.until("the removal", |shell| shell.data.drives.len() == 2)?;
    assert!(window.shell.data.prefs.peers.is_empty());
    window.shell.send(Command::Sync);
    window.close()?;
    let found = host.block_on(client.read().require(&drive));
    found.context("the server lost its drive")?;
    host.block_on(server.stop())
}

/// The other drives and the open document stay as they are.
#[test]
fn the_removal_of_another_drive_leaves_the_person_there() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    let [studio, archive] = [0, 1].map(|i| window.shell.data.drives[i].key.clone());
    window.choose("Archive")?;
    window.until("the drive", |shell| shell.page() == Page::Drive)?;
    window.shell.open(Dialog::DeleteDrive(studio));
    wait_for(&mut window, "Delete \"Studio\" drive?")?;
    window.write("Studio");
    window.press(Key::Enter);
    window.until("the removal", |shell| shell.data.drives.len() == 1)?;
    assert_eq!(window.shell.data.prefs.drive.as_ref(), Some(&archive));
    window.close()
}

#[test]
fn the_settings_of_a_drive_rename_and_delete_it() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    let key = window.shell.data.drives[0].key.clone();
    let open = |window: &mut Window| {
        window
            .shell
            .open(Dialog::DriveSettings(key.clone(), "Studio".into()));
    };
    open(&mut window);
    let page = wait_for(&mut window, "Confirm")?;
    for part in [
        "Drive settings",
        "Sharing settings",
        "Only available to you",
        "Location",
        "About this drive",
        "Danger zone",
        "Confirm",
    ] {
        assert!(page.contains(part), "no {part}: {page}");
    }
    window.choose("About this drive")?;
    assert!(words(&mut window).contains("Local drive — N/A"));
    window.choose("Location")?;
    assert!(words(&mut window).contains("Private and only available to you."));
    // An unchanged name writes nothing.
    window.choose("Confirm")?;
    assert!(window.shell.dialog.is_none());
    open(&mut window);
    fill(&mut window, "Drive name", "Workshop")?;
    window.choose("Confirm")?;
    window.until("the name", |shell| {
        shell.data.drives[0].title == "Workshop" && shell.dialog.is_none()
    })?;
    open(&mut window);
    window.choose("Danger zone")?;
    window.choose("Delete drive")?;
    let page = words(&mut window);
    assert!(
        page.contains("Are you sure you want to delete this drive?") && !page.contains("Confirm"),
        "{page}"
    );
    fill(&mut window, "Enter drive name...", "Workshop")?;
    window.choose("Delete")?;
    window.until("the removal", |shell| {
        shell.data.drives.len() == 1 && shell.dialog.is_none()
    })?;
    window.close()
}

/// The file of a document in a store of its own.
fn file(folder: &std::path::Path, file: &str, name: &str) -> Result<PathBuf> {
    let rt = tokio::runtime::Runtime::new()?;
    let bytes = rt.block_on(async {
        let client = Client::new(Reactor::memory(ph_examples::registry()?)?);
        let plan = client.create_named(ph_examples::SPRINT, name).await?;
        let goal = Action::new("SET_GOAL", json!({"goal": name}));
        client.apply(&plan.key(), goal).await?;
        client.export(&plan.key()).await?.encode()
    })?;
    let path = folder.join(file);
    std::fs::write(&path, bytes)?;
    Ok(path)
}
fn offer(window: &mut Window, files: &[&PathBuf]) {
    let (sender, offers) = std::sync::mpsc::channel();
    for file in files {
        sender.send(PathBuf::clone(file)).unwrap();
    }
    window.shell.session.offers = offers;
}

#[test]
fn documents_of_the_system_ask_for_their_drive() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let plan = file(dir.path(), "Plan.sprint.phd", "Something else")?;
    let twice = file(dir.path(), "Budget.phdm", "Budget")?;
    let notes = dir.path().join("notes.txt");
    std::fs::write(&notes, "Not a document")?;
    let mut window = Window::open(WIDE, async |ws| {
        let client = ws.runtime.client.clone();
        for name in ["Archive", "Studio"] {
            let drive = client.create_named(ph_drive::DRIVE, name).await?;
            let space = client.drive(&drive.key());
            space.create(ph_examples::SPRINT, "Budget", None).await?;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok(())
    })?;
    offer(&mut window, &[&plan, &twice, &notes]);
    wait_for(&mut window, "Rename and import")?;
    let page = wait_for(&mut window, "File is not a valid Powerhouse document")?;
    for part in [
        "Open documents",
        "Plan.sprint.phd",
        "Already in this drive — will be imported as \"Budget (copy) 1\"",
        "Choose the drive to import into:",
        "Studio",
    ] {
        assert!(page.contains(part), "no {part}: {page}");
    }
    window.choose("Rename and import")?;
    let here = |shell: &Shell| -> Vec<String> {
        let documents = shell.data.visible.iter();
        documents.map(|item| item.title.clone()).collect()
    };
    window.until("the documents", |shell| {
        shell.page() == Page::Drive && here(shell) == ["Budget", "Budget (copy) 1", "Plan"]
    })?;
    assert_eq!(window.shell.data.drives[0].title, "Studio");
    assert_eq!(
        window.shell.data.prefs.drive.as_ref(),
        Some(&window.shell.data.drives[0].key)
    );
    // It does not ask for the same files again.
    assert!(window.shell.dialog.is_none());

    // The same document again gets an ID of its own.
    let again = file(dir.path(), "Other.phd", "Other")?;
    for name in ["Other", "Other (copy) 1"] {
        offer(&mut window, &[&again]);
        window.until("the dialog", |shell| shell.dialog.is_some())?;
        let end = Instant::now() + Duration::from_secs(20);
        while window.shell.dialog.is_some() {
            anyhow::ensure!(Instant::now() < end, "{}", words(&mut window));
            for button in ["Import", "Rename and import"] {
                window.click_now(button);
            }
        }
        window.until("the copy", |shell| here(shell).contains(&name.into()))?;
    }
    // Cancel forgets the files.
    offer(&mut window, &[&again]);
    window.until("the dialog", |shell| shell.dialog.is_some())?;
    window.press(Key::Escape);
    window.frame(vec![]);
    assert!(window.shell.dialog.is_none());
    window.close()
}

#[test]
fn a_document_of_the_system_waits_for_the_first_drive() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let plan = file(dir.path(), "Plan.phd", "Plan")?;
    let mut window = Window::open(WIDE, async |_| Ok(()))?;
    offer(&mut window, &[&plan]);
    wait_for(&mut window, "No drives available yet")?;
    window.choose("Create drive")?;
    wait_for(&mut window, "Drive Name")?;
    window.write("Garden");
    window.press(Key::Enter);
    wait_for(&mut window, "Choose the drive to import into:")?;
    window.until("the drive", |shell| shell.data.drives.len() == 1)?;
    let end = Instant::now() + Duration::from_secs(20);
    while window.shell.dialog.is_some() {
        anyhow::ensure!(Instant::now() < end, "{}", words(&mut window));
        window.click_now("Import");
    }
    window.until("the document", |shell| {
        shell.data.visible.iter().any(|item| item.title == "Plan")
    })?;
    window.close()
}

/// The three ways of a file into the app say the same about it.
#[test]
fn a_document_of_a_newer_package_says_which_one_it_needs() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let rt = tokio::runtime::Runtime::new()?;
    let path = dir.path().join("Note.phd");
    let bytes = rt.block_on(async {
        let mut registry = ph_sdk::Registry::new();
        registry.register(document::note(1)?)?;
        registry.register(document::note(2)?)?;
        let client = Client::new(Reactor::memory(registry)?);
        let note = client.create_at(document::NOTE, Some(2), Creation::default());
        let note = note.await?.document().await?;
        client.export(&note.key()).await?.encode()
    })?;
    std::fs::write(&path, bytes)?;
    let builder = ph_runtime::Builder::new(Config::in_memory()).model(document::note(1)?)?;
    let mut window = Window::with(WIDE, builder, a_drive)?;
    let words = "This document was created with version 2 of \"lab/test-note\", but this Connect instance only has version 1 installed.";
    offer(&mut window, &[&path]);
    let requires = "Requires version 2 of lab/test-note — update the package";
    wait_for(&mut window, requires)?;
    window.press(Key::Escape);
    let count = window.shell.data.documents.len();
    window.shell.send(Command::Import(path.clone()));
    wait_for(&mut window, words)?;
    window.choose("Close")?;
    assert!(window.shell.dialog.is_none());
    // The message does not take the place of what the person writes.
    window.shell.open(Dialog::Drive);
    window.frame(vec![]);
    window.write("Half a na");
    window.shell.dropped(vec![path]);
    window.until("the message", |shell| shell.newer.is_some())?;
    assert!(super::words(&mut window).contains("Half a na"));
    window.press(Key::Escape);
    wait_for(&mut window, words)?;
    window.choose("Show packages")?;
    assert_eq!(window.shell.settings, Some(Settings::Packages));
    assert_eq!(window.shell.data.documents.len(), count);
    window.close()
}
