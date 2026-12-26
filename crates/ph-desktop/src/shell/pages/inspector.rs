//! The local database and the state of the sync, from Settings > About.
use super::*;
use ph_sdk::{Action, Client, Reactor};
use ph_sync::{Envelope, Remote, Role as Side, SyncManager};

const NAME: &str = "team server";

fn open(window: &mut Window, tab: &str) -> Result<()> {
    window.click("Settings")?;
    window.click("About")?;
    window.click("Open Inspector")?;
    // The first frame of a dialog has no controls.
    window.until("the inspector", |shell| shell.dialog.is_some())?;
    window.frame(vec![]);
    window.click(tab)
}
/// How long the window waits before its next frame without an event.
fn rest(window: &mut Window) -> Duration {
    let input = RawInput {
        screen_rect: Some(Rect::from_min_size(Pos2::ZERO, window.size)),
        ..Default::default()
    };
    let shell = &mut window.shell;
    let mut output = window.ctx.run_ui(input, |ui| {
        shell.updates();
        shell.window(ui);
        shell.above(ui.ctx());
    });
    output.textures_delta.clear();
    let mut windows = output.viewport_output.values();
    windows.next().map_or(Duration::MAX, |v| v.repaint_delay)
}
/// The text that the button gives to the clipboard.
fn copied(window: &mut Window, button: &str) -> Result<String> {
    window.copied = None;
    window.click(button)?;
    let end = Instant::now() + Duration::from_secs(20);
    while window.copied.is_none() && Instant::now() < end {
        window.frame(vec![]);
        std::thread::sleep(Duration::from_millis(5));
    }
    window.copied.take().context("nothing in the clipboard")
}

#[test]
fn the_database_shows_a_page_and_not_the_whole_table() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let builder = ph_runtime::Builder::new(Config::at(dir.path()));
    let mut window = Window::with(WIDE, builder, async |ws| {
        let client = ws.runtime.client.clone();
        for i in 0..30 {
            client
                .create_named(ph_drive::DRIVE, &format!("Drive {i}"))
                .await?;
        }
        Ok(())
    })?;
    open(&mut window, "Database")?;
    wait_for(&mut window, "Select a table to view data")?;
    wait_for(&mut window, "ph_store_events")?;
    window.click("ph_store_events")?;
    let page = wait_for(&mut window, "Showing 1-25 of ")?;
    // The newest operation is the first one.
    assert!(page.contains("operation_id"), "{page}");
    let text = page.split_once(" of ").context("no total")?.1;
    let total = text.lines().next().unwrap_or_default();
    let total: usize = total.replace(',', "").parse()?;
    assert!(total > 50, "{total}");
    assert!(page.lines().any(|line| line == total.to_string()));

    window.click("Next page")?;
    wait_for(&mut window, "Showing 26-50 of ")?;
    window
        .click("Sort by ordinal, largest first")
        .or_else(|_| window.click("ordinal, largest first"))?;
    let page = wait_for(&mut window, "Showing 1-25 of ")?;
    assert!(page.contains("▲") || !page.lines().any(|line| line == total.to_string()));

    let row = copied(&mut window, "Copy row 1")?;
    assert!(row.starts_with("1,"), "{row}");
    let all = copied(&mut window, "Copy All")?;
    assert!(all.starts_with("ordinal,document_id,branch,scope,"));
    assert!(all.lines().count() > total);

    window.click("Add Filter")?;
    wait_for(&mut window, "Showing 0-0 of 0")?;
    window.click("Value")?;
    window.write("7");
    let page = wait_for(&mut window, "Showing 1-1 of 1")?;
    assert!(!page.contains("No data"));
    window.click("Remove filter")?;
    wait_for(&mut window, "Showing 1-25 of ")?;

    // It ends with the inspector, and then the window rests.
    window.press(Key::Escape);
    window.until("the end", |shell| shell.dialog.is_none())?;
    let end = Instant::now() + Duration::from_secs(20);
    while rest(&mut window) != Duration::MAX {
        assert!(Instant::now() < end, "the window still draws");
        std::thread::sleep(Duration::from_millis(5));
    }
    window.close()
}

#[test]
fn another_store_has_no_explorer() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    open(&mut window, "Database")?;
    wait_for(&mut window, "Not available here")?;
    window.close()
}

/// Two documents of a server that arrived while their model was missing.
async fn two_letters(ws: &mut Workspace) -> Result<()> {
    let host: Client = Reactor::memory(ph_examples::registry()?)?.into();
    let mut registry = ph_sdk::Registry::new();
    registry.register(ph_examples::drive()?)?;
    let store = ws.runtime.client.reactor().store().clone();
    let reactor = Reactor::builder(registry).store(store).build()?;
    let sync = SyncManager::new(reactor);
    let mut keys = vec![];
    for name in ["First plan", "Second plan"] {
        let doc = host.create_named(ph_examples::SPRINT, name).await?;
        let task = Action::new("ADD_TASK", json!({"id":"a","title":"a"}));
        host.apply(&doc.key(), task).await?;
        keys.push(doc.key());
    }
    let ids = keys.iter().map(|key| key.document_id.clone()).collect();
    let remote = Remote::drive(NAME, "hub").only(ids);
    sync.register(&remote, None).await?;
    for key in keys {
        let rows = host.read().operations(&key, &Default::default()).await?;
        let id = key.document_id.clone();
        let page = [Envelope::operations(NAME, id, vec![], rows)];
        sync.receive(Side::Request, NAME, &page).await?;
    }
    let letters = sync.load(Side::Request, NAME).await?.dead_letters;
    assert_eq!(letters.len(), 2, "{letters:?}");
    Ok(())
}

#[test]
fn a_dead_letter_can_be_read_tried_again_and_discarded() -> Result<()> {
    let mut window = Window::open(vec2(1200., 1100.), two_letters)?;
    open(&mut window, "Remotes")?;
    let page = wait_for(&mut window, "Showing 1 remote(s)")?;
    assert!(page.contains("Not yet heard (baseline)"), "{page}");
    assert!(page.contains("2 doc(s)"), "{page}");
    window.click(&format!("View {NAME}"))?;
    let page = wait_for(&mut window, "Dead Letter (2 items)")?;
    for words in [
        "Peer agreement",
        "No documents held",
        "Connection State",
        "disconnected",
        "Mailbox Processing",
    ] {
        assert!(page.contains(words), "{words}: {page}");
    }
    window.click("View letter 1")?;
    let page = wait_for(&mut window, "Sync Operation")?;
    assert!(page.contains("MODEL_UNAVAILABLE"), "{page}");
    // This closes only the object.
    window.press(Key::Escape);
    window.frame(vec![]);
    assert!(!words(&mut window).contains("Sync Operation"));
    assert!(window.shell.dialog.is_some());

    // The model is there now.
    window.click("Try again letter 1")?;
    wait_for(&mut window, "Dead Letter (1 item)")?;
    let there = |shell: &Shell| shell.data.documents.len() == 1;
    window.until("the document", there)?;

    window.click("Discard letter 1")?;
    wait_for(&mut window, "Discard dead letter?")?;
    window.click("Cancel")?;
    assert!(wait_for(&mut window, "Dead Letter (1 item)").is_ok());
    window.click("Discard letter 1")?;
    wait_for(&mut window, "Discard dead letter?")?;
    window.click("Discard")?;
    wait_for(&mut window, "No operations")?;
    assert_eq!(window.shell.data.documents.len(), 1);
    window.click("Back")?;
    wait_for(&mut window, "Remotes Inspector")?;
    window.close()
}

#[test]
fn a_stopped_queue_goes_on_when_the_page_ends() -> Result<()> {
    for leave in ["Close", "Integrity", "the window"] {
        let mut window = Window::open(WIDE, two_drives)?;
        open(&mut window, "Queue")?;
        let page = wait_for(&mut window, "No jobs in queue")?;
        assert!(page.contains("Running"), "{page}");
        // It reads again after two seconds, and not in each frame. An answer
        // that arrives now asks for one more frame.
        let end = Instant::now() + Duration::from_secs(20);
        loop {
            let next = rest(&mut window);
            assert!(next <= Duration::from_secs(2), "{next:?}");
            if !next.is_zero() {
                break;
            }
            assert!(Instant::now() < end, "the window draws without a pause");
        }
        window.click("Pause")?;
        wait_for(&mut window, "Paused")?;
        let client = window.shell.session.client.clone();
        assert!(client.reactor().queue_paused());
        let late = client.clone();
        let late = async move { late.create_named(ph_drive::DRIVE, "Late").await };
        let task = window.runtime.spawn(late);
        wait_for(&mut window, "Showing 1 job(s)")?;
        window.click("View job 1")?;
        let page = wait_for(&mut window, "documentId")?;
        assert!(page.contains("pending"), "{page}");
        window.press(Key::Escape);
        if leave == "the window" {
            use crate::eframe::App;
            window.shell.on_exit(None);
        } else {
            window.click(leave)?;
        }
        window.runtime.block_on(task)??;
        let end = Instant::now() + Duration::from_secs(20);
        // The end of a session stops the queue itself, after its last job.
        while leave != "the window" && client.reactor().queue_paused() {
            assert!(Instant::now() < end, "{leave}");
            std::thread::sleep(Duration::from_millis(5));
        }
        window.close()?;
    }
    Ok(())
}

#[test]
fn a_document_can_be_checked_and_calculated_again() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    open(&mut window, "Integrity")?;
    wait_for(&mut window, "Enter a document ID and run an action")?;
    window.click("Document ID")?;
    let id = window.shell.data.drives[0].key.document_id.clone();
    window.write(&id);
    window.click("Validate")?;
    let page = wait_for(&mut window, "Document is consistent")?;
    assert!(page.contains(&format!("Document: {id}")), "{page}");
    window.click("Rebuild Snapshots")?;
    let question = "This will invalidate all cached snapshots for this document. Continue?";
    assert!(words(&mut window).contains(question));
    window.click("Cancel")?;
    assert!(!words(&mut window).contains(question));
    window.click("Rebuild Keyframes")?;
    window.click("Confirm")?;
    let page = wait_for(&mut window, "Rebuild complete")?;
    assert!(page.contains("Scopes invalidated: "), "{page}");
    window.click("Document ID")?;
    window.write("x");
    window.click("Validate")?;
    wait_for(&mut window, "Document not found: ")?;
    window.close()
}
