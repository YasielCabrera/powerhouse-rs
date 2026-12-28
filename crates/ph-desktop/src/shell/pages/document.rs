//! The page of a document.
use super::*;
use ph_sdk::{Action, Creation, GLOBAL, ModelBuilder, ModelType};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

const BAR: [&str; 7] = [
    "Undo",
    "Redo",
    "Download",
    "Rename Plan",
    "Open document revision history",
    "Open link in Switchboard",
    "Close document",
];

async fn a_plan(ws: &mut Workspace) -> Result<()> {
    let client = ws.runtime.client.clone();
    let drive = client.create_named(ph_examples::DRIVE, "Studio").await?;
    let space = client.drive(&drive.key());
    let plan = space.create(ph_examples::SPRINT, "Plan", None).await?;
    ws.prefs.drive = Some(drive.key());
    ws.prefs.selected = Some(plan.key());
    Ok(())
}
fn goals(count: usize) -> Vec<Action> {
    let goal = |i| Action::new("SET_GOAL", json!({"goal": format!("Goal {i}")}));
    (0..count).map(goal).collect()
}
fn with_editor(window: &mut Window) {
    let make: crate::EditorFactory = Box::new(|| Box::new(crate::editor::SprintEditor::default()));
    window
        .shell
        .factories
        .insert(ph_examples::SPRINT.into(), make);
}
#[test]
fn the_toolbar_has_the_parts_of_connect_in_their_order() -> Result<()> {
    for size in [WIDE, vec2(560., 700.)] {
        let mut window = Window::open(size, a_plan)?;
        with_editor(&mut window);
        let widgets = window.frame(vec![]);
        let bar: Vec<_> = widgets
            .iter()
            .filter(|w| BAR.contains(&w.name.as_str()))
            .collect();
        let found: Vec<_> = bar.iter().map(|w| w.name.as_str()).collect();
        assert_eq!(found, BAR);
        for pair in bar.windows(2) {
            assert!(pair[0].rect.x1 < pair[1].rect.x0, "{pair:?}");
        }
        assert!(bar[6].rect.x1 <= f64::from(size.x) - 24., "{:?}", bar[6]);
        window.close()?;
    }
    Ok(())
}

#[test]
fn the_toolbar_undoes_redoes_and_renames_with_the_keyboard() -> Result<()> {
    let mut window = Window::open(WIDE, a_plan)?;
    with_editor(&mut window);
    window.frame(vec![]);
    // A button without an effect takes no focus.
    assert!(window.choose("Undo").is_err());
    let key = window.shell.data.prefs.selected.clone().unwrap();
    let goal = |shell: &Shell| shell.data.selected.as_ref().unwrap().state[GLOBAL]["goal"].clone();
    window.shell.send(Command::Execute(key, goals(1)));
    window.until("the edit", |shell| {
        shell.data.undo && goal(shell) == "Goal 0"
    })?;
    window.choose("Undo")?;
    window.until("the undo", |shell| {
        shell.data.redo && goal(shell) != "Goal 0"
    })?;
    window.choose("Redo")?;
    window.until("the redo", |shell| goal(shell) == "Goal 0")?;
    window.choose("Rename Plan")?;
    window.frame(vec![]);
    window.write("Road map");
    window.press(Key::Enter);
    let name = |shell: &Shell| shell.data.selected.as_ref().unwrap().header.name.clone();
    window.until("the name", |shell| name(shell) == "Road map")?;
    // Escape keeps the name.
    window.choose("Rename Road map")?;
    window.frame(vec![]);
    window.write("Other");
    window.press(Key::Escape);
    assert!(window.shell.naming.is_none());
    assert_eq!(name(&window.shell), "Road map");
    window.close()
}

#[test]
fn the_keys_undo_and_redo_only_the_document_on_the_page() -> Result<()> {
    use crate::egui::os::OperatingSystem;
    const REDO: Modifiers = Modifiers::COMMAND.plus(Modifiers::SHIFT);
    let mut window = Window::open(WIDE, async |ws| {
        a_plan(ws).await?;
        let key = ws.prefs.selected.clone().unwrap();
        ws.runtime.client.execute(&key, goals(3)).await?;
        Ok(())
    })?;
    with_editor(&mut window);
    let goal = |shell: &Shell| shell.data.selected.as_ref().unwrap().state[GLOBAL]["goal"].clone();
    // An undo adds an operation too.
    let count = |shell: &Shell| shell.data.selected.as_ref().unwrap().revisions[GLOBAL];
    window.until("the document", |shell| {
        shell.data.undo && goal(shell) == "Goal 2"
    })?;
    let before = count(&window.shell);

    // The document stays selected below the settings and behind a dialog.
    window.shell.open_settings();
    window.press_with(Modifiers::COMMAND, Key::Z);
    window.shell.settings = None;
    window.shell.open(Dialog::New { protect: false });
    window.press_with(Modifiers::COMMAND, Key::Z);
    window.shell.dialog = None;
    // The commands run in their order, so an undo would be done now.
    let key = window.shell.data.prefs.selected.clone().unwrap();
    let name = |shell: &Shell| shell.data.selected.as_ref().unwrap().header.name.clone();
    window.shell.send(Command::Rename(key, "Road map".into()));
    window.until("the name", |shell| name(shell) == "Road map")?;
    // Only the new name.
    assert_eq!(count(&window.shell), before + 1);

    window.press_with(Modifiers::COMMAND, Key::Z);
    window.until("one undo", |shell| {
        shell.data.redo && goal(shell) == "Goal 1"
    })?;
    assert_eq!(count(&window.shell), before + 2);

    window.ctx.set_os(OperatingSystem::Mac);
    window.press_with(Modifiers::COMMAND, Key::Y);
    window.press_with(REDO, Key::Z);
    window.until("the redo", |shell| {
        !shell.data.redo && goal(shell) == "Goal 2"
    })?;
    // Without anything to redo, these keys must not undo.
    window.press_with(REDO, Key::Z);
    window.press_with(Modifiers::COMMAND, Key::Z);
    window.until("the next undo", |shell| {
        shell.data.redo && goal(shell) == "Goal 1"
    })?;
    for system in [OperatingSystem::Windows, OperatingSystem::Nix] {
        window.ctx.set_os(system);
        window.press_with(Modifiers::COMMAND, Key::Y);
        window.until("the redo with Y", |shell| goal(shell) == "Goal 2")?;
        window.press_with(Modifiers::COMMAND, Key::Z);
        window.until("the undo", |shell| {
            shell.data.redo && goal(shell) == "Goal 1"
        })?;
    }
    window.close()
}

#[test]
fn a_document_closes_to_the_place_where_it_was_opened() -> Result<()> {
    let mut window = Window::open(WIDE, a_plan)?;
    with_editor(&mut window);
    window.choose("Close document")?;
    window.until("the drive", |shell| shell.page() == Page::Drive)?;
    window.choose("Settings")?;
    window.choose("All documents")?;
    window.choose("Plan")?;
    window.until("the document", |shell| shell.page() == Page::Document)?;
    window.choose("Close document")?;
    window.until("the settings", |shell| shell.page() == Page::Settings)?;
    window.press(Key::Escape);
    assert_eq!(window.shell.page(), Page::Drive);
    window.close()
}

#[test]
fn the_history_opens_closes_and_shows_details_with_the_keyboard() -> Result<()> {
    let mut window = Window::open(WIDE, async |ws| {
        a_plan(ws).await?;
        let key = ws.prefs.selected.clone().unwrap();
        ws.runtime.client.execute(&key, goals(250)).await?;
        Ok(())
    })?;
    with_editor(&mut window);
    window.choose("Open document revision history")?;
    let page = wait_for(&mut window, "committed at")?;
    for part in [
        "DOC ID ",
        "BRANCH main",
        "Global Scope",
        "Changes on ",
        "No errors",
        "SET_GOAL",
    ] {
        assert!(page.contains(part), "no {part}: {page}");
    }
    let widgets = window.frame(vec![]);
    let all = names(&widgets);
    let expected = [
        "Close revision history",
        "Copy document ID",
        "Copy document state",
        "Scope: Global Scope",
        "Page 1",
        "Page 3",
        "Last page",
    ];
    for name in expected {
        assert!(all.contains(&name), "{name}: {all:?}");
    }
    // Only the operations in the window are on the page.
    assert!(page.matches("SET_GOAL").count() < 20, "{page}");
    window.choose("Last page")?;
    window.until("the last page", |shell| {
        shell.history.as_ref().unwrap().at() == (2, 3)
    })?;
    window.choose("Scope: Global Scope")?;
    window.choose("Document Scope")?;
    wait_for(&mut window, "CREATE_DOCUMENT")?;
    window.press(Key::Escape);
    assert!(window.shell.history.is_none());
    assert_eq!(window.shell.page(), Page::Document);
    window.close()
}

#[test]
fn a_type_without_an_editor_says_so_and_leads_to_the_packages() -> Result<()> {
    let mut window = Window::open(WIDE, a_plan)?;
    let page = words(&mut window);
    assert!(page.contains("No editor available"), "{page}");
    assert!(
        page.contains("\"lab/sprint\" document model is installed"),
        "{page}"
    );
    window.choose("Open package manager")?;
    assert_eq!(window.shell.settings, Some(Settings::Packages));
    window.close()
}

#[test]
fn the_developer_tabs_are_off_until_a_person_turns_them_on() -> Result<()> {
    let mut window = Window::open(WIDE, a_plan)?;
    with_editor(&mut window);
    let widgets = window.frame(vec![]);
    let all = names(&widgets);
    assert!(
        !all.contains(&"Actions") && !all.contains(&"State"),
        "{all:?}"
    );
    window.choose("Settings")?;
    window.choose("Developer")?;
    window.choose("Show the actions and the state of each document")?;
    window.until("the switch", |shell| shell.data.prefs.developer)?;
    window.press(Key::Escape);
    window.choose("State")?;
    let page = words(&mut window);
    assert!(page.contains("goal"), "{page}");
    window.choose("Actions")?;
    assert_eq!(window.shell.tab, Tab::Actions);
    // The page is the one of other people again without the switch.
    window.shell.send(Command::Developer(false));
    window.until("the switch", |shell| shell.tab == Tab::Editor)?;
    window.close()
}

#[test]
fn an_editor_that_stopped_shows_its_message_until_another_starts() -> Result<()> {
    let mut window = Window::open(WIDE, a_plan)?;
    with_editor(&mut window);
    let data = window.shell.data.clone();
    window.shell.web.fail(&data, "The editor is broken".into());
    let page = words(&mut window);
    assert!(page.contains("The editor is broken"), "{page}");
    let key = data.prefs.selected.clone().unwrap();
    window.shell.send(Command::SelectEditor(key, None));
    window.until("the editor", |shell| shell.web.failure().is_none())?;
    window.close()
}

/// The documents are on this computer, so a server is no reason for the
/// message about a lost connection. Its state is beside each document.
#[test]
fn a_server_that_fails_does_not_cover_the_page() -> Result<()> {
    // The server ends each connection without an answer.
    let server = std::net::TcpListener::bind("127.0.0.1:0")?;
    let url = format!("http://{}/graphql/r", server.local_addr()?);
    std::thread::spawn(move || while server.accept().is_ok() {});
    let mut window = Window::open(WIDE, async |ws| {
        a_plan(ws).await?;
        let drive = ws.prefs.drive.clone().unwrap().document_id;
        ws.prefs.peers = vec![ph_runtime::Peer {
            interval_ms: 3_600_000,
            ..ph_runtime::Peer::new("away", &url, &drive)
        }];
        Ok(())
    })?;
    with_editor(&mut window);
    window.until("the error", |shell| {
        shell.sync.get("away").is_some_and(Result::is_err)
    })?;
    let page = words(&mut window);
    assert!(!page.contains("Lost connection"), "{page}");
    window.close()
}

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Note {
    title: String,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Retitle {
    title: String,
}
pub(super) const NOTE: &str = "lab/test-note";
pub(super) fn note(version: u32) -> Result<ph_model::Model> {
    let model = ModelBuilder::new(NOTE, "TestNote", version, Note::default())
        .global::<Retitle>("editing", "retitle", |state, input, _| {
            state.title = input.title;
            Ok(())
        })
        .build()?;
    Ok(match version {
        1 => model,
        _ => model.with_upgrade(version - 1, |doc, _| {
            let mut copy = doc.clone();
            for field in ["initialState", "state"] {
                copy[field][GLOBAL]["title"] = json!("New title");
            }
            Ok(copy)
        }),
    })
}

#[test]
fn an_old_document_offers_its_update_and_the_button_does_it() -> Result<()> {
    let builder = ph_runtime::Builder::new(Config::in_memory());
    let builder = builder.model(note(1)?)?.model(note(2)?)?;
    let mut window = Window::with(WIDE, builder, async |ws| {
        let created = ws
            .runtime
            .client
            .create_at(NOTE, Some(1), Creation::default());
        ws.prefs.selected = Some(created.await?.document().await?.key());
        Ok(())
    })?;
    let make: crate::EditorFactory = Box::new(|| Box::new(crate::editor::SprintEditor::default()));
    window.shell.factories.insert(NOTE.into(), make);
    let message = "A newer version of this document type is installed.";
    let page = wait_for(&mut window, message)?;
    assert!(page.contains("Update available"), "{page}");
    window.choose("Update document")?;
    let page = wait_for(&mut window, "from version 1 to version 2")?;
    assert!(page.contains("This update cannot be undone."), "{page}");
    // The dialog closes without a change.
    window.press(Key::Escape);
    assert!(window.shell.upgrade.is_none());
    window.choose("Update document")?;
    wait_for(&mut window, "from version 1 to version 2")?;
    window.click("Update document")?;
    window.until("the update", |shell| {
        let doc = shell.data.selected.as_ref().unwrap();
        doc.version() == 2 && doc.state[GLOBAL]["title"] == "New title"
    })?;
    let page = words(&mut window);
    assert!(
        !page.contains(message) && !page.contains("Update available"),
        "{page}"
    );
    window.close()
}

#[test]
fn a_document_without_its_model_has_a_banner_and_a_card() -> Result<()> {
    let mut window = Window::open(WIDE, a_plan)?;
    with_editor(&mut window);
    assert!(!words(&mut window).contains("missing model"));
    // The next start of the app has no package with this type.
    window.shell.session.models.remove(ph_examples::SPRINT);
    window.shell.missing = Default::default();
    window.shell.find_missing();
    let page = words(&mut window);
    assert!(
        page.contains("1 document type couldn't load (missing model)."),
        "{page}"
    );
    assert!(page.contains("Document type not supported"), "{page}");
    window.choose("View")?;
    let page = words(&mut window);
    for part in ["Missing document models", "lab/sprint", "Try install again"] {
        assert!(page.contains(part), "no {part}: {page}");
    }
    window.press(Key::Escape);
    assert!(!window.shell.missing.open);
    window.choose("Dismiss")?;
    assert!(!words(&mut window).contains("missing model"));
    window.close()
}

/// An editor of a package has the whole page, so its document needs another
/// way to these two.
#[test]
fn the_list_of_all_documents_leads_to_the_history_and_the_access() -> Result<()> {
    let mut window = Window::open(WIDE, a_plan)?;
    with_editor(&mut window);
    for (entry, shown) in [
        ("Revision history", "Close revision history"),
        ("Manage access", ""),
    ] {
        window.choose("Settings")?;
        window.choose("All documents")?;
        window.click("Actions for Plan")?;
        window.click(entry)?;
        if entry == "Revision history" {
            wait_for(&mut window, "BRANCH main")?;
            let widgets = window.frame(vec![]);
            assert!(names(&widgets).contains(&shown));
            window.press(Key::Escape);
        } else {
            window.until("the access", |shell| shell.dialog.is_some())?;
        }
        assert_eq!(window.shell.settings, None);
    }
    window.close()
}

/// A page of an editor can ask in a loop, and it can name another document.
#[test]
fn an_editor_page_cannot_flood_the_window() -> Result<()> {
    use crate::web::Request;
    static OPENED: AtomicUsize = AtomicUsize::new(0);
    let mut window = Window::open(WIDE, async |ws| {
        a_plan(ws).await?;
        let drive = ws.prefs.drive.clone().unwrap().document_id;
        ws.prefs.offline = true;
        ws.prefs.peers = vec![ph_runtime::Peer::new(
            "office",
            "http://192.168.1.4/graphql/r",
            &drive,
        )];
        ws.browser = |_| {
            OPENED.fetch_add(1, SeqCst);
            Ok(())
        };
        Ok(())
    })?;
    with_editor(&mut window);
    let ctx = window.ctx.clone();
    window.shell.errors = Some("The disk is full".into());
    for _ in 0..50 {
        let toast = Request::Toast {
            text: "Look here".into(),
            error: true,
        };
        window.shell.web.requests = vec![Request::Switchboard, toast];
        window.shell.answer(&ctx);
        window.frame(vec![]);
    }
    window.until("the browser", |_| OPENED.load(SeqCst) > 0)?;
    assert_eq!(OPENED.load(SeqCst), 1);
    assert_eq!(window.shell.told.len(), 4);
    assert_eq!(window.shell.errors.as_deref(), Some("The disk is full"));
    window.shell.told.clear();
    window.shell.outside = None;
    window.shell.web.requests = vec![Request::Download("another".into())];
    window.shell.answer(&ctx);
    let (_, told, _) = &window.shell.told[0];
    assert!(told.contains("only the document that is open"), "{told}");
    window.close()
}

#[test]
fn an_editor_of_a_package_gives_its_keys_to_the_window() -> Result<()> {
    use crate::web::Request;
    let mut window = Window::open(WIDE, async |ws| {
        a_plan(ws).await?;
        let key = ws.prefs.selected.clone().unwrap();
        ws.runtime.client.execute(&key, goals(3)).await?;
        Ok(())
    })?;
    window.shell.web.add_for_test(ph_examples::SPRINT);
    let goal = |shell: &Shell| shell.data.selected.as_ref().unwrap().state[GLOBAL]["goal"].clone();
    let count = |shell: &Shell| shell.data.selected.as_ref().unwrap().revisions[GLOBAL];
    fn press(window: &mut Window, redo: bool) {
        // A key that the person holds comes more than once in a slow frame.
        window.shell.web.requests = vec![Request::Keys { redo }; 2];
        let ctx = window.ctx.clone();
        window.shell.answer(&ctx);
    }
    window.until("the document", |shell| {
        shell.data.undo && goal(shell) == "Goal 2"
    })?;
    let before = count(&window.shell);
    // There is nothing to redo, and a dialog is in front of the editor.
    press(&mut window, true);
    window.shell.open(Dialog::New { protect: false });
    press(&mut window, false);
    window.shell.dialog = None;
    press(&mut window, false);
    window.until("one undo", |shell| {
        shell.data.redo && goal(shell) == "Goal 1"
    })?;
    assert_eq!(count(&window.shell), before + 1);
    press(&mut window, true);
    window.until("the redo", |shell| goal(shell) == "Goal 2")?;
    window.close()
}

#[test]
fn a_screen_reader_opens_the_details_of_an_operation() -> Result<()> {
    let mut window = Window::open(WIDE, async |ws| {
        a_plan(ws).await?;
        let key = ws.prefs.selected.clone().unwrap();
        ws.runtime.client.execute(&key, goals(1)).await?;
        Ok(())
    })?;
    with_editor(&mut window);
    window.choose("Open document revision history")?;
    wait_for(&mut window, "committed at")?;
    let shown = |window: &Window| window.shell.history.as_ref().unwrap().open();
    assert!(!shown(&window));
    let widgets = window.frame(vec![]);
    let badge = widgets.iter().find(|w| w.name.contains("verified"));
    let badge = badge.context("no signature")?.clone();
    window.activate(&badge);
    assert!(shown(&window));
    window.activate(&badge);
    assert!(!shown(&window));
    window.close()
}

/// The hour that a person looks at can get another operation.
#[test]
fn an_earlier_state_follows_the_operations_of_its_hour() -> Result<()> {
    let at = |goal: &str| {
        let mut action = Action::new("SET_GOAL", json!({ "goal": goal }));
        action.timestamp_utc_ms = "2026-01-02T03:04:05.000Z".into();
        vec![action]
    };
    let mut window = Window::open(WIDE, async |ws| {
        a_plan(ws).await?;
        ws.prefs.developer = true;
        let key = ws.prefs.selected.clone().unwrap();
        ws.runtime.client.execute(&key, at("First")).await?;
        Ok(())
    })?;
    with_editor(&mut window);
    window.choose("State")?;
    let hour = |w: &Widget| w.name.contains("additions +");
    let end = Instant::now() + Duration::from_secs(20);
    let name = loop {
        if let Some(hour) = window.frame(vec![]).into_iter().find(hour) {
            break hour.name;
        }
        anyhow::ensure!(Instant::now() < end, "no hour");
    };
    window.click(&name)?;
    let goal = |shell: &Shell| match shell.timeline.past() {
        Some(Ok(doc)) => doc.state[GLOBAL]["goal"].as_str().map(str::to_owned),
        _ => None,
    };
    window.until("the state", |shell| goal(shell).as_deref() == Some("First"))?;
    let key = window.shell.data.prefs.selected.clone().unwrap();
    window.shell.send(Command::Execute(key, at("Second")));
    window.until("the next state", |shell| {
        goal(shell).as_deref() == Some("Second")
    })?;
    window.close()
}

#[derive(Default, Serialize, Deserialize, ModelType)]
struct LongNote {
    title: String,
    summary: String,
}
/// The query of the page asks for the fields of the newest model.
#[test]
fn the_switchboard_page_knows_the_newest_model() -> Result<()> {
    static ADDRESS: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());
    let newest = ModelBuilder::new(NOTE, "TestNote", 2, LongNote::default())
        .global::<Retitle>("editing", "retitle", |state, input, _| {
            state.title = input.title;
            Ok(())
        })
        .build()?
        .with_upgrade(1, |doc, _| Ok(doc.clone()));
    let page = |model: &ph_model::Model, key: &DocumentKey| {
        let channel = "https://switchboard.test/graphql/r";
        crate::switchboard_link::address(channel, key, Some(model.definition()), None)
    };
    let builder = ph_runtime::Builder::new(Config::in_memory());
    let builder = builder.model(note(1)?)?.model(newest.clone())?;
    let mut window = Window::with(WIDE, builder, async |ws| {
        let client = ws.runtime.client.clone();
        let drive = client.create_named(ph_examples::DRIVE, "Studio").await?;
        let note = client
            .drive(&drive.key())
            .create(NOTE, "Note", None)
            .await?;
        let id = &drive.header.id;
        ws.prefs.drive = Some(drive.key());
        ws.prefs.selected = Some(note.key());
        ws.prefs.offline = true;
        let url = "https://switchboard.test/graphql/r";
        ws.prefs.peers = vec![ph_runtime::Peer::new("office", url, id)];
        ws.browser = |address| {
            *ADDRESS.lock().unwrap() = address.into();
            Ok(())
        };
        Ok(())
    })?;
    with_editor(&mut window);
    let make: crate::EditorFactory = Box::new(|| Box::new(crate::editor::SprintEditor::default()));
    window.shell.factories.insert(NOTE.into(), make);
    let key = window.shell.data.prefs.selected.clone().unwrap();
    window.choose("Open link in Switchboard")?;
    window.until("the page", |_| !ADDRESS.lock().unwrap().is_empty())?;
    let opened = ADDRESS.lock().unwrap().clone();
    assert_eq!(opened, page(&newest, &key));
    assert_ne!(opened, page(&note(1)?, &key));
    window.close()
}
