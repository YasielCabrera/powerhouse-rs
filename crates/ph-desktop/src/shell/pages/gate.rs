//! The message in the place of a drive that its server refuses.
use super::*;

const LOGIN: &str = "Log in to access this drive";

#[test]
fn a_refused_drive_shows_why_and_can_be_closed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("Plan.phd");
    std::fs::write(&file, "")?;
    let mut window = Window::open(WIDE, two_drives)?;
    let mut data = window.shell.data.as_ref().clone();
    let [studio, archive] = [0, 1].map(|i| data.drives[i].key.clone());
    data.prefs.drive = Some(studio.clone());
    data.prefs.peers = vec![ph_runtime::Peer::new(
        "team",
        "https://example.com/graphql/r",
        &studio.document_id,
    )];
    window.show(data);
    let fail = |window: &mut Window, refused| {
        window.tell(Update::SyncError {
            channel: "team".into(),
            error: "No answer".into(),
            refused,
        })
    };
    // Each other error leaves the drive open.
    fail(&mut window, false)?;
    assert_eq!(window.shell.page(), Page::Drive);
    fail(&mut window, true)?;
    assert_eq!(window.shell.page(), Page::Refused);
    let page = wait_for(&mut window, LOGIN)?;
    assert!(!page.contains("Documents and files"), "{page}");
    assert!(!page.contains("your edits stay"), "{page}");
    let widgets = window.frame(vec![]);
    assert!(names(&widgets).contains(&"Log in with Renown"));
    // Another account has other documents, and the drive is not there.
    let mut data = window.shell.data.as_ref().clone();
    data.separate = true;
    window.show(data.clone());
    wait_for(&mut window, "stay in the workspace without an account")?;

    // The server permits the drive again.
    window.tell(Update::Synced {
        channel: "team".into(),
        report: ph_runtime::SyncReport {
            operations: Default::default(),
            attachments: Default::default(),
            transferring: false,
        },
    })?;
    assert_eq!(window.shell.page(), Page::Drive);

    fail(&mut window, true)?;
    data.account.expires_at = Some(i64::MAX);
    window.show(data.clone());
    let page = wait_for(&mut window, "You don't have access to this drive")?;
    assert!(!page.contains(LOGIN), "{page}");
    assert!(page.contains("your edits stay with this account"), "{page}");
    assert!(names(&window.frame(vec![])).contains(&"Log out"));

    // The cross leaves the drive out until another account is here.
    window.click("Close")?;
    let shown = |window: &mut Window| names(&window.frame(vec![])).contains(&"Studio");
    assert!(!shown(&mut window));
    // It is no place for a file either.
    let (sender, offers) = std::sync::mpsc::channel();
    sender.send(file)?;
    window.shell.session.offers = offers;
    let page = wait_for(&mut window, "Choose the drive to import into:")?;
    assert!(
        page.contains("Archive") && !page.contains("Studio"),
        "{page}"
    );
    window.press(Key::Escape);
    // Offline mode asks no server, so the copy on this computer opens.
    data.prefs.offline = true;
    window.show(data.clone());
    assert_eq!(window.shell.page(), Page::Drive);
    // The page of the other drive has this name only in the strip.
    data.prefs.drive = Some(archive);
    window.show(data.clone());
    assert!(shown(&mut window));
    data.prefs.offline = false;
    window.show(data);
    assert!(!shown(&mut window));
    let client = window.shell.session.client.clone();
    window.tell(Update::Account(client))?;
    assert!(shown(&mut window));
    window.close()
}
