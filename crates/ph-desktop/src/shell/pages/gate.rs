//! The message in the place of a drive that its server refuses.
use super::*;

const LOGIN: &str = "Log in to access this drive";

#[test]
fn a_refused_drive_shows_why_and_can_be_closed() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    let mut data = window.shell.data.as_ref().clone();
    let studio = data.drives[0].key.clone();
    data.prefs.drive = Some(studio.clone());
    data.prefs.peers = vec![ph_runtime::Peer::new(
        "team",
        "https://example.com/graphql/r",
        &studio.document_id,
    )];
    window.show(data);
    let refuse = |window: &mut Window, refused| window.shell.gate.change("team", refused);
    // Each other error leaves the drive open.
    refuse(&mut window, false);
    assert_eq!(window.shell.page(), Page::Drive);
    refuse(&mut window, true);
    assert_eq!(window.shell.page(), Page::Refused);
    let page = wait_for(&mut window, LOGIN)?;
    assert!(!page.contains("Documents and files"), "{page}");
    let widgets = window.frame(vec![]);
    assert!(names(&widgets).contains(&"Log in with Renown"));

    // Offline mode asks no server, so the copy on this computer opens.
    let mut data = window.shell.data.as_ref().clone();
    data.prefs.offline = true;
    window.show(data.clone());
    assert_eq!(window.shell.page(), Page::Drive);
    data.prefs.offline = false;
    data.account.expires_at = Some(i64::MAX);
    window.show(data);
    let page = wait_for(&mut window, "You don't have access to this drive")?;
    assert!(!page.contains(LOGIN), "{page}");
    assert!(names(&window.frame(vec![])).contains(&"Log out"));

    // The cross leaves the drive out until another account is here.
    window.click("Close")?;
    let shown = |window: &mut Window| names(&window.frame(vec![])).contains(&"Studio");
    assert!(!shown(&mut window));
    window.shell.gate = Default::default();
    assert!(shown(&mut window));
    window.close()
}
