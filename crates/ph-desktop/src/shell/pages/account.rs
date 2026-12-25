//! The popover of the account.
use super::*;

const ADDRESS: &str = "0x52908400098527886E0F7030069857D2E4169EE7";

#[test]
fn the_popover_of_a_guest_has_one_button() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    let before = window.frame(vec![]).len();
    window.choose("Open Account")?;
    let widgets = window.frame(vec![]);
    assert_eq!(widgets.len(), before + 1, "{:?}", names(&widgets));
    assert!(names(&widgets).contains(&"Connect"));
    window.press(Key::Escape);
    assert_eq!(window.frame(vec![]).len(), before);
    // A click beside it also closes it, and a second click on its button.
    window.click("Open Account")?;
    assert_eq!(window.frame(vec![]).len(), before + 1);
    window.point(pos2(700., 700.), Some(true));
    window.point(pos2(700., 700.), Some(false));
    assert_eq!(window.frame(vec![]).len(), before);
    window.click("Open Account")?;
    window.click("Open Account")?;
    assert_eq!(window.frame(vec![]).len(), before);
    // The browser would open now. This window has no place for an account.
    window.click("Open Account")?;
    window.click("Connect")?;
    wait_for(&mut window, "This workspace exists only in memory")?;
    assert_eq!(
        window.frame(vec![]).len(),
        before + 1,
        "the message has a button"
    );
    window.close()
}

#[test]
fn the_popover_of_a_person_has_their_name_and_address() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    window.frame(vec![]);
    let show = |window: &mut Window, expires_at: i64| {
        let mut data = (*window.shell.data).clone();
        data.account.address = ADDRESS.into();
        data.account.name = Some("Ada".into());
        data.account.expires_at = Some(expires_at);
        window.shell.data = Arc::new(data);
    };
    show(&mut window, i64::MAX);
    window.click("Open Account, Ada")?;
    let page = words(&mut window);
    for text in ["Ada", "0x52908...69EE7", "View on Etherscan", "Disconnect"] {
        assert!(page.contains(text), "no {text}: {page}");
    }
    assert!(!page.contains("Sign in again"), "{page}");
    window.click("Copy address")?;
    assert!(words(&mut window).contains("Copied to clipboard!"));
    // A sign-in that ended does not take the documents away.
    show(&mut window, 1);
    assert!(words(&mut window).contains("Sign in again"));
    window.click("Disconnect")?;
    assert!(!words(&mut window).contains("View on Etherscan"));
    window.close()
}
