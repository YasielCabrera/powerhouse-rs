//! The message about a reactor or a store that the window lost.
use super::*;
use ph_runtime::Writer;
use ph_store::{MemoryStore, Store};
use std::sync::atomic::Ordering::SeqCst;

const STORAGE: &str = "Local storage is unusable";
const HELD: &str = "Waiting for another window";
const LOST: &str = "Lost connection to the reactor";

#[test]
fn a_store_that_does_not_answer_can_be_cleared() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let builder = ph_runtime::Builder::new(Config::at(dir.path()));
    let mut window = Window::with(WIDE, builder, two_drives)?;
    // It is over each page, and a dialog is in front of it.
    for page in ["Home", "Settings"] {
        window.shell.connection.writer = Writer::Ready;
        window.choose(page)?;
        assert!(!words(&mut window).contains(STORAGE));
        window.shell.connection.writer = Writer::Waiting;
        let text = wait_for(&mut window, STORAGE)?;
        assert!(text.contains("Clear storage to start over, or reload to retry."));
    }
    window.click("Clear storage")?;
    assert!(window.shell.dialog.is_some());
    wait_for(&mut window, "Are you sure you want to clear the storage?")?;
    window.press(Key::Escape);
    // It goes away when the store answers again.
    window.shell.connection.writer = Writer::Ready;
    assert!(!words(&mut window).contains(STORAGE));
    window.close()?;

    // There is nothing to clear in memory.
    let mut window = Window::open(WIDE, two_drives)?;
    window.shell.connection.writer = Writer::Broken;
    wait_for(&mut window, STORAGE)?;
    let widgets = window.frame(vec![]);
    assert!(!names(&widgets).contains(&"Clear storage"));
    assert!(names(&widgets).contains(&"Reload"));
    window.close()
}

#[test]
fn another_program_with_the_documents_has_a_message() -> Result<()> {
    let _alone = crate::start::ALONE.blocking_lock();
    let store = Arc::new(MemoryStore::default());
    let mut config = Config::in_memory();
    config.lease_ms = 1000;
    let builder = ph_runtime::Builder::new(config).store(store.clone());
    let mut window = Window::with(WIDE, builder, two_drives)?;
    assert!(!words(&mut window).contains(HELD));
    const WRITER: &str = "runtime/writer";
    let runtime = window.runtime.handle().clone();
    runtime.block_on(async {
        let lease = store.lease(WRITER).await?.context("no writer")?;
        store.release_lease(&lease).await?;
        let other = store.acquire_lease(WRITER, "another program", 60_000);
        other.await?;
        anyhow::Ok(())
    })?;
    let page = wait_for(&mut window, HELD)?;
    // The page stays, and the reason too after the work for the window ended.
    assert!(
        page.contains("Close it, then reload to continue."),
        "{page}"
    );
    assert!(page.contains("Archive"), "{page}");
    window.until("the end of the work", |shell| shell.connection.closed)?;
    assert!(words(&mut window).contains(HELD));
    assert!(!crate::start::RELOAD.load(SeqCst));
    window.choose("Reload")?;
    assert!(crate::start::RELOAD.swap(false, SeqCst));
    // It has no lease to give back.
    let _ = window.runtime.block_on(window.end)?;
    Ok(())
}

#[test]
fn work_that_stops_has_a_message() -> Result<()> {
    let mut window = Window::open(WIDE, two_drives)?;
    assert!(!words(&mut window).contains(LOST));
    window.end.abort();
    let page = wait_for(&mut window, LOST)?;
    assert!(page.contains("The background worker stopped responding. Reload to reconnect."));
    Ok(())
}
