//! Documents that the system opens with the app.
//!
//! Windows and Linux start the program with the paths as arguments. macOS
//! sends an Apple event to the running app, also for its first document.
use anyhow::{Context, Result, ensure};
use std::path::Path;

/// A document and an archive of a group.
pub const EXTENSIONS: [&str; 2] = ["phd", "phdm"];

/// Refuse a file that cannot be a document, before the app reads it.
pub(crate) fn check(path: &Path) -> Result<()> {
    known(path, &EXTENSIONS)?;
    fits(path)
}
fn name(path: &Path) -> std::borrow::Cow<'_, str> {
    path.file_name()
        .unwrap_or(path.as_os_str())
        .to_string_lossy()
}
/// Refuse a file without one of these endings. The message names them.
pub(crate) fn known(path: &Path, extensions: &[&str]) -> Result<()> {
    let known = path
        .extension()
        .and_then(|kind| kind.to_str())
        .is_some_and(|kind| extensions.iter().any(|e| e.eq_ignore_ascii_case(kind)));
    ensure!(
        known,
        "{} is not a Powerhouse document. Open a {} file",
        name(path),
        endings(extensions)
    );
    Ok(())
}
/// For example ".phd, .phdm or .zip".
fn endings(extensions: &[&str]) -> String {
    let all: Vec<_> = extensions.iter().map(|e| format!(".{e}")).collect();
    match all.split_last() {
        Some((last, others)) if !others.is_empty() => format!("{} or {last}", others.join(", ")),
        _ => all.concat(),
    }
}
pub(crate) fn fits(path: &Path) -> Result<()> {
    let name = name(path);
    let about = std::fs::metadata(path).with_context(|| format!("cannot read {name}"))?;
    ensure!(about.is_file(), "{name} is not a file");
    ensure!(
        about.len() <= ph_sdk::MAX_ARCHIVE_BYTES,
        "{name} is larger than {} MiB",
        ph_sdk::MAX_ARCHIVE_BYTES / (1024 * 1024)
    );
    Ok(())
}

#[cfg(all(feature = "webview", target_os = "macos"))]
pub(crate) use mac::send;
#[cfg(target_os = "macos")]
pub(crate) use mac::{taken, watch};
#[cfg(not(target_os = "macos"))]
pub(crate) fn watch() {}
#[cfg(not(target_os = "macos"))]
pub(crate) fn taken() -> Vec<std::path::PathBuf> {
    vec![]
}

#[cfg(target_os = "macos")]
mod mac {
    use objc2::{
        AnyThread, define_class, msg_send,
        rc::{Allocated, Retained},
        runtime::NSObject,
        sel,
    };
    use objc2_foundation::{
        NSAppleEventDescriptor, NSAppleEventManager, NSNotification, NSNotificationCenter, NSString,
    };
    use std::{
        path::PathBuf,
        sync::{Mutex, Once, PoisonError},
    };

    const CORE_EVENT: u32 = u32::from_be_bytes(*b"aevt");
    const OPEN_DOCUMENTS: u32 = u32::from_be_bytes(*b"odoc");
    const DIRECT_OBJECT: u32 = u32::from_be_bytes(*b"----");

    static OPENED: Mutex<Vec<PathBuf>> = Mutex::new(vec![]);
    /// The documents since the last call.
    pub(crate) fn taken() -> Vec<PathBuf> {
        std::mem::take(&mut *OPENED.lock().unwrap_or_else(PoisonError::into_inner))
    }

    define_class!(
        // SAFETY: NSObject has no requirements for a subclass, and this one
        // has no state and no Drop.
        #[unsafe(super(NSObject))]
        #[name = "PowerhouseDocuments"]
        struct Documents;
        impl Documents {
            #[unsafe(method_id(init))]
            fn init(this: Allocated<Self>) -> Option<Retained<Self>> {
                let this = this.set_ivars(());
                unsafe { msg_send![super(this), init] }
            }
            #[unsafe(method(started:))]
            fn started(&self, _: Option<&NSNotification>) {
                self.accept();
            }
            #[unsafe(method(open:reply:))]
            fn open(&self, event: &NSAppleEventDescriptor, _: Option<&NSAppleEventDescriptor>) {
                let files = files(event);
                OPENED
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .extend(files);
            }
        }
    );
    impl Documents {
        fn accept(&self) {
            let manager = NSAppleEventManager::sharedAppleEventManager();
            // SAFETY: `open:reply:` takes two descriptors, as the manager
            // expects, and this object lives until the process ends.
            unsafe {
                let _: () = msg_send![
                    &*manager,
                    setEventHandler: self,
                    andSelector: sel!(open:reply:),
                    forEventClass: CORE_EVENT,
                    andEventID: OPEN_DOCUMENTS
                ];
            }
        }
    }
    fn files(event: &NSAppleEventDescriptor) -> Vec<PathBuf> {
        // SAFETY: the type of the argument is a four character code.
        let direct: Option<Retained<NSAppleEventDescriptor>> =
            unsafe { msg_send![event, paramDescriptorForKeyword: DIRECT_OBJECT] };
        let Some(direct) = direct else {
            return vec![];
        };
        let path = |item: &NSAppleEventDescriptor| {
            let path = item.fileURLValue()?.path()?;
            Some(PathBuf::from(path.to_string()))
        };
        // The items of a list start at 1. A single file is not a list.
        match direct.numberOfItems() {
            0 => path(&direct).into_iter().collect(),
            count => (1..=count)
                .filter_map(|n| path(&*direct.descriptorAtIndex(n)?))
                .collect(),
        }
    }
    /// Take each document that the system opens with this app. Call it before
    /// the event loop starts. AppKit sets its own handler during the start, and
    /// that one refuses a document, so replace it right after.
    pub(crate) fn watch() {
        static ONCE: Once = Once::new();
        ONCE.call_once(|| {
            let documents: Retained<Documents> = unsafe { msg_send![Documents::alloc(), init] };
            documents.accept();
            let name = NSString::from_str("NSApplicationWillFinishLaunchingNotification");
            // SAFETY: `started:` takes a notification.
            unsafe {
                NSNotificationCenter::defaultCenter().addObserver_selector_name_object(
                    &documents,
                    sel!(started:),
                    Some(&name),
                    None,
                );
            }
            std::mem::forget(documents);
        });
    }
    /// Stand in for the Finder: this process gets the event that a double
    /// click sends. Launch Services does not take part.
    #[cfg(any(test, feature = "webview"))]
    pub(crate) fn send(paths: &[PathBuf]) -> anyhow::Result<()> {
        use objc2::ClassType;
        use objc2_foundation::{NSError, NSURL};
        let list = NSAppleEventDescriptor::listDescriptor();
        for path in paths {
            let url = NSURL::fileURLWithPath(&NSString::from_str(&path.to_string_lossy()));
            let item = NSAppleEventDescriptor::descriptorWithFileURL(&url);
            list.insertDescriptor_atIndex(&item, 0);
        }
        let target = NSAppleEventDescriptor::currentProcessDescriptor();
        // SAFETY: the codes are four characters, the return and transaction IDs
        // are 16 and 32 bits, and no option asks for a reply.
        let sent: Result<Retained<NSAppleEventDescriptor>, _> = unsafe {
            let event: Retained<NSAppleEventDescriptor> = msg_send![
                NSAppleEventDescriptor::class(),
                appleEventWithEventClass: CORE_EVENT,
                eventID: OPEN_DOCUMENTS,
                targetDescriptor: &*target,
                returnID: -1i16,
                transactionID: 0i32
            ];
            let _: () = msg_send![
                &*event,
                setParamDescriptor: &*list,
                forKeyword: DIRECT_OBJECT
            ];
            msg_send![&*event, sendEventWithOptions: 1usize, timeout: 5f64, error: _]
        };
        sent.map(|_| ())
            .map_err(|e: Retained<NSError>| anyhow::anyhow!("{e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn only_small_document_files_are_accepted() {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str| dir.path().join(name);
        for name in ["a.phd", "Sprint 1.sprint.PHD", "group.phdm"] {
            fs::write(path(name), b"zip").unwrap();
            check(&path(name)).unwrap();
        }
        fs::write(path("notes.txt"), b"").unwrap();
        fs::write(path("phd"), b"").unwrap();
        fs::create_dir(path("folder.phd")).unwrap();
        let large = fs::File::create(path("large.phd")).unwrap();
        large.set_len(ph_sdk::MAX_ARCHIVE_BYTES + 1).unwrap();
        for (name, reason) in [
            ("notes.txt", "Open a .phd or .phdm file"),
            ("phd", "Open a .phd or .phdm file"),
            ("folder.phd", "is not a file"),
            ("missing.phd", "cannot read missing.phd"),
            ("large.phd", "larger than 64 MiB"),
        ] {
            let error = check(&path(name)).unwrap_err().to_string();
            assert!(error.contains(reason), "{error}");
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn an_open_event_of_the_system_names_its_documents() {
        watch();
        let files = ["/data/Field notes #1.phd", "/data/b.phdm"].map(std::path::PathBuf::from);
        mac::send(&files).unwrap();
        assert_eq!(taken(), files);
        assert!(taken().is_empty());
    }
}
