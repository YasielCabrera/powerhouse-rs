//! The dialogs with one question or one message.
use super::{parts::*, *};
use crate::online::Pending;
use ph_sync::SyncStatus;

/// `DocumentVersionUnsupportedModal.tsx`.
pub(super) struct Newer(pub crate::uploads::NewerVersion);
impl Card for Newer {
    fn show(&mut self, ctx: &Context, _: &mut Around) -> Next {
        let question = Confirmation {
            title: "Document version not supported",
            body: &self.0.to_string(),
            cancel: "Close",
            confirm: "Show packages",
            nested: false,
        };
        match question.show(ctx, |_| (true, false)) {
            Some(true) => Next::Packages,
            Some(false) => Next::Close,
            None => Next::Stay,
        }
    }
}

/// What is lost without this computer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Alone {
    documents: usize,
    drives: usize,
    /// These are in a drive of a server, but the server does not have all of
    /// them.
    unsent: usize,
}
/// `ClearStorageModal.tsx`. It also says what no server has.
#[derive(Default)]
pub(super) struct ClearStorage {
    count: Option<Pending<Result<Alone, String>>>,
    loading: bool,
}
impl ClearStorage {
    fn count(ctx: &Context, around: &Around) -> Pending<Result<Alone, String>> {
        let items = around.data.documents.clone();
        let channels = around.data.prefs.peers.iter();
        let channels: Vec<_> = channels.map(|peer| peer.id.clone()).collect();
        let sync = around.online.sync.clone();
        Pending::new(around.executor, ctx, async move {
            // Only the documents that an exchange selects are in the answer.
            let known = sync.statuses(&channels).await;
            let known = known.map_err(|error| format!("{error:#}"))?;
            let mut alone = Alone::default();
            for item in items.iter() {
                match known.get(&item.key.document_id) {
                    None if is_drive(&item.model) => alone.drives += 1,
                    None => alone.documents += 1,
                    Some(SyncStatus::Synced | SyncStatus::Incoming) => (),
                    Some(_) => alone.unsent += 1,
                }
            }
            Ok(alone)
        })
    }
}
fn alone(count: Option<&Result<Alone, String>>) -> String {
    let number = |n: usize, name: &str| match n {
        0 => None,
        1 => Some(format!("1 {name}")),
        n => Some(format!("{n} {name}s")),
    };
    let alone = match count {
        None => return "Counting the documents that are only on this computer…".into(),
        Some(Err(error)) => {
            return format!(
                "The app could not count the documents that are only on this computer: {error}"
            );
        }
        Some(Ok(alone)) => alone,
    };
    let mut text = vec![];
    let names = [
        number(alone.drives, "drive"),
        number(alone.documents, "document"),
    ];
    let names: Vec<_> = names.into_iter().flatten().collect();
    if !names.is_empty() {
        let (exist, they) = match alone.drives + alone.documents {
            1 => ("exists", "it is"),
            _ => ("exist", "they are"),
        };
        let names = names.join(" and ");
        text.push(format!(
            "{names} {exist} only on this computer. Without a server {they} gone."
        ));
    }
    if let Some(unsent) = number(alone.unsent, "document") {
        let are = if alone.unsent == 1 {
            "is new or has"
        } else {
            "are new or have"
        };
        text.push(format!("{unsent} {are} changes that no server has yet."));
    }
    if text.is_empty() {
        return "Each document is also on a server.".into();
    }
    text.join(" ")
}
impl Card for ClearStorage {
    fn show(&mut self, ctx: &Context, around: &mut Around) -> Next {
        let count = self.count.get_or_insert_with(|| Self::count(ctx, around));
        let count = count.get();
        let question = Confirmation {
            title: "Clear Storage",
            body: "Are you sure you want to clear the storage? This will remove all previous session data.",
            cancel: "Cancel",
            confirm: "Clear Storage",
            nested: false,
        };
        let answer = question.show(ctx, |ui| {
            ui.add_space(8.);
            let color = Tokens::of(ui).destructive;
            ui.vertical_centered(|ui| {
                ui.set_max_width(320.);
                write(ui, alone(count), Line::new(14., 500., color), 20.);
            });
            (count.is_some() && !self.loading, false)
        });
        match answer {
            Some(true) => {
                self.loading = true;
                Next::Clear
            }
            Some(false) if !self.loading => Next::Close,
            _ => Next::Stay,
        }
    }
}

/// A package gets the rights of the app, so the person sees what it is.
pub(super) struct Install {
    change: crate::packages::Change,
    title: String,
    body: String,
    confirm: &'static str,
    sent: Option<Ticket>,
    problem: Option<String>,
}
impl Install {
    pub fn new(entry: &crate::packages::Entry) -> Self {
        let (name, registry) = (entry.name.clone(), entry.registry.clone());
        let version = entry.update.as_ref().unwrap_or(&entry.version).as_ref();
        let version = version.map_or("without a version".into(), |v| format!("in version {v}"));
        // The files that the configuration names have no registry.
        let source = match registry.starts_with("ph+local:") {
            true => "this computer",
            false => &registry,
        };
        let action = if entry.update.is_some() {
            "Update"
        } else {
            "Install"
        };
        Self {
            title: format!("{action} \"{name}\"?"),
            body: format!(
                "This installs {name} {version} from {source}. A package runs with the rights of this app, so it can read and change your documents. Continue only if you trust its publisher."
            ),
            confirm: action,
            change: crate::packages::Change::Install { name, registry },
            sent: None,
            problem: None,
        }
    }
}
impl Card for Install {
    fn show(&mut self, ctx: &Context, around: &mut Around) -> Next {
        if ended(&mut self.sent, &mut self.problem) {
            return Next::Close;
        }
        let question = Confirmation {
            title: &self.title,
            body: &self.body,
            cancel: "Cancel",
            confirm: self.confirm,
            nested: false,
        };
        let running = self.sent.is_some();
        let answer = question.show(ctx, |ui| {
            if running {
                ui.add_space(12.);
                let line = Line::new(14., 400., Tokens::of(ui).muted_foreground);
                write(ui, format!("{}…", self.change.job()), line, 20.);
            }
            problem(ui, &self.problem);
            (!running, false)
        });
        match answer {
            Some(true) => {
                self.problem = None;
                self.sent = Some(around.commands.ask(Command::Package(self.change.clone())));
                Next::Stay
            }
            Some(false) => Next::Close,
            None => Next::Stay,
        }
    }
}
