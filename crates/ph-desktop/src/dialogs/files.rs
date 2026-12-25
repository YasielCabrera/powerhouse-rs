//! Documents that the system opens with this app: `OpenFileDocumentsModal` and
//! `open-file-plan.ts` of Connect.
use super::{parts::*, *};
use crate::{
    catalog::names,
    online::Pending,
    uploads::{self, Change, Seen},
};
use ph_drive::{Kind, Listing};
use std::{collections::BTreeSet, path::PathBuf, sync::Arc};

struct File {
    path: PathBuf,
    name: String,
    size: u64,
    /// Only one of them is in memory at a time.
    seen: Option<Pending<Seen>>,
}
/// What the dialog says about a file.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Row {
    Checking,
    Invalid,
    Newer(NewerVersion),
    Ready {
        name: String,
        renamed: bool,
        /// The drive has the document, or one with its name and its type.
        twin: Option<Twin>,
    },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Twin {
    Id,
    Name,
}
/// What a drive has outside of its folders: the ID, the name and the type.
type Taken = Vec<(String, String, Option<String>)>;
type Names = Pending<Result<Taken, String>>;

pub(super) struct OpenFiles {
    files: Vec<File>,
    drive: Option<DocumentKey>,
    /// The names in this drive after this change of the store.
    taken: Option<(DocumentKey, u64, Names)>,
    /// They replace the ones of an earlier change when they are there, so that
    /// an exchange with a server does not stop the person.
    next: Option<(DocumentKey, u64, Names)>,
}
impl OpenFiles {
    pub fn new(paths: Vec<PathBuf>) -> Self {
        let files = paths.into_iter().map(|path| File {
            name: crate::work::file_name(&path),
            size: std::fs::metadata(&path).map_or(0, |about| about.len()),
            path,
            seen: None,
        });
        Self {
            files: files.collect(),
            drive: None,
            taken: None,
            next: None,
        }
    }
    /// Read the files one after the other, and the names in the drive again
    /// after each change of the store.
    fn read(&mut self, ctx: &Context, around: &Around) {
        for file in &mut self.files {
            let seen = file.seen.get_or_insert_with(|| {
                let path = file.path.clone();
                let registry = around.client.reactor().registry();
                let look = move || uploads::look(&path, &registry);
                Pending::new(around.executor, ctx, async move {
                    let seen = tokio::task::spawn_blocking(look).await;
                    seen.unwrap_or(Seen::Invalid)
                })
            });
            if seen.get().is_none() {
                break;
            }
        }
        let drives = &around.data.drives;
        let there = |key: &DocumentKey| drives.iter().any(|item| item.key == *key);
        if !self.drive.as_ref().is_some_and(there) {
            self.drive = drives.first().map(|item| item.key.clone());
        }
        let head = around.data.head;
        let current =
            |(key, of, _): &(DocumentKey, u64, _)| Some(key) == self.drive.as_ref() && *of == head;
        let of = |(key, ..): &(DocumentKey, u64, _)| Some(key) == self.drive.as_ref();
        self.taken.take_if(|taken| !of(taken));
        self.next.take_if(|next| !of(next));
        if let Some(drive) = &self.drive
            && !self.taken.as_ref().is_some_and(current)
            && self.next.is_none()
        {
            let (view, key) = (around.client.read(), drive.clone());
            let work = async move {
                let listing = ph_sdk::listing(&view, &key).await;
                listing.map(taken).map_err(|error| format!("{error:#}"))
            };
            let answer = Pending::new(around.executor, ctx, work);
            self.next = Some((drive.clone(), head, answer));
        }
        if let Some(next) = self.next.take_if(|(.., names)| names.get().is_some()) {
            self.taken = Some(next);
        }
    }
    fn plan(&mut self) -> Vec<Row> {
        let taken = self.taken.as_mut();
        let taken = taken.and_then(|(.., taken)| taken.get()?.as_ref().ok());
        let files = self.files.iter_mut().map(|file| {
            let seen = file.seen.as_mut().and_then(Pending::get);
            (file.name.as_str(), seen.filter(|_| taken.is_some()))
        });
        let empty = vec![];
        plan(files, taken.unwrap_or(&empty))
    }
}
fn taken(listing: Listing) -> Taken {
    let nodes = listing.list(Some(None), None).into_iter();
    let known = |node: &ph_drive::Node| {
        let model = (node.kind == Kind::File).then(|| node.document_type.clone());
        (node.id.clone(), node.name.clone(), model.flatten())
    };
    nodes.map(known).collect()
}
fn plan<'a>(files: impl Iterator<Item = (&'a str, Option<&'a Seen>)>, taken: &Taken) -> Vec<Row> {
    let mut given = BTreeSet::new();
    let mut unique = |base: &str, names: &[&str]| {
        let others = names.iter().copied();
        let others: Vec<_> = others.chain(given.iter().map(String::as_str)).collect();
        let name = names::copy(base, others);
        given.insert(name.clone());
        name
    };
    let row = |(file, seen): (&str, Option<&Seen>)| {
        let stem = file.split('.').next().unwrap_or_default();
        let (id, model, own) = match seen {
            None => return Row::Checking,
            Some(Seen::Invalid) => return Row::Invalid,
            Some(Seen::Newer(newer)) => return Row::Newer(newer.clone()),
            // Its documents get their names in its folders.
            Some(Seen::Folders) => {
                return Row::Ready {
                    name: stem.into(),
                    renamed: false,
                    twin: None,
                };
            }
            Some(Seen::Document { id, model, name }) => (id, model, name),
        };
        let base = if stem.is_empty() { own } else { stem };
        let same = taken.iter().filter(|(.., of)| of.as_ref() == Some(model));
        let same: Vec<_> = same.map(|(_, name, _)| name.as_str()).collect();
        let twin = if same.contains(&base) {
            Some(Twin::Name)
        } else {
            let known = taken.iter().any(|(other, ..)| other == id);
            known.then_some(Twin::Id)
        };
        let name = unique(base, &same);
        Row::Ready {
            renamed: name != base,
            name,
            twin,
        }
    };
    files.map(row).collect()
}
/// What Connect writes below the name of a file, and whether it is an error.
fn note(row: &Row) -> Option<(String, bool)> {
    Some(match row {
        Row::Checking => ("Checking…".into(), false),
        Row::Invalid => ("File is not a valid Powerhouse document".into(), true),
        Row::Newer(NewerVersion {
            model,
            required: version,
            ..
        }) => {
            let note = format!("Requires version {version} of {model} — update the package");
            (note, true)
        }
        Row::Ready {
            name,
            twin: Some(Twin::Name),
            ..
        } => {
            let note = format!("Already in this drive — will be imported as \"{name}\"");
            (note, false)
        }
        Row::Ready {
            twin: Some(Twin::Id),
            ..
        } => {
            let note = "Already in this drive — a copy will be created";
            (note.into(), false)
        }
        Row::Ready {
            name,
            renamed: true,
            ..
        } => {
            let note = format!("Renamed to \"{name}\" to avoid a name clash");
            (note, false)
        }
        Row::Ready { .. } => return None,
    })
}
impl Card for OpenFiles {
    fn show(&mut self, ctx: &Context, around: &mut Around) -> Next {
        self.read(ctx, around);
        let rows = self.plan();
        let ready = rows.iter().any(|row| matches!(row, Row::Ready { .. }));
        let checking = rows.contains(&Row::Checking);
        let renamed = |row: &Row| matches!(row, Row::Ready { renamed: true, .. });
        let failed = self.taken.as_mut().and_then(|(.., taken)| {
            let taken = taken.get()?;
            taken.as_ref().err().cloned()
        });
        let sheet = Sheet::new(520.);
        let room = (sheet.room(ctx) - 260.).max(80.);
        let shown = sheet.show(ctx, Id::unique("workspace-dialog"), |ui| {
            ui.spacing_mut().item_spacing = Vec2::ZERO;
            let t = Tokens::of(ui);
            modal_title(
                ui,
                match self.files.len() {
                    1 => "Open document",
                    _ => "Open documents",
                },
            );
            ui.add_space(8. + 16.);
            let list = ScrollArea::vertical().max_height(room);
            list.min_scrolled_height(room).show(ui, |ui| {
                for (i, (file, row)) in self.files.iter().zip(&rows).enumerate() {
                    if i > 0 {
                        ui.add_space(4.);
                    }
                    let frame = Frame::new().inner_margin(Margin::symmetric(12, 8));
                    frame.show(ui, |ui| self::file(ui, file, row));
                }
            });
            ui.add_space(16.);
            if around.data.drives.is_empty() {
                ui.add_space(8. + 16.);
                ui.vertical_centered(|ui| {
                    let words = "No drives available yet — remote drives may still be loading. Create a drive to import into, or try again in a moment.";
                    ui.set_max_width(440.);
                    write(ui, words, Line::new(16., 400., t.foreground), 24.);
                });
                ui.add_space(16. + 32.);
                return modal_buttons(ui, "Cancel", "Create drive", true);
            }
            let line = Line::new(14., 400., t.muted_foreground);
            write(ui, "Choose the drive to import into:", line, 20.);
            ui.add_space(8.);
            let drives = around.data.drives.iter().map(|item| Choice {
                icon: Some((
                    crate::shell::drive_icon(around.data, &item.key),
                    32.,
                )),
                ..Choice::new(Some(item.key.clone()), item.title.clone())
            });
            let drives: Vec<_> = drives.collect();
            let name = "Drive to import into";
            combobox(ui, "import-drive", name, &mut self.drive, &drives);
            problem(ui, &failed);
            ui.add_space(32.);
            let import = if rows.iter().any(renamed) {
                "Rename and import"
            } else {
                "Import"
            };
            modal_buttons(ui, "Cancel", import, ready && !checking)
        });
        match shown.inner {
            Some(true) if around.data.drives.is_empty() => return Next::Open(Dialog::Drive),
            Some(true) => (),
            Some(false) => return Next::Taken,
            None if shown.should_close() => return Next::Taken,
            None => return Next::Stay,
        }
        let Some(drive) = self.drive.clone() else {
            return Next::Stay;
        };
        let files = std::mem::take(&mut self.files).into_iter().zip(rows);
        let files = files.filter_map(|(file, row)| match row {
            Row::Ready { name, .. } => Some((file.path, name)),
            _ => None,
        });
        let files = files.collect();
        around.commands.send(Command::Location {
            drive: Some(drive.clone()),
            folder: None,
        });
        let import = Change::Into { drive, files };
        around.commands.send(Command::Upload(import));
        Next::Taken
    }
}
fn file(ui: &mut Ui, file: &File, row: &Row) {
    let t = Tokens::of(ui);
    let size = uploads::size(file.size);
    let size = Line::new(14., 400., t.muted_foreground).galley(ui, &size);
    let (rect, _) = ui.allocate_exact_size(vec2(ui.available_width(), 20.), Sense::hover());
    let draw = |galley: Arc<Galley>, left: f32, color| {
        let at = pos2(left, rect.center().y - galley.rect.center().y);
        ui.painter().galley(at, galley, color);
    };
    let name = Line {
        width: rect.width() - size.size().x - 8.,
        ..Line::new(14., 400., t.foreground)
    };
    draw(name.galley(ui, &file.name), rect.left(), t.foreground);
    let left = rect.right() - size.size().x;
    draw(size, left, t.muted_foreground);
    if let Some((note, error)) = note(row) {
        ui.add_space(2.);
        let color = if error {
            t.destructive
        } else {
            t.muted_foreground
        };
        write(ui, note, Line::new(12., 400., color), 16.);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The cases of `open-file-plan.test.ts`.
    #[test]
    fn a_file_gets_a_name_that_the_drive_does_not_have() {
        let node = |id: &str, name: &str, model: &str| {
            let model = (!model.is_empty()).then(|| model.to_owned());
            (id.to_owned(), name.to_owned(), model)
        };
        let taken = vec![
            node("doc-1", "Plan", "lab/sprint"),
            node("doc-2", "Plan (copy) 1", "lab/sprint"),
            node("doc-3", "Budget", "lab/ledger"),
            node("folder", "Report", ""),
        ];
        let document = |id: &str, name: &str| Seen::Document {
            id: id.into(),
            model: "lab/sprint".into(),
            name: name.into(),
        };
        let newer = Seen::Newer(NewerVersion {
            model: "lab/sprint".into(),
            required: 9,
            installed: vec![1],
        });
        let files = [
            ("Plan.sprint.phd", Some(document("new", "Plan"))),
            // The same name in one batch.
            ("Plan.phd", Some(document("new-2", "Plan"))),
            ("Copy of it.phd", Some(document("doc-1", "Plan"))),
            // Another type and a folder can have the name.
            ("Budget.phd", Some(document("new-3", "Budget"))),
            ("Report.phd", Some(document("new-4", "Report"))),
            ("Fresh.phd", Some(document("new-5", "A"))),
            ("Fresh.zip", Some(document("new-6", "B"))),
            (".phd", Some(document("new-7", "Its own name"))),
            ("a.phd", None),
            ("b.phd", Some(Seen::Invalid)),
            ("c.phd", Some(newer)),
        ];
        let known = files.iter().map(|(name, seen)| (*name, seen.as_ref()));
        let rows = plan(known, &taken);
        let notes: Vec<_> = rows
            .iter()
            .map(|row| note(row).map(|(note, _)| note))
            .collect();
        let notes: Vec<_> = notes.iter().map(Option::as_deref).collect();
        let copy = |n| format!("Already in this drive — will be imported as \"Plan (copy) {n}\"");
        assert_eq!(
            notes,
            [
                Some(copy(2).as_str()),
                Some(copy(3).as_str()),
                Some("Already in this drive — a copy will be created"),
                None,
                None,
                None,
                Some("Renamed to \"Fresh (copy) 1\" to avoid a name clash"),
                None,
                Some("Checking…"),
                Some("File is not a valid Powerhouse document"),
                Some("Requires version 9 of lab/sprint — update the package"),
            ]
        );
        let name = |row: &Row| match row {
            Row::Ready { name, .. } => name.clone(),
            _ => String::new(),
        };
        assert_eq!(name(&rows[2]), "Copy of it");
        assert_eq!(name(&rows[7]), "Its own name");
    }
}
