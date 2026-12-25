//! The files that a person drops on an open drive. They wait in one queue, and
//! only one of them is in memory at a time, also when the person cancels it.
use crate::{
    start::open,
    work::{self, Turns},
    workspace::{ARCHIVES, Preferences, file_name, is_drive},
};
use anyhow::{Context, Result, bail, ensure};
use ph_sdk::{
    Archive, CancellationToken, Client, DocumentKey, DriveLayout, MAX_ARCHIVE_BYTES, Registry,
};
use std::{
    collections::BTreeMap,
    fmt,
    fs::File,
    io::{Read, Seek},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use uuid::Uuid;
use zip::ZipArchive;

/// The number of files that one archive can have. Its names are in memory.
const MOST: usize = 50_000;

/// A file on its way into a drive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Upload {
    pub id: u64,
    pub drive: DocumentKey,
    /// The name of the file.
    pub name: String,
    pub size: u64,
    /// The model of the document, when the app has read it.
    pub model: Option<String>,
    pub stage: Stage,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stage {
    Waiting,
    /// The part that is ready, in percent.
    Running(u8),
    Done(DocumentKey),
    /// The folder has the same document, or one with its name and its model.
    /// `Change::Copy` continues it.
    Exists,
    Failed(String),
}
/// What a person does with the files of the open drive.
#[derive(Clone, Debug)]
pub enum Change {
    /// Import these files into the open folder, one after the other.
    Add(Vec<PathBuf>),
    /// Import these files into the drive itself, each with this name. A drive
    /// that has a document already gets a copy.
    Into {
        drive: DocumentKey,
        files: Vec<(PathBuf, String)>,
    },
    /// Import this file as a copy, because the folder has its document already.
    Copy(u64),
    /// Take a file off the list. If it waits, the app does not import it.
    Cancel(u64),
    /// The same for all files of this drive.
    Clear(DocumentKey),
}
/// An open archive. To open one reads the names of all its files.
type Directory = Arc<Mutex<ZipArchive<File>>>;
#[derive(Clone)]
enum Source {
    File(PathBuf),
    /// A document in an archive with folders.
    Part {
        archive: Directory,
        name: String,
    },
}
#[derive(Clone)]
struct Entry {
    upload: Arc<Upload>,
    source: Source,
    folder: Option<String>,
    /// Import it although the folder has it already.
    copy: bool,
    /// The name of the document, if it is not the one of the file.
    title: Option<String>,
}
/// Whether a folder has a document already. The catalog of the window knows it.
pub(crate) struct Question {
    pub drive: DocumentKey,
    pub folder: Option<String>,
    pub id: String,
    pub name: String,
    pub model: String,
    pub answer: oneshot::Sender<Result<bool>>,
}
enum News {
    Model(String),
    Progress(u8),
    Question(Question),
}
enum End {
    Done(DocumentKey),
    Exists,
    Cancelled,
    /// The file is an archive with folders. These are its documents.
    Parts(Vec<Entry>),
}
struct Running {
    id: u64,
    token: CancellationToken,
    news: mpsc::UnboundedReceiver<News>,
    task: JoinHandle<Result<End>>,
}
#[derive(Default)]
pub(crate) struct Uploads {
    entries: Vec<Entry>,
    last: u64,
    running: Option<Running>,
    /// Why the last file failed, if its document needs a newer package.
    newer: Option<NewerVersion>,
}
impl Drop for Uploads {
    fn drop(&mut self) {
        if let Some(running) = &self.running {
            running.task.abort();
        }
    }
}
impl Uploads {
    pub fn apply(&mut self, change: Change, prefs: &Preferences) {
        match change {
            Change::Add(paths) => {
                if let Some(drive) = &prefs.drive {
                    self.add(drive, prefs.folder.as_deref(), paths);
                }
            }
            Change::Into { drive, files } => {
                for (path, title) in files {
                    let mut entry = file(&drive, None, path);
                    entry.copy = true;
                    entry.title = Some(title);
                    self.insert(self.entries.len(), entry);
                }
            }
            Change::Copy(id) => self.copy(id),
            Change::Cancel(id) => self.remove(|upload| upload.id == id),
            Change::Clear(drive) => self.remove(|upload| upload.drive == drive),
        }
    }
    fn add(&mut self, drive: &DocumentKey, folder: Option<&str>, paths: Vec<PathBuf>) {
        for path in paths {
            self.insert(self.entries.len(), file(drive, folder, path));
        }
    }
    /// The answer comes only once.
    pub fn newer(&mut self) -> Option<NewerVersion> {
        self.newer.take()
    }
    fn insert(&mut self, at: usize, mut entry: Entry) {
        self.last += 1;
        Arc::make_mut(&mut entry.upload).id = self.last;
        self.entries.insert(at, entry);
    }
    pub fn list(&self) -> Vec<Arc<Upload>> {
        self.entries
            .iter()
            .map(|entry| entry.upload.clone())
            .collect()
    }
    fn position(&self, id: u64) -> Option<usize> {
        self.entries.iter().position(|entry| entry.upload.id == id)
    }
    fn change(&mut self, id: u64, change: impl FnOnce(&mut Upload)) {
        if let Some(i) = self.position(id) {
            change(Arc::make_mut(&mut self.entries[i].upload));
        }
    }
    fn copy(&mut self, id: u64) {
        let Some(i) = self.position(id) else { return };
        if self.entries[i].upload.stage == Stage::Exists {
            self.entries[i].copy = true;
            self.change(id, |upload| upload.stage = Stage::Waiting);
        }
    }
    pub fn clear(&mut self) {
        self.remove(|_| true);
    }
    /// The file that runs ends before the next one starts.
    fn remove(&mut self, which: impl Fn(&Upload) -> bool) {
        self.entries.retain(|entry| !which(&entry.upload));
        if let Some(running) = &self.running
            && self.position(running.id).is_none()
        {
            running.token.cancel();
        }
    }
    /// Whether no file runs and none waits for its turn.
    pub fn idle(&self) -> bool {
        self.running.is_none()
    }
    /// Start the next file if none is running.
    pub fn start(&mut self, client: &Client, turns: &Turns) -> bool {
        if self.running.is_some() {
            return false;
        }
        let mut entries = self.entries.iter();
        let next = entries.find(|entry| entry.upload.stage == Stage::Waiting);
        let Some(entry) = next.cloned() else {
            return false;
        };
        let id = entry.upload.id;
        self.change(id, |upload| upload.stage = Stage::Running(0));
        let token = CancellationToken::new();
        let (report, news) = mpsc::unbounded_channel();
        let import = Import {
            client: client.clone(),
            token: token.clone(),
            report,
            entry,
        };
        let turns = turns.clone();
        let task = tokio::spawn(async move {
            let _turn = turns.lock_owned().await;
            import.run().await
        });
        self.running = Some(Running {
            id,
            token,
            news,
            task,
        });
        true
    }
    /// Wait until the list changes, or until a file needs an answer.
    pub async fn next(&mut self) -> Option<Question> {
        let Some(running) = &mut self.running else {
            return std::future::pending().await;
        };
        let id = running.id;
        let news = tokio::select! {
            biased;
            Some(news) = running.news.recv() => Ok(news),
            end = &mut running.task => Err(end),
        };
        let end = match news {
            Ok(News::Question(question)) => return Some(question),
            Ok(News::Model(model)) => {
                self.change(id, |upload| upload.model = Some(model));
                return None;
            }
            Ok(News::Progress(part)) => {
                self.change(id, |upload| upload.stage = Stage::Running(part));
                return None;
            }
            Err(end) => end,
        };
        self.running = None;
        let stage = match end.map_err(Into::into).flatten() {
            Ok(End::Parts(parts)) => {
                if let Some(at) = self.position(id) {
                    let after = self.entries.split_off(at + 1);
                    self.entries.pop();
                    for part in parts {
                        self.insert(self.entries.len(), part);
                    }
                    self.entries.extend(after);
                }
                return None;
            }
            Ok(End::Cancelled) => return None,
            Ok(End::Done(key)) => Stage::Done(key),
            Ok(End::Exists) => Stage::Exists,
            Err(error) => {
                self.newer = error.downcast_ref().cloned();
                Stage::Failed(format!("{error:#}"))
            }
        };
        self.change(id, |upload| upload.stage = stage);
        None
    }
}
fn file(drive: &DocumentKey, folder: Option<&str>, path: PathBuf) -> Entry {
    let size = std::fs::metadata(&path).map_or(0, |about| about.len());
    let name = work::file_name(&path);
    entry(drive, folder, name, size, Source::File(path))
}
fn entry(
    drive: &DocumentKey,
    folder: Option<&str>,
    name: String,
    size: u64,
    source: Source,
) -> Entry {
    Entry {
        upload: Arc::new(Upload {
            id: 0,
            drive: drive.clone(),
            name,
            size,
            model: None,
            stage: Stage::Waiting,
        }),
        source,
        folder: folder.map(str::to_owned),
        copy: false,
        title: None,
    }
}

/// The document needs a version of its model that no package brings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewerVersion {
    pub model: String,
    pub required: u32,
    pub installed: Vec<u32>,
}
impl fmt::Display for NewerVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            model, required, ..
        } = self;
        let versions: Vec<_> = self.installed.iter().map(u32::to_string).collect();
        let s = if versions.len() > 1 { "s" } else { "" };
        write!(
            f,
            "This document was created with version {required} of \"{model}\", but this Connect instance only has version{s} {} installed. Update the package that provides \"{model}\" to open this document.",
            versions.join(", ")
        )
    }
}
impl std::error::Error for NewerVersion {}
/// Refuse a document that a newer version of an installed model wrote.
pub(crate) fn check_version(archive: &Archive, registry: &Registry) -> Result<(), NewerVersion> {
    let model = archive.header["documentType"].as_str().unwrap_or_default();
    let rows = archive.operations.get("document").into_iter().flatten();
    let upgrades = rows.filter(|row| row.action.kind == "UPGRADE_DOCUMENT" && row.error.is_none());
    let versions = upgrades.filter_map(|row| row.action.input["toVersion"].as_u64());
    let required = versions.max().and_then(|version| version.try_into().ok());
    let installed = registry.registered().filter(|known| known.id() == model);
    let installed: Vec<_> = installed.map(|known| known.version()).collect();
    match required {
        Some(required) if !installed.is_empty() && !installed.contains(&required) => {
            Err(NewerVersion {
                model: model.into(),
                required,
                installed,
            })
        }
        _ => Ok(()),
    }
}
/// What a file has, before a person imports it.
#[derive(Clone, Debug)]
pub(crate) enum Seen {
    Invalid,
    /// An archive with folders.
    Folders,
    Newer(NewerVersion),
    Document {
        id: String,
        model: String,
        name: String,
    },
}
/// This waits for the disk.
pub(crate) fn look(path: &Path, registry: &Registry) -> Seen {
    let source = Source::File(path.to_owned());
    let archive = match read(&source, &CancellationToken::new()) {
        Err(_) => return Seen::Invalid,
        Ok(Content::Parts(..)) => return Seen::Folders,
        Ok(Content::Document(archive)) => archive,
    };
    if let Err(newer) = check_version(&archive, registry) {
        return Seen::Newer(newer);
    }
    let text = |name: &str| archive.header[name].as_str().unwrap_or_default().to_owned();
    Seen::Document {
        id: text("id"),
        model: text("documentType"),
        name: text("name"),
    }
}

/// The size as Connect writes it.
pub(crate) fn size(bytes: u64) -> String {
    let mut value = bytes as f64;
    let mut units = ["Bytes", "KB", "MB", "GB"].into_iter();
    let mut unit = units.next().unwrap_or_default();
    while value >= 1024.
        && let Some(next) = units.next()
    {
        value /= 1024.;
        unit = next;
    }
    format!("{} {unit}", (value * 100.).round() / 100.)
}

/// What a file has inside.
enum Content {
    Document(Box<Archive>),
    /// The names and the sizes of the files in an archive with folders.
    Parts(Directory, Vec<(String, u64)>),
}
fn is_document(zip: &ZipArchive<impl Read + Seek>) -> bool {
    let parts = ["header.json", "state.json", "operations.json"];
    let mut parts = parts.iter();
    parts.all(|name| zip.index_for_name(name).is_some())
}
fn part(zip: &mut ZipArchive<File>, name: &str) -> Result<Vec<u8>> {
    let mut bytes = vec![];
    let file = zip.by_name(name)?;
    file.take(MAX_ARCHIVE_BYTES + 1).read_to_end(&mut bytes)?;
    Ok(bytes)
}
fn read(source: &Source, token: &CancellationToken) -> Result<Content> {
    let bytes = match source {
        Source::Part { archive, name } => {
            let mut zip = archive.lock().unwrap_or_else(|error| error.into_inner());
            part(&mut zip, name)?
        }
        Source::File(path) => {
            open::known(path, &ARCHIVES)?;
            let Ok(mut zip) = ZipArchive::new(File::open(path)?) else {
                bail!("The file is not a Powerhouse document");
            };
            if !is_document(&zip) {
                let parts = parts(&mut zip, token)?;
                return Ok(Content::Parts(Arc::new(Mutex::new(zip)), parts));
            }
            open::fits(path)?;
            std::fs::read(path)?
        }
    };
    Ok(Content::Document(Box::new(Archive::decode(&bytes)?)))
}
/// The documents in an archive with folders. Connect also refuses an archive
/// without a document, before it makes a folder.
fn parts(zip: &mut ZipArchive<File>, token: &CancellationToken) -> Result<Vec<(String, u64)>> {
    ensure!(zip.len() <= MOST, "The archive has more than {MOST} files");
    let mut all = vec![];
    for i in 0..zip.len() {
        let file = zip.by_index_raw(i)?;
        let name = file.name()?;
        let last = name.rsplit('/').next().unwrap_or_default();
        // A file manager adds files of its own.
        if !file.is_dir() && !last.starts_with('.') && !name.starts_with("__MACOSX/") {
            all.push((name.into_owned(), file.size()));
        }
    }
    for (name, _) in &all {
        // Each of these can have the size of the largest document.
        ensure!(!token.is_cancelled(), "The import was cancelled");
        let mut start = [0; 2];
        let short = zip.by_name(name)?.read_exact(&mut start).is_err();
        if short || start != *b"PK" {
            continue;
        }
        let bytes = part(zip, name)?;
        let inner = ZipArchive::new(std::io::Cursor::new(bytes));
        if inner.is_ok_and(|inner| is_document(&inner)) {
            return Ok(all);
        }
    }
    bail!("Archive contains no Powerhouse documents")
}
/// The name for the document. The file has the name that the person gave it, but
/// not with each character of the document.
fn title(archive: &Archive, file: &str) -> String {
    let own = archive.header["name"].as_str().unwrap_or_default();
    let stem = |name: &str| name.split('.').next().unwrap_or_default().to_owned();
    let given = stem(file);
    if given.is_empty() || stem(&file_name(own, None)) == given {
        own.into()
    } else {
        given
    }
}

struct Import {
    client: Client,
    token: CancellationToken,
    report: mpsc::UnboundedSender<News>,
    entry: Entry,
}
impl Import {
    fn progress(&self, part: u8) {
        let _ = self.report.send(News::Progress(part));
    }
    async fn run(self) -> Result<End> {
        if self.token.is_cancelled() {
            return Ok(End::Cancelled);
        }
        let (source, token) = (self.entry.source.clone(), self.token.clone());
        let content = tokio::task::spawn_blocking(move || read(&source, &token)).await?;
        if self.token.is_cancelled() {
            return Ok(End::Cancelled);
        }
        let archive = match content? {
            Content::Document(archive) => archive,
            Content::Parts(archive, parts) => return self.parts(archive, parts).await,
        };
        let model = archive.header["documentType"].as_str();
        let model = model.context("missing document type")?.to_owned();
        let _ = self.report.send(News::Model(model.clone()));
        check_version(&archive, &self.client.reactor().registry())?;
        self.progress(20);
        let id = archive.key()?.document_id;
        if !self.entry.copy && self.exists(&archive, &id, &model).await? {
            return Ok(End::Exists);
        }
        if self.token.is_cancelled() {
            return Ok(End::Cancelled);
        }
        let given = self.entry.title.clone();
        let name = given.unwrap_or_else(|| title(&archive, &self.entry.upload.name));
        let client = &self.client;
        let mut document = if client.is_document_id_taken(&id).await? {
            client.import_copy(*archive, &name).await?
        } else {
            client.import_archive(*archive).await?.document
        };
        self.progress(80);
        // The person took it back while it was stored. It is in the list of all
        // documents then, as with each other import.
        if self.token.is_cancelled() {
            return Ok(End::Cancelled);
        }
        let key = document.key();
        if document.header.name != name {
            // A document that this person cannot change keeps its name.
            document = client.rename(&key, &name).await.unwrap_or(document);
        }
        if !is_drive(&model) {
            let folder = self.entry.folder.clone();
            work::place(client, &document, &self.entry.upload.drive, folder).await?;
        }
        Ok(End::Done(key))
    }
    async fn exists(&self, archive: &Archive, id: &str, model: &str) -> Result<bool> {
        let (answer, answered) = oneshot::channel();
        let name = archive.header["name"].as_str().unwrap_or_default();
        let question = Question {
            drive: self.entry.upload.drive.clone(),
            folder: self.entry.folder.clone(),
            id: id.into(),
            name: name.into(),
            model: model.into(),
            answer,
        };
        ensure!(
            self.report.send(News::Question(question)).is_ok(),
            "the window closed"
        );
        answered.await?
    }
    /// Make the folders of an archive in the drive. A folder that is there
    /// already gets the documents.
    async fn parts(self, archive: Directory, parts: Vec<(String, u64)>) -> Result<End> {
        let drive = &self.entry.upload.drive;
        let document = self.client.read().require(drive).await?;
        let layout = DriveLayout::read(&document)?;
        let mut known = BTreeMap::<(Option<String>, String), String>::new();
        for folder in layout.folders().list(None, None) {
            let place = (folder.parent_folder.clone(), folder.name.clone());
            known.entry(place).or_insert(folder.id.clone());
        }
        let space = self.client.drive(drive);
        let mut entries = vec![];
        for (path, size) in parts {
            let mut folder = self.entry.folder.clone();
            let mut names = path.split('/').filter(|name| !name.is_empty());
            let file = names.next_back().unwrap_or_default();
            for name in names {
                if self.token.is_cancelled() {
                    return Ok(End::Cancelled);
                }
                let place = (folder, name.to_owned());
                folder = Some(match known.get(&place) {
                    Some(id) => id.clone(),
                    None => {
                        let id = Uuid::now_v7().to_string();
                        space.put_folder(&id, name, place.0.as_deref()).await?;
                        known.insert(place, id.clone());
                        id
                    }
                });
            }
            let source = Source::Part {
                archive: archive.clone(),
                name: path.clone(),
            };
            entries.push(entry(drive, folder.as_deref(), file.into(), size, source));
        }
        Ok(End::Parts(entries))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_runtime::{Config, Runtime};

    #[tokio::test]
    async fn only_a_session_takes_uploads() -> Result<()> {
        let runtime = Runtime::open(Config::in_memory()).await?;
        let mut ws = crate::Workspace::open(runtime).await?;
        let command = crate::workspace::Command::Upload(Change::Cancel(1));
        assert!(ws.apply(command).await.is_err());
        ws.close().await
    }

    #[test]
    fn a_cancelled_archive_reads_no_more_documents() -> Result<()> {
        use std::io::Write;
        let mut zip = zip::ZipWriter::new(tempfile::tempfile()?);
        zip.start_file("a.phd", zip::write::SimpleFileOptions::default())?;
        zip.write_all(b"PK, but no document")?;
        let mut zip = ZipArchive::new(zip.finish()?)?;
        let token = CancellationToken::new();
        let error = |result: Result<_>| result.map(|_: Vec<_>| ()).unwrap_err().to_string();
        assert!(error(parts(&mut zip, &token)).contains("no Powerhouse documents"));
        token.cancel();
        assert!(error(parts(&mut zip, &token)).contains("cancelled"));
        Ok(())
    }
}
