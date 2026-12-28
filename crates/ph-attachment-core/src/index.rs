//! Which documents name which files. The index follows the log, so nobody
//! replays a document to find its files.
//!
//! It has every operation that was accepted without an error, also after an undo,
//! as in TypeScript. It keeps where the name is in the input, and the models
//! decide at each read whether that place is an `AttachmentRef`. So a model can
//! come or change later. `ph_reactor::files` has the names of its records, and
//! deletes them together with a document.
use crate::{hash, parse_ref, validate_hash};
use anyhow::Result;
use ph_model::{Model, Registry};
use ph_sdk::{
    Reactor,
    reactor::{
        PURGED,
        files::{BY_DOCUMENT, BY_FILE, FEED, POSITION, TURN, by_document, by_file},
    },
};
use ph_store::{Commit, Entry, Event, Keys, Store};
use ph_wire::MAIN;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{DefaultHasher, Hash, Hasher},
    sync::Arc,
};
use tokio::sync::Mutex;

/// Available files that no document uses, see `unused` in `ph-attachments`.
pub const UNUSED: &str = "attachments.unused";

const PAGE: u32 = 256;
/// The operations that are in memory at once in WebAssembly, where one of them
/// can have megabytes. Small pages cost little if the store does not wait.
const FEW: u32 = 4;
const TRIES: usize = 64;
/// Places in one document for the same file, whoever signed. The ones that a
/// model declares have no limit, because a model only has a few.
const PLACES: usize = 64;
/// The step into a list.
const ELEMENT: &str = "[]";

/// Accepted or received operations that are not in the history yet, and what
/// workflow runs can still read. A name in one of them keeps the file.
const WAITING: &[&str] = &[
    "reactor.input",
    "reactor.dispatch",
    "sync.inbox",
    "sync.quarantine",
    "workflow.runs",
    "workflow.progress",
    "workflow.steps",
    "workflow.waits",
    "workflow.definitions",
    "workflow.links",
    "workflow.callbacks",
    // Sealed, with the names of the files next to it.
    "workflow.run.values.v1",
    "workflow.call.values.v1",
    "workflow.samples",
    "workflow.test.samples",
    "workflow.piece.values",
    "workflow.piece.files",
    "workflow.sources.inbox",
    "workflow.sources.calls",
];

/// An operation that names a file.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Use {
    scope: String,
    action: String,
    /// The fields of the input that lead to the reference.
    path: Vec<String>,
    /// The app and the account of the signature.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    by: Option<String>,
}
impl Use {
    fn place(&self) -> (String, String, Vec<String>) {
        (self.scope.clone(), self.action.clone(), self.path.clone())
    }
}
/// The operations of one document that name one file.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Uses {
    #[serde(rename = "type")]
    document_type: String,
    uses: BTreeSet<Use>,
}
impl Uses {
    fn declared<'a>(&'a self, models: &'a Registry) -> impl Iterator<Item = &'a Use> {
        let declared = |place: &&Use| declares(models, &self.document_type, place);
        self.uses.iter().filter(declared)
    }
    /// Whether an operation in one of these scopes has the reference. No scopes
    /// are all of them.
    pub fn is_in(&self, models: &Registry, scopes: Option<&BTreeSet<String>>) -> bool {
        self.declared(models).any(|place| within(place, scopes))
    }
    /// The same for operations that this app signed for its present account. A
    /// remote action with a known hash cannot make this app send its bytes.
    pub fn is_own(
        &self,
        reactor: &Reactor,
        models: &Registry,
        scopes: Option<&BTreeSet<String>>,
    ) -> bool {
        let identity = reactor.identity();
        let user = identity.user();
        let me = author(
            identity.did(),
            &user.address,
            &json!(user.network_id),
            &json!(user.chain_id),
        );
        self.declared(models)
            .any(|place| place.by.as_ref() == Some(&me) && within(place, scopes))
    }
    fn add(&mut self, models: &Registry, document_type: &str, places: BTreeSet<Use>) -> bool {
        let before = self.uses.len();
        document_type.clone_into(&mut self.document_type);
        let mut known: BTreeSet<_> = self.uses.iter().map(Use::place).collect();
        for place in places {
            let is_known = known.contains(&place.place());
            if is_known || known.len() < PLACES || declares(models, document_type, &place) {
                known.insert(place.place());
                self.uses.insert(place);
            }
        }
        self.uses.len() > before
    }
}
fn within(place: &Use, scopes: Option<&BTreeSet<String>>) -> bool {
    scopes.is_none_or(|scopes| scopes.contains(&place.scope))
}
/// A browser profile can keep its app key while its account changes.
fn author(app: &str, address: &str, network: &Value, chain: &Value) -> String {
    let address = address.to_ascii_lowercase();
    let mut name = hash(json!([app, address, network, chain]).to_string().as_bytes());
    name.truncate(32);
    name
}

/// Whether a version of the model has a reference at this place.
fn declares(models: &Registry, document_type: &str, place: &Use) -> bool {
    let last = models.latest(document_type).map_or(0, Model::version);
    let mut versions = (1..=last).filter_map(|version| models.get(document_type, version));
    versions.any(|model| {
        model.operation(&place.action).is_some_and(|operation| {
            operation["scope"] == *place.scope
                && leads(model.specification(), &operation["input"], &place.path)
        })
    })
}
fn leads(spec: &Value, input: &Value, path: &[String]) -> bool {
    let (mut kind, mut path) = (input, path);
    // A name leads to its type without a step of the path.
    for _ in 0..256 {
        match kind["kind"].as_str() {
            Some("scalar" | "named") if kind["name"] == "AttachmentRef" => return path.is_empty(),
            Some("named") => {
                let mut types = spec["types"].as_array().into_iter().flatten();
                let Some(found) = types.find(|found| found["name"] == kind["name"]) else {
                    return false;
                };
                kind = found;
            }
            Some("list") => match path.split_first() {
                Some((step, rest)) if step == ELEMENT => (kind, path) = (&kind["item"], rest),
                _ => return false,
            },
            Some("object" | "input") => {
                let Some((step, rest)) = path.split_first() else {
                    return false;
                };
                let name = |field: &Value| {
                    let key = field["key"].as_str().or(field["name"].as_str());
                    key == Some(step)
                };
                let mut fields = kind["fields"].as_array().into_iter().flatten();
                let Some(field) = fields.find(|field| name(field)) else {
                    return false;
                };
                (kind, path) = (&field["type"], rest);
            }
            _ => return false,
        }
    }
    false
}

/// Every hash that the text names, also inside JSON in a string and with other
/// letters than `reference` writes. So a missing model cannot hide the use of a
/// file.
pub fn names(value: &Value) -> BTreeSet<String> {
    let text = value.to_string().to_ascii_lowercase();
    text.match_indices("v1:")
        .filter_map(|(at, mark)| text.get(at + mark.len()..at + mark.len() + 64))
        .filter(|hash| validate_hash(hash).is_ok())
        .map(str::to_owned)
        .collect()
}
/// The references in this input, with their places.
fn references<'a>(
    value: &'a Value,
    path: &mut Vec<&'a str>,
    found: &mut BTreeMap<String, BTreeSet<Vec<String>>>,
) {
    match value {
        Value::String(text) => {
            if let Ok(hash) = parse_ref(text) {
                let path = path.iter().map(|&step| step.to_owned()).collect();
                found.entry(hash).or_default().insert(path);
            }
        }
        Value::Array(elements) => {
            path.push(ELEMENT);
            for element in elements {
                references(element, path, found);
            }
            path.pop();
        }
        Value::Object(fields) => {
            for (name, value) in fields {
                path.push(name);
                references(value, path, found);
                path.pop();
            }
        }
        _ => {}
    }
}

/// `(document, hash)` with the type of the document and the new places.
type Found = BTreeMap<(String, String), (String, BTreeSet<Use>)>;

fn collect(events: &[Event], found: &mut Found) {
    for event in events {
        let names = names(&event.payload);
        if names.is_empty() {
            continue;
        }
        let operation = &event.payload["operation"];
        let action = &operation["action"];
        let mut places = BTreeMap::new();
        // The addresses of files only know the main branch.
        let accepted = operation["error"].is_null() && operation["deniedReason"].is_null();
        if event.stream.branch == MAIN && accepted {
            references(&action["input"], &mut vec![], &mut places);
        }
        let signer = &action["context"]["signer"];
        let by = signer["app"]["key"].as_str().and_then(|app| {
            let user = &signer["user"];
            let address = user["address"].as_str()?;
            Some(author(app, address, &user["networkId"], &user["chainId"]))
        });
        for hash in names {
            let kind = event.payload["documentType"].as_str().unwrap_or_default();
            let places = places.remove(&hash).unwrap_or_default();
            let slot = (event.stream.document_id.clone(), hash);
            let (_, uses) = found
                .entry(slot)
                .or_insert_with(|| (kind.to_owned(), BTreeSet::new()));
            uses.extend(places.into_iter().map(|path| Use {
                scope: event.stream.scope.clone(),
                action: action["type"].as_str().unwrap_or_default().to_owned(),
                path,
                by: by.clone(),
            }));
        }
    }
}

/// The positions, and the revisions that guard them.
struct Place {
    feed: u64,
    at: u64,
    turn: u64,
}
impl Place {
    async fn read(store: &dyn Store) -> Result<Self> {
        let feed = store.get(POSITION, FEED).await?;
        // An earlier version stored a number, and did not note the documents.
        let at = feed.value.and_then(|value| value["at"].as_u64());
        Ok(Self {
            feed: feed.revision,
            at: at.unwrap_or(0),
            turn: store.get(POSITION, TURN).await?.revision,
        })
    }
    /// Everybody who adds to a record guards these, so no addition gets lost.
    fn guard(&self, batch: &mut Commit) {
        batch
            .guard(POSITION, FEED, self.feed)
            .guard(POSITION, TURN, self.turn);
    }
}

/// The files of the documents of one Reactor. Clones share the work.
#[derive(Clone)]
pub struct Files {
    reactor: Reactor,
    /// Many requests for a new document read its log once.
    turns: Arc<[Mutex<()>; 32]>,
}
impl Files {
    pub fn new(reactor: Reactor) -> Self {
        let turns = Default::default();
        Self { reactor, turns }
    }
    /// How many operations one step may read, if it has the time for `rows`.
    pub fn page(&self, rows: u32) -> u32 {
        let store = self.reactor.store();
        let few = store.at_once().filter(|_| cfg!(target_arch = "wasm32"));
        few.map_or(rows, |_| rows.min(FEW))
    }
    /// Read the next operations of the log, up to this number. Returns whether
    /// there can be more. Several servers can do this at once.
    pub async fn advance(&self, rows: u32) -> Result<bool> {
        let store = self.reactor.store();
        let rows = self.page(rows);
        for _ in 0..TRIES {
            let place = Place::read(store.as_ref()).await?;
            let events = store.feed(place.at, rows).await?;
            let Some(last) = events.last() else {
                return Ok(false);
            };
            let mut found = Found::new();
            collect(&events, &mut found);
            let mut batch = Commit::default();
            place.guard(&mut batch);
            batch.put(POSITION, FEED, json!({"at":last.ordinal}));
            // A drive that moves away takes its documents along.
            let documents = found.keys().map(|(id, _)| id.clone());
            let _entering = self.reactor.enter(documents)?;
            self.add(found, None, &mut batch).await?;
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => continue,
                result => result?,
            };
            return Ok(events.len() >= rows as usize);
        }
        anyhow::bail!("attachment store busy")
    }
    /// The last event of the log that is in the index.
    pub async fn position(&self) -> Result<u64> {
        Ok(Place::read(self.reactor.store().as_ref()).await?.at)
    }
    /// `read` is a document with the position up to which somebody read it.
    async fn add(
        &self,
        mut found: Found,
        read: Option<(&str, u64)>,
        batch: &mut Commit,
    ) -> Result<()> {
        let store = self.reactor.store();
        let models = self.reactor.registry();
        let mut ids: BTreeSet<_> = found.keys().map(|(id, _)| id.clone()).collect();
        ids.extend(read.map(|(id, _)| id.to_owned()));
        // Its records must not come back after an erasure.
        let purged = records(store.as_ref(), PURGED, ids.iter().cloned()).await?;
        ids.retain(|id| !purged.contains_key(id));
        found.retain(|(id, _), _| ids.contains(id));
        let slots = found.keys().map(|(id, hash)| by_document(id, hash));
        let slots = slots.chain(ids.iter().map(|id| by_document(id, "")));
        let known = records(store.as_ref(), BY_DOCUMENT, slots).await?;
        for id in &ids {
            batch.guard(PURGED, id, 0);
            let mark = by_document(id, "");
            match read {
                Some((read, at)) if read == id => {
                    batch.put(BY_DOCUMENT, mark, json!({"at":at}));
                }
                _ if known.contains_key(&mark) => {}
                _ => {
                    batch.put(BY_DOCUMENT, mark, json!({}));
                }
            }
        }
        let hashes = found.keys().map(|(_, hash)| hash.clone()).collect();
        for ((id, hash), (kind, places)) in found {
            let slot = by_document(&id, &hash);
            let stored = known.get(&slot).map(|(_, value)| value.clone());
            let is_new = stored.is_none();
            let mut uses: Uses = match stored {
                Some(value) => serde_json::from_value(value)?,
                None => Uses::default(),
            };
            if uses.add(&models, &kind, places) || is_new {
                batch.put(BY_DOCUMENT, slot, json!(uses)).put(
                    BY_FILE,
                    by_file(&hash, &id),
                    json!({}),
                );
            }
        }
        self.use_again(hashes, batch).await
    }
    /// The time without a use starts again, also if the document is erased
    /// before the next search for unused files. After an erasure, that search
    /// decides about the file.
    async fn use_again(&self, hashes: BTreeSet<String>, batch: &mut Commit) -> Result<()> {
        let store = self.reactor.store();
        // A store that moved away takes the index, and no change of its data.
        if store.moved_to().is_some() {
            return Ok(());
        }
        let noted = records(store.as_ref(), UNUSED, hashes).await?;
        for (hash, (revision, note)) in noted {
            if note["removing"] != true && note["erased"] != true {
                batch.guard(UNUSED, &hash, revision).delete(UNUSED, &hash);
            }
        }
        Ok(())
    }

    /// Whether an operation of the main branch names this file in one of these
    /// scopes. `own` only counts the ones that this app signed. The caller
    /// checks that the document is there.
    pub async fn is_named(
        &self,
        id: &str,
        hash: &str,
        scopes: Option<&BTreeSet<String>>,
        own: bool,
    ) -> Result<bool> {
        if validate_hash(hash).is_err() {
            return Ok(false);
        }
        let models = self.reactor.registry();
        let is_named = |uses: &Uses| match own {
            true => uses.is_own(&self.reactor, &models, scopes),
            false => uses.is_in(&models, scopes),
        };
        let known = async || {
            let slot = by_document(id, hash);
            let record = self.reactor.store().get(BY_DOCUMENT, &slot).await?;
            let uses = record.value.map(serde_json::from_value::<Uses>);
            anyhow::Ok(uses.transpose()?.is_some_and(|uses| is_named(&uses)))
        };
        if known().await? {
            return Ok(true);
        }
        let mut hasher = DefaultHasher::new();
        id.hash(&mut hasher);
        let turn = &self.turns[hasher.finish() as usize % self.turns.len()];
        let _turn = turn.lock().await;
        // Another reader can note the file at any moment. So look for the
        // record after the position, or neither of the two has the file.
        let (place, after) = self.read_through(id).await?;
        if known().await? {
            return Ok(true);
        }
        let mut rest = self.read_rest(id, place, after).await?;
        let rest = rest.remove(&(id.to_owned(), hash.to_owned()));
        Ok(rest.is_some_and(|(document_type, places)| {
            let mut uses = Uses::default();
            uses.add(&models, &document_type, places);
            is_named(&uses)
        }))
    }
    /// The last event up to which the index has this document.
    async fn read_through(&self, id: &str) -> Result<(Place, u64)> {
        let store = self.reactor.store();
        let mark = by_document(id, "");
        let read = store.get(BY_DOCUMENT, &mark).await?.value;
        let read = read.and_then(|value| value["at"].as_u64()).unwrap_or(0);
        let place = Place::read(store.as_ref()).await?;
        let after = place.at.max(read);
        Ok((place, after))
    }
    /// The files that a document names after this event.
    /// `place` is from before this read.
    async fn read_rest(&self, id: &str, place: Place, mut after: u64) -> Result<Found> {
        let store = self.reactor.store();
        let (before, mut found) = (after, Found::new());
        let rows = self.page(PAGE);
        loop {
            let page = store.document(id, MAIN, after, rows).await?;
            collect(&page, &mut found);
            after = page.last().map_or(after, |event| event.ordinal);
            if page.len() < rows as usize {
                break;
            }
        }
        // The answer is right in any case, and the next one repeats the work.
        if after > before
            && let Err(error) = self.note(id, place, after, &found).await
        {
            tracing::debug!(document = id, "its files are not noted: {error:#}");
        }
        Ok(found)
    }
    async fn note(&self, id: &str, mut place: Place, at: u64, found: &Found) -> Result<()> {
        let _entering = self.reactor.enter([id.to_owned()])?;
        let store = self.reactor.store();
        for _ in 0..TRIES {
            let mut batch = Commit::default();
            place.guard(&mut batch);
            batch.put(POSITION, TURN, json!({}));
            self.add(found.clone(), Some((id, at)), &mut batch).await?;
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => {}
                result => return Ok(result.map(drop)?),
            }
            place = Place::read(store.as_ref()).await?;
            // The document can have left since somebody read it.
            if store.document(id, MAIN, 0, 1).await?.is_empty() {
                return Ok(());
            }
        }
        anyhow::bail!("attachment store busy")
    }

    /// The files of these documents, as far as the index has read the log.
    pub async fn of_documents(&self, ids: &[&str]) -> Result<Vec<(String, String, Uses)>> {
        let store = self.reactor.store();
        let marks = ids.iter().map(|id| by_document(id, ""));
        let marked = records(store.as_ref(), BY_DOCUMENT, marks).await?;
        let ranges: Vec<_> = marked
            .keys()
            .map(|mark| Keys {
                namespace: BY_DOCUMENT,
                // `0` follows `/`.
                start: format!("{mark}0"),
                end: format!("{mark}g"),
            })
            .collect();
        let mut rows = vec![];
        store
            .visit(&ranges, &mut |_, row| rows.push((row.key, row.value)))
            .await?;
        let mut files = vec![];
        for (key, value) in rows {
            // The ID of another document can begin with the one of this.
            let Some((id, hash)) = key.rsplit_once('/') else {
                continue;
            };
            if ids.contains(&id) && validate_hash(hash).is_ok() {
                files.push((
                    id.to_owned(),
                    hash.to_owned(),
                    serde_json::from_value(value)?,
                ));
            }
        }
        Ok(files)
    }
}

impl Files {
    /// The files that an operation names which is not in the index yet.
    pub async fn waiting(&self) -> Result<BTreeSet<String>> {
        let mut waiting = BTreeSet::new();
        for namespace in WAITING {
            let add = |row: Entry| waiting.extend(names(&row.value));
            scan_all(self.reactor.store().as_ref(), namespace, add).await?;
        }
        Ok(waiting)
    }
    /// The documents for [`Files::is_used`] whose use is over.
    pub async fn erased(&self) -> Result<BTreeSet<String>> {
        let mut erased = BTreeSet::new();
        let add = |row: Entry| {
            erased.insert(row.key);
        };
        scan_all(self.reactor.store().as_ref(), PURGED, add).await?;
        Ok(erased)
    }
    /// Whether another document than these names the file, as far as the index
    /// has read the log.
    pub async fn is_used(&self, hash: &str, erased: &BTreeSet<String>) -> Result<bool> {
        let store = self.reactor.store();
        let prefix = format!("{hash}/");
        let mut after = None::<String>;
        loop {
            let page = store.scan(BY_FILE, &prefix, after.as_deref(), 512).await?;
            if page
                .iter()
                .any(|row| !erased.contains(&row.key[prefix.len()..]))
            {
                return Ok(true);
            }
            if page.len() < 512 {
                return Ok(false);
            }
            after = page.last().map(|row| row.key.clone());
        }
    }
}

/// The files that the history of a document names in these branches, after this
/// position of the log.
pub async fn named_by(
    store: &dyn Store,
    id: &str,
    branches: &[String],
    after: u64,
) -> Result<BTreeSet<String>> {
    let mut hashes = BTreeSet::new();
    for branch in branches {
        let mut after = after;
        loop {
            let page = store.document(id, branch, after, PAGE).await?;
            for event in &page {
                hashes.extend(names(&event.payload));
            }
            if page.len() < PAGE as usize {
                break;
            }
            after = page.last().map_or(after, |event| event.ordinal);
        }
    }
    Ok(hashes)
}

/// Every record of a namespace.
pub async fn scan_all(
    store: &dyn Store,
    namespace: &str,
    mut each: impl FnMut(Entry),
) -> Result<()> {
    let mut after = None::<String>;
    loop {
        let page = store.scan(namespace, "", after.as_deref(), 64).await?;
        let done = page.len() < 64;
        after = page.last().map(|row| row.key.clone());
        page.into_iter().for_each(&mut each);
        if done {
            return Ok(());
        }
    }
}

/// The live records with these keys, any number of them: the revision and the
/// value of each.
pub async fn records(
    store: &dyn Store,
    namespace: &str,
    keys: impl IntoIterator<Item = String>,
) -> Result<BTreeMap<String, (u64, Value)>> {
    let keys: Vec<_> = keys.into_iter().collect();
    let mut found = BTreeMap::new();
    for page in keys.chunks(PAGE as usize) {
        let page: Vec<_> = page.iter().map(String::as_str).collect();
        for row in store.lookup(namespace, &page).await? {
            found.insert(row.key, (row.revision, row.value));
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Without the model, nobody knows which place counts.
    #[test]
    fn many_signers_leave_room_for_another_place() {
        let place = |action: &str, by: usize| Use {
            scope: "global".into(),
            action: action.into(),
            path: vec!["file".into()],
            by: Some(by.to_string()),
        };
        let mut uses = Uses::default();
        let models = Registry::new();
        let signers = (0..2 * PLACES).map(|by| place("NAME", by)).collect();
        uses.add(&models, "test/files", signers);
        assert!(uses.add(&models, "test/files", [place("ATTACH", 0)].into()));
        let many = (0..2 * PLACES).map(|n| place(&n.to_string(), 0)).collect();
        uses.add(&models, "test/files", many);
        assert_eq!(uses.uses.len(), 2 * PLACES + 1 + PLACES - 2);
    }
}
