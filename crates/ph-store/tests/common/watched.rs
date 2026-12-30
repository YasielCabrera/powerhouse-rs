use async_trait::async_trait;
use ph_store::{
    AtOnce, Commit, Damage, Entry, Event, Receipt, Record, Result, Snapshot, Store, StoreError,
    Stream,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering::SeqCst},
    },
};
use tokio::sync::Notify;

type Look = Box<dyn Fn(&Commit) + Send + Sync>;

/// A store that counts the work of its callers. It can also stop like a
/// process that crashes, and it lets other tasks run between two calls.
pub struct Watched {
    inner: Arc<dyn Store>,
    /// The store that took the place of the first one.
    pub other: OnceLock<Arc<dyn Store>>,
    /// Every record and event that a read returned.
    read: AtomicUsize,
    /// How often a caller asked for records or events, also without a result.
    asked: AtomicUsize,
    /// How often a caller asked for the events of several documents.
    collections: AtomicUsize,
    /// The documents in these questions.
    selected: AtomicUsize,
    /// The events that a read returned by their positions.
    fetched: AtomicUsize,
    /// The number of these records for each namespace.
    namespaces: Mutex<BTreeMap<String, usize>>,
    /// The keys of the documents whose state a read returned.
    documents: Mutex<Vec<String>>,
    /// The keys of the heads that a read returned. They have the state too.
    heads: Mutex<Vec<String>>,
    /// The ID of a document for each read of its log.
    logs: Mutex<Vec<String>>,
    pub pause: Mutex<Option<Pause>>,
    /// Every record and event that a commit changed, and the size of its text.
    written: AtomicUsize,
    bytes: AtomicUsize,
    /// How many commits still succeed.
    pub commits: AtomicUsize,
    /// While true, no commit that changes a read view goes through.
    pub held: AtomicBool,
    /// Tells that such a commit waits.
    pub waiting: Notify,
    /// The next commit that changes a record of this namespace waits.
    pub gate: Mutex<Option<Pause>>,
    /// While true, a commit that adds events succeeds but does not answer.
    pub silent: AtomicBool,
    /// The next commit that changes a record of this namespace succeeds, but
    /// its answer is lost.
    pub unanswered: Mutex<Option<&'static str>>,
    /// The next commit that changes a record of this namespace writes nothing.
    pub refused: Mutex<Option<&'static str>>,
    /// Before the next commit to this namespace that is not refused, another one
    /// with the same content arrives.
    pub doubled: Mutex<Option<&'static str>>,
    /// The next commit that adds events breaks the read of a head after it.
    pub cut: AtomicBool,
    broken: AtomicBool,
    /// The largest page of a scan over all documents. The entries of one
    /// document come in full pages, as in every store.
    pub page: AtomicU32,
    /// The ordinal of an event that the disk lost. Zero is no event.
    pub lost: AtomicU64,
    /// The ordinal of an event that the store cannot read for a while.
    pub unreadable: AtomicU64,
    /// The ordinal of an event whose text is damaged.
    pub cut_event: AtomicU64,
    /// The namespaces and keys of the records whose text is damaged. A commit
    /// that writes one of them repairs it.
    pub damaged: Mutex<BTreeSet<(String, String)>>,
    /// How many reads of the unreadable event still fail.
    pub failures: AtomicUsize,
    /// The namespace and key of a row that another task changes just before the
    /// next commit that guards it.
    pub rival: Mutex<Option<(String, String)>>,
    /// While true, the read of a record or of a part of the log takes a
    /// moment, as from a disk.
    pub slow: AtomicBool,
    /// How many milliseconds the clock of the store is late.
    pub late: AtomicU64,
    /// Move everything that can be there into segments after this number of new
    /// operations. Zero is never.
    pub archive: AtomicU32,
    appended: AtomicU32,
    /// Tell the program that other servers use this store too.
    pub shares: AtomicBool,
    /// The task of each commit calls it.
    pub committing: OnceLock<Look>,
}

/// The next scan of this namespace tells `read` that it has its rows, and gives
/// them back after `resume`. A commit tells it before it begins. With `head`,
/// the next question for the end of the log waits before it looks. With `feed`,
/// the next read of the log waits after it. With `log`, the next read of the log
/// of a document waits.
#[derive(Clone)]
pub struct Pause {
    pub namespace: &'static str,
    pub read: Arc<Notify>,
    pub resume: Arc<Notify>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Work {
    pub read: usize,
    pub written: usize,
    pub bytes: usize,
}

#[allow(dead_code, reason = "each test file uses its own part")]
impl Watched {
    pub fn new(inner: Arc<dyn Store>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            other: OnceLock::new(),
            read: AtomicUsize::new(0),
            asked: AtomicUsize::new(0),
            collections: AtomicUsize::new(0),
            selected: AtomicUsize::new(0),
            fetched: AtomicUsize::new(0),
            namespaces: Mutex::default(),
            documents: Mutex::default(),
            heads: Mutex::default(),
            logs: Mutex::default(),
            pause: Mutex::default(),
            written: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            commits: AtomicUsize::new(usize::MAX),
            held: AtomicBool::new(false),
            waiting: Notify::new(),
            gate: Mutex::default(),
            silent: AtomicBool::new(false),
            unanswered: Mutex::new(None),
            refused: Mutex::new(None),
            doubled: Mutex::new(None),
            cut: AtomicBool::new(false),
            broken: AtomicBool::new(false),
            page: AtomicU32::new(u32::MAX),
            slow: AtomicBool::new(false),
            late: AtomicU64::new(0),
            lost: AtomicU64::new(0),
            unreadable: AtomicU64::new(0),
            cut_event: AtomicU64::new(0),
            damaged: Mutex::default(),
            failures: AtomicUsize::new(usize::MAX),
            rival: Mutex::new(None),
            archive: AtomicU32::new(0),
            appended: AtomicU32::new(0),
            shares: AtomicBool::new(false),
            committing: OnceLock::new(),
        })
    }
    fn inner(&self) -> &Arc<dyn Store> {
        self.other.get().unwrap_or(&self.inner)
    }
    /// The work since the last call.
    pub fn take(&self) -> Work {
        Work {
            read: self.read.swap(0, SeqCst),
            written: self.written.swap(0, SeqCst),
            bytes: self.bytes.swap(0, SeqCst),
        }
    }
    /// The reads since the last call, also those that found nothing.
    pub fn take_reads(&self) -> usize {
        self.asked.swap(0, SeqCst)
    }
    /// The searches for the events of several documents since the last call.
    pub fn take_collections(&self) -> usize {
        self.collections.swap(0, SeqCst)
    }
    /// The documents that these searches named since the last call.
    pub fn take_selected(&self) -> usize {
        self.selected.swap(0, SeqCst)
    }
    /// The events that were read by their positions since the last call.
    pub fn take_fetched(&self) -> usize {
        self.fetched.swap(0, SeqCst)
    }
    fn ask(&self) {
        self.asked.fetch_add(1, SeqCst);
    }
    /// The documents whose state was read since the last call.
    pub fn take_documents(&self) -> Vec<String> {
        std::mem::take(&mut self.documents.lock().unwrap())
    }
    /// The documents whose head was read since the last call.
    pub fn take_heads(&self) -> Vec<String> {
        std::mem::take(&mut self.heads.lock().unwrap())
    }
    /// The documents whose log was read since the last call, once for each read.
    pub fn take_logs(&self) -> Vec<String> {
        std::mem::take(&mut self.logs.lock().unwrap())
    }
    /// The records that were read since the last call, by their namespace.
    pub fn take_namespaces(&self) -> BTreeMap<String, usize> {
        std::mem::take(&mut self.namespaces.lock().unwrap())
    }
    fn note(&self, namespace: &str, key: &str) {
        let mut namespaces = self.namespaces.lock().unwrap();
        *namespaces.entry(namespace.into()).or_default() += 1;
        drop(namespaces);
        let read = match namespace {
            "reactor.view" => &self.documents,
            "reactor.head" => &self.heads,
            _ => return,
        };
        read.lock().unwrap().push(key.into());
    }
    pub fn damage(&self, namespace: &str, key: &str) {
        let record = (namespace.to_owned(), key.to_owned());
        self.damaged.lock().unwrap().insert(record);
    }
    fn is_damaged(&self, namespace: &str, key: &str) -> bool {
        let record = (namespace.to_owned(), key.to_owned());
        self.damaged.lock().unwrap().contains(&record)
    }
    fn entries(&self, namespace: &str, rows: Vec<Entry>) -> Result<Vec<Entry>> {
        for row in &rows {
            self.note(namespace, &row.key);
            if self.is_damaged(namespace, &row.key) {
                return Err(Damage::new(namespace, &row.key, row.revision).into());
            }
        }
        Ok(self.rows(rows))
    }
    fn rows<T>(&self, rows: Vec<T>) -> Vec<T> {
        self.read.fetch_add(rows.len(), SeqCst);
        rows
    }
    fn events(&self, mut rows: Vec<Event>) -> Result<Vec<Event>> {
        let broken = self.unreadable.load(SeqCst);
        let left = |left: usize| left.checked_sub(1);
        if rows.iter().any(|event| event.ordinal == broken)
            && self.failures.try_update(SeqCst, SeqCst, left).is_ok()
        {
            return Err(StoreError::Backend("no answer".into()));
        }
        let cut = self.cut_event.load(SeqCst);
        if let Some(event) = rows.iter().find(|event| event.ordinal == cut) {
            return Err(Damage::of_event(&event.stream, cut).into());
        }
        let lost = self.lost.load(SeqCst);
        rows.retain(|event| event.ordinal != lost);
        Ok(self.rows(rows))
    }
}

impl AtOnce for Watched {
    fn lookup_now(&self, namespace: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        self.ask();
        let inner = self.inner().at_once().expect("a store in this process");
        self.entries(namespace, inner.lookup_now(namespace, keys)?)
    }
    fn scan_now(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        self.ask();
        let inner = self.inner().at_once().expect("a store in this process");
        self.entries(namespace, inner.scan_now(namespace, prefix, after, limit)?)
    }
}

#[async_trait]
impl Store for Watched {
    fn at_once(&self) -> Option<&dyn AtOnce> {
        self.inner().at_once().map(|_| self as _)
    }
    fn shared(&self) -> Option<u64> {
        self.shares.load(SeqCst).then_some(1)
    }
    async fn get(&self, namespace: &str, key: &str) -> Result<Record> {
        self.ask();
        if self.slow.load(SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        self.read.fetch_add(1, SeqCst);
        self.note(namespace, key);
        if namespace == "reactor.head" && self.broken.swap(false, SeqCst) {
            return Err(StoreError::Backend("the connection broke".into()));
        }
        let record = self.inner().get(namespace, key).await?;
        match self.is_damaged(namespace, key) {
            true => Err(Damage::new(namespace, key, record.revision).into()),
            false => Ok(record),
        }
    }
    async fn lookup(&self, namespace: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        self.ask();
        self.entries(namespace, self.inner().lookup(namespace, keys).await?)
    }
    async fn lookup_text(
        &self,
        namespace: &str,
        keys: &[&str],
        each: ph_store::TextVisitor<'_>,
    ) -> Result<()> {
        self.ask();
        let mut counted = |key: &str, revision: u64, text: &str| {
            self.read.fetch_add(1, SeqCst);
            self.note(namespace, key);
            // The visitor gets the text as it is.
            let cut = &text[..text.floor_char_boundary(text.len() / 2)];
            let damaged = self.is_damaged(namespace, key);
            each(key, revision, if damaged { cut } else { text });
        };
        self.inner()
            .lookup_text(namespace, keys, &mut counted)
            .await
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        self.ask();
        tokio::task::yield_now().await;
        let limit = match prefix.is_empty() {
            true => limit.min(self.page.load(SeqCst)),
            false => limit,
        };
        let rows = self.inner().scan(namespace, prefix, after, limit).await?;
        let paused = |pause: &mut Pause| pause.namespace == namespace;
        let pause = self.pause.lock().unwrap().take_if(paused);
        if let Some(pause) = pause {
            pause.read.notify_one();
            pause.resume.notified().await;
        }
        self.entries(namespace, rows)
    }
    async fn deleted(
        &self,
        namespace: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<ph_store::Deleted> {
        self.ask();
        self.inner().deleted(namespace, after, limit).await
    }
    async fn visit(
        &self,
        ranges: &[ph_store::Keys<'_>],
        each: ph_store::Visitor<'_>,
    ) -> Result<()> {
        self.ask();
        let mut damaged = None;
        let mut counted = |index: usize, entry: Entry| {
            let namespace = ranges[index].namespace;
            self.read.fetch_add(1, SeqCst);
            self.note(namespace, &entry.key);
            if self.is_damaged(namespace, &entry.key) {
                damaged.get_or_insert(Damage::new(namespace, &entry.key, entry.revision));
            }
            if damaged.is_none() {
                each(index, entry);
            }
        };
        self.inner().visit(ranges, &mut counted).await?;
        damaged.map_or(Ok(()), |damage| Err(damage.into()))
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Result<Vec<Event>> {
        self.ask();
        self.events(self.inner().stream(stream, from, limit).await?)
    }
    async fn place(&self, stream: &Stream, index: u64, id: &str) -> Result<Option<u64>> {
        self.ask();
        let found = self.inner().place(stream, index, id).await?;
        // The same answer as the one of a store without another way.
        let event = self.inner().stream(stream, index, 1).await?;
        let event = event
            .first()
            .filter(|event| event.index == index && event.operation_id == id);
        assert_eq!(found, event.map(|event| event.ordinal));
        Ok(found)
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.ask();
        self.logs.lock().unwrap().push(id.into());
        let paused = |pause: &mut Pause| pause.namespace == "log";
        let pause = self.pause.lock().unwrap().take_if(paused);
        if let Some(pause) = pause {
            pause.read.notify_one();
            pause.resume.notified().await;
        }
        self.events(self.inner().document(id, branch, after, limit).await?)
    }
    async fn has_operations(&self, id: &str, branch: &str, ids: &[String]) -> Result<bool> {
        self.ask();
        self.inner().has_operations(id, branch, ids).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.ask();
        let events = self.inner().feed(after, limit).await?;
        let paused = |pause: &mut Pause| pause.namespace == "feed";
        let pause = self.pause.lock().unwrap().take_if(paused);
        if let Some(pause) = pause {
            pause.read.notify_one();
            pause.resume.notified().await;
        }
        self.events(events)
    }
    async fn collection(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        self.ask();
        self.collections.fetch_add(1, SeqCst);
        self.selected.fetch_add(ids.len(), SeqCst);
        if self.slow.load(SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let rows = self.inner().collection(ids, branch, after, through, limit);
        self.events(rows.await?)
    }
    async fn events_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        self.ask();
        let events = self.inner().events_at(ordinals).await?;
        self.fetched.fetch_add(events.len(), SeqCst);
        self.events(events)
    }
    async fn head(&self) -> Result<u64> {
        self.ask();
        let paused = |pause: &mut Pause| pause.namespace == "head";
        let pause = self.pause.lock().unwrap().take_if(paused);
        if let Some(pause) = pause {
            pause.read.notify_one();
            pause.resume.notified().await;
        }
        let head = self.inner().head().await?;
        if self.slow.load(SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        Ok(head)
    }
    async fn is_purged(&self, document_id: &str) -> Result<bool> {
        self.ask();
        self.inner().is_purged(document_id).await
    }
    async fn commit(&self, batch: Commit) -> Result<Receipt> {
        tokio::task::yield_now().await;
        if let Some(look) = self.committing.get() {
            look(&batch);
        }
        let view = |change: &(String, _, _)| change.0 == "reactor.view";
        while self.held.load(SeqCst) && batch.changes.iter().any(view) {
            self.waiting.notify_one();
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let gate = self.gate.lock().unwrap().take_if(|gate| {
            let changes = &mut batch.changes.iter();
            changes.any(|change| change.0 == gate.namespace)
        });
        if let Some(gate) = gate {
            gate.read.notify_one();
            gate.resume.notified().await;
        }
        let rival = self.rival.lock().unwrap().take_if(|(namespace, key)| {
            let guards = |(n, k, _): &(String, String, u64)| n == namespace && k == key;
            batch.guards.iter().any(guards)
        });
        if let Some((namespace, key)) = rival {
            let row = self.inner().get(&namespace, &key).await?;
            let mut change = Commit::default();
            change.changes.push((namespace, key, row.value));
            self.inner().commit(change).await?;
        }
        let left = |left: usize| left.checked_sub(1);
        if self.commits.try_update(SeqCst, SeqCst, left).is_err() {
            return Err(StoreError::Backend("the process stopped".into()));
        }
        let values = batch.changes.iter().filter_map(|(_, _, v)| v.as_ref());
        let payloads = batch.appends.iter().map(|append| &append.payload);
        let bytes = values.chain(payloads).map(|v| v.to_string().len()).sum();
        let written = batch.changes.len() + batch.appends.len();
        let appends = !batch.appends.is_empty();
        let new = batch.appends.len() as u32;
        let repaired = batch.changes.iter();
        let repaired = repaired.map(|(namespace, key, _)| (namespace.clone(), key.clone()));
        let repaired: Vec<_> = repaired.collect();
        let changes = |namespace: &mut &'static str| {
            let changes = &batch.changes;
            changes.iter().any(|change| change.0 == *namespace)
        };
        if self.refused.lock().unwrap().take_if(changes).is_some() {
            return Err(StoreError::Unwritten("the connection ended".into()));
        }
        if self.doubled.lock().unwrap().take_if(changes).is_some() {
            self.inner().commit(batch.clone()).await?;
        }
        let unanswered = self.unanswered.lock().unwrap().take_if(changes);
        let receipt = self.inner().commit(batch).await?;
        let is_left = |record: &_| !repaired.contains(record);
        self.damaged.lock().unwrap().retain(is_left);
        if unanswered.is_some() {
            return Err(StoreError::Backend("the connection ended".into()));
        }
        let archive = self.archive.load(SeqCst);
        if archive > 0 && self.appended.fetch_add(new, SeqCst) + new >= archive {
            self.appended.store(0, SeqCst);
            // A server does both in the background.
            while self.inner().purge_rest().await? {}
            archive_all(self.inner().as_ref()).await?;
        }
        if appends && self.cut.swap(false, SeqCst) {
            self.broken.store(true, SeqCst);
        }
        while appends && self.silent.load(SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        self.bytes.fetch_add(bytes, SeqCst);
        self.written.fetch_add(written, SeqCst);
        Ok(receipt)
    }
    fn space(&self) -> Option<ph_store::Space> {
        self.inner().space()
    }
    fn segments(&self) -> Option<&dyn ph_store::segments::Segments> {
        self.inner().segments()
    }
    async fn purge_rest(&self) -> Result<bool> {
        self.inner().purge_rest().await
    }
    fn moved_to(&self) -> Option<Arc<str>> {
        self.inner().moved_to()
    }
    async fn begin_export(&self) -> Result<Box<dyn ph_store::Export + '_>> {
        self.inner().begin_export().await
    }
    async fn begin_import(&self) -> Result<Box<dyn ph_store::Import + '_>> {
        self.inner().begin_import().await
    }
    async fn export(&self) -> Result<Snapshot> {
        self.inner().export().await
    }
    async fn restore(&self, snapshot: Snapshot) -> Result<()> {
        self.inner().restore(snapshot).await
    }
    async fn now_ms(&self) -> Result<u64> {
        Ok(self.inner().now_ms().await? - self.late.load(SeqCst))
    }
}

/// Move everything into segments that can be there.
#[allow(dead_code, reason = "each test file uses its own part")]
pub async fn archive_all(store: &dyn Store) -> Result<()> {
    let segments = store.segments().expect("a store with files");
    let mut last: Option<(String, String)> = None;
    loop {
        let after = last.as_ref().map(|(id, branch)| (&**id, &**branch));
        let Some(next) = segments.next_document(after, u64::MAX >> 1, 1).await? else {
            return Ok(());
        };
        let (id, branch) = (next.document_id, next.branch);
        while segments.move_out(&id, &branch, u64::MAX >> 1, 1).await? > 0 {}
        last = Some((id, branch));
    }
}
