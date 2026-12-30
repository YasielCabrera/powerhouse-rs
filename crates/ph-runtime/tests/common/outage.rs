use async_trait::async_trait;
use ph_store::{
    AtOnce, Commit, Entry, Event, Lease, MemoryStore, Receipt, Record, Result, Snapshot, Store,
    StoreError, Stream,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst},
};
use tokio::sync::Notify;

/// The lease that lets one process write.
pub const WRITER: &str = "runtime/writer";

/// What a read of a job gets after its end.
#[allow(dead_code, reason = "each test file uses its own part")]
#[derive(Clone, Copy, Default)]
pub enum Ended {
    #[default]
    Stored,
    Unread,
    Missing,
}

/// What becomes of the commit of a new job.
#[allow(dead_code, reason = "each test file uses its own part")]
#[derive(Clone, Copy)]
pub enum Fate {
    /// The database refuses it, and says so.
    Refused,
    /// The database answers, and goes away after that.
    Last,
    /// The database takes the job, and its disk has no room for the operations.
    NoRoom,
}

/// A database that this process can lose. Another process reads and writes
/// `inner` directly.
#[derive(Default)]
pub struct Outage<S = MemoryStore> {
    pub inner: S,
    /// While true, no request reaches the database.
    pub down: AtomicBool,
    /// While true, only a new start can reach the database again.
    pub broken: AtomicBool,
    /// While true, this process has no lease.
    pub fenced: AtomicBool,
    /// The next commit to this namespace reaches the database, and its answer
    /// is lost.
    pub silent: Mutex<Option<&'static str>>,
    /// The database goes away with that answer, or after it `refused` one.
    pub leaves: AtomicBool,
    /// Or only so many reads of a record in the namespace fail after it.
    pub forgets: AtomicUsize,
    /// The next commit to this namespace gets no answer, and arrives just
    /// before the one after it.
    pub late: Mutex<Option<&'static str>>,
    waiting: Mutex<Option<Commit>>,
    /// Or it arrives already before the next read of a record in this namespace.
    pub overtaken: Mutex<Option<&'static str>>,
    /// While this names a namespace, reads of its records wait for an answer.
    pub hangs: Mutex<Option<&'static str>>,
    /// So many reads of a record in the namespace do not reach the database.
    pub unread: Mutex<(&'static str, usize)>,
    /// So many commits to the namespace do not reach it.
    pub unwritten: Mutex<(&'static str, usize)>,
    /// The database refuses so many commits to the namespace, and says so.
    pub refused: Mutex<(&'static str, usize)>,
    /// So many commits to the namespace find that another one was first.
    pub raced: Mutex<(&'static str, usize)>,
    pub ended: Mutex<Ended>,
    /// The commits of jobs that have this text in their actions.
    pub fate: Mutex<Option<(&'static str, Fate)>>,
    /// Milliseconds that a commit to the namespace `slow` needs to get there.
    pub delay: AtomicU64,
    /// The database has the next commit when this tells the first one, and its
    /// answer waits for the second one.
    pub answer: Mutex<Option<[Arc<Notify>; 2]>>,
    /// How many questions and commits reached the database.
    pub asked: AtomicUsize,
    /// How many commits this process sent.
    pub commits: AtomicUsize,
    /// How many records it read by key.
    pub reads: AtomicUsize,
    /// How many pages of the feed it read.
    pub feeds: AtomicUsize,
}

#[allow(dead_code, reason = "each test file uses its own part")]
impl Outage {
    pub fn new() -> Arc<Self> {
        Arc::default()
    }
}
#[allow(dead_code, reason = "each test file uses its own part")]
impl<S: Store> Outage<S> {
    pub fn over(inner: S) -> Arc<Self> {
        Arc::new(Self {
            inner,
            down: Default::default(),
            broken: Default::default(),
            fenced: Default::default(),
            silent: Default::default(),
            leaves: Default::default(),
            forgets: Default::default(),
            late: Default::default(),
            waiting: Default::default(),
            overtaken: Default::default(),
            hangs: Default::default(),
            unread: Default::default(),
            unwritten: Default::default(),
            refused: Default::default(),
            raced: Default::default(),
            ended: Default::default(),
            fate: Default::default(),
            delay: Default::default(),
            answer: Default::default(),
            asked: Default::default(),
            commits: Default::default(),
            reads: Default::default(),
            feeds: Default::default(),
        })
    }
    /// Lose the answer of the next commit to this namespace.
    pub fn lose(&self, namespace: &'static str) {
        *self.silent.lock().unwrap() = Some(namespace);
    }
    /// Decide about the jobs whose actions have this text.
    pub fn judge(&self, text: &'static str, fate: Fate) {
        *self.fate.lock().unwrap() = Some((text, fate));
    }
    /// The database works again.
    pub fn heal(&self) {
        *self.fate.lock().unwrap() = None;
        self.down.store(false, SeqCst);
        self.fenced.store(false, SeqCst);
    }
    fn fate_of(&self, batch: &Commit) -> Option<Fate> {
        let (text, fate) = (*self.fate.lock().unwrap())?;
        let mut names = batch.changes.iter().map(|(name, ..)| name);
        if !names.any(|name| name == "reactor.job") {
            return None;
        }
        let values = batch.changes.iter();
        let values = values.filter_map(|(.., value)| value.as_ref());
        // A job that did not wait in a queue comes with its operations.
        let mut values = values.chain(batch.appends.iter().map(|append| &append.payload));
        let named = values.any(|value| value.to_string().contains(text));
        named.then_some(fate)
    }
    pub fn is_silent(&self, namespace: Option<&str>) -> bool {
        *self.silent.lock().unwrap() == namespace
    }
    fn fail<'a>(
        failing: &Mutex<(&'static str, usize)>,
        mut names: impl Iterator<Item = &'a str>,
    ) -> Result<()> {
        let (name, left) = &mut *failing.lock().unwrap();
        if *left == 0 || !names.any(|other| other == *name) {
            return Ok(());
        }
        *left -= 1;
        Err(StoreError::Backend("connection reset".into()))
    }
    fn connect(&self) -> Result<&S> {
        if self.down.load(SeqCst) {
            return Err(StoreError::Backend("connection refused".into()));
        }
        self.asked.fetch_add(1, SeqCst);
        Ok(&self.inner)
    }
    /// The commit without an answer reaches the database.
    async fn arrive(&self) -> Result<()> {
        let earlier = self.waiting.lock().unwrap().take();
        if let Some(earlier) = earlier {
            self.connect()?.commit(earlier).await?;
        }
        Ok(())
    }
    fn is_set(name: &Mutex<Option<&'static str>>, namespace: &str) -> bool {
        name.lock().unwrap().is_some_and(|name| name == namespace)
    }
    /// The lease in the database.
    pub async fn stored(&self) -> Lease {
        self.inner.lease(WRITER).await.unwrap().unwrap()
    }
    /// Another process becomes the writer as soon as the lease allows it.
    pub async fn take(&self, owner: &str, ttl_ms: u64) -> Lease {
        loop {
            match self.inner.acquire_lease(WRITER, owner, ttl_ms).await {
                Ok(lease) => return lease,
                Err(StoreError::Conflict(_)) => tokio::task::yield_now().await,
                Err(error) => panic!("{error}"),
            }
        }
    }
}

impl<S: Store> AtOnce for Outage<S> {
    fn lookup_now(&self, namespace: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        let inner = self.connect()?.at_once();
        let inner = inner.expect("a store in this process");
        Self::fail(&self.unread, [namespace].into_iter())?;
        inner.lookup_now(namespace, keys)
    }
    fn scan_now(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        let inner = self.connect()?.at_once();
        let inner = inner.expect("a store in this process");
        inner.scan_now(namespace, prefix, after, limit)
    }
}

#[async_trait]
impl<S: Store> Store for Outage<S> {
    fn writable(&self) -> bool {
        !self.fenced.load(SeqCst)
    }
    fn at_once(&self) -> Option<&dyn AtOnce> {
        self.inner.at_once().map(|_| self as _)
    }
    fn takes_many(&self) -> bool {
        self.inner.takes_many()
    }
    async fn healthy(&self) -> bool {
        !self.broken.load(SeqCst)
    }
    async fn get(&self, namespace: &str, key: &str) -> Result<Record> {
        self.reads.fetch_add(1, SeqCst);
        while Self::is_set(&self.hangs, namespace) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        if Self::is_set(&self.overtaken, namespace) {
            self.arrive().await?;
        }
        Self::fail(&self.unread, [namespace].into_iter())?;
        let mut record = self.connect()?.get(namespace, key).await?;
        let status = record.value.as_ref().map(|value| &value["status"]);
        let ended = status.is_some_and(|status| status == "READ_READY" || status == "FAILED");
        if namespace == "reactor.job" && ended {
            match *self.ended.lock().unwrap() {
                Ended::Stored => {}
                Ended::Unread => return Err(StoreError::Backend("connection reset".into())),
                Ended::Missing => record.value = None,
            }
        }
        Ok(record)
    }
    async fn records(
        &self,
        names: &[(&str, &str)],
        purges: &[&str],
    ) -> Result<(Vec<Record>, Vec<bool>)> {
        self.connect()?.records(names, purges).await
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        let store = self.connect()?;
        store.scan(namespace, prefix, after, limit).await
    }
    async fn visit(
        &self,
        ranges: &[ph_store::Keys<'_>],
        each: ph_store::Visitor<'_>,
    ) -> Result<()> {
        self.connect()?.visit(ranges, each).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Result<Vec<Event>> {
        self.connect()?.stream(stream, from, limit).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.connect()?.document(id, branch, after, limit).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.feeds.fetch_add(1, SeqCst);
        self.connect()?.feed(after, limit).await
    }
    async fn head(&self) -> Result<u64> {
        self.connect()?.head().await
    }
    async fn is_purged(&self, document_id: &str) -> Result<bool> {
        self.connect()?.is_purged(document_id).await
    }
    async fn commit(&self, batch: Commit) -> Result<Receipt> {
        self.commits.fetch_add(1, SeqCst);
        let names = batch.changes.iter().map(|(name, ..)| name.as_str());
        Self::fail(&self.unwritten, names)?;
        let names = batch.changes.iter().map(|(name, ..)| name.as_str());
        if let Err(error) = Self::fail(&self.refused, names) {
            self.down.fetch_or(self.leaves.load(SeqCst), SeqCst);
            return Err(error.unwritten());
        }
        let names = batch.changes.iter().map(|(name, ..)| name.as_str());
        Self::fail(&self.raced, names).map_err(|_| StoreError::Conflict("raced".into()))?;
        if batch.changes.iter().any(|(name, ..)| name == "slow") {
            let delay = self.delay.load(SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
        }
        let fate = self.fate_of(&batch);
        if let Some(Fate::Refused) = fate {
            return Err(StoreError::Unwritten("connection reset".into()));
        }
        if let Some(Fate::NoRoom) = fate
            && !batch.appends.is_empty()
        {
            let reason = "database or disk is full";
            return Err(StoreError::Unwritten(reason.into()));
        }
        self.arrive().await?;
        let late = self.late.lock().unwrap().take_if(|late| {
            let mut names = batch.changes.iter().map(|(name, ..)| name);
            names.any(|name| name == *late)
        });
        if late.is_some() {
            *self.waiting.lock().unwrap() = Some(batch);
            return Err(StoreError::Backend("connection closed".into()));
        }
        let mut names = batch.changes.iter().map(|(name, ..)| name.as_str());
        let lost = names.any(|name| self.is_silent(Some(name)));
        let mut names = batch.changes.iter().map(|(name, ..)| name.as_str());
        let accepts = names.any(|name| name == "reactor.queue");
        let receipt = self.connect()?.commit(batch).await?;
        let answer = accepts.then(|| self.answer.lock().unwrap().take());
        let answer = answer.flatten();
        if let Some([stored, told]) = answer {
            stored.notify_one();
            told.notified().await;
        }
        if lost {
            let name = self.silent.lock().unwrap().take();
            let reads = self.forgets.swap(0, SeqCst);
            if let Some(name) = name
                && reads > 0
            {
                *self.unread.lock().unwrap() = (name, reads);
            }
            if self.leaves.load(SeqCst) {
                self.down.store(true, SeqCst);
            }
            return Err(StoreError::Backend("connection closed".into()));
        }
        if let Some(Fate::Last) = fate {
            self.down.store(true, SeqCst);
        }
        Ok(receipt)
    }
    async fn purge_rest(&self) -> Result<bool> {
        self.connect()?.purge_rest().await
    }
    async fn export(&self) -> Result<Snapshot> {
        self.connect()?.export().await
    }
    async fn restore(&self, snapshot: Snapshot) -> Result<()> {
        self.connect()?.restore(snapshot).await
    }
    async fn now_ms(&self) -> Result<u64> {
        self.connect()?.now_ms().await
    }
}
