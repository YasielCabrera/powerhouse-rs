//! A host that keeps the parents and the permissions of only 8 documents in
//! memory gives the same answers as one that has all of them, for generated
//! trees and changes. While changes run it never allows more than that.
use anyhow::{Context, Result};
use ph_api::{Host, RequestContext, Right};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_reactor::{Action, Config, DocumentKey, MemoryStore, Reactor, Store};
use ph_sdk::Creation;
use ph_wire::{DOCUMENT, Fault, Relationship, millis_iso, parse_millis, timestamp};
use serde_json::json;
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::{SystemTime, UNIX_EPOCH},
};

const ADMIN: &str = "0x00000000000000000000000000000000000000ad";
const USERS: usize = 6;
/// One operation has a list of its own on some documents.
const OPERATIONS: [&str; 3] = ["SET_GOAL", "ADD_RELATIONSHIP", "PURGE_DOCUMENT"];

const LEVELS: [PermissionLevel; 3] = [
    PermissionLevel::Read,
    PermissionLevel::Write,
    PermissionLevel::Admin,
];

fn user(n: usize) -> String {
    format!("0x{n:040x}")
}
/// The same numbers for the same seed, on every computer.
struct Random(u64);
impl Random {
    fn below(&mut self, end: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) as usize % end
    }
    fn pick<'a, T>(&mut self, from: &'a [T]) -> &'a T {
        &from[self.below(from.len())]
    }
}

fn open(store: Arc<dyn Store>, limit: Option<usize>, protected: bool) -> Result<Host> {
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store)
        .config(Config {
            access_cache: limit,
            ..Default::default()
        })
        .build()?;
    assert_eq!(reactor.access_cache(), limit);
    let policy = AuthorizationPolicy::DocumentPermissions;
    let auth = Authorization::new(policy, [ADMIN.into()], protected);
    Ok(Host::new(reactor, auth, Credentials::default()))
}
fn login(host: &Host, address: &str) -> Result<RequestContext> {
    let app = AppKey::generate();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = Claims {
        address: address.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    host.credentials.grant(&claims, None)?;
    let header = app.bearer(address, "eip155", 1, now, 3600, None)?;
    Ok(host.request(host.authenticate(Some(&header))?))
}
/// The administrator, the users and somebody without an account.
fn callers(host: &Host) -> Result<Vec<RequestContext>> {
    let mut callers = vec![login(host, ADMIN)?, host.request(Default::default())];
    for n in 0..USERS {
        callers.push(login(host, &user(n))?);
    }
    Ok(callers)
}

/// Everything that these callers may do now.
fn allowed(
    callers: &[RequestContext],
    ids: &[String],
) -> Result<BTreeSet<(usize, String, String)>> {
    let mut all = BTreeSet::new();
    for (n, ctx) in callers.iter().enumerate() {
        let mut add = |id: &String, what: &str, allowed| {
            if allowed {
                all.insert((n, id.clone(), what.to_owned()));
            }
        };
        for id in ids {
            add(id, "read", ctx.can_read(id));
            add(id, "manage", ctx.can_admin(id)?);
            add(id, "granted", ctx.granted(id, Right::Write));
            for operation in OPERATIONS {
                add(id, operation, ctx.can_change(id, operation));
            }
        }
        add(&String::new(), "granted anything", ctx.granted_anything());
    }
    Ok(all)
}

/// A server that reads everything from a copy of the store.
async fn complete(store: &MemoryStore, protected: bool) -> Result<Host> {
    let copy = MemoryStore::resume(store.export().await?)?;
    let host = open(Arc::new(copy), None, protected)?;
    host.recover().await?;
    Ok(host)
}

struct World {
    store: Arc<MemoryStore>,
    host: Host,
    admin: RequestContext,
    documents: Vec<DocumentKey>,
    clock: i64,
}
impl World {
    async fn new(documents: usize, protected: bool) -> Result<Self> {
        let store = Arc::new(MemoryStore::default());
        let host = open(store.clone(), Some(8), protected)?;
        host.recover().await?;
        let admin = login(&host, ADMIN)?;
        let mut world = Self {
            store,
            host,
            admin,
            documents: vec![],
            clock: parse_millis(&timestamp())?,
        };
        for _ in 0..documents {
            world.create().await?;
        }
        Ok(world)
    }
    async fn create(&mut self) -> Result<()> {
        let document = self.admin.create(ph_examples::SPRINT, Creation::default());
        self.documents.push(document.await?.key());
        Ok(())
    }
    fn ids(&self) -> Vec<String> {
        let ids = self.documents.iter().map(|key| key.document_id.clone());
        // Nobody made this one, but it can have permissions.
        ids.chain(["workflow".into()]).collect()
    }
    /// An action that is `late` milliseconds late, so that it can come before
    /// others of its document.
    fn stamp(&mut self, mut action: Action, late: usize) -> Result<Action> {
        self.clock += 10;
        action.timestamp_utc_ms = millis_iso(self.clock - late as i64)?;
        Ok(action)
    }
    fn link(&mut self, random: &mut Random, kind: &str, late: usize) -> Result<Change> {
        let parent = random.pick(&self.documents).clone();
        let child = random.pick(&self.documents).document_id.clone();
        let action = Relationship::new(&parent, &child, "child").action(kind);
        Ok(Change::Write(parent, self.stamp(action, late)?))
    }
    fn delete(&mut self, random: &mut Random) -> Result<Change> {
        let key = random.pick(&self.documents).clone();
        let input = json!({"documentId":key.document_id});
        let action = Action::scoped(DOCUMENT, "DELETE_DOCUMENT", input);
        Ok(Change::Write(key, self.stamp(action, 0)?))
    }
}

#[derive(Debug)]
enum Change {
    Write(DocumentKey, Action),
    Grant(String, String, PermissionLevel),
    Revoke(String, String),
    /// These read and store the permissions of every document.
    Protect(String, bool),
    Limit(String, String),
    Own(String, String),
}
impl Change {
    async fn run(self, host: Host, admin: RequestContext) -> Result<()> {
        match self {
            // A document can be deleted already, or have the relationship.
            Self::Write(key, action) => {
                if let Ok(handle) = host.reactor.submit(&key, vec![action]).await {
                    match handle.readable().await {
                        // The parent can be deleted already.
                        Err(error) if Fault::DOCUMENT_DELETED.caused(&error) => (),
                        job => drop(job?),
                    }
                }
            }
            Self::Grant(id, user, level) => admin.grant(&id, &user, level).await?,
            Self::Revoke(id, user) => admin.revoke(&id, &user).await?,
            Self::Protect(id, on) => host.edit_permissions(|p| p.set_protected(&id, on)).await?,
            Self::Limit(id, user) => {
                let limit = |p: &mut Authorization| p.grant_operation(&id, OPERATIONS[0], &user);
                host.edit_permissions(limit).await?;
            }
            Self::Own(id, user) => host.edit_permissions(|p| p.set_owner(&id, &user)).await?,
        }
        Ok(())
    }
}

/// Run these changes at the same time, and ask about documents meanwhile. The
/// result is everything that was allowed at any moment.
async fn together(
    world: &World,
    callers: &Arc<Vec<RequestContext>>,
    changes: Vec<Change>,
    seed: u64,
) -> Result<BTreeSet<(usize, String, String)>> {
    let done = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..2)
        .map(|n| {
            let (callers, ids, done) = (callers.clone(), world.ids(), done.clone());
            tokio::spawn(async move {
                let mut random = Random(seed + 7 * n + 1);
                let mut seen = BTreeSet::new();
                while !done.load(SeqCst) {
                    let (caller, id) = (random.below(callers.len()), random.pick(&ids));
                    let ctx = &callers[caller];
                    if ctx.can_read(id) {
                        seen.insert((caller, id.clone(), "read".to_owned()));
                    }
                    let operation = *random.pick(&OPERATIONS);
                    if ctx.can_change(id, operation) {
                        seen.insert((caller, id.clone(), operation.to_owned()));
                    }
                    tokio::task::yield_now().await;
                }
                seen
            })
        })
        .collect();
    let running = changes
        .into_iter()
        .map(|c| c.run(world.host.clone(), world.admin.clone()));
    let results = futures::future::join_all(running.map(tokio::spawn)).await;
    done.store(true, SeqCst);
    for result in results {
        result??;
    }
    let mut seen = BTreeSet::new();
    for reader in readers {
        seen.extend(reader.await?);
    }
    Ok(seen)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn few_documents_in_memory_give_the_answers_of_all() -> Result<()> {
    let (mut linked, mut replayed) = (0, 0);
    for seed in 1..=4_u64 {
        let protected = seed % 2 == 0;
        let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut world = World::new(14, protected).await?;
        let callers = Arc::new(callers(&world.host)?);
        for round in 0..15 {
            if round % 5 == 4 {
                world.create().await?;
            }
            let mut changes = vec![];
            for _ in 0..6 {
                let id = random.pick(&world.ids()).clone();
                let user = user(random.below(USERS));
                changes.push(match random.below(20) {
                    0..=6 => world.link(&mut random, "ADD_RELATIONSHIP", 0)?,
                    7..=8 => world.link(&mut random, "ADD_RELATIONSHIP", 900)?,
                    9..=10 => world.link(&mut random, "REMOVE_RELATIONSHIP", 0)?,
                    11 => world.link(&mut random, "REMOVE_RELATIONSHIP", 900)?,
                    12 if round > 6 => world.delete(&mut random)?,
                    12..=14 => Change::Grant(id, user, *random.pick(&LEVELS)),
                    15 => Change::Revoke(id, user),
                    16 => Change::Own(id, user),
                    17 => Change::Limit(id, user),
                    _ => Change::Protect(id, random.below(2) == 0),
                });
            }
            let planned = format!("seed {seed}, round {round}: {changes:?}");
            together(&world, &callers, changes, seed * 100 + round).await?;

            let all = complete(&world.store, protected).await?;
            let mut ids = world.ids();
            // No document can have these IDs, but somebody can ask.
            ids.extend(["".into(), "a\0b".into(), "long".repeat(600)]);
            let others = self::callers(&all)?;
            assert_eq!(
                allowed(&callers, &ids)?,
                allowed(&others, &ids)?,
                "{planned}"
            );
            assert_eq!(
                world.host.authorization()?,
                all.authorization()?,
                "{planned}"
            );
            for (one, other) in callers.iter().zip(&others) {
                let (mut one, mut other) = (
                    one.readable_documents().await?,
                    other.readable_documents().await?,
                );
                one.sort();
                other.sort();
                assert_eq!(one, other, "{planned}");
            }
            let links = all.reactor.parent_index().snapshot()?;
            linked = linked.max(links.values().map(BTreeSet::len).sum());
            for key in &world.documents {
                let head = world.store.get("reactor.head", &key.storage_key()).await?;
                let head = head.value.context("no document")?;
                replayed += usize::from(head["links"]["generation"] != 0);
            }
        }
    }
    // The generated changes really made trees and replays.
    assert!(linked > 20 && replayed > 20, "{linked} {replayed}");
    Ok(())
}

/// Every document here is protected, so a removal takes rights away and never
/// gives any. An answer in the middle of several changes must not allow more
/// than what was allowed before them, or what is allowed after them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nobody_gets_more_rights_while_changes_run() -> Result<()> {
    let (mut before, mut lost) = (BTreeSet::new(), 0);
    for seed in 1..=3_u64 {
        let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut world = World::new(14, true).await?;
        let callers = Arc::new(callers(&world.host)?);
        for round in 0..16 {
            let grows = round % 4 != 3;
            let mut changes = vec![];
            for _ in 0..8 {
                let id = random.pick(&world.ids()).clone();
                let n = random.below(USERS);
                // A second grant must not be lower than the first one.
                let (user, level) = (user(n), LEVELS[n % 3]);
                changes.push(match (grows, random.below(8)) {
                    (true, 0..=5) => world.link(&mut random, "ADD_RELATIONSHIP", 0)?,
                    (true, _) => Change::Grant(id, user, level),
                    (false, 0..=4) => world.link(&mut random, "REMOVE_RELATIONSHIP", 0)?,
                    (false, 5) => world.delete(&mut random)?,
                    (false, _) => Change::Revoke(id, user),
                });
            }
            let planned = format!("seed {seed}, round {round}: {changes:?}");
            let seen = together(&world, &callers, changes, seed * 100 + round).await?;
            let after = allowed(&callers, &world.ids())?;
            let most = if grows { &after } else { &before };
            let more: Vec<_> = seen.difference(most).collect();
            assert!(more.is_empty(), "{more:?} in {planned}");
            if !grows {
                lost += before.difference(&after).count();
            }
            before = after;
        }
    }
    assert!(lost > 20, "{lost}");
    Ok(())
}

/// A child is open to everyone, except that it or its parent is protected.
/// Every change moves the protection from one to the other, so nobody can ever
/// read the child.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_of_two_documents_shows_at_once() -> Result<()> {
    let world = World::new(10, false).await?;
    let (parent, child) = (&world.documents[0], &world.documents[1]);
    let link = Relationship::new(parent, &child.document_id, "child").action("ADD_RELATIONSHIP");
    let handle = world.host.reactor.submit(parent, vec![link]).await?;
    handle.readable().await?;
    let bob = login(&world.host, &user(1))?;
    let (host, done) = (world.host.clone(), Arc::new(AtomicBool::new(false)));
    let ids = [parent, child].map(|key| key.document_id.clone());
    let protect = move |parent: bool| {
        let (host, ids) = (host.clone(), ids.clone());
        async move {
            let change = |p: &mut Authorization| {
                p.set_protected(&ids[0], parent);
                p.set_protected(&ids[1], !parent);
            };
            host.edit_permissions(change).await
        }
    };
    protect(true).await?;
    let ended = done.clone();
    let changes = tokio::spawn(async move {
        for n in 0..500 {
            protect(n % 2 == 1).await?;
        }
        ended.store(true, SeqCst);
        anyhow::Ok(())
    });
    let mut wrong = 0;
    while !done.load(SeqCst) {
        // These take the place of the parent in memory, but not of the child.
        for other in &world.documents[2..] {
            bob.granted(&other.document_id, Right::Read);
        }
        bob.granted(&child.document_id, Right::Read);
        wrong += usize::from(bob.can_read(&child.document_id));
        tokio::task::yield_now().await;
    }
    changes.await??;
    assert_eq!(wrong, 0);
    Ok(())
}
