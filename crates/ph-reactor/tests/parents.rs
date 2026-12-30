//! What a server tells the others about the parents of a document. A server
//! without an index of the parents, such as one that allows everything, still
//! has to tell those that have one.
use crate::watched::Watched;
use anyhow::{Context, Result};
use ph_reactor::{
    Action, Config, Creation, DocumentKey, MemoryStore, PARENTS, ParentIndex, Reactor,
};
use ph_signing::Identity;
use ph_store::{Store, changes};
use ph_wire::{
    AUTH, Coordinates, DOCUMENT, Operation, Relationship, Row, millis_iso, parse_millis, timestamp,
};
use serde_json::json;
use std::{
    collections::BTreeSet,
    sync::{Arc, atomic::Ordering::SeqCst},
};

const TREE: &str = ph_system_models::DRIVE;
const FILE: &str = ph_examples::SPRINT;

fn store() -> Arc<Watched> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    store.shares.store(true, SeqCst);
    store
}
fn open(store: &Arc<Watched>) -> Result<Reactor> {
    let mut registry = ph_examples::registry()?;
    ph_system_models::register(&mut registry)?;
    let config = Config {
        keyframes: serde_json::from_value(json!({"default":{"interval":4}}))?,
        ..Config::default()
    };
    let reactor = Reactor::builder(registry).config(config);
    reactor.store(store.clone()).build()
}
async fn create(r: &Reactor, kind: &str, branch: &str) -> Result<DocumentKey> {
    let options = Creation {
        branch: branch.into(),
        ..Default::default()
    };
    Ok(r.create(kind, options).await?.document().await?.key())
}
fn goal(text: &str) -> Action {
    Action::new("SET_GOAL", json!({ "goal": text }))
}
fn link(kind: &str, from: &DocumentKey, to: &DocumentKey) -> Action {
    let link = Relationship::new(from, &to.document_id, "child");
    link.action(&format!("{kind}_RELATIONSHIP"))
}
fn delete(key: &DocumentKey) -> Action {
    let input = json!({"documentId":key.document_id});
    Action::scoped(DOCUMENT, "DELETE_DOCUMENT", input)
}

struct Lab {
    store: Arc<Watched>,
    /// Has no index of the parents.
    writer: Reactor,
    told: u64,
}
impl Lab {
    fn new() -> Result<Self> {
        let store = store();
        let writer = open(&store)?;
        Ok(Self {
            store,
            writer,
            told: 0,
        })
    }
    /// Whether the others heard of parents since the last question.
    async fn told(&mut self) -> Result<bool> {
        let row = self.store.get(changes::NAMESPACE, PARENTS).await?;
        let before = std::mem::replace(&mut self.told, row.revision);
        Ok(row.revision != before)
    }
    async fn send(&self, key: &DocumentKey, action: Action) -> Result<()> {
        let job = self.writer.submit(key, vec![action]).await?;
        job.readable().await?.ensure_applied()
    }
    /// A server that begins now and has an index.
    async fn reader(&self) -> Result<(Reactor, ParentIndex)> {
        let reactor = open(&self.store)?;
        let index = reactor.parent_index();
        reactor.load_parents().await?;
        Ok((reactor, index))
    }
}

#[tokio::test]
async fn only_a_change_of_the_parents_is_told() -> Result<()> {
    let mut lab = Lab::new()?;
    let drive = create(&lab.writer, TREE, "main").await?;
    let file = create(&lab.writer, FILE, "main").await?;
    let draft = create(&lab.writer, FILE, "draft").await?;
    assert!(lab.told().await?, "new documents");

    for key in [&file, &draft] {
        lab.send(key, goal("one")).await?;
        let name = Action::new("SET_NAME", json!({"name":"Sprint"}));
        lab.send(key, name).await?;
    }
    lab.writer.execute(&file, vec![goal("two")]).await?;
    let related = Relationship::new(&drive, &file.document_id, ph_drive::CHILD);
    lab.send(&drive, related.action("ADD_RELATIONSHIP")).await?;
    assert!(!lab.told().await?, "no parent changed");

    lab.send(&drive, link("ADD", &drive, &file)).await?;
    assert!(lab.told().await?, "a new parent");
    lab.send(&drive, link("REMOVE", &drive, &file)).await?;
    assert!(lab.told().await?, "one parent less");
    lab.send(&drive, delete(&drive)).await?;
    assert!(lab.told().await?, "a deleted parent");
    lab.writer.purge(&drive.document_id).await?;
    assert!(lab.told().await?, "an erased parent");
    Ok(())
}

/// One server loads its index after edits that nobody told about, and goes on
/// from there.
#[tokio::test]
async fn a_later_index_follows_after_edits_that_nobody_told_about() -> Result<()> {
    let lab = Lab::new()?;
    let drive = create(&lab.writer, TREE, "main").await?;
    let [first, second] = [
        create(&lab.writer, FILE, "main").await?,
        create(&lab.writer, FILE, "main").await?,
    ];
    lab.send(&drive, link("ADD", &drive, &first)).await?;
    let rename = |name: &str| Action::new("SET_NAME", json!({ "name": name }));
    lab.send(&drive, rename("before")).await?;

    let (reader, index) = lab.reader().await?;
    let parents = |key: &DocumentKey| {
        let links = index.snapshot()?;
        anyhow::Ok(links.get(&key.document_id).cloned().unwrap_or_default())
    };
    let above = BTreeSet::from([drive.document_id.clone()]);
    assert_eq!(parents(&first)?, above);

    for name in ["one", "two", "three"] {
        lab.send(&drive, rename(name)).await?;
    }
    lab.send(&drive, link("ADD", &drive, &second)).await?;
    reader.renew().await?;
    assert_eq!(parents(&second)?, above);

    lab.send(&drive, rename("four")).await?;
    lab.send(&drive, delete(&drive)).await?;
    reader.renew().await?;
    assert_eq!(parents(&first)?, BTreeSet::new());
    assert_eq!(parents(&second)?, BTreeSet::new());
    Ok(())
}

/// The operation of the link stays in the history, and only its effect goes.
#[tokio::test]
async fn a_late_change_of_rights_that_takes_a_link_away_is_told() -> Result<()> {
    let mut lab = Lab::new()?;
    let owner = lab.writer.identity().clone();
    let guest = Identity::ephemeral();
    let drive = create(&lab.writer, TREE, "main").await?;
    let file = create(&lab.writer, FILE, "main").await?;
    let start = parse_millis(&timestamp())? + 1000;
    // They come from another server, so they keep their times.
    let writer = lab.writer.clone();
    let arrive = async |who: &Identity, at: i64, mut action: Action| -> Result<()> {
        action.timestamp_utc_ms = millis_iso(at)?;
        who.sign(&drive.document_id, &mut action, "")?;
        let row = Row {
            context: Coordinates {
                document_id: drive.document_id.clone(),
                document_type: TREE.into(),
                scope: action.scope.clone(),
                branch: drive.branch.clone(),
                ordinal: 1,
            },
            operation: Operation::new(&drive, action),
        };
        writer.ingest("peer", &[row]).await?.ensure_success()
    };
    arrive(&guest, start + 100, link("ADD", &drive, &file)).await?;
    let (reader, index) = lab.reader().await?;
    let children = || anyhow::Ok(index.snapshot()?.contains_key(&file.document_id));
    assert!(children()?);
    lab.told().await?;

    let grant = json!({"id":"owner","effect":"allow","description":"",
        "principal":{"address":owner.user().address},
        "capability":{"can":"execute","scope":"*"}});
    let rights = json!({"version":1,"grants":[grant]});
    arrive(
        &owner,
        start,
        Action::scoped(AUTH, "INITIALIZE_AUTH", rights),
    )
    .await?;
    assert!(lab.told().await?);
    reader.renew().await?;
    assert!(!children()?);
    Ok(())
}

/// Commits go on while other servers load their indexes.
#[tokio::test]
async fn an_index_that_loads_between_commits_has_all_of_them() -> Result<()> {
    let lab = Lab::new()?;
    let drive = create(&lab.writer, TREE, "main").await?;
    let mut files = vec![];
    for _ in 0..12 {
        files.push(create(&lab.writer, FILE, "main").await?);
    }
    let write = async {
        for (n, file) in files.iter().enumerate() {
            let name = Action::new("SET_NAME", json!({"name":format!("{n}")}));
            lab.send(&drive, name).await?;
            lab.send(&drive, link("ADD", &drive, file)).await?;
        }
        anyhow::Ok(())
    };
    let load = async {
        let mut readers = vec![];
        for _ in 0..12 {
            readers.push(lab.reader().await?);
        }
        anyhow::Ok(readers)
    };
    let (_, readers) = tokio::try_join!(write, load)?;
    let expected = lab.reader().await?.1.snapshot()?;
    assert_eq!(expected.len(), files.len());
    for (reader, index) in readers {
        reader.renew().await?;
        assert_eq!(index.snapshot()?, expected);
    }
    Ok(())
}

struct Dice(u64);
impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % sides as u64) as usize
    }
}

/// An index that follows the commits has the same parents as a new one after
/// every step, also when a late operation changes a link, a deletion or nothing.
#[tokio::test]
async fn an_index_that_follows_is_equal_to_a_new_one() -> Result<()> {
    for seed in 1..=6 {
        let mut dice = Dice(0x9E37_79B9_7F4A_7C15 + seed);
        let mut lab = Lab::new()?;
        let (reader, followed) = lab.reader().await?;
        let mut drives = vec![];
        for _ in 0..3 {
            drives.push(create(&lab.writer, TREE, "main").await?);
        }
        let start = parse_millis(&timestamp())? + 1000;
        let (mut quiet, mut told) = (0, 0);
        lab.told().await?;
        for step in 0..40 {
            let (from, to) = (dice.roll(3), dice.roll(3));
            let (from, to) = (&drives[from], &drives[to]);
            let mut action = match dice.roll(12) {
                0..4 => Action::new("SET_NAME", json!({"name":format!("{step}")})),
                4..7 if from != to => link("ADD", from, to),
                7..9 if from != to => link("REMOVE", from, to),
                9 if step > 20 => delete(from),
                _ => continue,
            };
            // Some come late, and the others then follow them again.
            let late = [0, 0, 300][dice.roll(3)];
            action.timestamp_utc_ms = millis_iso(start + step * 10 - late)?;
            // The document can be deleted.
            let _ = lab.send(from, action).await;
            match lab.told().await? {
                true => told += 1,
                false => quiet += 1,
            }
            reader.renew().await?;
            let (_, new) = lab.reader().await?;
            let context = || format!("seed {seed}, step {step}");
            assert_eq!(followed.snapshot()?, new.snapshot()?, "{}", context());
            let mut known = followed.documents().await?;
            let mut all = new.documents().await?;
            known.sort();
            all.sort();
            assert_eq!(known, all, "{}", context());
        }
        (quiet > 0 && told > 0)
            .then_some(())
            .context("the steps show nothing")?;
    }
    Ok(())
}
