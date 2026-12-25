//! A host that learns the account of a signer later, as a browser does.
use anyhow::Result;
use ph_identity::{AppKey, IdentityError};
use ph_policy::GROUP_DOCUMENT_TYPE;
use ph_reactor::{
    Action, Config, Creation, DocumentKey, MemoryStore, Reactor, Row, SignerTrust, Store,
};
use ph_signing::{Identity, User};
use ph_wire::{Coordinates, Operation, millis_iso, parse_millis, timestamp};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

const OWNER: &str = "0x00000000000000000000000000000000000000aa";
const GUEST: &str = "0x00000000000000000000000000000000000000bb";

/// The service that knows which key signs for which account.
#[derive(Default)]
struct Service {
    known: Mutex<BTreeSet<String>>,
    away: Mutex<bool>,
    /// The service has an error for these keys only.
    broken: Mutex<BTreeSet<String>>,
    asked: Mutex<usize>,
}
impl Service {
    fn issue(&self, identity: &Identity) {
        self.known.lock().unwrap().insert(identity.did().into());
    }
    fn away(&self, away: bool) {
        *self.away.lock().unwrap() = away;
    }
    fn asked(&self) -> usize {
        std::mem::take(&mut self.asked.lock().unwrap())
    }
}
struct Trust(Arc<Service>, bool);
#[async_trait::async_trait]
impl SignerTrust for Trust {
    async fn authorize(&self, action: &Action) -> Result<Option<String>> {
        *self.0.asked.lock().unwrap() += 1;
        let signer = &json!(action)["context"]["signer"];
        let key = signer["app"]["key"].as_str().unwrap_or_default();
        if *self.0.away.lock().unwrap() || self.0.broken.lock().unwrap().contains(key) {
            return Err(IdentityError::Unavailable.into());
        }
        let known = self.0.known.lock().unwrap().contains(key);
        Ok(known.then(|| signer["user"]["address"].as_str().unwrap().to_owned()))
    }
    fn asks_again(&self) -> bool {
        self.1
    }
}

fn person(address: &str) -> Identity {
    let user = User {
        address: address.into(),
        network_id: "eip155".into(),
        chain_id: 1,
    };
    Identity::from_key(AppKey::generate().signing_key(), "test", user)
}
fn open(store: Arc<dyn Store>, service: &Arc<Service>, asks_again: bool) -> Result<Reactor> {
    let mut registry = ph_examples::registry()?;
    registry.register(ph_system_models::group()?)?;
    Reactor::builder(registry)
        .config(Config {
            keyframes: serde_json::from_value(json!({"default":{"interval":1}}))?,
            ..Config::default()
        })
        .store(store)
        .trust(Arc::new(Trust(service.clone(), asks_again)))
        .identity(person(OWNER))
        .build()
}
/// An edit that a peer sends some milliseconds from now.
fn row(key: &DocumentKey, kind: &str, who: &Identity, after: i64, mut a: Action) -> Result<Row> {
    a.timestamp_utc_ms = millis_iso(parse_millis(&timestamp())? + after)?;
    who.sign_for(&key.document_id, &key.branch, &mut a, "")?;
    Ok(Row {
        context: Coordinates {
            document_id: key.document_id.clone(),
            document_type: kind.into(),
            scope: a.scope.clone(),
            branch: key.branch.clone(),
            ordinal: 1,
        },
        operation: Operation::new(key, a),
    })
}
fn goal(text: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal":text}))
}
fn policy(principal: &Value) -> Action {
    let grant = |id: &str, principal: &Value| {
        json!({"id":id,"description":id,"effect":"allow","principal":principal,
            "capability":{"can":"execute"}})
    };
    let owner = json!({"address":OWNER});
    let grants = json!([grant("owner", &owner), grant("guest", principal)]);
    Action::scoped(
        ph_wire::AUTH,
        "INITIALIZE_AUTH",
        json!({"version":1,"grants":grants}),
    )
}
async fn sprint(r: &Reactor) -> Result<DocumentKey> {
    let made = r.create("lab/sprint", Creation::default()).await?;
    Ok(made.document().await?.key())
}
async fn protect(r: &Reactor, key: &DocumentKey, principal: Value) -> Result<()> {
    r.execute(key, vec![policy(&principal)])
        .await?
        .ensure_applied()
}
async fn current(r: &Reactor, key: &DocumentKey) -> Result<Value> {
    // A keyframe with an earlier decision must not answer either.
    let head = r.store().head().await?;
    let past = r.document_through(key, head).await?;
    let view = r.local().require(key).await?;
    assert_eq!(past.state, view.state);
    Ok(view.state["global"]["goal"].clone())
}

#[tokio::test]
async fn an_edit_applies_once_the_account_of_its_signer_is_known() -> Result<()> {
    let service = Arc::new(Service::default());
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let r = open(store.clone(), &service, true)?;
    let key = sprint(&r).await?;
    protect(&r, &key, json!({"address":GUEST})).await?;
    // Nobody asked while it was open. The owner is known.
    assert_eq!(r.unnamed().await?.len(), 1);
    assert!(r.name_signers(&key).await?);
    assert!(r.unnamed().await?.is_empty());

    let guest = person(GUEST);
    let edit = row(&key, "lab/sprint", &guest, 100, goal("from the guest"))?;
    let job = r.ingest("peer", &[edit]).await?;
    assert!(job.ensure_applied().is_err());
    let listed = r.unnamed().await?;
    assert_eq!(listed.len(), 1);
    assert!(!r.name_signers(&key).await?);
    assert_ne!(current(&r, &key).await?, "from the guest");

    // The proof can come after a restart.
    drop(r);
    let r = open(store, &service, true)?;
    service.issue(&guest);
    assert!(r.name_signers(&key).await?);
    assert_eq!(current(&r, &key).await?, "from the guest");
    assert!(r.unnamed().await?.is_empty());
    assert_eq!(
        r.rebuild(&key).await?.state["global"]["goal"],
        "from the guest"
    );
    r.check().await?.passed()?;

    // The next edit continues from the new decision.
    let edit = row(&key, "lab/sprint", &guest, 200, goal("again"))?;
    r.ingest("peer", &[edit]).await?.ensure_applied()?;
    assert_eq!(current(&r, &key).await?, "again");
    Ok(())
}

#[tokio::test]
async fn an_edit_waits_for_a_service_that_is_away() -> Result<()> {
    let service = Arc::new(Service::default());
    let r = open(Arc::new(MemoryStore::default()), &service, true)?;
    let (open, key) = (sprint(&r).await?, sprint(&r).await?);
    protect(&r, &key, json!({"address":GUEST})).await?;
    let guest = person(GUEST);
    service.issue(&guest);
    service.away(true);

    // The peer gets no error, so the rest of its page goes on.
    let edit = row(&key, "lab/sprint", &guest, 100, goal("late"))?;
    assert!(r.ingest("peer", &[edit]).await?.ensure_applied().is_err());
    assert_ne!(current(&r, &key).await?, "late");
    assert!(!r.name_signers(&key).await?);

    // Everyone can edit the other document, so nobody asks about it.
    service.asked();
    let free = row(&open, "lab/sprint", &guest, 100, goal("free"))?;
    r.ingest("peer", &[free]).await?.ensure_applied()?;
    assert_eq!(service.asked(), 0);

    service.away(false);
    assert!(r.name_signers(&key).await?);
    assert_eq!(current(&r, &key).await?, "late");
    Ok(())
}

#[tokio::test]
async fn an_error_for_one_signer_does_not_hold_back_the_others() -> Result<()> {
    let service = Arc::new(Service::default());
    let r = open(Arc::new(MemoryStore::default()), &service, true)?;
    let key = sprint(&r).await?;
    protect(&r, &key, json!({"address":GUEST})).await?;
    let (broken, guest) = (person(GUEST), person(GUEST));
    service.broken.lock().unwrap().insert(broken.did().into());
    for (who, after, text) in [(&broken, 100, "first"), (&guest, 200, "second")] {
        let edit = row(&key, "lab/sprint", who, after, goal(text))?;
        assert!(r.ingest("peer", &[edit]).await?.ensure_applied().is_err());
    }
    service.issue(&guest);
    assert!(!r.name_signers(&key).await?);
    assert_eq!(current(&r, &key).await?, "second");
    assert_eq!(r.unnamed().await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn a_new_edit_moves_its_document_in_the_list() -> Result<()> {
    let service = Arc::new(Service::default());
    let r = open(Arc::new(MemoryStore::default()), &service, true)?;
    let key = sprint(&r).await?;
    protect(&r, &key, json!({"address":GUEST})).await?;
    let mut last = r.unnamed().await?[0].revision;
    for after in [100, 200] {
        let edit = row(&key, "lab/sprint", &person(GUEST), after, goal("more"))?;
        r.ingest("peer", &[edit]).await?;
        let listed = r.unnamed().await?;
        assert_eq!(listed.len(), 1);
        assert!(listed[0].revision > last);
        last = listed[0].revision;
    }
    Ok(())
}

#[tokio::test]
async fn a_policy_asks_about_the_edits_that_came_before_it() -> Result<()> {
    let service = Arc::new(Service::default());
    let r = open(Arc::new(MemoryStore::default()), &service, true)?;
    let key = sprint(&r).await?;
    let guest = person(GUEST);
    service.issue(&guest);
    // Its time is after the policy, which arrives later.
    let edit = row(&key, "lab/sprint", &guest, 5000, goal("early"))?;
    r.ingest("peer", &[edit]).await?.ensure_applied()?;
    protect(&r, &key, json!({"address":GUEST})).await?;
    assert_eq!(r.unnamed().await?.len(), 1);
    assert!(r.name_signers(&key).await?);
    assert_eq!(current(&r, &key).await?, "early");
    Ok(())
}

#[tokio::test]
async fn members_of_a_group_and_a_store_of_an_earlier_version_get_their_accounts() -> Result<()> {
    let service = Arc::new(Service::default());
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    // An earlier version did not ask, and kept no list.
    let r = open(store.clone(), &service, false)?;
    let group = r.create(GROUP_DOCUMENT_TYPE, Creation::default()).await?;
    let group = group.document().await?.key();
    let member = Action::new("ADD_MEMBER", json!({"address":GUEST}));
    r.execute(&group, vec![member]).await?.ensure_applied()?;
    let key = sprint(&r).await?;
    protect(&r, &key, json!({"group":group.document_id})).await?;
    let guest = person(GUEST);
    let edit = row(&key, "lab/sprint", &guest, 100, goal("member"))?;
    assert!(r.ingest("peer", &[edit]).await?.ensure_applied().is_err());
    assert!(r.unnamed().await?.is_empty());
    drop(r);

    service.issue(&guest);
    let r = open(store, &service, true)?;
    let listed = r.unnamed().await?;
    assert!(listed.iter().any(|entry| entry.key == key));
    assert!(r.name_signers(&key).await?);
    assert_eq!(current(&r, &key).await?, "member");
    Ok(())
}
