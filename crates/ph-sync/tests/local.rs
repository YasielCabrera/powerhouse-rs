use anyhow::Result;
use ph_sdk::{Action, Client, Reactor};
use ph_sync::{DeadLetter, LocalChannel, LocalMessage, Remote, Role, SyncManager};
use serde_json::json;
use std::collections::VecDeque;

fn app() -> Result<(Client, SyncManager)> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    Ok((r.clone().into(), SyncManager::new(r).with_page_size(2)))
}
async fn settle(a: &LocalChannel, b: &LocalChannel, first: Vec<LocalMessage>) -> Result<()> {
    let mut pending: VecDeque<_> = first.into_iter().map(|m| (false, m)).collect();
    let mut count = 0;
    while let Some((reverse, msg)) = pending.pop_front() {
        count += 1;
        assert!(count < 64, "endless local echo");
        let receiver = if reverse { a } else { b };
        let wire = serde_json::from_value(msg.transport_value())?;
        for reply in receiver.receive(wire).await? {
            pending.push_back((!reverse, reply));
        }
    }
    Ok(())
}

#[tokio::test]
async fn independent_channel_ids_retry_restart_and_no_echo() -> Result<()> {
    let (owner, a) = app()?;
    let (guest, b) = app()?;
    let drive = owner.create_named(ph_examples::DRIVE, "Research").await?;
    let file = owner
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Brief", None)
        .await?;
    let left = Remote::drive("alice-id", &drive.header.id);
    let right = Remote::drive("bob-id", &drive.header.id);
    let alice = LocalChannel::open(&a, &left, "bob", "link").await?;
    let bob = LocalChannel::open(&b, &right, "alice", "link").await?;
    assert!(alice.flush().await?.is_empty());
    assert!(bob.receive(alice.resend().await?).await.is_err());
    settle(&alice, &bob, vec![alice.hello().await?]).await?;
    assert_eq!(
        owner.read().require(&file.key()).await?,
        guest.read().require(&file.key()).await?
    );
    guest
        .apply(&file.key(), Action::new("SET_GOAL", json!({"goal":"Ship"})))
        .await?;
    let delivery = bob.flush().await?.pop().unwrap();
    let lost_before_delivery = alice.resend().await?;
    let ack = alice.receive(delivery.clone()).await?;
    assert_eq!(ack.len(), 1);
    assert!(matches!(ack[0], LocalMessage::Ack { .. }));
    assert!(bob.flush().await?.is_empty());
    let retry = bob.receive(lost_before_delivery).await?;
    assert_eq!(retry.len(), 1);
    assert_eq!(retry[0].transport_value(), delivery.transport_value());
    assert_eq!(
        alice.receive(retry[0].clone()).await?[0].transport_value(),
        ack[0].transport_value()
    );
    // Lose both replies. A fresh port resumes the request channel. The other
    // side's hello carries the ACK even if neither transport saw it before.
    drop(bob);
    let bob = LocalChannel::open(&b, &right, "alice", "link").await?;
    settle(&bob, &alice, vec![bob.hello().await?]).await?;
    for (manager, remote) in [(&a, &left), (&b, &right)] {
        let state = manager.load(Role::Request, &remote.id).await?;
        assert_eq!(state.info().pending, 0);
        assert_eq!(state.progress.acknowledged, state.progress.emitted);
        assert!(state.dead_letters.is_empty());
    }
    assert_eq!(
        owner.read().require(&file.key()).await?.state["global"]["goal"],
        "Ship"
    );
    assert!(alice.flush().await?.is_empty());
    assert!(bob.flush().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn wrong_peer_or_collection_cannot_move_any_cursor() -> Result<()> {
    let (_, a) = app()?;
    let (_, b) = app()?;
    let left = Remote::drive("a", "drive");
    let alice = LocalChannel::open(&a, &left, "bob", "port").await?;
    let bob = LocalChannel::open(&b, &Remote::drive("b", "drive"), "alice", "port").await?;
    assert!(
        LocalChannel::open(&a, &left, "mallory", "port")
            .await
            .is_err()
    );
    let mut wrong = bob.hello().await?;
    if let LocalMessage::Hello { collection_id, .. } = &mut wrong {
        *collection_id = "drive.main.other".into();
    }
    assert!(alice.receive(wrong).await.is_err());
    alice.receive(bob.hello().await?).await?;
    for forgery in [
        LocalMessage::Ack {
            channel_id: "mallory".into(),
            ack_ordinal: 0,
        },
        LocalMessage::Ack {
            channel_id: "b".into(),
            ack_ordinal: 10,
        },
        LocalMessage::Push {
            channel_id: "b".into(),
            envelopes: vec![ph_wire::Envelope::operations(
                "wrong",
                "a".into(),
                vec![],
                vec![],
            )],
        },
    ] {
        assert!(alice.receive(forgery).await.is_err());
    }
    assert_eq!(a.load(Role::Request, "a").await?.progress.acknowledged, 0);
    a.remove(Role::Request, "a").await?;
    assert!(alice.flush().await.is_err());
    Ok(())
}

/// Two peers that share one Reactor Drive. The guest's model can differ.
struct Shared {
    owner: Client,
    guest: Client,
    managers: [SyncManager; 2],
    alice: LocalChannel,
    bob: LocalChannel,
    key: ph_sdk::DocumentKey,
}
impl Shared {
    async fn open(model: ph_sdk::model::Model) -> Result<Self> {
        let peer = |model| {
            let mut registry = ph_sdk::Registry::default();
            registry.register(model)?;
            let r = Reactor::memory(registry)?;
            anyhow::Ok((Client::from(r.clone()), SyncManager::new(r)))
        };
        let (owner, a) = peer(ph_sdk::system_models::drive()?)?;
        let (guest, b) = peer(model)?;
        let key = owner.create_named(ph_drive::DRIVE, "Team").await?.key();
        let left = Remote::drive("alice", &key.document_id);
        let right = Remote::drive("bob", &key.document_id);
        let alice = LocalChannel::open(&a, &left, "bob", "link").await?;
        let bob = LocalChannel::open(&b, &right, "alice", "link").await?;
        settle(&alice, &bob, vec![alice.hello().await?]).await?;
        let managers = [a, b];
        Ok(Self {
            owner,
            guest,
            managers,
            alice,
            bob,
            key,
        })
    }
    async fn exchange(&self) -> Result<()> {
        let (left, right) = (self.alice.flush().await?, self.bob.flush().await?);
        settle(&self.alice, &self.bob, left).await?;
        settle(&self.bob, &self.alice, right).await
    }
    async fn owner(&self, action: Action) -> Result<()> {
        self.owner.apply(&self.key, action).await?;
        self.exchange().await
    }
    async fn guest(&self, action: Action) -> Result<()> {
        self.guest.apply(&self.key, action).await?;
        self.exchange().await
    }
    /// The reports of the owner and of the guest.
    async fn reports(&self) -> Result<[Vec<DeadLetter>; 2]> {
        let [a, b] = &self.managers;
        Ok([
            a.load(Role::Request, "alice").await?.dead_letters,
            b.load(Role::Request, "bob").await?.dead_letters,
        ])
    }
}
fn name(name: &str) -> Action {
    Action::new("SET_DRIVE_NAME", json!({"name":name}))
}
fn icon(icon: Option<&str>) -> Action {
    Action::new("SET_DRIVE_ICON", json!({"icon":icon}))
}
/// A drive model that stores another state for a name with this mark.
fn differs() -> Result<ph_sdk::model::Model> {
    let model = ph_sdk::system_models::drive()?;
    let definition = model.definition().clone();
    Ok(ph_sdk::model::Model::new(
        definition,
        1,
        move |state, action, context| {
            let mut next = model.reduce(state, action, context)?;
            if next.state["name"] == "Differs!" {
                next.state["name"] = "Differs".into();
            }
            Ok(next)
        },
    )?)
}

#[tokio::test]
async fn a_drive_whose_state_differs_at_the_peer_is_reported() -> Result<()> {
    let peers = Shared::open(differs()?).await?;
    peers.owner(name("Same")).await?;
    assert_eq!(peers.reports().await?, [vec![], vec![]]);

    peers.owner(name("Differs!")).await?;
    let [none, found] = peers.reports().await?;
    assert_eq!((none.len(), found.len()), (0, 1));
    assert_eq!(found[0].error_type, ph_sync::HASH_MISMATCH);
    assert_eq!(found[0].scopes, ["global"]);
    // The row is kept, and the report stays when other rows arrive.
    let stored = peers.guest.read().require(&peers.key).await?;
    assert_eq!(stored.revision("global"), 2);
    peers.owner(icon(Some("x"))).await?;
    assert_eq!(peers.reports().await?[1], found);

    peers.owner(name("Same")).await?;
    assert_eq!(peers.reports().await?, [vec![], vec![]]);
    Ok(())
}

#[tokio::test]
async fn a_difference_in_a_row_that_was_sent_is_reported_when_the_peer_writes() -> Result<()> {
    // The owner receives no hash for the row that differs, only for the next.
    let first = Shared::open(differs()?).await?;
    first.owner(name("Differs!")).await?;
    assert_eq!(first.reports().await?[0], []);
    first.guest(icon(Some("x"))).await?;
    assert_eq!(first.reports().await?[0].len(), 1);

    // Also when both peers had the same state before.
    let later = Shared::open(differs()?).await?;
    later.guest(name("Same")).await?;
    later.owner(name("Differs!")).await?;
    later.guest(icon(Some("x"))).await?;
    assert_eq!(later.reports().await?[0].len(), 1);
    Ok(())
}

#[tokio::test]
async fn concurrent_edits_of_a_drive_are_not_reported_as_a_difference() -> Result<()> {
    let peers = Shared::open(ph_sdk::system_models::drive()?).await?;
    for round in 0..4 {
        let (owner, guest, key) = (&peers.owner, &peers.guest, &peers.key);
        owner.apply(key, name(&format!("Owner {round}"))).await?;
        guest.apply(key, name(&format!("Guest {round}"))).await?;
        owner.apply(key, icon(Some(&round.to_string()))).await?;
        if round % 2 == 1 {
            guest.apply(key, name("Late")).await?;
        }
        peers.exchange().await?;
        assert_eq!(peers.reports().await?, [vec![], vec![]]);
        peers.guest(icon(None)).await?;
        peers.owner(name("Between")).await?;
        assert_eq!(peers.reports().await?, [vec![], vec![]]);
    }
    let (left, right) = (peers.owner.read(), peers.guest.read());
    assert_eq!(
        left.require(&peers.key).await?.hash("global"),
        right.require(&peers.key).await?.hash("global")
    );
    Ok(())
}

/// A page of the owner's rows, as it reaches the channel of the guest.
fn page(id: &str, rows: &[ph_sync::Row]) -> Result<Vec<ph_sync::Envelope>> {
    Ok(serde_json::from_value(json!([
        {"type":"OPERATIONS","channelMeta":{"id":id},"operations":rows}
    ]))?)
}

#[tokio::test]
async fn only_an_equal_state_clears_a_reported_difference() -> Result<()> {
    let peers = Shared::open(differs()?).await?;
    peers.owner(name("Same")).await?;
    peers.owner(name("Differs!")).await?;
    let found = peers.reports().await?[1].clone();
    assert_eq!(found.len(), 1);
    let types = |letters: &[DeadLetter]| -> Vec<_> {
        letters.iter().map(|d| d.error_type.clone()).collect()
    };

    // The guest starts again without the drive model.
    let store = peers.guest.reactor().store().clone();
    let bare = Reactor::builder(ph_sdk::Registry::default())
        .store(store)
        .build()?;
    let bare = SyncManager::new(bare);
    bare.recover().await?;
    let (owner, key) = (&peers.owner, &peers.key);
    let filter = ph_sdk::OperationFilter::default();
    let rows = owner.read().operations(key, &filter).await?;
    let global = |rows: &[ph_sync::Row]| -> Vec<_> {
        let rows = rows.iter().filter(|r| r.context.scope == "global");
        rows.cloned().collect()
    };
    // A repeated row computes nothing, so it does not clear the report.
    let same = global(&rows).swap_remove(0);
    let repeated = page("bob", std::slice::from_ref(&same))?;
    let receipt = bare.receive(Role::Request, "bob", &repeated).await?;
    assert_eq!(receipt.duplicates, 1);
    let letters = async |sync: &SyncManager, id: &str| {
        anyhow::Ok(sync.load(Role::Request, id).await?.dead_letters)
    };
    assert_eq!(letters(&bare, "bob").await?, found);
    // Nor does it report a difference to a hash that was stored earlier.
    let again = Remote::drive("again", &key.document_id);
    bare.register(&again, None).await?;
    let mut other = same;
    other.operation.hash = "another state".into();
    bare.receive(Role::Request, "again", &page("again", &[other])?)
        .await?;
    assert_eq!(letters(&bare, "again").await?, []);

    // A refused page keeps the report, also when it repeats the same row.
    owner.apply(key, icon(Some("x"))).await?;
    let rows = owner.read().operations(key, &filter).await?;
    let waiting = page("bob", &global(&rows)[1..])?;
    assert_eq!(waiting[0].rows()[0].operation.id, found[0].job_id);
    let receipt = bare.receive(Role::Request, "bob", &waiting).await?;
    assert_eq!(
        (receipt.applied, receipt.rejected),
        (0, waiting[0].rows().len())
    );
    assert_eq!(bare.recover().await?, 0);
    let both = ["HASH_MISMATCH", "MODEL_UNAVAILABLE"];
    assert_eq!(types(&letters(&bare, "bob").await?), both);
    let store = bare.reactor().store();
    let slot = bare.load(Role::Request, "bob").await?.storage_key();
    let staged = async |inbox: serde_json::Value| {
        let mut batch = ph_store::Commit::default();
        batch.put("sync.inbox", &slot, inbox);
        store.commit(batch).await
    };
    // An unreadable page stops its channel and is not lost.
    staged(json!("damaged")).await?;
    assert_eq!(bare.recover().await?, 0);
    let stopped = [both[0], both[1], "SYNC_OPERATION_FAILED"];
    assert_eq!(types(&letters(&bare, "bob").await?), stopped);
    let kept = store.get("sync.inbox", &slot).await?.value;
    assert_eq!(kept, Some(json!("damaged")));
    // An earlier version left a refused page here. Its rows wait already.
    staged(json!(waiting)).await?;
    assert_eq!(bare.recover().await?, 1);
    assert_eq!(types(&letters(&bare, "bob").await?), both);
    assert!(store.get("sync.inbox", &slot).await?.value.is_none());
    let complete = SyncManager::new(peers.guest.reactor().clone());
    assert_eq!(complete.recover().await?, 1);
    assert_eq!(letters(&complete, "bob").await?, found);
    Ok(())
}
