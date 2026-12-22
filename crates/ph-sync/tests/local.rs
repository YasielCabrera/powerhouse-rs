use anyhow::Result;
use ph_sdk::{Action, Client, Reactor};
use ph_sync::{LocalChannel, LocalMessage, Remote, Role, SyncManager};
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
