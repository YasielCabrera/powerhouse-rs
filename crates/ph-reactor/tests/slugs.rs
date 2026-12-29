//! Two peers can give one slug to two documents before they know of each other.
use crate::watched::Watched;
use anyhow::Result;
use ph_reactor::{Action, Admission, Creation, DocumentKey, MemoryStore, Plan, Reactor};
use ph_wire::Fault;
use serde_json::json;
use std::{sync::Arc, time::Duration};

const SLUG: &str = "plan";

fn reactor() -> Result<Reactor> {
    Reactor::memory(ph_examples::registry()?)
}
async fn create(r: &Reactor, slug: &str) -> Result<DocumentKey> {
    let creation = Creation {
        slug: slug.into(),
        ..Default::default()
    };
    let job = r.create(ph_examples::SPRINT, creation).await?;
    Ok(job.document().await?.key())
}
async fn rename(r: &Reactor, key: &DocumentKey, slug: &str) -> Result<()> {
    let action = Action::scoped("header", "SET_SLUG", json!({"slug":slug}));
    r.execute(key, vec![action]).await?.ensure_applied()
}
async fn delete(r: &Reactor, key: &DocumentKey) -> Result<()> {
    let input = json!({"documentId":key.document_id});
    let delete = Action::scoped("document", "DELETE_DOCUMENT", input);
    r.execute(key, vec![delete]).await?.ensure_applied()
}
/// What a peer sends about one document.
async fn send(from: &Reactor, key: &DocumentKey, to: &Reactor) -> Result<()> {
    let streams = from.history(key).await?.streams;
    let mut operations: Vec<_> = streams.into_values().flatten().collect();
    operations.sort_by_key(|operation| operation.timestamp_utc_ms.clone());
    let first = operations
        .iter()
        .position(|op| op.action.kind == "CREATE_DOCUMENT");
    let created = operations.remove(first.expect("a creation"));
    operations.insert(0, created);
    let actions = operations.into_iter().map(|op| op.action).collect();
    let peer = Admission::Peer {
        channel: "peer".into(),
        document_type: ph_examples::SPRINT.into(),
    };
    to.submit_as(key, actions, peer)
        .await?
        .readable()
        .await?
        .ensure_applied()
}
async fn named(r: &Reactor, slug: &str) -> Result<String> {
    Ok(r.resolve(&DocumentKey::main(slug)).await?.document_id)
}

#[tokio::test]
async fn the_last_document_that_claims_a_slug_gets_it() -> Result<()> {
    let (first, second) = (reactor()?, reactor()?);
    let early = create(&first, SLUG).await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let late = create(&second, "draft").await?;
    rename(&second, &late, SLUG).await?;

    let (c, d) = (reactor()?, reactor()?);
    send(&first, &early, &c).await?;
    assert_eq!(named(&c, SLUG).await?, early.document_id);
    send(&second, &late, &c).await?;
    send(&second, &late, &d).await?;
    send(&first, &early, &d).await?;
    // The order in which they came does not matter.
    for r in [&c, &d] {
        assert_eq!(named(r, SLUG).await?, late.document_id);
        for key in [&early, &late] {
            assert_eq!(r.local().require(key).await?.header.slug, SLUG);
        }
        r.rebuild_all().await?;
        assert_eq!(named(r, SLUG).await?, late.document_id);
        r.check().await?.passed()?;
    }

    // An edit of the first one does not take it back.
    rename(&c, &early, "other").await?;
    assert_eq!(named(&c, SLUG).await?, late.document_id);
    assert_eq!(named(&c, "other").await?, early.document_id);
    // As in TypeScript, nobody has it now.
    delete(&d, &late).await?;
    assert_eq!(named(&d, SLUG).await?, SLUG);
    d.rebuild_all().await?;
    assert_eq!(named(&d, SLUG).await?, early.document_id);
    Ok(())
}

#[tokio::test]
async fn a_client_cannot_take_the_slug_of_another_document() -> Result<()> {
    let r = reactor()?;
    let first = create(&r, SLUG).await?;
    let other = create(&r, "other").await?;
    let taken = |error: &anyhow::Error| Fault::DOCUMENT_SLUG_ALREADY_EXISTS.caused(error);
    assert!(taken(&create(&r, SLUG).await.unwrap_err()));
    for slug in [SLUG, &first.document_id] {
        assert!(taken(&rename(&r, &other, slug).await.unwrap_err()));
    }
    assert_eq!(named(&r, "other").await?, other.document_id);
    delete(&r, &first).await?;
    rename(&r, &other, SLUG).await?;
    assert_eq!(named(&r, SLUG).await?, other.document_id);
    Ok(())
}

/// The jobs of a batch decide when they run, and not when the batch begins.
#[tokio::test]
async fn the_jobs_of_a_batch_see_the_slugs_of_each_other() -> Result<()> {
    let r = reactor()?;
    let (a, b) = (create(&r, SLUG).await?, create(&r, "other").await?);
    let set = |name: &str, key: &DocumentKey, slug: &str, after: &[&str]| Plan {
        key: name.into(),
        document_id_or_slug: key.document_id.clone(),
        scope: "header".into(),
        branch: None,
        actions: vec![Action::scoped("header", "SET_SLUG", json!({"slug":slug}))],
        depends_on: after.iter().map(|name| (*name).into()).collect(),
    };
    let run = async |plans| r.submit_batch(plans, Admission::Local).await?.wait().await;
    let plans = vec![
        set("release", &a, "old", &[]),
        set("take", &b, SLUG, &["release"]),
    ];
    for job in run(plans).await?.values() {
        job.ensure_applied()?;
    }
    assert_eq!(named(&r, SLUG).await?, b.document_id);

    let jobs = run(vec![set("a", &a, "new", &[]), set("b", &b, "new", &[])]).await?;
    let failed = jobs.values().filter_map(|job| job.ensure_applied().err());
    let [error] = &failed.collect::<Vec<_>>()[..] else {
        anyhow::bail!("not one of them failed");
    };
    assert!(Fault::DOCUMENT_SLUG_ALREADY_EXISTS.caused(error));
    r.check().await?.passed()
}

/// A peer can miss that a document gave its slug away and took it back.
#[tokio::test]
async fn a_slug_that_is_claimed_again_counts_from_then() -> Result<()> {
    let (first, second, both) = (reactor()?, reactor()?, reactor()?);
    let pause = || tokio::time::sleep(Duration::from_millis(5));
    let a = create(&first, SLUG).await?;
    pause().await;
    let b = create(&second, SLUG).await?;
    for (from, key) in [(&first, &a), (&second, &b)] {
        send(from, key, &both).await?;
    }
    assert_eq!(named(&both, SLUG).await?, b.document_id);
    pause().await;
    rename(&first, &a, "other").await?;
    rename(&first, &a, SLUG).await?;
    send(&first, &a, &both).await?;
    send(&second, &b, &first).await?;
    for r in [&first, &both] {
        assert_eq!(named(r, SLUG).await?, a.document_id);
    }
    Ok(())
}

#[tokio::test]
async fn an_id_that_is_also_a_slug_is_ambiguous() -> Result<()> {
    for swapped in [false, true] {
        let (here, there, r) = (reactor()?, reactor()?, reactor()?);
        let document = create(&here, "").await?;
        let other = create(&there, &document.document_id).await?;
        let mut sent = [(&here, &document), (&there, &other)];
        if swapped {
            sent.reverse();
        }
        for (from, key) in sent {
            send(from, key, &r).await?;
        }
        for _ in 0..2 {
            let error = r.resolve(&document).await.unwrap_err();
            assert!(Fault::AMBIGUOUS_IDENTIFIER.caused(&error), "{error:#}");
            // Its own ID still finds the other one.
            assert_eq!(r.resolve(&other).await?, other);
            r.rebuild_all().await?;
        }
        // The ID of a deleted document gives way.
        delete(&here, &document).await?;
        send(&here, &document, &r).await?;
        assert_eq!(r.resolve(&document).await?, other);
    }
    Ok(())
}

/// Without the holder nobody can compare the claims, so its rebuild does it. If
/// the entry of the slug is damaged, all documents have to tell.
#[tokio::test]
async fn a_rebuild_gives_a_slug_to_its_last_claim() -> Result<()> {
    let (first, second) = (reactor()?, reactor()?);
    let early = create(&first, SLUG).await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let late = create(&second, SLUG).await?;
    // One of them holds the slug when the damage comes, and then a peer sends
    // the other one.
    for (holder, from, other, to) in [
        (&early, &first, &late, &second),
        (&late, &second, &early, &first),
    ] {
        for whole in [false, true] {
            let store = Watched::new(Arc::new(MemoryStore::default()));
            let r = Reactor::builder(ph_examples::registry()?).store(store.clone());
            let r = r.build()?;
            send(from, holder, &r).await?;
            if whole {
                store.damage("reactor.slug", &DocumentKey::main(SLUG).storage_key());
            } else {
                store.damage("reactor.head", &holder.storage_key());
            }
            send(to, other, &r).await?;
            if whole {
                let error = named(&r, SLUG).await.unwrap_err();
                assert!(ph_reactor::damage(&error).is_some(), "{error:#}");
                r.rebuild_all().await?;
            } else {
                r.rebuild(holder).await?;
            }
            assert_eq!(named(&r, SLUG).await?, late.document_id);
            r.check().await?.passed()?;
        }
    }
    Ok(())
}
