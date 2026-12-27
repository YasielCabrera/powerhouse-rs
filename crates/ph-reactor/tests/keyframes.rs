use anyhow::Result;
use ph_reactor::{Action, Config, Creation, DocumentKey, Reactor, keyframes::Settings};
use ph_store::{Commit, Reclaim};
use ph_store_sqlite::SqliteStore;
use serde_json::json;
use std::{sync::Arc, time::Duration};

fn action(n: u32) -> Action {
    Action::new("SET_GOAL", json!({"goal":n.to_string()}))
}
async fn compare(r: &Reactor, key: &DocumentKey) -> Result<()> {
    for step in 2..=r.store().head().await? {
        let full = r.replay_through(key, step).await?.document;
        assert_eq!(r.document_through(key, step).await?, full, "ordinal {step}");
    }
    Ok(())
}
#[test]
fn type_override_supports_explicit_unlimited_retention() -> Result<()> {
    let input = json!({"default":{"keep":2,"interval":3},"types":{"lab/sprint":{"keep":null},"lab/ledger":{"interval":8}}});
    let settings: Settings = serde_json::from_value(input.clone())?;
    settings.validate()?;
    assert_eq!(settings.rule("lab/sprint").keep, None);
    assert_eq!(settings.rule("lab/ledger").keep, Some(2));
    assert_eq!(settings.rule("lab/ledger").interval, 8);
    assert_eq!(serde_json::to_value(settings)?, input);
    for invalid in [
        json!({"default":{"keep":0}}),
        json!({"default":{"interval":0}}),
    ] {
        assert!(
            serde_json::from_value::<Settings>(invalid)?
                .validate()
                .is_err()
        );
    }
    Ok(())
}

#[tokio::test]
async fn branch_snapshots_are_disposable_and_ordinal_reads_always_match_replay() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("app.db");
    let config = Config {
        keyframes: serde_json::from_value(json!({"default":{"interval":2,"keep":3}}))?,
        ..Config::default()
    };
    let r = Reactor::builder(ph_examples::registry()?)
        .config(config.clone())
        .store(Arc::new(SqliteStore::open(&path).await?))
        .build()?;
    let key = r
        .create(ph_examples::SPRINT, Creation::default())
        .await?
        .document()
        .await?
        .key();
    for i in 0..8 {
        r.execute(&key, vec![action(i)]).await?.ensure_applied()?;
    }
    let frames = r.keyframes(&key).await?;
    assert_eq!(
        frames.iter().map(|f| f.revision).collect::<Vec<_>>(),
        vec![6, 4, 2]
    );
    compare(&r, &key).await?;
    r.execute(
        &key,
        vec![
            action(8),
            Action::new("SET_SLUG", json!({"slug":"planning"})),
        ],
    )
    .await?
    .ensure_applied()?;
    let undo = r
        .local()
        .expand_retractions(&key, vec![Action::new("UNDO", json!({"count":2}))])
        .await?;
    r.execute(&key, undo.into_iter().flatten().collect())
        .await?
        .ensure_applied()?;
    r.recover().await?;
    drop(r);
    let r = Reactor::builder(ph_examples::registry()?)
        .config(config)
        .store(Arc::new(SqliteStore::open(&path).await?))
        .build()?;
    assert_eq!(r.verify_projections().await?, 1);
    compare(&r, &key).await?;
    // Simulate a damaged disk cache. Detect it and continue using signed rows.
    let frame = r
        .store()
        .scan("reactor.keyframe", "", None, 1)
        .await?
        .remove(0);
    let mut batch = Commit::default();
    batch.put(
        "reactor.keyframe",
        frame.key,
        json!({"forged":"never read this"}),
    );
    r.store().commit(batch).await?;
    assert!(r.verify_projections().await.is_err());
    assert!(!r.validate_document(&key).await?.keyframe_issues.is_empty());
    compare(&r, &key).await?;
    r.rebuild(&key).await?;
    assert_eq!(r.verify_projections().await?, 1);
    assert!(r.keyframes(&key).await?.is_empty());
    for i in 0..5 {
        r.execute(&key, vec![action(i)]).await?.ensure_applied()?;
    }
    assert!(!r.keyframes(&key).await?.is_empty());
    r.execute(
        &key,
        vec![Action::scoped(
            "document",
            "DELETE_DOCUMENT",
            json!({"documentId":key.document_id}),
        )],
    )
    .await?
    .ensure_applied()?;
    r.purge(&key.document_id).await?;
    assert!(r.keyframes(&key).await?.is_empty());
    assert!(
        r.store()
            .scan("reactor.keyframe", "", None, 1)
            .await?
            .is_empty()
    );
    let before = r.store().export().await?;
    // A pool takes back the connection of the export a moment later.
    let reclaimed = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match r.store().reclaim(1000).await? {
                Reclaim::Busy => tokio::time::sleep(Duration::from_millis(5)).await,
                other => return anyhow::Ok(other),
            }
        }
    })
    .await??;
    assert!(
        matches!(reclaimed,Reclaim::Done{before,after,..} if after<=before),
        "{reclaimed:?}"
    );
    assert_eq!(r.store().export().await?, before);
    assert_eq!(r.verify_projections().await?, 0);
    Ok(())
}
