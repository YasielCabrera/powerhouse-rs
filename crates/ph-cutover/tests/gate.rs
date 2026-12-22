use anyhow::Result;
use ph_cutover::*;
use ph_remote::Client;
use ph_store::Store;
use ph_store_sqlite::SqliteStore;
use serde_json::json;
use std::sync::Arc;

fn scope() -> Scope {
    serde_json::from_value(json!({"drive":"root","models":{"lab/drive":[1]}})).unwrap()
}
async fn open(store: Arc<dyn Store>) -> Result<Gate> {
    Gate::open(
        store,
        scope(),
        Client::new("http://127.0.0.1:1/graphql/r")?,
        Client::new("http://127.0.0.1:2/graphql/r")?,
    )
    .await
}
fn drained() -> Drain {
    Drain {
        pending_jobs: 0,
        pending_messages: 0,
        held: 0,
        failed: 0,
        external_writers_fenced: true,
        effects_paused: true,
        checkpoint: "tail".into(),
        attachment_inventory: "empty".into(),
        authorization_evidence: "public".into(),
        purge_fences: "none".into(),
    }
}
fn evidence() -> Evidence {
    Evidence {
        primary: drained(),
        candidate: drained(),
        reverse_rehearsal: "probe".into(),
    }
}
#[tokio::test]
async fn restart_lost_reply_and_simultaneous_freeze_fail_closed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ingress.sqlite");
    let mut tickets = vec![];
    {
        let first = open(Arc::new(SqliteStore::open(&path).await?)).await?;
        let second = open(Arc::new(SqliteStore::open(&path).await?)).await?;
        tickets.push(first.admit("known").await?);
        let (last, count) = tokio::join!(first.admit("racing"), second.freeze(0));
        if let Ok(ticket) = last {
            tickets.push(ticket)
        }
        assert_eq!(count?, tickets.len());
        assert!(first.admit("new").await.is_err());
    }
    let gate = open(Arc::new(SqliteStore::open(&path).await?)).await?;
    assert_eq!(gate.state().await?.pending.len(), tickets.len());
    assert!(
        gate.switch(0, evidence())
            .await
            .unwrap_err()
            .to_string()
            .contains("unresolved")
    );
    for ticket in tickets {
        let mut bogus = ticket.clone();
        bogus.epoch += 1;
        assert!(gate.settle(&bogus, "confirmed").await.is_err());
        gate.settle(&ticket, "confirmed").await?;
        gate.settle(&ticket, "confirmed").await?;
        assert!(gate.settle(&ticket, "contradiction").await.is_err());
    }
    assert!(gate.state().await?.pending.is_empty());
    assert!(gate.state().await?.frozen);
    assert!(gate.freeze(1).await.is_err());
    assert!(gate.switch(0, evidence()).await.is_err());
    assert!(gate.state().await?.frozen);
    Ok(())
}
#[tokio::test]
async fn journal_binds_endpoints_and_disallows_unreconciled_assets_and_work() -> Result<()> {
    let store = Arc::new(ph_store::MemoryStore::default());
    let gate = open(store.clone()).await?;
    gate.freeze(0).await?;
    assert!(
        Gate::open(
            store,
            scope(),
            Client::new("http://127.0.0.1:3/graphql/r")?,
            Client::new("http://127.0.0.1:2/graphql/r")?
        )
        .await
        .is_err()
    );
    for (reason, f) in [
        (
            "authorization",
            (|e: &mut Evidence| e.primary.authorization_evidence = "wrong".into())
                as fn(&mut Evidence),
        ),
        ("attachment", |e| {
            e.primary.attachment_inventory = "missing".into()
        }),
        ("purge", |e| e.candidate.purge_fences = "stale".into()),
        ("drain", |e| e.primary.pending_messages = 1),
        ("active", |e| e.candidate.effects_paused = false),
        ("active", |e| e.candidate.external_writers_fenced = false),
        ("drain", |e| e.candidate.held = 2),
    ] {
        let mut e = evidence();
        f(&mut e);
        assert!(
            gate.switch(0, e)
                .await
                .unwrap_err()
                .to_string()
                .contains(reason)
        );
    }
    assert_eq!(gate.state().await?.route, Side::Primary);
    assert!(gate.state().await?.frozen);
    Ok(())
}
