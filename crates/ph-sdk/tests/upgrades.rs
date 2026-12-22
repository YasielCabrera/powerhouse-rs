use anyhow::Result;
use ph_sdk::{
    Action, Client, Creation, GLOBAL, ModelBuilder, ModelType, Reactor, Registry, Upgrade,
    UpgradeOptions, upgrade_with,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::cell::Cell;

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Note {
    title: String,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Retitle {
    title: String,
}
const KIND: &str = "lab/upgrade-note";

fn setup() -> Result<Client> {
    let model = |version| {
        ModelBuilder::new(KIND, "UpgradeNote", version, Note::default())
            .global::<Retitle>("editing", "retitle", |s, i, _| {
                s.title = i.title;
                Ok(())
            })
            .build()
    };
    let mut registry = Registry::new();
    registry.register_all([
        model(1)?,
        model(2)?.with_upgrade(1, |doc, _| {
            let mut copy = doc.clone();
            for field in ["initialState", "state"] {
                copy[field][GLOBAL]["title"] = json!(format!(
                    "Migrated {}",
                    doc[field][GLOBAL]["title"].as_str().unwrap()
                ));
            }
            Ok(copy)
        }),
    ])?;
    Ok(Reactor::memory(registry)?.into())
}

#[tokio::test]
async fn retry_is_specific_to_conflicts_and_rebuilds_the_snapshot() -> Result<()> {
    let client = setup()?;
    let c = &client;
    let key = c
        .create_at(KIND, Some(1), Creation::default())
        .await?
        .document()
        .await?
        .key();
    let calls = Cell::new(0);
    let upgraded = upgrade_with(
        &key,
        &c.reactor().registry(),
        None,
        UpgradeOptions::default(),
        |k| async move { c.read().require(&k).await },
        |k, action| {
            let attempt = calls.get();
            calls.set(attempt + 1);
            async move {
                if attempt == 0 {
                    c.apply(&k, Action::new("RETITLE", json!({"title":"from a peer"})))
                        .await?;
                }
                c.execute(&k, vec![action]).await
            }
        },
    )
    .await?;
    assert!(matches!(upgraded, Upgrade::Applied(_)));
    assert_eq!(calls.get(), 2);
    let result = c.read().require(&key).await?;
    assert_eq!(result.version(), 2);
    assert_eq!(result.state[GLOBAL]["title"], "Migrated from a peer");
    let before = c.reactor().store().head().await?;
    assert!(matches!(
        c.upgrade_document(&key, Some(2), Default::default())
            .await?,
        Upgrade::Unchanged(_)
    ));
    assert_eq!(c.upgrade(&key, 2).await?.state, result.state);
    assert!(
        c.upgrade(&key, 1)
            .await
            .unwrap_err()
            .to_string()
            .contains("DowngradeNotSupportedError")
    );
    assert_eq!(c.reactor().store().head().await?, before);
    Ok(())
}

#[tokio::test]
async fn bounded_retry_reports_the_failure_and_keeps_the_interleaved_edit() -> Result<()> {
    let client = setup()?;
    let c = &client;
    let key = c
        .create_at(KIND, Some(1), Creation::default())
        .await?
        .document()
        .await?
        .key();
    let calls = Cell::new(0);
    let error = upgrade_with(
        &key,
        &c.reactor().registry(),
        Some(2),
        UpgradeOptions {
            max_conflict_retries: 1,
        },
        |k| async move { c.read().require(&k).await },
        |k, action| {
            let n = calls.get() + 1;
            calls.set(n);
            async move {
                c.apply(
                    &k,
                    Action::new("RETITLE", json!({"title":format!("Edit #{n}")})),
                )
                .await?;
                c.execute(&k, vec![action]).await
            }
        },
    )
    .await
    .err()
    .expect("two conflicts");
    assert!(error.to_string().contains("UpgradePreconditionFailedError"));
    assert_eq!(calls.get(), 2);
    let doc = c.read().require(&key).await?;
    assert_eq!(doc.version(), 1);
    assert_eq!(doc.state[GLOBAL]["title"], "Edit #2");
    Ok(())
}
