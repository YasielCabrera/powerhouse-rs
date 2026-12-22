use anyhow::Result;
use ph_reactor::{
    Admission, Config, Creation, FeatureFlags, MemoryStore, Protocol, Reactor, ReplayOptions, Store,
};
use serde_json::json;
use std::sync::Arc;

fn open(store: Arc<dyn Store>, replay: ReplayOptions) -> Result<Reactor> {
    Reactor::builder(ph_examples::registry()?)
        .store(store)
        .config(Config {
            replay,
            ..Config::default()
        })
        .build()
}

#[test]
fn flags_are_explicit_and_environment_cannot_override_operator() -> Result<()> {
    assert_eq!(Protocol::default().resolve()?, ReplayOptions::default());
    let raw = json!({"featureFlags":{"authEnforcement":true,"documentDecisions":true},"createSignaturePolicy":"v2-required"});
    let cfg: Protocol = serde_json::from_value(raw.clone())?;
    assert_eq!(json!(cfg), raw);
    assert_eq!(
        cfg.resolve()?.fingerprint(),
        "authEnforcement,documentDecisions"
    );
    assert_eq!(FeatureFlags::default().resolve()?.fingerprint(), "");
    assert!(
        cfg.with_environment(|k| (k == "REACTOR_AUTH_ENFORCEMENT").then(|| "false".into()))
            .is_err()
    );
    assert!(
        cfg.with_environment(|k| (k == "REACTOR_AUTH_GROUPS").then(|| "typo".into()))
            .is_err()
    );
    let extended = cfg.with_environment(|k| (k == "REACTOR_AUTH_GROUPS").then(|| "true".into()))?;
    assert!(extended.resolve()?.auth_groups);
    assert!(!extended.resolve()?.auth_conditions);
    assert!(
        serde_json::from_value::<Protocol>(json!({"featureFlags":{"authGrousp":true}})).is_err()
    );
    for bad in [
        json!({"authGroups":true}),
        json!({"authConditions":true}),
        json!({"authEnforcement":true}),
        json!({"undoV3":false}),
    ] {
        assert!(
            serde_json::from_value::<FeatureFlags>(bad)?
                .resolve()
                .is_err()
        );
    }
    Ok(())
}

#[tokio::test]
async fn first_admission_atomically_pins_profile_even_before_a_row_is_written() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let strict = open(store.clone(), ReplayOptions::default())?;
    let other = open(store.clone(), FeatureFlags::default().resolve()?)?;
    let create = Creation::default().prepare(&ph_examples::sprint()?, strict.identity())?;
    let handle = strict
        .accept(&create.key, create.actions, Admission::Local)
        .await?;
    assert_eq!(store.head().await?, 0);
    let err = other.recover().await.unwrap_err();
    assert!(err.to_string().contains("ReplayProfileMismatch"));
    assert!(other.run(&create.key).await.is_err());
    let recovered = open(store, ReplayOptions::default())?;
    assert_eq!(recovered.recover().await?, 1);
    assert_eq!(
        recovered.handle(&handle.id).await?.document().await?.key(),
        create.key
    );
    assert!(other.local().get(&create.key).await.is_err());
    assert!(other.replay(&create.key).await.is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn competing_first_writers_cannot_mix_settings() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let strict = open(store.clone(), ReplayOptions::default())?;
    let other = open(store.clone(), FeatureFlags::default().resolve()?)?;
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let submit = |r: Reactor| {
        let barrier = barrier.clone();
        tokio::spawn(async move {
            let input = Creation::default().prepare(&ph_examples::sprint()?, r.identity())?;
            barrier.wait().await;
            r.accept(&input.key, input.actions, Admission::Local).await
        })
    };
    let (a, b) = tokio::join!(submit(strict), submit(other));
    let (a, b) = (a?, b?);
    assert_ne!(a.is_ok(), b.is_ok());
    let error = a.err().or(b.err()).unwrap();
    assert!(
        error.to_string().contains("ReplayProfileMismatch"),
        "{error}"
    );
    Ok(())
}
