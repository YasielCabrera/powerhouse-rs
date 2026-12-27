use anyhow::Result;
use ph_secrets::{MasterKey, Status, Vault, parse_ref};
use ph_store::{Commit, MemoryStore, Moved, Store};
use std::sync::Arc;

#[tokio::test]
async fn owner_revision_deletion_restart_and_tampered_metadata() -> Result<()> {
    let scratch = tempfile::tempdir()?;
    let path = scratch.path().join("secrets.key");
    let store = Arc::new(MemoryStore::default());
    let vault = Vault::open(store.clone(), MasterKey::file(&path)?).await?;
    let a = vault
        .create(Some("doc-a"), Some("endpoint"), Some("0xAb"), "one-private")
        .await?;
    let reference = &a.reference;
    assert_eq!(a.created_by.as_deref(), Some("0xab"));
    assert!(a.can_change(Some("0xAB")));
    assert!(!a.can_change(None));
    assert_eq!(a.version, 1);
    assert!(parse_ref("secret://v1:0123456789ABCDEFFEDCBA9876543210").is_err());
    assert_eq!(
        vault.get(reference, Some("doc-a")).await?.expose(),
        "one-private"
    );
    assert!(vault.get(reference, Some("doc-b")).await.is_err());
    assert!(vault.get(reference, None).await.is_err());
    assert!(
        vault
            .update(reference, Some("doc-b"), 1, None)
            .await
            .is_err()
    );
    let b = vault
        .update(reference, Some("doc-a"), 1, Some("next-private"))
        .await?;
    assert_eq!(b.version, 2);
    assert!(
        vault
            .update(reference, Some("doc-a"), 1, Some("stale"))
            .await
            .is_err()
    );
    drop(vault);
    assert!(
        Vault::open(store.clone(), MasterKey::generate())
            .await
            .is_err()
    );
    let vault = Vault::open(store.clone(), MasterKey::file(&path)?).await?;
    assert_eq!(vault.list(Some("doc-a")).await?, [b]);
    assert!(vault.list(None).await?.is_empty());
    assert_eq!(
        vault.get(reference, Some("doc-a")).await?.expose(),
        "next-private"
    );
    assert_eq!(store.head().await?, 0);
    let ns = "host.secrets.v1.rows";
    let id = parse_ref(reference)?;
    let mut row = store.get(ns, id).await?.value.unwrap();
    assert!(!row.to_string().contains("next-private"));
    let saved = row.clone();
    row["stat"]["ownerId"] = "doc-b".into();
    let mut commit = Commit::default();
    commit.put(ns, id, row);
    store.commit(commit).await?;
    assert!(vault.get(reference, Some("doc-b")).await.is_err());
    let mut commit = Commit::default();
    commit.put(ns, id, saved);
    store.commit(commit).await?;
    vault.update(reference, Some("doc-a"), 2, None).await?;
    assert!(vault.get(reference, Some("doc-a")).await.is_err());
    assert_eq!(vault.stat(reference).await?.status, Status::Deleted);
    assert!(vault.list(Some("doc-a")).await?.is_empty());
    assert!(store.get(ns, id).await?.value.unwrap()["enc"].is_null());
    assert!(
        vault
            .update(reference, Some("doc-a"), 2, Some("cannot"))
            .await
            .is_err()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut p = std::fs::metadata(&path)?.permissions();
        assert_eq!(p.mode() & 0o077, 0);
        p.set_mode(0o644);
        std::fs::set_permissions(&path, p)?;
        assert!(MasterKey::file(&path).is_err());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_host_setting_across_writers() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let vault = Vault::open(store.clone(), MasterKey::generate()).await?;
    let label = "gateway/key";
    let mut tasks = tokio::task::JoinSet::new();
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    for n in 0..8 {
        let vault = vault.clone();
        let barrier = barrier.clone();
        tasks.spawn(async move {
            barrier.wait().await;
            vault
                .set(label, Some(&format!("key-{n}")), Some("0xAB"))
                .await
        });
    }
    while let Some(next) = tasks.join_next().await {
        next??;
    }
    let (a, value) = vault.setting(label).await?.unwrap();
    assert!(value.expose().starts_with("key-"));
    assert_eq!(a.version, 8);
    assert_eq!(vault.list(None).await?, std::slice::from_ref(&a));
    assert!(vault.list(Some("doc-a")).await?.is_empty());
    assert!(vault.get(&a.reference, Some("doc-a")).await.is_err());
    assert!(
        vault
            .update(&a.reference, None, a.version, None)
            .await
            .is_err()
    );
    vault.set(label, None, None).await?;
    assert!(vault.setting(label).await?.is_none());
    assert!(vault.get(&a.reference, None).await.is_err());
    let b = vault.set(label, Some("replaced"), None).await?.unwrap();
    assert_ne!(b.reference, a.reference);
    Ok(())
}

/// A server on a closed store starts with its first key. After the way back,
/// the first secret also tells the store about the key.
#[tokio::test]
async fn a_closed_store_learns_the_key_with_the_first_secret() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let mut close = Commit::default();
    close.close(&Moved {
        to: "https://new.example".into(),
        id: "one".into(),
        at: 1,
        target: None,
    });
    store.commit(close).await?;
    let folder = tempfile::tempdir()?;
    let key = || MasterKey::file(folder.path().join("key"));
    let vault = Vault::open(store.clone(), key()?).await?;
    let refused = vault.create(None, None, None, "a").await.err();
    assert!(refused.is_some());
    store.commit(Commit::default().reopen().clone()).await?;
    let stat = vault.create(Some("doc"), None, None, "a").await?;
    vault.create(Some("doc"), None, None, "b").await?;
    let vault = Vault::open(store.clone(), key()?).await?;
    assert_eq!(vault.get(&stat.reference, Some("doc")).await?.expose(), "a");
    let other = MasterKey::file(folder.path().join("other"))?;
    assert!(Vault::open(store, other).await.is_err());
    Ok(())
}
