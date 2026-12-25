use anyhow::Result;
use ph_identity::TokenRules;
use ph_runtime::{Config, Runtime, Wallet, now};
use ph_sdk::Action;
use serde_json::json;
#[tokio::test]
async fn wallet_sign_in_and_out_invalidate_handles_and_preserve_history() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path());
    let mut rt = Runtime::open(config.clone()).await?;
    let initial = rt.account.clone();
    let device = rt.client.clone();
    let wallet = Wallet::create(config.wallet_path(), "temporary passphrase")?;
    assert!(Wallet::create(config.wallet_path(), "another passphrase").is_err());
    let delegation = config.delegate(&rt.key, &wallet, 1)?;
    drop(wallet);
    let doc = device
        .create_named(ph_examples::SPRINT, "Private workspace")
        .await?;
    let edit = |goal: &str| Action::new("SET_GOAL", json!({"goal":goal}));
    rt.sign_in(&delegation)?;
    assert_ne!(rt.account.address, initial.address);
    assert_eq!(rt.account.app_key, initial.app_key);
    assert!(device.apply(&doc.key(), edit("stale")).await.is_err());
    assert!(
        rt.credentials
            .authenticate(&rt.bearer(300, None)?, now(), &TokenRules::default())
            .is_err()
    );
    rt.credentials.grant_credential(&delegation, now())?;
    let member =
        rt.credentials
            .authenticate(&rt.bearer(300, None)?, now(), &TokenRules::default())?;
    assert!(rt.account.same_binding(&member));
    rt.client.apply(&doc.key(), edit("Member")).await?;
    let account = rt.account.clone();
    rt.close().await?;
    let mut rt = Runtime::open(config).await?;
    assert_eq!(rt.account, account);
    let stale = rt.client.clone();
    rt.sign_out()?;
    assert_eq!(rt.account, initial);
    assert!(stale.apply(&doc.key(), edit("forbidden")).await.is_err());
    let log = rt.reactor().history(&doc.key()).await?;
    let signed = log
        .effective()
        .into_iter()
        .find(|op| op.action.kind == "SET_GOAL")
        .unwrap();
    assert!(member.matches_action(&json!(signed.action)));
    assert_eq!(
        rt.client.read().require(&doc.key()).await?.state["global"]["goal"],
        "Member"
    );
    rt.client.apply(&doc.key(), edit("Local")).await?;
    rt.close().await
}

/// The documents of each account are in a folder of their own, and the key,
/// the credential and the installed packages belong to the profile.
#[tokio::test]
async fn an_account_opens_its_own_documents() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path());
    let mut guest = Runtime::open(config.clone()).await?;
    let wallet = Wallet::create(config.wallet_path(), "temporary passphrase")?;
    let proof = config.delegate(&guest.key, &wallet, 1)?;
    let sprint = |rt: &Runtime, name: &'static str| {
        let client = rt.client.clone();
        async move { client.create_named(ph_examples::SPRINT, name).await }
    };
    let names = async |rt: &Runtime| -> Result<Vec<String>> {
        let found = rt.client.read().find(&Default::default()).await?;
        Ok(found.into_iter().map(|doc| doc.header.name).collect())
    };
    sprint(&guest, "Of the guest").await?;
    let installed = json!({});
    let mut batch = ph_store::Commit::default();
    batch.put("runtime.packages", "catalog-v1", installed.clone());
    guest.store().commit(batch).await?;

    // A folder that cannot have a store. The guest goes on.
    let file = dir.path().join("file");
    std::fs::write(&file, "")?;
    let failed = guest.switch(Some(&proof), Some(file.join("below"))).await;
    assert!(failed.is_err());
    assert_eq!(config.profile().read()?, None);
    sprint(&guest, "After the error").await?;

    let folder = dir.path().join("accounts/a");
    let mut member = guest.switch(Some(&proof), Some(folder.clone())).await?;
    guest.close().await?;
    assert!(member.account.expires_at.is_some());
    assert!(names(&member).await?.is_empty());
    let kept = member.store().get("runtime.packages", "catalog-v1").await?;
    assert_eq!(kept.value, Some(installed));
    sprint(&member, "Of the member").await?;
    assert!(folder.join("reactor.sqlite3").exists());
    assert!(!folder.join("app-key.der").exists());

    let guest = member.switch(None, None).await?;
    let key = member.key.did().to_owned();
    member.close().await?;
    assert_eq!(guest.key.did(), key);
    assert!(guest.account.expires_at.is_none());
    let mut found = names(&guest).await?;
    found.sort();
    assert_eq!(found, ["After the error", "Of the guest"]);
    guest.close().await
}
