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
