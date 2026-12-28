//! All integration tests of this crate in one program, which links once.

mod access;
mod activepieces;
mod catalog;
mod documents;
mod loops;
mod network;
#[path = "../../ph-runtime/tests/common/outage.rs"]
mod outage;
mod passes;
mod pieces;
#[allow(dead_code)]
#[path = "../../ph-extensions/tests/support/mod.rs"]
mod places;
mod polling;
mod run_history;
mod runs;
mod secrets;
#[allow(dead_code)]
mod support;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
mod webhooks;
mod writes;

/// The program of the companion, if the tests start it. See `places`.
#[tokio::test(flavor = "multi_thread")]
async fn extension_host() -> anyhow::Result<()> {
    if std::env::var_os("PH_EXTENSION_HOST_TOKEN").is_some() {
        ph_extensions::companion::run().await?;
    }
    Ok(())
}
