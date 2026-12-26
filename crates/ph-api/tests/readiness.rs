use crate::common;
use anyhow::Result;
use ph_api::{Api, Host, Limits, serve_with};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[tokio::test]
async fn a_model_that_cannot_run_makes_the_server_not_ready() -> Result<()> {
    let down = Arc::new(AtomicBool::new(false));
    let mut registry = ph_model::Registry::new();
    for model in ph_examples::registry()?.iter() {
        let failed = down.clone();
        let sprint = model.id() == ph_examples::SPRINT;
        registry.register(model.clone().with_health(move || {
            (sprint && failed.load(Ordering::Relaxed)).then(|| "/private/path".into())
        }))?;
    }
    let limits = Limits::default();
    let host = Host::open(common::memory(registry)?);
    let router = ph_api::router(Api::new(host)?);
    let server = serve_with(router, "127.0.0.1:0".parse()?, &limits).await?;
    let get = async |path: &str| -> Result<(u16, String)> {
        let response = reqwest::get(format!("http://{}{path}", server.address)).await?;
        Ok((response.status().as_u16(), response.text().await?))
    };
    assert_eq!(get("/ready").await?, (200, "OK".into()));
    down.store(true, Ordering::Relaxed);
    // The log holds the cause. The public answer names only the model.
    let expected = "model unavailable: lab/sprint".to_owned();
    assert_eq!(get("/ready").await?, (503, expected));
    assert_eq!(get("/health").await?.0, 200);
    down.store(false, Ordering::Relaxed);
    assert_eq!(get("/ready").await?.0, 200);
    server.stop().await?;
    Ok(())
}
