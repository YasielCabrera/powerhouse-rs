use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    http::{HeaderMap, StatusCode},
    routing::post,
};
use ph_api::{
    Api, Host, Value,
    gate::{AccessGate, Options, Source, VetraGate},
    json, serve, serve_router,
};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_sdk::Reactor;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const ADMIN: &str = "0x000000000000000000000000000000000000aaa1";
const MEMBER: &str = "0x000000000000000000000000000000000000aab2";
const OTHER: &str = "0x000000000000000000000000000000000000aac3";
fn login(host: &Host, address: &str) -> Result<String> {
    let app = AppKey::generate();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    host.credentials.grant(
        &Claims {
            address: address.into(),
            app_key: app.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        },
        None,
    )?;
    Ok(app.bearer(address, "eip155", 1, now, 120, None)?)
}

#[tokio::test]
async fn licensed_gate_checks_each_non_admin_once_per_ttl_and_terminates_revoked_streams()
-> Result<()> {
    let active = Arc::new(AtomicBool::new(true));
    let hits = Arc::new(AtomicUsize::new(0));
    let enabled = active.clone();
    let seen = hits.clone();
    let gate=serve_router(Router::new().route("/check",post(move |headers:HeaderMap,Json(body):Json<Value>|{
        let active=enabled.clone();
        let hits=seen.clone();
        async move{
            assert_eq!(headers["authorization"],"Bearer private-value");
            assert_eq!(headers["x-vetra-app-id"],"rs");
            assert!(body==json!({"address":MEMBER})||body==json!({"address":OTHER}));
            hits.fetch_add(1,Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20)).await;
            Json(json!({"allowed":body["address"]==MEMBER&&active.load(Ordering::SeqCst),"ttlSeconds":0.001}))
        }
    })),"127.0.0.1:0".parse()?).await?;
    let access = Arc::new(VetraGate::new(
        &format!("http://{}/check", gate.address),
        "private-value",
        Options {
            app_id: Some("rs".into()),
            ..Default::default()
        },
    )?);
    let mut host = Host::new(
        Reactor::memory(ph_examples::registry()?)?,
        Authorization::new(
            AuthorizationPolicy::DocumentPermissions,
            [ADMIN.into()],
            false,
        ),
        Credentials::default(),
    );
    let admin = login(&host, ADMIN)?;
    let user = login(&host, MEMBER)?;
    let denied = login(&host, OTHER)?;
    host.access_gate = Some(access.clone());
    host.auth_exempt_paths.insert("/graphql/r".into());
    let server = serve(Api::new(host)?, "127.0.0.1:0".parse()?).await?;
    let http = reqwest::Client::new();
    let url = format!("http://{}", server.address);
    let query = |route: &str| {
        http.post(format!("{url}/graphql{route}"))
            .json(&json!({"query":"{ __typename }"}))
    };
    assert_eq!(query("").send().await?.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(query("/r").send().await?.status(), StatusCode::OK);
    assert_eq!(
        http.get(format!("{url}/graphql/r/schema.graphql"))
            .send()
            .await?
            .status(),
        401
    );
    assert_eq!(
        query("/r")
            .header("authorization", "Bearer bad")
            .send()
            .await?
            .status(),
        401
    );
    assert_eq!(
        http.get(format!("{url}/d/missing")).send().await?.status(),
        401
    );
    assert_eq!(
        query("")
            .header("authorization", &admin)
            .send()
            .await?
            .status(),
        200
    );
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    let requests = (0..16).map(|_| query("").header("authorization", &user).send());
    for response in futures::future::join_all(requests).await {
        assert_eq!(response?.status(), StatusCode::OK);
    }
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        access.check(&MEMBER.to_uppercase()).await.source,
        Source::Cache
    );
    for _ in 0..2 {
        let response = query("/r").header("authorization", &denied).send().await?;
        assert_eq!(response.status(), 403);
        assert_eq!(
            response.json::<Value>().await?,
            json!({"error":"No licence for this app"})
        );
    }
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    let stream = http
        .post(format!("{url}/graphql/stream"))
        .header("authorization", &user)
        .header("accept", "text/event-stream")
        .json(&json!({"query":"subscription { documentChanges { type } }"}))
        .send()
        .await?
        .error_for_status()?;
    active.store(false, Ordering::SeqCst);
    let text = tokio::time::timeout(Duration::from_secs(5), stream.text()).await??;
    ensure!(
        text.contains("UNAUTHENTICATED") && text.contains("event: complete"),
        "{text}"
    );
    assert_eq!(
        query("")
            .header("authorization", &user)
            .send()
            .await?
            .status(),
        403
    );
    assert_eq!(
        query("")
            .header("authorization", &admin)
            .send()
            .await?
            .status(),
        200
    );
    server.stop().await?;
    gate.stop().await
}

#[tokio::test]
async fn network_failures_cannot_open_a_gate_or_forward_its_token() -> Result<()> {
    use axum::response::Redirect;
    let options = Options::default();
    for endpoint in [
        "http://production.invalid/gate",
        "https://user@host.invalid",
        "data:,hello",
    ] {
        assert!(VetraGate::new(endpoint, "secret", options.clone()).is_err());
    }
    let second = Arc::new(AtomicBool::new(false));
    let flag = second.clone();
    let server = serve_router(
        Router::new()
            .route("/check", post(|| async { Redirect::temporary("/other") }))
            .route(
                "/other",
                post(move || async move {
                    flag.store(true, Ordering::SeqCst);
                    Json(json!({"allowed":true}))
                }),
            )
            .route(
                "/invalid",
                post(|| async { Json(json!({"allowed":"true"})) }),
            )
            .route("/rejected", post(|| async { StatusCode::UNAUTHORIZED })),
        "127.0.0.1:0".parse()?,
    )
    .await?;
    for path in ["check", "invalid", "rejected"] {
        let gate = VetraGate::new(
            &format!("http://{}/{path}", server.address),
            "secret",
            options.clone(),
        )?;
        let verdict = gate.check(MEMBER).await;
        assert_eq!(verdict.source, Source::Refused);
        assert!(!verdict.allowed);
    }
    assert!(!second.load(Ordering::SeqCst));
    server.stop().await
}
