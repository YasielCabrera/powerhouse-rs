use crate::support::Log;
use anyhow::{Context, Result};
use chrono::Datelike;
use ph_api::{ApiBuilder, Host, Identity};
use ph_extensions::NodeOptions;
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_sdk::Reactor;
use ph_store::{Commit, MemoryStore, Store};
use ph_workflow::*;
use sha2::{Digest, Sha256};
use std::{
    process::Command,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
const TOKEN: &str = "fixture-secret-redaction-42";
struct Vault;
#[async_trait]
impl Secrets for Vault {
    async fn resolve(&self, id: &str, piece: &str, connection: &str) -> Result<Secret> {
        anyhow::ensure!(
            id == "example" && (piece == CORE || piece == "@test/ts") && connection == "connection",
            "denied"
        );
        Secret::new(TOKEN.into())
    }
}
fn make(trigger: Value) -> Result<Workflow> {
    Ok(serde_json::from_value(
        json!({"id":"example","definition":{
            "trigger":trigger,"steps":[{"id":"job","key":"job","pieceName":CORE,"pieceVersion":"1","actionName":"assert","config":{"value":"{{trigger.payload}}"}}],
            "edges":[{"id":"e","from":"start","port":"next","to":"job"}]
        }}),
    )?)
}
#[tokio::test]
async fn real_typescript_action_uses_connection_and_redacts_the_journal() -> Result<()> {
    let project = tempfile::tempdir()?;
    let path = project.path().join("action.ts");
    std::fs::write(
        &path,
        r#"
      export async function work(call: {auth: string,propsValue: {text:string},attempt:number}) {
        if (!call.auth) throw Error("missing auth");
        return {echo: call.propsValue.text, attempt: call.attempt,
                hidden: ["response " + call.auth], [call.auth]:call.auth};
      }
    "#,
    )?;
    let mut flow =
        make(json!({"id":"start","triggerName":"manual","pieceName":CORE,"pieceVersion":"1"}))?;
    let step = &mut flow.definition.steps[0];
    step.action_name = "work".into();
    step.piece_name = "@test/ts".into();
    step.connection_id = Some("connection".into());
    step.config = json!({"text":"{{trigger.payload.title}}"});
    let action = NodeAction {
        specifier: path.to_string_lossy().into_owned(),
        export: "work".into(),
        effect: Effect::Read,
        options: NodeOptions {
            project_root: std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../..")
                .canonicalize()?,
            ..Default::default()
        },
    };
    let store = Arc::new(MemoryStore::default());
    let w = Builder::new(store.clone())
        .workflow(flow)?
        .action("@test/ts", "1", "work", action)?
        .secrets(Vault)
        .build()?;
    let run = w.run("example", "one", json!({"title":"typed"})).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    assert_eq!(run.steps[0].output["echo"], "typed");
    assert_eq!(
        run.steps[0].output["hidden"][0],
        "response [redacted:secret]"
    );
    assert!(!serde_json::to_string(&store.export().await?)?.contains(TOKEN));
    Ok(())
}

#[tokio::test]
async fn signed_http_redelivery_and_invalid_signature() -> Result<()> {
    let flow = make(
        json!({"id":"start","triggerName":"webhook","pieceName":CORE,"pieceVersion":"1",
        "config":{"scheme":"hmac-timestamped","methods":["POST"],"secretRef":"connection","dedupeField":"body:id","responseMode":"sync"}}),
    )?;
    let store = Arc::new(MemoryStore::default());
    let engine = Builder::new(store.clone())
        .workflow(flow)?
        .secrets(Vault)
        .build()?;
    let server = ph_api::serve_router(webhooks(engine.clone()), "127.0.0.1:0".parse()?).await?;
    let stop = ph_extensions::CancellationToken::new();
    let scheduler = tokio::spawn({
        let (engine, stop) = (engine.clone(), stop.clone());
        async move { ph_extensions::Task::run(&engine, stop).await }
    });
    let http = reqwest::Client::new();
    let url = format!("http://{}/workflows/example/webhook", server.address);
    let t = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let body = json!({"id":"101","nested":{"text":"data"}}).to_string();
    let sign = |t: u64| -> Result<String> {
        let result=Command::new("node").args(["-e","const [key,data]=process.argv.slice(1);process.stdout.write(require('node:crypto').createHmac('sha256',key).update(data).digest('hex'));",TOKEN,&format!("{t}.{body}")]).output()?;
        assert!(result.status.success());
        Ok(format!("t={t},v1={}", String::from_utf8(result.stdout)?))
    };
    let post = |signature: String| {
        http.post(&url)
            .header("stripe-signature", signature)
            .header("cookie", "confidential-cookie")
            .header("authorization", "unexpected-auth")
            .body(body.clone())
            .send()
    };
    assert_eq!(post(sign(t - 360)?).await?.status(), 401);
    assert_eq!(post(format!("t={t},v1=00")).await?.status(), 401);
    assert_eq!(http.get(&url).send().await?.status(), 405);
    assert!(engine.list(None, 10).await?.is_empty());
    let actual = post(sign(t)?)
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(actual["status"], "SUCCEEDED");
    let second = post(sign(t + 1)?).await?;
    assert_eq!(second.status(), 200);
    assert_eq!(second.text().await?, "");
    let runs = engine.list(None, 10).await?;
    assert_eq!(runs.len(), 1);
    let headers = &runs[0].trigger["headers"];
    assert_eq!(headers["stripe-signature"], "[redacted]");
    let raw = serde_json::to_string(&store.export().await?)?;
    for s in [TOKEN, "confidential-cookie", "unexpected-auth", "v1="] {
        assert!(!raw.contains(s));
    }
    server.stop().await?;
    stop.cancel();
    scheduler.await??;
    Ok(())
}

#[tokio::test]
async fn scheduled_slot_recovery_and_timezone_math() -> Result<()> {
    let cron = Schedule::parse(
        &json!({"mode":"cron","cron":"0 9 * * 1-5","timezone":"America/New_York"}),
    )?;
    let ms = |iso: &str| {
        chrono::DateTime::parse_from_rfc3339(iso)
            .unwrap()
            .timestamp_millis() as u64
    };
    assert_eq!(
        cron.next(ms("2026-03-06T14:00:01Z"))?,
        ms("2026-03-09T13:00:00Z")
    );
    let cfg = json!({"mode":"interval","every":1,"unit":"minutes"});
    let interval = Schedule::parse(&cfg)?;
    assert_eq!(interval.after(1_000, 2_000)?, 61_000);
    assert_eq!(interval.after(1_000, 100_000)?, 160_000);
    let store = Arc::new(MemoryStore::default());
    let flow = make(
        json!({"id":"start","triggerName":"schedule","pieceName":CORE,"pieceVersion":"1","config":cfg}),
    )?;
    let build = || Builder::new(store.clone()).workflow(flow.clone())?.build();
    let engine = build()?;
    engine.tick().await?;
    let mut cursor = store
        .get("workflow.schedules", "example")
        .await?
        .value
        .unwrap();
    let now = store.now_ms().await?;
    cursor["next"] = json!(now - 86400000);
    cursor["started"] = json!(now - 500);
    let set = |v| {
        let mut b = Commit::default();
        b.put("workflow.schedules", "example", v);
        store.commit(b)
    };
    set(cursor.clone()).await?;
    engine.tick().await?;
    assert_eq!(engine.list(None, 10).await?.len(), 1);
    set(cursor).await?; // restore the pre-acknowledgement state
    build()?.tick().await?;
    assert_eq!(engine.list(None, 10).await?.len(), 1);
    Ok(())
}

fn scheduled(config: Value) -> Result<Workflow> {
    make(
        json!({"id":"start","triggerName":"schedule","pieceName":CORE,"pieceVersion":"1","config":config}),
    )
}

/// Earlier versions took it, so an update must not stop the server.
#[tokio::test]
async fn a_cron_without_a_mode_still_starts_its_workflow() -> Result<()> {
    let log = Log::of(tracing::Level::WARN);
    let _guard = tracing::subscriber::set_default(log.clone());
    let store = Arc::new(MemoryStore::default());
    let engine = Builder::new(store.clone())
        .workflow(scheduled(json!({"cron":"0 9 * * *"}))?)?
        .build()?;
    let text = log.text();
    assert!(text.contains("example") && text.contains("mode"), "{text}");
    engine.tick().await?;
    let slot = store.get("workflow.schedules", "example").await?.value;
    let next = slot.unwrap()["next"].as_u64().unwrap();
    assert_eq!(next % 86_400_000, 9 * 3_600_000);
    Ok(())
}

#[test]
fn a_workflow_that_stops_the_start_is_named() -> Result<()> {
    let refused = |flow: Workflow, reason: &str| -> Result<()> {
        let built = Builder::new(Arc::new(MemoryStore::default())).workflow(flow)?;
        let error = built.build().err().context("started")?.to_string();
        let named = error.contains("\"example\"") && error.contains(reason);
        anyhow::ensure!(named, "{error}");
        Ok(())
    };
    refused(
        scheduled(json!({"every":5,"unit":"minutes"}))?,
        "Schedule: \"mode\" is required",
    )?;
    let mut flow =
        make(json!({"id":"start","triggerName":"manual","pieceName":CORE,"pieceVersion":"1"}))?;
    let mut steps = json!(flow.definition.steps);
    steps[0]["config"] = json!({"value":1});
    let each = json!({"id":"each","key":"each","pieceName":CORE,"pieceVersion":"1","actionName":"loop","config":{"items":[1]}});
    steps.as_array_mut().context("steps")?.push(each);
    flow.definition.steps = serde_json::from_value(steps)?;
    flow.definition.edges = serde_json::from_value(json!([
        {"id":"a","from":"start","port":"next","to":"each"},
        {"id":"b","from":"each","port":"each","to":"job"},
        {"id":"c","from":"start","port":"next","to":"job"},
    ]))?;
    refused(
        flow,
        "Step \"job\" in the body of loop \"each\" is also reached from \"start\" outside it",
    )
}

/// Earlier versions ran on each day that matched one of the two fields.
#[tokio::test]
async fn a_stored_day_counts_only_if_both_fields_match() -> Result<()> {
    const DAY: u64 = 86_400_000;
    let store = Arc::new(MemoryStore::default());
    let flow = scheduled(json!({"mode":"cron","cron":"0 9 1-7 * 1"}))?;
    let engine = Builder::new(store.clone())
        .workflow(flow.clone())?
        .build()?;
    let trigger = serde_json_canonicalizer::to_vec(&flow.definition.trigger)?;
    let version = hex::encode(Sha256::digest(trigger));
    // The first Monday of June 2026, and the Tuesday after it.
    let monday = chrono::DateTime::parse_from_rfc3339("2026-06-01T09:00:00Z")?;
    let monday = u64::try_from(monday.timestamp_millis())?;
    for (stored, runs) in [(monday + DAY, 0), (monday, 1)] {
        let mut batch = Commit::default();
        let slot = json!({"version":version,"next":stored,"started":null});
        batch.put("workflow.schedules", "example", slot);
        store.commit(batch).await?;
        engine.tick().await?;
        assert_eq!(engine.list(None, 10).await?.len(), runs);
        let slot = store.get("workflow.schedules", "example").await?.value;
        let next = slot.context("slot")?["next"].as_i64().context("next")?;
        let next = chrono::DateTime::from_timestamp_millis(next).context("time")?;
        assert_eq!(next.weekday(), chrono::Weekday::Mon, "{next}");
        assert!(next.day() <= 7 && next > chrono::Utc::now(), "{next}");
    }
    Ok(())
}

#[tokio::test]
async fn workflow_graph_rejects_open_hosts_and_revoked_credential() -> Result<()> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    let flow =
        make(json!({"id":"start","triggerName":"manual","pieceName":CORE,"pieceVersion":"1"}))?;
    let engine = Builder::new(r.store().clone()).workflow(flow)?.build()?;
    let user = "0x000000000000000000000000000000000000aaaa";
    let app = AppKey::generate();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = Claims {
        address: user.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    let credentials = Credentials::default();
    credentials.grant(&claims, None)?;
    let bearer = app.bearer(user, "eip155", 1, now, 120, None)?;
    let open = Host::new(
        r.clone(),
        Authorization::new(AuthorizationPolicy::Open, [], false),
        credentials.clone(),
    );
    let signed = open.authenticate(Some(&bearer))?;
    let public = ApiBuilder::new(open).graph(engine.clone())?.build()?;
    let q = r#"mutation{ fireWorkflow(id:"example", delivery:"id1", payload:{title:"A"}) }"#;
    assert!(
        !public
            .execute("", signed.clone(), q)
            .await?
            .errors
            .is_empty()
    );
    let host = Host::new(
        r,
        Authorization::new(AuthorizationPolicy::AdminOnly, [user.into()], true),
        credentials.clone(),
    );
    let api = ApiBuilder::new(host).graph(engine.clone())?.build()?;
    assert!(
        !api.execute("workflows", Identity::default(), q)
            .await?
            .errors
            .is_empty()
    );
    let reply = api.execute("workflows", signed.clone(), q).await?;
    assert!(reply.errors.is_empty(), "{:?}", reply.errors);
    credentials.revoke(&claims)?;
    assert!(
        !api.execute("workflows", signed, "{workflowRuns}")
            .await?
            .errors
            .is_empty()
    );
    engine.tick().await?;
    assert_eq!(engine.list(None, 10).await?[0].status, Status::Succeeded);
    Ok(())
}
