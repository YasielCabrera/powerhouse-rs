use anyhow::{Context, Result, ensure};
use ph_identity::AuthorizationPolicy;
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::{Config, Switchboard};
use serde_json::{Value, json};

struct Graph {
    url: String,
    bearer: String,
}
impl Graph {
    async fn send(&self, route: &str, q: &str, auth: bool) -> Result<Value> {
        let r = reqwest::Client::new()
            .post(format!("{}/graphql{route}", self.url))
            .json(&json!({"query":q}));
        let resp = if auth {
            r.bearer_auth(self.bearer.trim_start_matches("Bearer "))
        } else {
            r
        }
        .send()
        .await?;
        Ok(resp.error_for_status()?.json().await?)
    }
    async fn query(&self, q: &str) -> Result<Value> {
        let v = self.send("", q, true).await?;
        ensure!(v["errors"].is_null(), "GraphQL failure: {v}");
        Ok(v["data"].clone())
    }
}

#[tokio::test]
async fn inspection_http_access_load_feedback_live_telemetry_and_replay() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.examples = true;
    config.node.data_dir = temp.path().into();
    config.server.port = 0;
    config.server.inspection_admin = true;
    config.analytics = Some(true);
    assert!(config.validate().is_err());
    config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    config.authorization.protected_by_default = true;
    let address = "0x0000000000000000000000000000000000001234";
    config.authorization.admins = vec![address.into()];
    let key = AppKey::generate();
    let claims = Claims {
        address: address.into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    let bearer = key.bearer(address, "eip155", 1, now(), 120, None)?;
    config.node.credentials()?.grant(&claims, None)?;
    let sb = Switchboard::start(config.clone()).await?;
    let g = Graph {
        url: sb.url(),
        bearer,
    };
    let info=g.send("/inspection",r#"{inspection{info{storage{engine durable} access{admin sql}} documentModels{documentType name supportedVersions}}}"#,false).await?;
    let fields = &info["data"]["inspection"];
    assert_eq!(fields["info"]["storage"]["engine"], "sqlite", "{info}");
    assert!(fields["info"]["access"].is_null());
    assert!(fields["documentModels"].as_array().unwrap().len() >= 4);
    assert!(
        !g.send(
            "/inspection",
            "{inspection{processors{processorId}}}",
            false
        )
        .await?["errors"]
            .is_null()
    );
    let forbidden = g
        .send("/inspection-admin", "{inspectionAdmin{processors}}", false)
        .await?;
    assert!(!forbidden["errors"].is_null());
    let controls = g
        .query("{inspectionAdmin{processors catchUpPriority memoryTelemetry keyframes}}")
        .await?;
    assert_eq!(controls["inspectionAdmin"]["processors"], true);
    assert_eq!(controls["inspectionAdmin"]["catchUpPriority"], true);
    let app = g
        .query(r#"mutation {Sprint{createDocument(name:"Budget",slug:"budget"){id}}}"#)
        .await?;
    let id = &app["Sprint"]["createDocument"]["id"];
    let response=g.query(r#"{inspection {info{access{admin sql}} loadsModelsOnDemand
       queueState{isPaused totalPending totalExecuting pendingJobs{id missingModel}}
       attachmentInfo{present storeKind hasReplicator held bytesHeld}
       validateDocument(documentId:"budget"){documentId isConsistent keyframeIssues snapshotIssues streamOrderIssues}
       processors{processorId lastOrdinal phase clearable status}
       processorTiming{head headKnown processors {processorId total{ordinalsAdvanced live{pages opsDelivered}}}}
       storageHealth{healthy} catchUpStatus catchUpPriority{mode level settings{slots}}
       remotes{remoteName}
    }}"#).await?;
    let inspect = &response["inspection"];
    assert_eq!(inspect["info"]["access"], json!({"admin":true,"sql":false}));
    assert_eq!(inspect["validateDocument"]["documentId"], *id);
    assert_eq!(inspect["validateDocument"]["isConsistent"], true);
    assert_eq!(inspect["attachmentInfo"]["storeKind"], "filesystem");
    assert_eq!(inspect["storageHealth"]["healthy"], true);
    assert_eq!(inspect["processorTiming"]["headKnown"], true);
    assert_eq!(inspect["catchUpPriority"]["mode"], "dynamic");
    assert_eq!(inspect["processors"].as_array().unwrap().len(), 1);
    let processor = &inspect["processors"][0]["processorId"];
    assert!(
        g.send(
            "",
            r#"mutation{inspectionSetCatchUpPriority(mode:"dynamic",level:3)}"#,
            true
        )
        .await?["errors"]
            .is_array()
    );
    g.query(
        r#"mutation{inspectionSetCatchUpPriority(mode:"fixed",level:2)
       inspectionSetMemoryTelemetry(enabled:true,intervalMs:100,outputs:["memory","file"])}"#,
    )
    .await?;
    let q = r#"mutation{inspectionRerunProcessor(processorId:ID,clear:true,fromOrdinal:0)}"#
        .replace("ID", &processor.to_string());
    g.query(&q).await?;
    let mut final_state = Value::Null;
    for _ in 0..30 {
        let value = g
            .query(
                r#"{inspection {catchUpPriority{mode level settings{slots pageSize pauseMs giveWay}}
           processorTiming{head processors {lastOrdinal window{replay{opsDelivered}}}}
           memoryTelemetry{enabled outputs summary file samples}}}"#,
            )
            .await?;
        final_state = value["inspection"].clone();
        if final_state["memoryTelemetry"]["samples"]
            .as_array()
            .unwrap()
            .len()
            >= 2
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    }
    let t = &final_state["processorTiming"];
    assert_eq!(t["head"], t["processors"][0]["lastOrdinal"]);
    assert!(
        t["processors"][0]["window"]["replay"]["opsDelivered"]
            .as_f64()
            .unwrap()
            > 0.,
        "{t}"
    );
    assert_eq!(final_state["catchUpPriority"]["settings"]["pauseMs"], 20);
    let mem = &final_state["memoryTelemetry"];
    assert!(mem["samples"][0]["rss"].as_u64().unwrap() > 0);
    assert!(mem["summary"]["rssMbPerMin"].is_number());
    let log = std::fs::read_to_string(mem["file"].as_str().unwrap())?;
    assert!(!log.contains("Budget") && !log.contains(address));
    g.query("mutation{inspectionSetMemoryTelemetry(enabled:false)}")
        .await?;
    config.node.credentials()?.revoke(&claims)?;
    assert!(
        g.query("{inspection{queueState{totalPending}}}")
            .await
            .is_err()
    );
    sb.stop().await
}

#[tokio::test]
async fn online_maintenance_obeys_auth_cancellation_priority_and_retention() -> Result<()> {
    use ph_sdk::{Action, Propagation};
    use std::time::Duration;
    let temp = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.examples = true;
    config.server.port = 0;
    config.server.inspection_admin = true;
    config.node.data_dir = temp.path().into();
    config.node.keyframes = serde_json::from_value(json!({"default":{"interval":1}}))?;
    config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    let addr = "0x0000000000000000000000000000000000004321";
    config.authorization.admins = vec![addr.into()];
    let key = AppKey::generate();
    let claims = Claims {
        address: addr.into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    config.node.credentials()?.grant(&claims, None)?;
    let rt = ph_runtime::Runtime::open(config.node.clone()).await?;
    let live = rt
        .client
        .create_named(ph_examples::SPRINT, "Current")
        .await?
        .key();
    let gone = rt
        .client
        .create_named(ph_examples::SPRINT, "Old")
        .await?
        .key();
    for doc in [&live, &gone] {
        for i in 0..5 {
            rt.client
                .apply(
                    doc,
                    Action::new("SET_GOAL", json!({"goal":format!("Step {i}")})),
                )
                .await?;
        }
    }
    rt.client.delete(&gone, Propagation::Orphan).await?;
    let before = rt.reactor().keyframes(&live).await?;
    assert!(before.len() >= 4);
    let log = rt.store().feed(0, 512).await?;
    rt.close().await?;
    config.node.keyframes = serde_json::from_value(json!({"default":{"interval":1,"keep":1}}))?;
    let sb = Switchboard::start(config).await?;
    let g = Graph {
        url: sb.url(),
        bearer: key.bearer(addr, "eip155", 1, now(), 120, None)?,
    };
    let dry = "mutation{inspectionStartKeyframeCleanup(dryRun:true){id dryRun state}}";
    let run = "mutation{inspectionStartKeyframeCleanup(dryRun:false){id state}}";
    let reclaim = "mutation{inspectionReclaimKeyframeSpace{state message}}";
    let status = "{inspectionKeyframeCleanup{id dryRun state parked documentsTotal documentsSeen totals{rows bytes removableRows removedRows} types{documentType interval keep} reasons{reason rows} topStreams{scope branch reason removableBytes} error}}";
    async fn until(
        g: &Graph,
        query: &str,
        key: &str,
        test: impl Fn(&Value) -> bool,
    ) -> Result<Value> {
        for _ in 0..100 {
            let result = g.query(query).await?[key].clone();
            if test(&result) {
                return Ok(result);
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        anyhow::bail!("maintenance deadline exceeded: {key}")
    }
    let topic = "inspectionKeyframeCleanup";
    assert!(g.send("/inspection-admin", dry, false).await?["errors"].is_array());
    assert_eq!(
        g.query("{inspectionAdmin{keyframes}}").await?["inspectionAdmin"]["keyframes"],
        true
    );
    g.query(r#"mutation{inspectionSetCatchUpPriority(mode:"fixed",level:0)}"#)
        .await?;
    assert_eq!(
        g.query(run).await?["inspectionStartKeyframeCleanup"]["state"],
        "running"
    );
    until(&g, status, topic, |r| r["parked"] == true).await?;
    assert!(g.query(reclaim).await.is_err());
    assert!(g.query(run).await.is_err());
    g.query("mutation{inspectionCancelKeyframeCleanup}").await?;
    until(&g, status, topic, |r| r["state"] == "cancelled").await?;
    g.query(r#"mutation{inspectionSetCatchUpPriority(mode:"fixed",level:5)}"#)
        .await?;
    g.query(dry).await?;
    let plan = until(&g, status, topic, |r| r["state"] == "done").await?;
    assert_eq!(plan["documentsSeen"], 2);
    assert_eq!(plan["totals"]["removedRows"], 0);
    assert!(plan["totals"]["removableRows"].as_f64().unwrap() > 4.);
    assert_eq!(plan["reasons"].as_array().unwrap().len(), 2);
    let r = sb.app.runtime.reactor();
    assert_eq!(r.keyframes(&live).await?.len(), before.len());
    g.query(run).await?;
    let done = until(&g, status, topic, |r| r["state"] == "done").await?;
    assert_eq!(
        done["totals"]["removedRows"],
        plan["totals"]["removableRows"]
    );
    assert!(r.keyframes(&gone).await?.is_empty());
    assert_eq!(
        r.keyframes(&live)
            .await?
            .iter()
            .filter(|e| e.scope == "global")
            .count(),
        1
    );
    // A reader that is still active makes the answer "busy", and the operator
    // tries again.
    let mut compact = Value::Null;
    for _ in 0..10 {
        g.query(reclaim).await?;
        compact = until(
            &g,
            "{inspectionKeyframeReclaim{state durationMs tableBytesBefore tableBytesAfter message}}",
            "inspectionKeyframeReclaim",
            |r| r["state"] != "running",
        )
        .await?;
        if compact["state"] != "busy" {
            break;
        }
    }
    assert_eq!(compact["state"], "done", "{compact}");
    assert_eq!(r.store().feed(0, 512).await?, log);
    assert_eq!(r.verify_projections().await?, 2);
    sb.stop().await
}

/// What Reactor Monitor reads from a server that it does not host.
#[tokio::test]
async fn both_kinds_of_drives_are_listed_and_an_unknown_remote_is_not_found() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.examples = true;
    config.node.document_drive = true;
    config.node.data_dir = temp.path().into();
    config.server.port = 0;
    config.server.inspection_admin = true;
    config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    let address = "0x0000000000000000000000000000000000001234";
    config.authorization.admins = vec![address.into()];
    let key = AppKey::generate();
    let claims = Claims {
        address: address.into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    let bearer = key.bearer(address, "eip155", 1, now(), 3600, None)?;
    config.node.credentials()?.grant(&claims, None)?;
    let sb = Switchboard::start(config).await?;
    let g = Graph {
        url: sb.url(),
        bearer,
    };
    let client = &sb.app.runtime.client;
    let new = client
        .create_named("powerhouse/reactor-drive", "New")
        .await?;
    let kind = "powerhouse/document-drive";
    let mut draft = client.new_document(kind, None, Default::default())?;
    draft["state"]["global"]["nodes"] =
        json!([{"id":"folder","name":"Archive","kind":"folder","parentFolder":null}]);
    let old = client
        .create_document(&draft)
        .await?
        .document()
        .await?
        .key();
    let listed = g
        .query("{inspection{drives{results{driveId documentType nodeCount folderCount unreadableNodeCount}}}}")
        .await?;
    let mut found = listed["inspection"]["drives"]["results"]
        .as_array()
        .unwrap()
        .clone();
    found.sort_by_key(|row| row["documentType"] == kind);
    assert_eq!(
        json!(found),
        json!([
            {"driveId":new.header.id,"documentType":"powerhouse/reactor-drive",
             "nodeCount":0,"folderCount":0,"unreadableNodeCount":0},
            {"driveId":old.document_id,"documentType":kind,
             "nodeCount":1,"folderCount":1,"unreadableNodeCount":0},
        ])
    );
    let unknown = r#"{inspection{remote(remoteName:"nobody"){remoteName}}}"#;
    let answer = g.send("", unknown, true).await?;
    assert_eq!(
        answer["errors"][0]["extensions"]["code"], "NOT_FOUND",
        "{answer}"
    );
    assert_eq!(answer["errors"][0]["message"], "Remote not found: nobody");

    // A router reads the same facts before it selects a server.
    let token = g.bearer.clone();
    let server = ph_router::Graphql::new(&format!("{}/graphql", g.url))?;
    let backend = ph_router::Backend::new("one", server.authenticated(move || Ok(token.clone())));
    backend.refresh_facts().await?;
    let facts = backend.current_facts();
    assert!(facts.known && facts.durable_storage && !facts.workflows);
    assert!(facts.document_types.unwrap().contains(kind));
    sb.stop().await
}

#[tokio::test]
async fn an_administrator_checks_compacts_and_rebuilds_a_running_server() -> Result<()> {
    use std::time::Duration;
    let temp = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.examples = true;
    config.node.data_dir = temp.path().into();
    config.server.port = 0;
    config.server.inspection_admin = true;
    config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    let admin = "0x0000000000000000000000000000000000005678";
    config.authorization.admins = vec![admin.into()];
    let (key, other) = (AppKey::generate(), AppKey::generate());
    let stranger = "0x0000000000000000000000000000000000008765";
    for (key, address) in [(&key, admin), (&other, stranger)] {
        let claims = Claims {
            address: address.into(),
            app_key: key.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        };
        config.node.credentials()?.grant(&claims, None)?;
    }
    let server = Switchboard::start(config).await?;
    let graph = |key: &AppKey, address: &str| -> Result<Graph> {
        Ok(Graph {
            url: server.url(),
            bearer: key.bearer(address, "eip155", 1, now(), 120, None)?,
        })
    };
    let (admin, stranger) = (graph(&key, admin)?, graph(&other, stranger)?);
    let client = &server.app.runtime.client;
    for i in 0..12 {
        client
            .create_named(ph_examples::SPRINT, &format!("Sprint {i}"))
            .await?;
    }

    for (kind, field, expected) in [
        ("check", "check", json!(12)),
        ("compact", "receipts", json!(0)),
        ("rebuild", "rebuilt", json!(12)),
        // This server has no vault, and only one signing key.
        ("vault-rotation", "error", json!("no encrypted values")),
        ("key-rotation", "error", json!("PH_RENOWN_NEXT_PRIVATE_KEY")),
    ] {
        let start = format!("mutation {{ startMaintenance(kind: \"{kind}\") {{ id }} }}");
        for call in [
            &*start,
            "mutation { cancelMaintenance { id } }",
            "{ maintenance { id } }",
        ] {
            let answer = stranger.send("/inspection-admin", call, true).await?;
            assert_eq!(answer["errors"][0]["extensions"]["code"], "FORBIDDEN");
            let answer = stranger.send("/inspection-admin", call, false).await?;
            assert!(answer["errors"].is_array(), "{answer}");
        }
        let id = admin.query(&start).await?["startMaintenance"]["id"].clone();
        let mut run = Value::Null;
        for _ in 0..1000 {
            let all = "{ maintenance { id kind state documents report error } }";
            run = admin.query(all).await?["maintenance"].take();
            if run["state"] != "running" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        assert_eq!(run["id"], id);
        if let "error" = field {
            assert_eq!(run["state"], "failed");
            let error = run["error"].as_str().context("no error")?;
            assert!(error.contains(expected.as_str().unwrap()), "{error}");
            continue;
        }
        assert_eq!(run["state"], "done", "{run}");
        let mut found = &run["report"][field];
        if kind == "check" {
            assert_eq!(found["problems"], json!([]));
            found = &found["documents"];
        }
        assert_eq!(*found, expected, "{run}");
    }
    server.stop().await
}

const DENIED: &str = "Forbidden: insufficient permissions to read this document";

fn check(document: &str) -> String {
    format!(
        r#"{{inspection{{validateDocument(documentId:"{document}")
           {{documentId isConsistent keyframeIssues}}}}}}"#
    )
}
fn account(config: &Config, address: &str) -> Result<String> {
    let key = AppKey::generate();
    let claims = Claims {
        address: address.into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    config.node.credentials()?.grant(&claims, None)?;
    Ok(key.bearer(address, "eip155", 1, now(), 120, None)?)
}

#[tokio::test]
async fn a_reader_checks_a_document_and_nobody_else_does() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.examples = true;
    config.node.data_dir = temp.path().into();
    config.server.port = 0;
    config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    config.authorization.protected_by_default = true;
    let admin = "0x000000000000000000000000000000000000a001";
    let reader = "0x000000000000000000000000000000000000b002";
    config.authorization.admins = vec![admin.into()];
    let (admin, bearer) = (account(&config, admin)?, account(&config, reader)?);
    let server = Switchboard::start(config).await?;
    let graph = |bearer| Graph {
        url: server.url(),
        bearer,
    };
    let (admin, other) = (graph(admin), graph(bearer));
    let made = r#"mutation{Sprint{createDocument(name:"Plan"){id}}}"#;
    let made = admin.query(made).await?;
    let id = made["Sprint"]["createDocument"]["id"]
        .as_str()
        .context("no document")?;

    for document in [id, "missing"] {
        let refused = other.send("", &check(document), true).await?;
        let error = &refused["errors"][0];
        assert_eq!(error["extensions"]["code"], "FORBIDDEN", "{refused}");
        assert_eq!(error["message"], DENIED);
    }
    let grant = format!(
        r#"mutation{{grantDocumentPermission(documentId:"{id}",userAddress:"{reader}",permission:READ){{permission}}}}"#
    );
    admin.query(&grant).await?;
    let found = other.query(&check(id)).await?;
    let found = &found["inspection"]["validateDocument"];
    let sound = json!({"documentId":id,"isConsistent":true,"keyframeIssues":[]});
    assert_eq!(*found, sound);
    // Everything about the server itself stays with the administrators.
    let queue = "{inspection{queueState{totalPending}}}";
    let refused = other.send("", queue, true).await?;
    assert_eq!(refused["errors"][0]["extensions"]["code"], "FORBIDDEN");
    server.stop().await
}

#[tokio::test]
async fn a_listed_administrator_reads_the_state_of_an_open_server() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.examples = true;
    config.node.data_dir = temp.path().into();
    config.server.port = 0;
    config.server.inspection_calls_per_minute = 1;
    let admin = "0x000000000000000000000000000000000000a001";
    config.authorization.admins = vec![admin.into()];
    let bearer = account(&config, admin)?;
    let server = Switchboard::start(config).await?;
    let graph = Graph {
        url: server.url(),
        bearer,
    };
    let queue = "{inspection{queueState{totalPending} info{access{admin}}}}";
    let state = graph.query(queue).await?;
    assert_eq!(state["inspection"]["queueState"]["totalPending"], 0);
    assert_eq!(state["inspection"]["info"]["access"]["admin"], true);
    let refused = graph.send("", queue, false).await?;
    assert_eq!(refused["errors"][0]["extensions"]["code"], "FORBIDDEN");

    let client = &server.app.runtime.client;
    let plan = client.create_named(ph_examples::SPRINT, "Plan").await?;
    let query = check(&plan.header.id);
    // Only an administrator has no limit.
    for _ in 0..3 {
        graph.query(&query).await?;
    }
    let first = graph.send("", &query, false).await?;
    assert!(first["errors"].is_null(), "{first}");
    let second = graph.send("", &query, false).await?;
    let error = &second["errors"][0]["extensions"];
    assert_eq!(error["code"], "TOO_MANY_REQUESTS", "{second}");
    assert!(error["retryAfterMs"].as_u64() > Some(0), "{second}");
    server.stop().await
}
