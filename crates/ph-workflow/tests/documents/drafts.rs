//! The tests of a draft that an editor starts.
use super::*;

impl Server {
    pub(super) async fn test_step(
        &self,
        person: &Person,
        key: &DocumentKey,
        step: &str,
    ) -> Result<Value> {
        let query = format!(
            r#"mutation{{workflowRuntime{{testStep(workflowId:"{}",stepId:"{step}"){{runId status output error errorName durationMs}}}}}}"#,
            key.document_id
        );
        Ok(self.call(person, &query).await?["testStep"].take())
    }
    async fn test_trigger(&self, person: &Person, key: &DocumentKey, more: &str) -> Result<Value> {
        let query = format!(
            r#"mutation{{workflowRuntime{{testTrigger(workflowId:"{}"{more})}}}}"#,
            key.document_id
        );
        Ok(self.call(person, &query).await?["testTrigger"].take())
    }
    pub(super) async fn ask(&self, person: &Person, field: &str) -> Result<Value> {
        let query = format!("{{workflowRuntime{{answer:{field}}}}}");
        Ok(self.call(person, &query).await?["answer"].take())
    }
    async fn tree(&self, person: &Person, key: &DocumentKey, step: &str) -> Result<Value> {
        let id = &key.document_id;
        let field = format!(r#"stepOutputTree(workflowId:"{id}",stepId:"{step}")"#);
        self.ask(person, &field).await
    }
    pub(super) async fn state(&self, key: &DocumentKey) -> Result<Value> {
        let mut projection = self.api.host.reactor.replay(key).await?;
        Ok(projection.document.state["global"].take())
    }
}
/// The request must fail for this reason.
pub(super) fn says_why(answer: Result<Value>, reason: &str) -> Result<()> {
    match answer {
        Ok(answer) => anyhow::bail!("this was accepted: {answer}"),
        Err(error) => ensure!(error.to_string().contains(reason), "{error}"),
    }
    Ok(())
}

#[tokio::test]
async fn a_draft_step_has_the_access_of_the_caller() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (admin, me) = (s.acts(&w.admin)?, &w.editor);
    let secret = s.create(&w.admin, "lab/sprint", "Private").await?;
    let goal = Edit::new("SET_GOAL", json!({"goal":"only for some"}));
    s.edit(&w.admin, &secret, vec![goal]).await?;
    // An administrator published it, which gives nothing to a test.
    let [key, connection] = reads(&s, &w.admin, &secret).await?;
    let id = &key.document_id;
    admin.grant(id, READER, PermissionLevel::Read).await?;
    admin.grant(id, EDITOR, PermissionLevel::Write).await?;
    says_why(s.test_step(&w.reader, &key, "get").await, "Forbidden")?;
    let reason = format!(
        "{EDITOR} cannot read reactor connection \"{}\"",
        connection.document_id
    );
    says_why(s.test_step(me, &key, "get").await, &reason)?;
    let level = PermissionLevel::Read;
    admin.grant(&connection.document_id, EDITOR, level).await?;
    let blind = s.test_step(me, &key, "get").await?;
    assert_eq!(blind["status"], "FAILED", "{blind}");
    assert!(!blind.to_string().contains("only for some"), "{blind}");

    admin.grant(&secret.document_id, EDITOR, level).await?;
    let seen = s.test_step(me, &key, "get").await?;
    assert_eq!(
        (&seen["status"], &seen["output"]["goal"]),
        (&json!("SUCCEEDED"), &json!("only for some"))
    );
    let last = s.state(&key).await?["steps"][0]["lastTest"].take();
    assert_eq!(last["runId"], seen["runId"]);
    let tree = s.tree(me, &key, "get").await?;
    assert_eq!(tree["source"], "test", "{tree}");
    assert_eq!(tree["runId"], last["runId"]);
    assert_eq!(tree["testedAt"], last["testedAt"]);
    assert_eq!(tree["nodes"][0]["name"], "goal");
    // The output is data of a document that this person cannot read.
    let hidden = s.tree(&w.reader, &key, "get").await?;
    assert_eq!(hidden["source"], "none", "{hidden}");
    // A test of the draft is no publication.
    assert_eq!(
        s.fire(me, &key).await?["steps"][0]["output"]["goal"],
        "only for some"
    );
    s.stop().await
}

#[tokio::test]
async fn a_draft_step_gets_the_last_tests_of_what_it_reads() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let key = s.create(me, WORKFLOW, "Chain").await?;
    let mut edits = draft();
    let config = json!({"value":"{{trigger.payload.name}}: {{steps.say.output.value}}"});
    edits.push(Edit::new("ADD_STEP", step("next", CORE, "assert", config)));
    let edge = json!({"id":"then","from":"say","to":"next","port":"next"});
    edits.push(Edit::new("ADD_EDGE", edge));
    // A running workflow must not hold up its editor.
    edits.push(Edit::new("SET_POLICY", json!({"concurrency":"SINGLETON"})));
    edits.extend([publish(), status("ENABLED"), says("draft")]);
    s.edit(me, &key, edits).await?;

    let first = s.test_step(me, &key, "next").await?;
    assert_eq!(first["error"], "Test the trigger first");
    assert_eq!(first["runId"], Value::Null);
    let sample = s.test_trigger(me, &key, r#",payload:{name:"Ada"}"#).await?;
    assert_eq!(sample, json!({"name":"Ada"}));
    let second = s.test_step(me, &key, "next").await?;
    assert_eq!(second["error"], "Test \"say\" first");
    assert_eq!(
        s.test_step(me, &key, "say").await?["output"]["value"],
        "draft"
    );
    let third = s.test_step(me, &key, "next").await?;
    assert_eq!(third["output"]["value"], "Ada: draft", "{third}");
    assert_eq!(output(&s.fire(me, &key).await?), "first");

    // Another block has not been tested yet.
    let other = json!({"id":"say","pieceName":CORE,"pieceVersion":"1.0.0","actionName":"branch"});
    s.edit(me, &key, vec![Edit::new("UPDATE_STEP", other)])
        .await?;
    let stale = s.test_step(me, &key, "next").await?["error"].take();
    assert_eq!(stale, "Test \"say\" first: it changed since its last test");
    let skipped = json!({"id":"say","skip":true});
    s.edit(me, &key, vec![Edit::new("UPDATE_STEP", skipped)])
        .await?;
    let skipped = s.test_step(me, &key, "next").await?;
    // As in a run, it gave nothing to the next one.
    assert_eq!(
        skipped["errorName"], "UnresolvedReferenceError",
        "{skipped}"
    );
    says_why(
        s.test_step(me, &key, "gone").await,
        "Step \"gone\" not found",
    )?;

    // Nobody can answer the question of a test.
    let ask = Edit::new("ADD_STEP", step("ask", CORE, "approval", json!({})));
    s.edit(me, &key, vec![ask]).await?;
    let ask = s.test_step(me, &key, "ask").await?;
    assert_eq!(
        (&ask["status"], &ask["errorName"]),
        (&json!("FAILED"), &json!("RunCannotPauseError")),
        "{ask}"
    );
    s.stop().await
}

#[tokio::test]
async fn a_document_that_names_another_run_shows_nothing_of_it() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let private = s.create(&w.admin, WORKFLOW, "Private").await?;
    s.edit(&w.admin, &private, draft()).await?;
    let run = s.test_step(&w.admin, &private, "say").await?;
    assert_eq!(run["output"]["value"], "first", "{run}");
    let key = s.create(me, WORKFLOW, "Curious").await?;
    let mut edits = draft();
    let input = json!({"id":"say","runId":run["runId"],"testedAt":"2026-01-01T00:00:00.000Z"});
    edits.push(Edit::new("SET_LAST_TEST", input));
    s.edit(me, &key, edits).await?;
    assert_ne!(s.tree(me, &key, "say").await?["source"], "test");
    s.stop().await
}

#[tokio::test]
async fn a_draft_trigger_is_tested_as_the_caller() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (admin, me) = (s.acts(&w.admin)?, &w.editor);
    let secret = s.create(&w.admin, "lab/sprint", "Private").await?;
    let goal = Edit::new("SET_GOAL", json!({"goal":"only for some"}));
    s.edit(&w.admin, &secret, vec![goal]).await?;
    let connection = local(&s, me).await?;
    let config = json!({"documentId":secret.document_id});
    let mut on = trigger(REACTOR, "document-event", config);
    on.input["reactorConnectionId"] = json!(connection.document_id);
    let key = s.create(me, WORKFLOW, "Follows").await?;
    s.edit(me, &key, vec![on]).await?;
    let error = s
        .test_trigger(me, &key, "")
        .await
        .err()
        .context("refused")?;
    assert!(!error.to_string().contains("only for some"), "{error}");
    let failed = s.state(&key).await?["trigger"]["lastTest"].take();
    assert!(failed["runId"].is_string(), "{failed}");

    let level = PermissionLevel::Read;
    admin.grant(&secret.document_id, EDITOR, level).await?;
    let sample = s.test_trigger(me, &key, "").await?;
    assert_eq!(sample[0]["goal"], "only for some", "{sample}");
    let tree = s.tree(me, &key, "start").await?;
    assert_eq!(tree["sample"]["goal"], "only for some", "{tree}");
    admin.grant(&key.document_id, READER, level).await?;
    let hidden = s.tree(&w.reader, &key, "start").await?;
    assert_ne!(hidden["source"], "test", "{hidden}");
    assert_eq!(s.ask(&w.reader, "runs{id}").await?, json!([]));

    // Nothing of the erased document stays.
    let gone = vec![secret.document_id.clone()];
    admin.delete(gone, false).await?;
    s.api.host.reactor.purge(&secret.document_id).await?;
    s.feed().await?;
    assert_ne!(s.tree(me, &key, "start").await?["source"], "test");
    s.stop().await
}

#[tokio::test]
async fn a_draft_webhook_receives_a_delivery_only_for_its_test() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let key = s.create(me, WORKFLOW, "Hook").await?;
    let open = json!({"verification":{"scheme":"none"},"scheme":"none","responseStatus":207});
    s.edit(me, &key, vec![trigger(CORE, "webhook", open)])
        .await?;
    let id = &key.document_id;
    let field = format!(r#"webhookEndpoint(workflowId:"{id}"){{url armed}}"#);
    let endpoint = s.ask(me, &field).await?;
    assert_eq!(endpoint["armed"], false, "{endpoint}");
    let port = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let http = ph_api::serve_router(webhooks(s.engine.clone()), port).await?;
    let url = format!(
        "http://{port}{}",
        endpoint["url"].as_str().context("address")?
    );
    let send = async || {
        let body = json!({"said":"hello"});
        let reply = reqwest::Client::new().post(&url).json(&body).send();
        anyhow::Ok(reply.await?.status().as_u16())
    };
    assert_eq!(send().await?, 404);
    let test = s.test_trigger(me, &key, "");
    let (sample, _) = tokio::try_join!(test, async {
        // The test listens a moment after the request.
        until(
            "the test",
            async || Ok((send().await? == 207).then_some(())),
        )
        .await
    })?;
    assert_eq!(sample["body"], json!({"said":"hello"}), "{sample}");
    assert_eq!(send().await?, 404);
    assert_eq!(
        s.ask(me, "runs{triggerKind}").await?.to_string(),
        r#"[{"triggerKind":"test"}]"#
    );

    let cancel = format!(r#"mutation{{workflowRuntime{{cancelTriggerTest(workflowId:"{id}")}}}}"#);
    let (stopped, _) = tokio::join!(
        s.test_trigger(me, &key, ""),
        until("the test", async || {
            Ok((s.call(me, &cancel).await?["cancelTriggerTest"] == true).then_some(()))
        })
    );
    says_why(stopped, "Trigger test cancelled")?;
    let late = s.test_trigger(me, &key, ",timeoutSeconds:1").await;
    says_why(late, "No webhook delivery arrived within 1s")?;
    http.stop().await?;
    s.stop().await
}

#[tokio::test]
async fn the_versions_of_a_draft_say_what_this_server_has() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let key = s.create(me, WORKFLOW, "Versions").await?;
    let mut old = step("old", "piece-test", "props", json!({}));
    old["pieceVersion"] = json!("0.9.0");
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    for step in [
        old,
        step("ok", "piece-test", "props", json!({})),
        step("name", "piece-test", "gone", json!({})),
        step("piece", "piece-unknown", "props", json!({})),
    ] {
        edits.push(Edit::new("ADD_STEP", step));
    }
    s.edit(me, &key, edits).await?;
    let field = format!(
        r#"blockResolutions(workflowId:"{}"){{stepId match note latestVersion}}"#,
        key.document_id
    );
    let rows = s.ask(me, &field).await?;
    let row = |id: &str| {
        let rows = rows.as_array().into_iter().flatten();
        let row = rows.clone().find(|row| row["stepId"] == id).cloned();
        row.unwrap_or_default()
    };
    assert_eq!(row("start")["match"], "installed", "{rows}");
    let answer = |id: &str, found: &str, note: Value, latest: Value| {
        let expected = json!({"stepId":id,"match":found,"note":note,"latestVersion":latest});
        assert_eq!(row(id), expected);
    };
    let one = || json!("1.0.0");
    answer("ok", "exact", Value::Null, one());
    let note = "Pinned 0.9.0 is not available; this server has 1.0.0";
    answer("old", "missing", json!(note), one());
    let note = "piece-test@1.0.0 has no action \"gone\"";
    answer("name", "missing", json!(note), one());
    let note = "No source has the piece piece-unknown";
    answer("piece", "missing", json!(note), Value::Null);
    s.stop().await
}
