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
async fn a_draft_step_reads_the_documents_of_earlier_tests_again() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (admin, me) = (s.acts(&w.admin)?, &w.editor);
    let goal = |goal: &str| vec![Edit::new("SET_GOAL", json!({"goal":goal}))];
    let sprint = s.create(&w.admin, "lab/sprint", "Sprint").await?;
    let id = &sprint.document_id;
    s.edit(&w.admin, &sprint, goal("before")).await?;
    admin.grant(id, EDITOR, PermissionLevel::Read).await?;
    let connection = local(&s, me).await?;
    let mut get = step("get", PIECE, "get", json!({"id":id}));
    get["reactorConnectionId"] = json!(connection.document_id);
    let says = json!({"value":"{{steps.get.output.state.global.goal}}"});
    let key = s.create(me, WORKFLOW, "Chain").await?;
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    edits.extend(add(get));
    edits.extend(add(step("say", CORE, "assert", says)));
    s.edit(me, &key, edits).await?;

    let test = s.test_step(me, &key, "get").await?;
    let reference = &test["output"]["$documentRef"];
    assert_eq!(reference["documentId"], *id, "{test}");
    // The picker shows the fields of the model, and none of the data.
    let tree = s.tree(me, &key, "get").await?;
    assert_eq!(tree["nodes"][0]["name"], "header", "{tree}");
    let global = &tree["nodes"][1]["children"][0];
    assert_eq!(global["children"][1]["name"], "goal", "{tree}");
    assert_eq!(tree["sample"]["header"]["id"], *id);
    assert!(tree["sample"]["state"]["global"]["goal"].is_string());
    assert!(!tree.to_string().contains("before"), "{tree}");

    s.edit(&w.admin, &sprint, goal("after")).await?;
    let said = s.test_step(me, &key, "say").await?;
    assert_eq!(said["output"]["value"], "after", "{said}");

    // A state always has `auth`, which is a sensitive name.
    for (name, reads) in [("whole", "output"), ("state", "output.state")] {
        let says = json!({"value":format!("{{{{steps.get.{reads}}}}}")});
        s.edit(me, &key, add(step(name, CORE, "assert", says)).into())
            .await?;
        let said = s.test_step(me, &key, name).await?;
        assert_eq!(said["status"], "SUCCEEDED", "{said}");
    }
    let measures = json!({"text":"{{steps.get.output.state.auth}}"});
    let measures = step("measure", "piece-test", "measure", measures);
    s.edit(me, &key, add(measures).into()).await?;
    let auth = s.api.host.reactor.replay(&sprint).await?.document;
    let auth = auth.state["auth"].to_string();
    let measured = s.test_step(me, &key, "measure").await?;
    assert_eq!(measured["output"]["length"], auth.len(), "{measured}");

    // A payload can name a document that its author cannot read. The test of
    // somebody else reads it, and the author does not get that run.
    let hidden = s.create(&w.admin, "lab/sprint", "Hidden").await?;
    s.edit(&w.admin, &hidden, goal("only for some")).await?;
    let says = json!({"value":"{{trigger.payload.state.global.goal}}"});
    let edits = add(step("peek", CORE, "assert", says));
    s.edit(me, &key, edits.into()).await?;
    let named = json!({"$documentRef":{"documentId":hidden.document_id,
        "documentType":"lab/sprint","branch":"main","revision":{"global":1}}});
    // GraphQL has no such name in a text, so it comes as a variable.
    let test = "mutation($id:String!,$payload:Unknown){workflowRuntime{testTrigger(workflowId:$id,payload:$payload)}}";
    let test: ph_api::Request = serde_json::from_value(
        json!({"query":test,"variables":{"id":key.document_id,"payload":named}}),
    )?;
    let reply = s
        .api
        .execute("workflow-runtime", s.login(me)?, test)
        .await?;
    assert!(reply.errors.is_empty(), "{:?}", reply.errors);
    let peeked = s.test_step(&w.admin, &key, "peek").await?;
    assert_eq!(peeked["output"]["value"], "only for some", "{peeked}");
    let query = format!(
        "{{workflowRuntime{{run(id:{}){{triggerPayload steps{{input output}}}}}}}}",
        peeked["runId"]
    );
    let shown = s.call(&w.admin, &query).await?.to_string();
    assert!(shown.contains("only for some"), "{shown}");
    let shown = s.call(me, &query).await;
    let shown = shown.map_or_else(|error| error.to_string(), |run| run.to_string());
    assert!(!shown.contains("only for some"), "{shown}");

    s.acts(&w.admin)?.delete(vec![id.clone()], false).await?;
    let refused = s.test_step(me, &key, "say").await?;
    let error = refused["error"].as_str().unwrap_or_default();
    let reason =
        format!("The last test of \"get\" read document \"{id}\", which cannot be read now: ");
    assert!(error.starts_with(&reason), "{refused}");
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
    let routes = webhooks(s.engine.clone());
    let http = ph_api::serve_router(routes, "127.0.0.1:0".parse()?).await?;
    let url = format!(
        "http://{}{}",
        http.address,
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

    // The address is also there while an earlier version runs with another
    // trigger.
    let open = json!({"verification":{"scheme":"none"},"scheme":"none"});
    let edits = vec![
        trigger(CORE, "manual", json!({})),
        publish(),
        status("ENABLED"),
        trigger(CORE, "webhook", open),
    ];
    s.edit(me, &key, edits).await?;
    assert_eq!(s.ask(me, &field).await?, endpoint);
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
    let note = "Pinned 0.9.0 is not available; runs 1.0.0 from local";
    answer("old", "fallback", json!(note), one());
    let note = "piece-test@1.0.0 has no action \"gone\"";
    answer("name", "missing", json!(note), one());
    let note = "No source has the piece piece-unknown";
    answer("piece", "missing", json!(note), Value::Null);
    s.stop().await
}

/// A workflow names the version that its author had. The server has another.
#[tokio::test]
async fn a_workflow_runs_on_the_closest_installed_version() -> Result<()> {
    let mut w = World::new().await?;
    w.installed = "0.13.8";
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let key = s.create(me, WORKFLOW, "Versions").await?;
    let id = &key.document_id;
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    for (name, version) in [("same", "0.13.8"), ("patch", "0.13.7"), ("minor", "0.12.0")] {
        let mut step = step(name, "piece-test", "props", json!({"name":"x"}));
        step["pieceVersion"] = json!(version);
        edits.extend(add(step));
    }
    edits.extend([publish(), status("ENABLED")]);
    s.edit(me, &key, edits).await?;

    let ran = |version: &str| format!("Pinned {version} is not available; runs 0.13.8 from local");
    let field = format!(
        r#"blockResolutions(workflowId:"{id}"){{stepId pieceVersion resolvedVersion source match note}}"#
    );
    let rows = s.ask(me, &field).await?;
    let row = |step: &str, wanted: &str, found: &str, note: Value| {
        json!({"stepId":step,"pieceVersion":wanted,"resolvedVersion":"0.13.8",
            "source":"local","match":found,"note":note})
    };
    let expected = json!([
        row("same", "0.13.8", "exact", Value::Null),
        row("patch", "0.13.7", "compatible", json!(ran("0.13.7"))),
        row("minor", "0.12.0", "fallback", json!(ran("0.12.0"))),
    ]);
    let steps = rows.as_array().context("rows")?.iter();
    let steps: Vec<_> = steps.filter(|row| row["stepId"] != "start").collect();
    assert_eq!(json!(steps), expected);

    let run = s.fire(me, &key).await?;
    assert_eq!(run["status"], "SUCCEEDED", "{run}");
    let field = format!(
        r#"run(id:"{}"){{warnings warningNotes steps{{stepKey pieceVersion versionMatch versionNote}}}}"#,
        run["runId"].as_str().context("run")?
    );
    let mut run = s.ask(me, &field).await?;
    let steps = run["steps"].as_array_mut().context("steps")?;
    steps.sort_by_key(|step| step["stepKey"].to_string());
    let row = |step: &str, found: &str, note: Value| json!({"stepKey":step,"pieceVersion":"0.13.8","versionMatch":found,"versionNote":note});
    let expected = json!({
        "warnings":1,
        "warningNotes":["Step \"minor\" ran 0.13.8, a fallback for the version it pins"],
        "steps":[
            row("minor", "fallback", json!(ran("0.12.0"))),
            row("patch", "compatible", json!(ran("0.13.7"))),
            row("same", "exact", Value::Null),
        ],
    });
    assert_eq!(run, expected);

    // A trigger follows the same rules.
    let polls = s.create(me, WORKFLOW, "Polls").await?;
    let mut on = trigger("piece-test", "feed", json!({}));
    on.input["pieceVersion"] = json!("0.13.7");
    let mut edits = vec![on];
    edits.extend(add(step("say", CORE, "assert", json!({"value":"x"}))));
    edits.extend([publish(), status("ENABLED")]);
    s.edit(me, &polls, edits).await?;
    let field = "triggerStates{workflowId status pieceVersion versionMatch versionNote}";
    let state = until("the trigger is on", async || {
        let states = s.ask(me, field).await?;
        let mut states = states.as_array().context("states")?.iter();
        let own = states.find(|state| state["workflowId"] == polls.document_id);
        Ok(own.filter(|state| state["status"] == "ENABLED").cloned())
    })
    .await?;
    let expected = json!({"workflowId":polls.document_id,"status":"ENABLED",
        "pieceVersion":"0.13.8","versionMatch":"compatible","versionNote":ran("0.13.7")});
    assert_eq!(state, expected);
    s.stop().await
}

/// The trigger goes on where the former version of its piece stopped.
#[tokio::test]
async fn a_trigger_keeps_its_place_when_its_piece_changes() -> Result<()> {
    let mut w = World::new().await?;
    let counts = json!({"id":"counts","definition":{"trigger":{"id":"start",
        "pieceName":"piece-test","pieceVersion":"1.0.0","triggerName":"counts",
        "config":{"pollEverySeconds":1}},"steps":[],"edges":[]}});
    let counts: Workflow = serde_json::from_value(counts)?;
    let found = async |s: &Server, republished: bool| {
        until("a poll", async || {
            let runs = s.engine.list(None, 100).await?.into_iter();
            let mut runs = runs.map(|run| run.trigger);
            Ok(runs.find(|item| item["republished"] == republished))
        })
        .await
    };
    let s = w.serve(vec![counts.clone()], true).await?;
    assert_eq!(found(&s, false).await?["next"], 0);
    s.stop().await?;
    w.installed = "1.0.1";
    let s = w.serve(vec![counts], true).await?;
    let next = found(&s, true).await?["next"].as_u64().context("next")?;
    assert!(next > 0);
    s.stop().await
}

#[tokio::test]
async fn a_test_does_not_use_the_mark_of_a_secret_as_a_value() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let connection = s.account(me, "hunter2-secret").await?;
    let key = s.create(me, WORKFLOW, "Secret").await?;
    let mut login = step("login", "piece-test", "whoami", json!({}));
    login["connectionId"] = json!(connection.document_id);
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    edits.extend(add(login));
    let reads = json!({"value":"as {{steps.login.output.password}}"});
    edits.extend(add(step("use", CORE, "assert", reads)));
    let reads = json!({"value":"{{steps.login.output.user}}"});
    edits.extend(add(step("name", CORE, "assert", reads)));
    s.edit(me, &key, edits).await?;
    let login = s.test_step(me, &key, "login").await?;
    let shown = json!({"user":"me","password":"[redacted:password]"});
    assert_eq!(login["output"], shown, "{login}");
    let refused = s.test_step(me, &key, "use").await?;
    let reason =
        "\"use\" reads a value redacted from the last test of login at \"output.password\"";
    assert_eq!(
        (&refused["errorName"], &refused["error"]),
        (&json!("UnavailableValueError"), &json!(reason))
    );
    let name = s.test_step(me, &key, "name").await?;
    assert_eq!(name["output"]["value"], "me", "{name}");
    s.stop().await
}

#[tokio::test]
async fn a_draft_uses_its_secret_variable_and_does_not_show_it() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let key = s.create(me, WORKFLOW, "Variables").await?;
    let secret = "value-of-a-secret-variable";
    let create = format!(
        r#"mutation{{workflowRuntime{{createSecret(documentId:"{}",value:"{secret}"){{ref}}}}}}"#,
        key.document_id
    );
    let reference = s.call(me, &create).await?["createSecret"]["ref"].take();
    let variable = json!({"id":"v","key":"key","type":"SECRET","value":reference});
    let reads = json!({"text":"{{variables.key}}"});
    let mut edits = vec![
        Edit::new("SET_VARIABLE", variable),
        trigger("piece-test", "measured", reads.clone()),
    ];
    edits.extend(add(step("say", "piece-test", "measure", reads)));
    let text = json!({"text":"{{trigger.payload.text}}"});
    edits.extend(add(step("text", "piece-test", "measure", text)));
    let length = json!({"text":"{{trigger.payload.length}}"});
    edits.extend(add(step("length", "piece-test", "measure", length)));
    s.edit(me, &key, edits).await?;

    // The blocks measured the real value.
    let shown = json!({"length":secret.len(),"text":"[redacted:secret]"});
    let sample = s.test_trigger(me, &key, "").await?;
    assert_eq!(sample, json!([shown]));
    let said = s.test_step(me, &key, "say").await?;
    assert_eq!(said["output"], shown, "{said}");
    let text = s.test_step(me, &key, "text").await?;
    let reason =
        "The trigger payload is unavailable: the run journal holds it redacted at \"text\"";
    assert_eq!(text["error"], reason, "{text}");
    let length = s.test_step(me, &key, "length").await?;
    assert_eq!(length["output"]["text"], "26", "{length}");
    for block in ["start", "say"] {
        let tree = s.tree(me, &key, block).await?;
        assert_eq!(tree["source"], "test", "{tree}");
        assert!(!tree.to_string().contains(secret), "{tree}");
    }
    let stored = serde_json::to_string(&w.store.export().await?)?;
    assert!(!stored.contains(secret));
    s.stop().await
}

#[tokio::test]
async fn a_purge_deletes_the_tests_of_a_draft() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (admin, me) = (s.acts(&w.admin)?, &w.admin);
    let sprint = s.create(me, "lab/sprint", "Private").await?;
    let goal = Edit::new("SET_GOAL", json!({"goal":"only for some"}));
    s.edit(me, &sprint, vec![goal]).await?;
    let [key, _] = reads(&s, me, &sprint).await?;
    s.test_trigger(me, &key, r#",payload:{name:"Ada"}"#).await?;
    let read = s.test_step(me, &key, "get").await?;
    assert_eq!(read["output"]["goal"], "only for some", "{read}");
    let tests = async || {
        let runs = s.engine.list(None, 100).await?.into_iter();
        anyhow::Ok(runs.filter_map(|run| run.test_step).collect::<Vec<_>>())
    };
    let purge = async |document: &DocumentKey| {
        let id = &document.document_id;
        admin.delete(vec![id.clone()], false).await?;
        s.api.host.reactor.purge(id).await?;
        s.feed().await
    };
    assert_eq!(tests().await?.len(), 2);

    purge(&sprint).await?;
    assert_eq!(tests().await?, ["start"]);
    assert_ne!(s.tree(me, &key, "get").await?["source"], "test");
    assert_eq!(s.tree(me, &key, "start").await?["source"], "test");
    purge(&key).await?;
    assert!(tests().await?.is_empty());
    for namespace in ["runs", "steps", "run.documents", "run.values.v1"] {
        let namespace = format!("workflow.{namespace}");
        let left = w.store.scan(&namespace, "", None, 256).await?;
        assert!(left.is_empty(), "{namespace}");
    }
    s.stop().await
}

#[tokio::test]
async fn later_steps_can_pick_the_inputs_of_a_manual_trigger() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let key = s.create(me, WORKFLOW, "Form").await?;
    let inputs = json!({"inputs":[
        {"name":"title","type":"text","required":true,"description":"What it is about"},
        {"name":"count","type":"number"},
    ]});
    s.edit(me, &key, vec![trigger(CORE, "manual", inputs)])
        .await?;
    let tree = s.tree(me, &key, "start").await?;
    let nodes = json!([{"name":"title","type":"String!","description":"What it is about"},
        {"name":"count","type":"Float"}]);
    assert_eq!(
        (&tree["source"], &tree["nodes"]),
        (&json!("static"), &nodes)
    );
    let block = format!(
        r#"blockOutputTree(block:{{pieceName:"{CORE}",pieceVersion:"1.0.0",name:"manual",kind:"trigger"}},config:{{inputs:[{{name:"on",type:"toggle"}}]}})"#
    );
    let tree = s.ask(me, &block).await?;
    assert_eq!(tree["nodes"], json!([{"name":"on","type":"Boolean"}]));
    s.stop().await
}

/// The path of each node, as an expression names it.
fn paths(nodes: &Value, before: &str) -> Vec<String> {
    let nodes = nodes.as_array().into_iter().flatten();
    let all = nodes.flat_map(|node| {
        let path = format!("{before}{}", node["name"].as_str().unwrap_or_default());
        let inner = paths(&node["children"], &format!("{path}."));
        std::iter::once(path).chain(inner)
    });
    all.collect()
}

/// The paths are the ones of TypeScript for a model with this state.
#[tokio::test]
async fn later_steps_can_pick_what_the_reactor_blocks_give() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let tree = async |kind: &str, name: &str, config: &str| {
        s.ask(me, &format!(
            r#"blockOutputTree(block:{{pieceName:"{REACTOR}",pieceVersion:"9.0.0",name:"{name}",kind:"{kind}"}},config:{config})"#
        ))
        .await
    };
    let header = "header header.id header.documentType header.name header.slug \
        header.branch header.revision header.createdAtUtcIso header.lastModifiedAtUtcIso";
    let bare = format!("{header} state state.global");
    let full = format!(
        "{bare} state.global.name state.global.goal state.global.tasks \
         state.global.tasks.id state.global.tasks.title state.global.tasks.done"
    );
    let header = header.replace("header", "results.header");
    let found = format!("results {header} results.state nextCursor");
    let reference = "documentId documentType branch revision";
    let life = "documentId documentType name driveId parentId \
        operation operation.index operation.timestampUtcMs";
    let event = |input: &str| {
        format!(
            "documentId documentType branch scope action action.type action.input{input} \
             operation operation.index operation.timestampUtcMs"
        )
    };
    let (any, goal) = (event(""), event(" action.input.goal"));
    let (bare, full, found): (&str, &str, &str) = (&bare, &full, &found);
    let (any, goal): (&str, &str) = (&any, &goal);
    const SPRINT: &str = r#"{documentType:" lab/sprint "}"#;
    for (kind, name, config, source, expected) in [
        ("action", "document-get", SPRINT, "schema", full),
        ("action", "document-get", "{}", "static", bare),
        (
            "action",
            "document-get",
            r#"{documentType:"no/type"}"#,
            "static",
            bare,
        ),
        (
            "action",
            "document-get",
            r#"{documentType:"{{trigger.type}}"}"#,
            "static",
            bare,
        ),
        ("action", "document-create", SPRINT, "static", reference),
        ("action", "document-dispatch", SPRINT, "static", reference),
        ("action", "document-find", SPRINT, "static", found),
        (
            "action",
            "document-types",
            "{}",
            "static",
            "count types types.documentType types.name",
        ),
        (
            "action",
            "document-schema",
            SPRINT,
            "static",
            "documentType name stateSchema actions actions.type actions.module actions.inputSchema",
        ),
        ("trigger", "document-created", SPRINT, "static", life),
        ("trigger", "document-deleted", SPRINT, "static", life),
        (
            "trigger",
            "document-event",
            r#"{documentType:"lab/sprint",actionType:"SET_GOAL"}"#,
            "schema",
            goal,
        ),
        (
            "trigger",
            "document-event",
            r#"{documentType:"lab/sprint",actionType:"NO"}"#,
            "static",
            any,
        ),
        ("trigger", "document-event", SPRINT, "static", any),
    ] {
        let tree = tree(kind, name, config).await?;
        assert_eq!(tree["source"], source, "{name} {config}");
        assert_eq!(
            paths(&tree["nodes"], "").join(" "),
            expected,
            "{name} {config}"
        );
    }

    // A step of a draft has its own settings, also before its first test.
    let key = s.create(me, WORKFLOW, "Reads").await?;
    let config = json!({"id":"{{trigger.payload.id}}","documentType":"lab/sprint"});
    let step = step("get", REACTOR, "document-get", config);
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    edits.extend(add(step));
    s.edit(me, &key, edits).await?;
    let tree = s.tree(me, &key, "get").await?;
    assert_eq!(tree["source"], "schema", "{tree}");
    assert_eq!(paths(&tree["nodes"], "").join(" "), full);
    s.stop().await
}

/// The steps behind such an edge never run, and the run still succeeds.
#[tokio::test]
async fn a_run_names_the_edges_that_it_can_never_take() -> Result<()> {
    const PACKAGE: &str = "@test/late";
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    // A piece that leaves the server later.
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let options = NodeOptions {
        project_root: root.join("../..").canonicalize()?,
        ..Default::default()
    };
    let path = root.join("tests/fixtures/piece.mjs");
    let package = json!({"name":"piece-late","version":"1.0.0"});
    let entry = PackageEntry::trusted(path.to_str().context("path")?, "piece", "piece", package);
    let access = Access::new(Default::default(), || Ok(String::new()));
    let late = Piece::open(entry, options, access, &Limits::default()).await?;
    s.engine.replace_pieces(PACKAGE, vec![late])?;

    let says = |key: &str| step(key, CORE, "assert", json!({"value":"x"}));
    let work = |key: &str, piece: &str| step(key, piece, "props", json!({"name":"x"}));
    let branch = |left: &str| json!({"name":"","operator":"EXISTS","left":left});
    let branches = json!({"branches":[branch(""), branch("x")]});
    let create = async |name: &str, steps: Vec<Value>, edges: &[[&str; 3]]| {
        let key = s.create(me, WORKFLOW, name).await?;
        let mut edits = vec![trigger(CORE, "manual", json!({}))];
        edits.extend(steps.into_iter().map(|step| Edit::new("ADD_STEP", step)));
        edits.extend(edges.iter().map(|[from, port, to]| {
            let id = format!("{from}-{port}-{to}");
            Edit::new("ADD_EDGE", json!({"id":id,"from":from,"to":to,"port":port}))
        }));
        edits.extend([publish(), status("ENABLED")]);
        s.edit(me, &key, edits).await?;
        let run = s.fire(me, &key).await?;
        ensure!(run["status"] == "SUCCEEDED", "{run}");
        let id = run["runId"].as_str().context("run")?.to_owned();
        anyhow::Ok((key.document_id, id))
    };
    let warnings = async |id: &str| {
        let field = format!(r#"run(id:"{id}"){{warnings warningNotes}}"#);
        s.ask(me, &field).await
    };

    let steps = vec![
        work("one", "piece-test"),
        says("two"),
        step("choose", CORE, "router", branches),
        says("second"),
        says("third"),
        step("list", CORE, "loop", json!({"items":[1, 2]})),
        says("row"),
    ];
    let edges = [
        ["start", "next", "one"],
        ["one", "success", "two"],
        ["start", "next", "choose"],
        ["choose", "branch_2", "second"],
        ["choose", "branch_3", "third"],
        ["start", "next", "list"],
        ["list", "each", "row"],
    ];
    let (flow, run) = create("Ports", steps, &edges).await?;
    let expected = json!({"warnings":2,"warningNotes":[
        "Edge from \"one\" to \"two\" leaves on port \"success\", which piece-test@1.0.0 action \"props\" never takes",
        "Edge from \"choose\" to \"third\" leaves on port \"branch_3\", which @powerhousedao/piece-core@1.0.0 action \"router\" never takes",
    ]});
    assert_eq!(warnings(&run).await?, expected);
    let field = format!(r#"runs(workflowId:"{flow}"){{warnings warningNotes}}"#);
    assert_eq!(s.ask(me, &field).await?, json!([expected]));

    let steps = vec![work("one", "piece-late"), says("two")];
    let edges = [["start", "next", "one"], ["one", "success", "two"]];
    let (_, run) = create("Late", steps, &edges).await?;
    assert_eq!(warnings(&run).await?["warnings"], 1);
    // Nobody knows the ports of a piece that is not installed.
    s.engine.replace_pieces(PACKAGE, vec![])?;
    let none = json!({"warnings":0,"warningNotes":[]});
    assert_eq!(warnings(&run).await?, none);
    s.stop().await
}
