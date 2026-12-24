//! Loops, and what the store and the API have of a run with many steps.
use anyhow::{Context, Result, ensure};
use ph_store::{Commit, Store};
use ph_store_sqlite::SqliteStore;
use ph_workflow::*;
use std::{sync::Arc, time::Instant};
#[allow(dead_code)]
mod support;
use support::{api, memory};

fn step(id: &str, action: &str, config: Value) -> Value {
    json!({"id":id,"key":id,"pieceName":CORE,"pieceVersion":"1","actionName":action,"config":config})
}
fn edge(from: &str, port: &str, to: &str) -> Value {
    json!({"id":format!("{from}-{port}-{to}"),"from":from,"to":to,"port":port})
}
fn flow(steps: Vec<Value>, edges: Vec<Value>) -> Workflow {
    serde_json::from_value(
        json!({"id":"flow","definition":{"steps":steps,"edges":edges,
        "trigger":{"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"manual"}}}),
    )
    .unwrap()
}
/// One step for each item of the payload, and one after the loop.
fn rows() -> Workflow {
    flow(
        vec![
            step("loop", "loop", json!({"items":"{{trigger.payload}}"})),
            step(
                "row",
                "assert",
                json!({"value":"{{steps.loop.output.item}}"}),
            ),
            step(
                "after",
                "assert",
                json!({"value":"{{steps.row.output.value}}"}),
            ),
        ],
        vec![
            edge("start", "next", "loop"),
            edge("loop", "each", "row"),
            edge("loop", "next", "after"),
        ],
    )
}
fn numbers(count: usize) -> Value {
    (1..=count).collect::<Vec<_>>().into()
}
async fn keys(store: &Arc<dyn Store>, namespace: &str) -> Result<Vec<String>> {
    let rows = store.scan(namespace, "", None, 1000).await?;
    Ok(rows.into_iter().map(|row| row.key).collect())
}
/// Go on with a run that waits, on a server that has just started.
async fn answer(store: &Arc<dyn Store>, flow: &Workflow, run: &Run, n: usize) -> Result<Run> {
    let engine = Builder::new(store.clone())
        .workflow(flow.clone())?
        .build()?;
    let wait = &run.waiting.as_ref().context("no wait")?.waitpoint_id;
    let answer =
        json!({"approved":n.is_multiple_of(2),"reason":format!("reason {n}"),"decidedBy":"0xada"});
    engine.resume(&run.id, wait, answer).await?;
    engine.drive(&run.id).await
}
/// What the workflow of `fixtures/earlier-runs.json` does with
/// `[["a","b"],["c","d"]]`, if a person approves every other item. An earlier
/// version finished the first `old` items.
fn check_nested(run: &Run, old: usize) -> Result<()> {
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    let output = &run.step("outer").context("outer")?.output;
    assert_eq!(output["count"], 2);
    assert!(output.get("iterationsTruncated").is_none());
    for (i, (first, second)) in [("a", "b"), ("c", "d")].into_iter().enumerate() {
        let outer = &output["iterations"][i];
        assert_eq!(outer["index"], i + 1);
        let steps = outer["steps"].as_object().context("steps")?;
        // The last inner item was refused, so "yes" has nothing.
        let names: Vec<_> = steps.keys().collect();
        assert_eq!(names, ["ask", "check", "inner", "no", "size"], "{outer}");
        assert_eq!(steps["size"], json!({"value":i + 1}));
        let reason = json!({"value":format!("reason {}", 2 * i + 1)});
        assert_eq!(steps["no"], reason);
        let inner = &steps["inner"];
        assert_eq!(inner["item"], second);
        assert_eq!(inner["iterations"][0]["steps"]["yes"]["value"], first);
        if i < old {
            // The output of the inner loop stays as it was stored.
            assert_eq!(inner["iterations"][0]["steps"]["no"], Value::Null);
            continue;
        }
        assert!(inner["iterations"][0]["steps"].get("no").is_none());
        assert_eq!(inner["iterations"][1]["steps"]["no"], reason);
        assert_eq!(inner["iterations"][1]["steps"].get("yes"), None);
    }
    let last = &run.step("last").context("last")?.output["value"];
    assert_eq!(last, &output["iterations"]);
    Ok(())
}
fn earlier() -> Result<(Value, Workflow)> {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/earlier-runs.json"))?;
    let flow = serde_json::from_value(fixture["flow"].clone())?;
    Ok((fixture, flow))
}

#[tokio::test]
async fn a_run_goes_on_with_a_loop_after_each_restart() -> Result<()> {
    let (_, flow) = earlier()?;
    let dir = tempfile::tempdir()?;
    let store: Arc<dyn Store> = Arc::new(SqliteStore::open(dir.path().join("db")).await?);
    let engine = Builder::new(store.clone())
        .workflow(flow.clone())?
        .build()?;
    let items = json!([["a", "b"], ["c", "d"]]);
    let mut run = engine.run("flow", "one", items).await?;
    for n in 0..4 {
        run = answer(&store, &flow, &run, n).await?;
        assert_eq!(run.waitpoints.len(), n + 1);
    }
    check_nested(&run, 0)?;
    let stored = engine.get(&run.id).await?;
    assert_eq!(json!(stored), json!(run));
    Ok(())
}

/// A store of the version that kept a run in one row, and its runs.
async fn earlier_store(fixture: &Value) -> Result<(Arc<dyn Store>, Value)> {
    let store = memory();
    let mut batch = Commit::default();
    let mut old = json!({});
    for row in fixture["rows"].as_array().context("rows")? {
        let text = |i: usize| row[i].as_str().unwrap_or_default();
        batch.put(text(0), text(1), row[2].clone());
        if text(0) == "workflow.runs" {
            old[text(1)] = row[2]["run"].clone();
        }
    }
    store.commit(batch).await?;
    Ok((store, old))
}

#[tokio::test]
async fn a_person_decides_an_approval_of_an_earlier_version() -> Result<()> {
    let (fixture, flow) = earlier()?;
    let (store, _) = earlier_store(&fixture).await?;
    let engine = Builder::new(store.clone()).workflow(flow)?.build()?;
    let id = fixture["waiting"].as_str().context("waiting")?;
    let run = engine.get(id).await?;
    let wait = &run.waiting.as_ref().context("no wait")?.waitpoint_id;
    let (api, admin) = api(&engine, &store).await?;
    let query = format!(
        r#"mutation{{workflowRuntime{{resolveWaitpoint(waitpointId:"{wait}",approved:true){{runId}}}}}}"#
    );
    let reply = api.execute("workflow-runtime", admin, &query).await?;
    ensure!(reply.errors.is_empty(), "{:?}", reply.errors);
    let data = reply.data.into_json()?;
    assert_eq!(data["workflowRuntime"]["resolveWaitpoint"]["runId"], id);
    assert_eq!(engine.drive(id).await?.waitpoints.len(), 3);
    Ok(())
}

#[tokio::test]
async fn a_run_of_an_earlier_version_stays_readable_and_goes_on() -> Result<()> {
    let (fixture, flow) = earlier()?;
    let (store, old) = earlier_store(&fixture).await?;
    let engine = Builder::new(store.clone())
        .workflow(flow.clone())?
        .build()?;
    let ended = fixture["ended"].as_str().context("ended")?;
    assert_eq!(json!(engine.get(ended).await?), old[ended]);
    assert_eq!(engine.list(None, 10).await?.len(), 2);

    let id = fixture["waiting"].as_str().context("waiting")?;
    let mut run = engine.get(id).await?;
    let before = run.steps.len();
    for n in 2..4 {
        run = answer(&store, &flow, &run, n).await?;
    }
    check_nested(&run, 1)?;
    // Nothing that was stored before is lost, and the steps have own rows now.
    assert_eq!(run.waitpoints.len(), 4);
    assert_eq!(json!(run.steps[1]), old[id]["steps"][1]);
    assert!(run.steps.len() > before);
    assert_eq!(keys(&store, "workflow.steps").await?.len(), run.steps.len());
    let row = store.get("workflow.runs", id).await?.value.context("row")?;
    assert!(row["run"].get("steps").is_none(), "{row}");
    assert_eq!(json!(engine.get(id).await?), json!(run));
    // The other run stays as it is.
    assert_eq!(json!(engine.get(ended).await?), old[ended]);
    Ok(())
}

#[tokio::test]
async fn the_row_of_a_run_does_not_grow_with_its_steps() -> Result<()> {
    let mut sizes = vec![];
    for count in [5, 200] {
        let store = memory();
        let mut flow = rows();
        // The payload has the same size in both runs.
        flow.definition.steps[0].config = json!({"items":numbers(count)});
        let engine = Builder::new(store.clone()).workflow(flow)?.build()?;
        let run = engine.run("flow", "one", Value::Null).await?;
        assert_eq!(run.status, Status::Succeeded);
        assert_eq!(run.steps.len(), count + 2);
        assert_eq!(keys(&store, "workflow.steps").await?.len(), count + 2);
        let mut size = 0;
        for namespace in ["workflow.runs", "workflow.progress"] {
            let row = store.get(namespace, &run.id).await?.value;
            size += row.context("row")?.to_string().len();
        }
        sizes.push(size);
    }
    assert!(sizes[1] < sizes[0] + 50, "{sizes:?}");
    Ok(())
}

#[tokio::test]
async fn a_run_leaves_the_store_with_all_its_rows() -> Result<()> {
    let store = memory();
    let engine = Builder::new(store.clone()).workflow(rows())?.build()?;
    let mut flow = rows();
    flow.id = "waits".into();
    flow.definition.steps[1].action_name = "approval".into();
    let waits = Builder::new(store.clone())
        .workflow(flow.clone())?
        .build()?;
    let run = engine.run("flow", "one", numbers(3)).await?;
    let mut other = waits.run("waits", "two", numbers(2)).await?;
    for n in [0, 2] {
        other = answer(&store, &flow, &other, n).await?;
    }
    assert!(other.status.terminal());
    assert_eq!(keys(&store, "workflow.waits").await?.len(), 2);
    // As after a crash between the removal of a run and of its steps.
    let mut batch = Commit::default();
    batch
        .delete("workflow.runs", &run.id)
        .delete("workflow.progress", &run.id)
        .put("workflow.removed", &run.id, json!(true));
    store.commit(batch).await?;
    assert_eq!(engine.expire(u64::MAX).await?, 1);
    for namespace in [
        "workflow.runs",
        "workflow.progress",
        "workflow.steps",
        "workflow.waits",
        "workflow.removed",
    ] {
        assert!(keys(&store, namespace).await?.is_empty(), "{namespace}");
    }
    Ok(())
}

/// A loop in a loop, with an "error" branch or without one.
fn nested(branch: bool) -> Workflow {
    let mut edges = vec![
        edge("start", "next", "outer"),
        edge("outer", "each", "inner"),
        edge("inner", "each", "row"),
        edge("row", "next", "end"),
        edge("outer", "next", "done"),
    ];
    if branch {
        edges.push(edge("outer", "error", "failed"));
    }
    flow(
        vec![
            step("outer", "loop", json!({"items":"{{trigger.payload}}"})),
            step("inner", "loop", json!({"items":[1, 2]})),
            step(
                "row",
                "assert",
                json!({"value":"{{steps.inner.output.item}}"}),
            ),
            step("end", "assert", json!({"value":"x"})),
            step("done", "assert", json!({"value":"x"})),
            step(
                "failed",
                "assert",
                json!({"value":"{{steps.outer.error}} {{steps.row.output.value || 'nothing'}}"}),
            ),
        ],
        edges,
    )
}

#[tokio::test]
async fn a_limit_of_the_run_is_an_error_of_the_loop() -> Result<()> {
    let steps = Limits {
        max_steps: 12,
        ..Limits::default()
    };
    let bytes = Limits {
        journal_bytes: 12_000,
        ..Limits::default()
    };
    for (limits, name) in [(steps, "maxSteps"), (bytes, "journalBytes")] {
        let start = |flow| -> Result<Engine> {
            let builder = Builder::new(memory()).limits(limits.clone());
            builder.workflow(flow)?.build()
        };
        let run = start(nested(true))?.run("flow", "one", numbers(50)).await?;
        assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
        // The limit of 12 records ends in an inner loop.
        let inner = ["inner"].into_iter().filter(|_| name == "maxSteps");
        for key in inner.chain(["outer"]) {
            let step = run.step(key).context("loop")?;
            assert_eq!(step.status, StepStatus::Failed);
            assert_eq!(step.error_name.as_deref(), Some("RunLimitExceeded"));
        }
        let error = run.step("outer").and_then(|step| step.error.clone());
        let error = error.context("error")?;
        assert!(error.contains(name) && error.contains(" of 50"), "{error}");
        assert!(error.contains("workflowLimits"), "{error}");
        let failed = &run.step("failed").context("failed")?.output["value"];
        assert_eq!(*failed, format!("{error} nothing"));
        let done = run.step("done").context("done")?;
        assert_eq!(done.status, StepStatus::Skipped);

        let run = start(nested(false))?
            .run("flow", "one", numbers(50))
            .await?;
        assert_eq!(run.status, Status::Failed);
        let error = run.steps[0].error.clone().context("error")?;
        assert!(error.contains(name), "{error}");
        let error = format!("Step \"outer\" failed: {error}");
        assert_eq!(run.error, Some(error));

        // A shorter loop fits.
        let run = start(nested(true))?.run("flow", "two", numbers(1)).await?;
        assert_eq!(run.status, Status::Succeeded);
        let outer = run.step("outer").context("outer")?;
        assert_eq!(outer.status, StepStatus::Succeeded);
    }
    Ok(())
}

/// Two items with two inner items each. The step `row` is different for each
/// test.
fn two_loops(row: Value) -> Workflow {
    let mut flow = nested(false);
    let row = serde_json::from_value(row).unwrap();
    let place = flow.definition.steps.iter_mut().find(|s| s.id == "row");
    *place.unwrap() = row;
    flow
}
#[tokio::test]
async fn a_stop_in_a_loop_ends_the_loops_with_success() -> Result<()> {
    for config in [json!({}), json!({"status":201,"body":{"enough":true}})] {
        let answers = config.get("status").is_some();
        let mut flow = two_loops(step("row", "stop", config));
        // The first inner item goes on, and the second one ends the run.
        let inner = "{{steps.inner.output.index}}";
        flow.definition.steps.push(serde_json::from_value(step(
            "last",
            "branch",
            json!({"left":inner,"operator":"NUMBER_IS_EQUAL_TO","right":"2"}),
        ))?);
        let edges = &mut flow.definition.edges;
        edges.retain(|e| e.to != "row");
        for edge in [edge("inner", "each", "last"), edge("last", "true", "row")] {
            edges.push(serde_json::from_value(edge)?);
        }
        let engine = Builder::new(memory()).workflow(flow)?.build()?;
        let run = engine.run("flow", "one", json!([7, 8])).await?;
        assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
        if answers {
            assert_eq!(run.response.as_ref().and_then(|r| r.status), Some(201));
        }
        for (key, item, count) in [("inner", 2, 2), ("outer", 8, 1)] {
            let step = run.step(key).context("loop")?;
            assert_eq!(step.status, StepStatus::Succeeded, "{key}");
            assert_eq!((&step.error, step.port.as_deref()), (&None, Some("next")));
            assert!(step.ended_at.is_some());
            // As in TypeScript, `item` and `index` are the last ones of the
            // list, and `iterations` has only what ran.
            let output = &step.output;
            assert_eq!(
                (&output["item"], &output["index"]),
                (&json!(item), &json!(2))
            );
            assert_eq!(output["iterations"].as_array().map(Vec::len), Some(count));
        }
        let outer = &run.step("outer").context("outer")?.output["iterations"][0];
        assert_eq!(outer["steps"]["inner"]["count"], 2);
        assert!(run.steps.iter().all(|step| !step.path.contains("outer[2]")));
        assert!(run.step("done").is_none());
        let mut ends = run.steps.iter().filter(|step| step.key == "end");
        assert!(ends.all(|step| step.status == StepStatus::Skipped));
        assert_eq!(json!(engine.get(&run.id).await?), json!(run));
        // A rerun takes the stop step as done, and ends in the same place.
        let again = engine.rerun(&run.id, "two").await?;
        let again = engine.drive(&again.id).await?;
        assert_eq!(again.status, Status::Succeeded, "{:?}", again.error);
        for key in ["inner", "outer"] {
            let (step, first) = (again.step(key), run.step(key));
            let output = |step: Option<&StepRecord>| step.map(|step| step.output.clone());
            assert_eq!(output(step), output(first));
            assert_eq!(step.map(|step| step.status), Some(StepStatus::Succeeded));
        }
    }
    Ok(())
}
#[tokio::test]
async fn the_error_of_a_loop_names_its_item() -> Result<()> {
    let config = json!({"value":"{{steps.inner.output.item}}","rejectValues":[2]});
    let mut row = step("row", "assert", config);
    row["retry"] = json!({"maxAttempts":2,"backoff":"FIXED","initialDelaySeconds":0});
    let engine = Builder::new(memory()).workflow(two_loops(row))?.build()?;
    let run = engine.run("flow", "one", json!([7, 8])).await?;
    assert_eq!(run.status, Status::Failed);
    let detail = run.step("row").and_then(|step| step.error.clone());
    let error = format!(
        "Step \"row\" failed after 2 attempts: {}",
        detail.context("row")?
    );
    assert_eq!(run.error.as_ref(), Some(&error));
    for (key, item) in [("inner", 2), ("outer", 1)] {
        let step = run.step(key).context("loop")?;
        assert_eq!(step.status, StepStatus::Failed);
        assert_eq!(step.error, Some(format!("Item {item}: {error}")), "{key}");
    }
    Ok(())
}

#[tokio::test]
async fn a_loop_runs_more_than_a_thousand_items() -> Result<()> {
    // Without a step for each item, this is quick.
    let steps = vec![step("loop", "loop", json!({"items":"{{trigger.payload}}"}))];
    let flow = flow(steps, vec![edge("start", "next", "loop")]);
    let engine = Builder::new(memory()).workflow(flow)?.build()?;
    let run = engine.run("flow", "one", numbers(1001)).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    assert_eq!(run.steps[0].output["count"], 1001);
    Ok(())
}

#[tokio::test]
async fn a_rerun_takes_the_items_that_are_done() -> Result<()> {
    let mut flow = rows();
    flow.definition.steps[1].config =
        json!({"value":"{{steps.loop.output.item}}","rejectValues":[3]});
    let engine = Builder::new(memory()).workflow(flow)?.build()?;
    let first = engine.run("flow", "one", numbers(4)).await?;
    assert_eq!(first.status, Status::Failed);
    let second = engine.rerun(&first.id, "two").await?;
    let second = engine.drive(&second.id).await?;
    let status = |path: &str| {
        let mut steps = second.steps.iter();
        steps.find(|step| step.path == path).map(|step| step.status)
    };
    assert_eq!(status("loop[2]/row"), Some(StepStatus::Replayed));
    assert_eq!(status("loop[3]/row"), Some(StepStatus::Failed));
    assert_eq!(second.trigger, first.trigger);
    Ok(())
}

#[tokio::test]
async fn an_answer_has_only_the_first_steps_of_a_long_loop() -> Result<()> {
    let store = memory();
    let mut fails = rows();
    fails.id = "fails".into();
    let config = json!({"value":"{{steps.loop.output.item}}","rejectValues":[1005]});
    fails.definition.steps[1].config = config;
    let engine = Builder::new(store.clone())
        .workflow(rows())?
        .workflow(fails)?
        .build()?;
    let failed = engine.run("fails", "two", numbers(1010)).await?;
    assert_eq!(failed.status, Status::Failed);
    let run = engine.run("flow", "one", numbers(1010)).await?;
    assert_eq!(run.status, Status::Succeeded);
    assert_eq!(run.steps.len(), 1012);
    let (api, admin) = api(&engine, &store).await?;
    let call = async |graph: &str, query: &str| -> Result<Value> {
        let reply = api.execute(graph, admin.clone(), query).await?;
        ensure!(reply.errors.is_empty(), "{:?}", reply.errors);
        Ok(reply.data.into_json()?)
    };
    const FIELDS: &str = "{iterationsTotal steps{stepKey path output}}";
    let own = |steps: &Value| -> Vec<(String, Value)> {
        let steps = steps.as_array().into_iter().flatten();
        let own = steps.filter(|step| step["path"].is_null());
        own.map(|step| {
            let key = step["stepKey"].as_str().unwrap_or_default().to_owned();
            (key, step["output"]["value"].clone())
        })
        .collect()
    };
    // As in TypeScript, the last iteration is also shown outside the loop.
    let expected = [
        ("loop".to_owned(), Value::Null),
        ("row".to_owned(), json!(1010)),
        ("after".to_owned(), json!(1010)),
    ];
    let id = &run.id;
    let query = format!(r#"{{workflowRuntime{{run(id:"{id}"){FIELDS} runs{FIELDS}}}}}"#);
    let found = call("workflow-runtime", &query).await?;
    let shown = &found["workflowRuntime"]["run"];
    assert_eq!(shown["iterationsTotal"], 1010);
    assert_eq!(shown["steps"].as_array().map(Vec::len), Some(1003));
    assert_eq!(own(&shown["steps"]), expected);
    let listed = &found["workflowRuntime"]["runs"][0];
    assert_eq!(listed["steps"].as_array().map(Vec::len), Some(3));
    assert_eq!(own(&listed["steps"]), expected);

    let query = format!(r#"{{workflowRun(id:"{id}") workflowRuns}}"#);
    let found = call("workflows", &query).await?;
    assert_eq!(found["workflowRun"]["iterationsTotal"], 1010);
    let steps = |run: &Value| run["steps"].as_array().map(Vec::len);
    assert_eq!(steps(&found["workflowRun"]), Some(1002));
    assert_eq!(steps(&found["workflowRuns"][1]), Some(2));

    // The step that failed is in each answer, wherever it is in the loop.
    let id = &failed.id;
    let query = r#"{workflowRuntime{runs(workflowId:"fails"){steps{stepKey path status}}}}"#;
    let found = call("workflow-runtime", query).await?;
    let listed = &found["workflowRuntime"]["runs"][0]["steps"];
    let row = json!({"stepKey":"row","path":null,"status":"FAILED"});
    assert_eq!(listed[1], row, "{listed}");
    let found = call("workflows", &format!(r#"{{workflowRun(id:"{id}")}}"#)).await?;
    let mut shown = found["workflowRun"]["steps"]
        .as_array()
        .context("steps")?
        .iter();
    assert!(shown.any(|step| step["path"] == "loop[1005]/row"));
    Ok(())
}

/// Prints the time of a loop with one short step.
#[tokio::test]
#[ignore = "a measurement for a release build"]
async fn loop_times() -> Result<()> {
    let loops = flow(
        vec![
            step("loop", "loop", json!({"items":"{{trigger.payload.rows}}"})),
            step(
                "check",
                "assert",
                json!({"value":"{{steps.loop.output.item.id}}"}),
            ),
        ],
        vec![edge("start", "next", "loop"), edge("loop", "each", "check")],
    );
    for count in [100, 1_000, 5_000] {
        let dir = tempfile::tempdir()?;
        let store: Arc<dyn Store> = Arc::new(SqliteStore::open(dir.path().join("db")).await?);
        let engine = Builder::new(store).workflow(loops.clone())?.build()?;
        let rows: Vec<_> = (0..count)
            .map(|n| json!({"id":n,"name":format!("Row {n}")}))
            .collect();
        let started = Instant::now();
        let run = engine.run("flow", "one", json!({"rows":rows})).await?;
        let time = started.elapsed();
        assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
        println!(
            "{count} items: {:.2} s, {:.2} ms for each item",
            time.as_secs_f64(),
            time.as_secs_f64() * 1000. / f64::from(count)
        );
    }
    Ok(())
}

/// Removes what differs between two runs with the same work.
fn without_times(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.retain(|name, _| {
                !["At", "Id"].iter().any(|end| name.ends_with(end))
                    && !["id", "idempotencyKey"].contains(&name.as_str())
            });
            map.values_mut().for_each(without_times);
        }
        Value::Array(list) => list.iter_mut().for_each(without_times),
        _ => {}
    }
}
#[tokio::test]
async fn a_long_loop_with_waits_is_the_same_on_one_server_and_on_several() -> Result<()> {
    let waits = flow(
        vec![
            step("loop", "loop", json!({"items":"{{trigger.payload}}"})),
            step(
                "ask",
                "approval",
                json!({"title":"{{steps.loop.output.item}}"}),
            ),
            step(
                "row",
                "assert",
                json!({"value":"{{steps.ask.output.reason}}"}),
            ),
            step(
                "after",
                "assert",
                json!({"value":"{{steps.loop.output.iterations}}"}),
            ),
        ],
        vec![
            edge("start", "next", "loop"),
            edge("loop", "each", "ask"),
            edge("ask", "next", "row"),
            edge("loop", "next", "after"),
        ],
    );
    const ITEMS: usize = 45;
    let mut results = vec![];
    // One server, two servers in turn, and a restart after each answer.
    for servers in [1, 2, ITEMS] {
        let store = memory();
        let start = || Builder::new(store.clone()).workflow(waits.clone())?.build();
        let engines = (0..servers).map(|_| start()).collect::<Result<Vec<_>>>()?;
        let mut run = engines[0].run("flow", "one", numbers(ITEMS)).await?;
        for item in 0..ITEMS {
            let engine = &engines[item % servers];
            let wait = &run.waiting.as_ref().context("no wait")?.waitpoint_id;
            let answer = json!({"approved":!item.is_multiple_of(3),"reason":format!("{item}")});
            engine.resume(&run.id, wait, answer).await?;
            run = engine.drive(&run.id).await?;
        }
        assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
        assert_eq!(run.waitpoints.len(), ITEMS);
        let mut result = json!(run);
        without_times(&mut result);
        results.push(result);
    }
    let after = results[0]["steps"]
        .as_array()
        .and_then(|steps| steps.last());
    let done = after.context("after")?["output"]["value"].clone();
    assert_eq!(done.as_array().context("iterations")?.len(), ITEMS);
    assert_eq!(done[1]["steps"]["row"], json!({"value":"1"}));
    assert_eq!(results[0], results[1]);
    assert_eq!(results[0], results[2]);
    Ok(())
}

/// Prints the time of each part of a loop that waits at each item, for a person
/// or for a request. It has the work of a server, and not the time of an answer
/// with the whole history.
#[tokio::test]
#[ignore = "a measurement for a release build"]
async fn loop_wait_times() -> Result<()> {
    for action in ["approval", "waitForWebhook"] {
        let waits = flow(
            vec![
                step("loop", "loop", json!({"items":"{{trigger.payload}}"})),
                step("ask", action, json!({"title":"Item"})),
            ],
            vec![edge("start", "next", "loop"), edge("loop", "each", "ask")],
        );
        let dir = tempfile::tempdir()?;
        let store: Arc<dyn Store> = Arc::new(SqliteStore::open(dir.path().join("db")).await?);
        let engine = Builder::new(store.clone())
            .workflow(waits)?
            .public_url("https://example.org")?
            .build()?;
        let run = engine.fire("flow", "one", numbers(1_000)).await?.id;
        engine.tick().await?;
        let mut started = Instant::now();
        for item in 1..=1_000 {
            let state = store.get("workflow.runs", &run).await?;
            let state = state.value.context("run")?;
            let wait = state["run"]["waiting"]["waitpointId"].as_str();
            let wait = wait.context("no wait")?;
            engine.resume(&run, wait, json!({"approved":true})).await?;
            engine.tick().await?;
            if item % 200 == 0 {
                let time = started.elapsed().as_secs_f64() * 1000. / 200.;
                println!(
                    "{action}, items {} to {item}: {time:.2} ms for each item",
                    item - 199
                );
                started = Instant::now();
            }
        }
        let run = engine.get(&run).await?;
        assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    }
    Ok(())
}
