//! The lists of runs: what they show, and how many rows they read for it.
use crate::support;
use crate::watched;
use anyhow::{Context, Result, ensure};
use ph_api::{Api, ApiBuilder, Host, Identity};
use ph_extensions::{CancellationToken, Task};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_rt::duty::{Budget, Next};
use ph_sdk::Reactor;
use ph_secrets::{MasterKey, Vault};
use ph_store::{Commit, Store};
use ph_workflow::*;
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering::SeqCst},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use support::{flow, memory, unlisted, until};
use uuid::Uuid;
use watched::Watched;

const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";
const READER: &str = "0x000000000000000000000000000000000000bbbb";
const RUNS: &str = "workflow.runs";
const INDEX: &str = "workflow.index";
/// The workflows of the settings with their drives. The settings no longer
/// have "gone", so its runs say in which drive it was.
const FLOWS: [(&str, Option<&str>); 6] = [
    ("asks", Some("one")),
    ("b", Some("one")),
    ("c", Some("two")),
    ("d", None),
    ("e", Some("two")),
    ("f", None),
];
const KINDS: [&str; 5] = ["manual", "schedule", "webhook", "test", "document-event"];

/// Always the same numbers, so that a failure can be repeated.
struct Dice(u64);
impl Dice {
    fn below(&mut self, end: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % end as u64) as usize
    }
    fn of<T: Copy>(&mut self, values: &[T]) -> T {
        values[self.below(values.len())]
    }
    fn id(&mut self) -> String {
        let bits = u128::from(self.0).wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835);
        self.below(2);
        Uuid::from_u128(bits).to_string()
    }
}

struct Setup {
    api: Api,
    engine: Engine,
    store: Arc<dyn Store>,
    work: Arc<Watched>,
    admin: Identity,
    reader: Identity,
}
impl Setup {
    /// The reader sees the runs of "b", "c" and "gone".
    async fn new(store: Arc<dyn Store>) -> Result<Self> {
        let work = Watched::new(store);
        let store: Arc<dyn Store> = work.clone();
        let credentials = Credentials::default();
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let bearer = |address: &str| -> Result<String> {
            let key = AppKey::generate();
            let claims = Claims {
                address: address.into(),
                app_key: key.did().into(),
                chain_id: 1,
                network_id: "eip155".into(),
                expires_at: None,
            };
            credentials.grant(&claims, None)?;
            Ok(key.bearer(address, "eip155", 1, now, 3600, None)?)
        };
        let (admin, reader) = (bearer(ADMIN)?, bearer(READER)?);
        let policy = AuthorizationPolicy::DocumentPermissions;
        let permissions = Authorization::new(policy, [ADMIN.into()], true);
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let host = Host::new(reactor, permissions, credentials.clone());
        let identities = (
            host.authenticate(Some(&admin))?,
            host.authenticate(Some(&reader))?,
        );
        let owner = host.request(identities.0.clone());
        for id in ["b", "c", "gone"] {
            owner.grant(id, READER, PermissionLevel::Read).await?;
        }
        let mut builder = Builder::new(store.clone());
        for (id, drive) in FLOWS {
            let ask = json!({"id":"ask","key":"ask","pieceName":CORE,"pieceVersion":"1",
                "actionName":"approval","config":{"title":"Go"}});
            let steps = if id == "asks" { vec![ask] } else { vec![] };
            let mut flow = flow(id, Value::Null, steps)?;
            flow.drive_id = drive.map(str::to_owned);
            builder = builder.workflow(flow)?;
        }
        let engine = builder.build()?;
        let vault = Vault::open(store.clone(), MasterKey::generate()).await?;
        let graph = RuntimeGraph::new(engine.clone(), vault, RuntimeOptions::default());
        let api = ApiBuilder::new(host).graph(graph)?.build()?;
        Ok(Self {
            api,
            engine,
            store,
            work,
            admin: identities.0,
            reader: identities.1,
        })
    }
    async fn ask(&self, caller: &Identity, field: &str, arguments: &Value) -> Result<Value> {
        let mut text = vec![];
        for (name, value) in arguments.as_object().context("arguments")? {
            text.push(format!("{name}:{}", literal(value)));
        }
        let text = match text.is_empty() {
            true => String::new(),
            false => format!("({})", text.join(",")),
        };
        let run = "id workflowId triggerKind status startedAt";
        let shown = match field {
            "runsPage" => format!("items{{{run}}} hasNextPage hasPreviousPage cursor"),
            _ => run.to_owned(),
        };
        let query = format!("{{workflowRuntime{{{field}{text}{{{shown}}}}}}}");
        let reply = self.api.execute("workflow-runtime", caller.clone(), query);
        let reply = reply.await?;
        ensure!(reply.errors.is_empty(), "{:?}", reply.errors);
        Ok(reply.data.into_json()?["workflowRuntime"][field].take())
    }
    /// Copies of two real runs, one that ended and one that waits.
    async fn fill(&self, dice: &mut Dice, count: usize) -> Result<()> {
        let mut models = vec![];
        for id in ["b", "asks"] {
            let delivery = Uuid::new_v4().to_string();
            let run = self.engine.run(id, &delivery, json!({})).await?;
            let mut rows = vec![];
            for namespace in [
                RUNS,
                "workflow.progress",
                "workflow.steps",
                "workflow.run.documents",
            ] {
                for row in self.store.scan(namespace, &run.id, None, 100).await? {
                    let rest = row.key[run.id.len()..].to_owned();
                    rows.push((namespace, rest, row.value));
                }
            }
            models.push(rows);
        }
        let mut batch = Commit::default();
        for _ in 0..count {
            let id = dice.id();
            let waits = usize::from(dice.below(8) == 0);
            // Some runs start at the same time.
            let fired = 1_700_000_000_000 + dice.below(count / 2 + 1) * 1000;
            let (flow, drive) = match dice.below(FLOWS.len() + 1) {
                n if n < FLOWS.len() => FLOWS[n],
                _ => ("gone", dice.of(&[None, Some("one"), Some("two")])),
            };
            // Some workflows were in another drive before.
            let drive = if dice.below(5) == 0 {
                Some("two")
            } else {
                drive
            };
            let kind = dice.of(&KINDS);
            for (namespace, rest, value) in &models[waits] {
                let mut value = value.clone();
                if *namespace == RUNS {
                    let run = &mut value["run"];
                    run["id"] = json!(id);
                    run["workflowId"] = json!(flow);
                    run["driveId"] = json!(drive);
                    run["triggerKind"] = json!(kind);
                    run["firedAt"] = json!(fired);
                }
                batch.put(*namespace, format!("{id}{rest}"), value);
            }
            if batch.changes.len() > 1000 {
                self.store.commit(std::mem::take(&mut batch)).await?;
            }
        }
        self.store.commit(batch).await?;
        Ok(())
    }
}
/// A value in the text of a query. Its keys have no quotes.
fn literal(value: &Value) -> String {
    match value {
        Value::Object(fields) => {
            let fields = fields.iter().map(|(k, v)| format!("{k}:{}", literal(v)));
            format!("{{{}}}", fields.collect::<Vec<_>>().join(","))
        }
        value => value.to_string(),
    }
}

/// As an earlier version left the store.
async fn forget_index(store: &Arc<dyn Store>) -> Result<()> {
    let mut batch = Commit::default();
    for row in store.scan(INDEX, "", None, 10_000).await? {
        batch.delete(INDEX, row.key);
    }
    unlisted(store, &mut batch).await?;
    store.commit(batch).await?;
    Ok(())
}
async fn is_indexed(store: &Arc<dyn Store>) -> Result<bool> {
    let slots = store.get("workflow.scheduler", "slots").await?;
    Ok(slots.value.is_some_and(|pool| pool["indexed"] == true))
}
/// Start the server until it has filled the lists. A long history can take a
/// slow computer longer than `until` waits.
async fn upgrade(s: &Setup) -> Result<()> {
    let stop = CancellationToken::new();
    let task = tokio::spawn({
        let (engine, stop) = (s.engine.clone(), stop.clone());
        async move { Task::run(&engine, stop).await }
    });
    let filled = async {
        while !is_indexed(&s.store).await? {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        anyhow::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(120), filled).await??;
    stop.cancel();
    task.await?
}
async fn index(store: &Arc<dyn Store>) -> Result<BTreeMap<String, Value>> {
    let rows = store.scan(INDEX, "", None, 10_000).await?;
    Ok(rows.into_iter().map(|row| (row.key, row.value)).collect())
}
fn names(value: &Value) -> Result<Vec<String>> {
    let runs = value.as_array().context("runs")?.iter();
    runs.map(|run| Ok(run["id"].as_str().context("id")?.to_owned()))
        .collect()
}
/// How earlier versions made a list: look at each run, and then sort them.
async fn every_run(s: &Setup, reader: bool, field: &str, a: &Value) -> Result<Vec<String>> {
    let mut found = vec![];
    for row in s.store.scan(RUNS, "", None, 10_000).await? {
        let run = &row.value["run"];
        let flow = run["workflowId"].as_str().context("workflow")?;
        let kinds = a["excludeTriggerKinds"].as_array();
        if (reader && !["b", "c", "gone"].contains(&flow))
            || a["workflowId"].as_str().is_some_and(|id| id != flow)
            || (!a["driveId"].is_null() && a["driveId"] != run["driveId"])
            || kinds.is_some_and(|kinds| kinds.contains(&run["triggerKind"]))
            || (field == "waitingRuns" && run["waiting"].is_null())
        {
            continue;
        }
        found.push((run["firedAt"].as_u64().context("time")?, row.key));
    }
    found.sort();
    if field != "waitingRuns" {
        found.reverse();
    }
    Ok(found.into_iter().map(|(_, id)| id).collect())
}
/// Compare random lists, and each page of some.
async fn compare(s: &Setup, dice: &mut Dice, lists: usize) -> Result<()> {
    for _ in 0..lists {
        let reader = dice.below(2) == 0;
        let caller = if reader { &s.reader } else { &s.admin };
        let mut a = json!({});
        if dice.below(3) == 0 {
            let flows: &[_] = if reader {
                &["b", "c", "gone"]
            } else {
                &["asks", "b", "c", "d", "e", "f", "gone", "none"]
            };
            a["workflowId"] = json!(dice.of(flows));
        }
        if dice.below(3) == 0 {
            a["driveId"] = json!(dice.of(&["one", "two", "none"]));
        }
        let field = dice.of(&["runs", "runsPage", "waitingRuns"]);
        if field != "waitingRuns" && dice.below(2) == 0 {
            a["excludeTriggerKinds"] = json!([dice.of(&KINDS), dice.of(&KINDS)]);
        }
        let expected = every_run(s, reader, field, &a).await?;
        let size = 1 + dice.below(40);
        if field != "runsPage" {
            let name = if field == "runs" { "limit" } else { "first" };
            a[name] = json!(size);
            let found = names(&s.ask(caller, field, &a).await?)?;
            assert_eq!(found, expected[..size.min(expected.len())], "{field} {a}");
            continue;
        }
        let mut cursor = Value::Null;
        let mut pages = expected.chunks(size).peekable();
        for number in 0..4 {
            let expected = pages.next().unwrap_or_default();
            a["paging"] = json!({"limit":size,"cursor":cursor});
            let page = s.ask(caller, field, &a).await?;
            assert_eq!(names(&page["items"])?, expected, "page {number} of {a}");
            assert_eq!(page["hasNextPage"], pages.peek().is_some(), "{a}");
            assert_eq!(page["hasPreviousPage"], number > 0, "{a}");
            assert_eq!(page["cursor"].is_null(), expected.is_empty(), "{a}");
            cursor = page["cursor"].clone();
            if pages.peek().is_none() {
                break;
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn the_lists_show_the_same_runs_as_a_look_at_every_run() -> Result<()> {
    let s = Setup::new(memory()).await?;
    let mut dice = Dice(7);
    s.fill(&mut dice, 400).await?;
    forget_index(&s.store).await?;
    // Until the lists are filled, each run is read as before.
    compare(&s, &mut dice, 40).await?;
    assert!(!is_indexed(&s.store).await?);
    upgrade(&s).await?;
    assert!(index(&s.store).await?.len() > 400);
    compare(&s, &mut dice, 120).await
}

#[tokio::test]
async fn a_page_of_a_long_history_reads_few_rows() -> Result<()> {
    const COUNT: usize = 4_000;
    let s = Setup::new(memory()).await?;
    s.fill(&mut Dice(7), COUNT).await?;
    forget_index(&s.store).await?;
    upgrade(&s).await?;
    let first = json!({"paging":{"limit":20}});
    let page = s.ask(&s.admin, "runsPage", &first).await?;
    let cursor = &page["cursor"];
    for caller in [&s.admin, &s.reader] {
        for (field, arguments) in [
            ("runs", json!({"limit":20})),
            ("runsPage", first.clone()),
            ("runsPage", json!({"paging":{"limit":20,"cursor":cursor}})),
            ("runsPage", json!({"workflowId":"b","paging":{"limit":20}})),
            ("runsPage", json!({"driveId":"one","paging":{"limit":20}})),
            (
                "runsPage",
                json!({"excludeTriggerKinds":["manual","test"],"paging":{"limit":20}}),
            ),
            ("waitingRuns", json!({"first":20})),
            ("waitingRuns", json!({"driveId":"one","first":20})),
        ] {
            s.work.take();
            let answer = s.ask(caller, field, &arguments).await?;
            let read = s.work.take().read;
            let runs = if field == "runsPage" {
                &answer["items"]
            } else {
                &answer
            };
            assert_eq!(names(runs)?.len(), 20, "{field} {arguments}");
            assert!(read < 400, "{field} {arguments} read {read} rows");
        }
    }
    Ok(())
}

/// Each change of a run keeps the lists equal to what a new fill would write.
#[tokio::test]
async fn the_lists_follow_each_run() -> Result<()> {
    let s = Setup::new(memory()).await?;
    let filled = async || -> Result<BTreeMap<String, Value>> {
        let rows = index(&s.store).await?;
        forget_index(&s.store).await?;
        upgrade(&s).await?;
        assert_eq!(rows, index(&s.store).await?);
        Ok(rows)
    };
    let mut runs = vec![];
    for n in 0..4 {
        runs.push(s.engine.run("asks", &n.to_string(), json!({})).await?);
    }
    s.engine.run("b", "1", json!({})).await?;
    // Four of these are also in the list of those that wait.
    assert_eq!(filled().await?.len(), 9);
    let wait = runs[0].waiting.as_ref().context("wait")?;
    let answer = json!({"body":{"approved":true}});
    let id = &runs[0].id;
    s.engine.resume(id, &wait.waitpoint_id, answer).await?;
    assert_eq!(filled().await?.len(), 8);
    s.engine.drive(id).await?;
    s.engine.cancel(&runs[1].id).await?;
    s.engine.drive(&runs[1].id).await?;
    assert_eq!(filled().await?.len(), 7);
    // An earlier version deletes two runs, but not their rows.
    let mut batch = Commit::default();
    for run in [&runs[1], &runs[2]] {
        batch.delete(RUNS, &run.id);
    }
    s.store.commit(batch).await?;
    assert_eq!(index(&s.store).await?.len(), 7);
    // One run still waits, so it stays.
    assert_eq!(s.engine.expire(u64::MAX).await?, 2);
    assert_eq!(filled().await?.len(), 2);
    Ok(())
}

/// A run that goes on during the fill has its own row, and a fill that stops
/// starts again without a new start of the server.
#[tokio::test]
async fn the_lists_are_complete_after_an_interrupted_fill() -> Result<()> {
    let s = Setup::new(memory()).await?;
    s.fill(&mut Dice(7), 400).await?;
    let rows = index(&s.store).await?;
    forget_index(&s.store).await?;
    upgrade(&s).await?;
    let expected = index(&s.store).await?;
    assert!(rows.len() < 5 && expected.len() > 400);

    forget_index(&s.store).await?;
    let runs = s.store.scan(RUNS, "", None, 300).await?;
    let rival = runs.last().context("run")?.key.clone();
    *s.work.rival.lock().unwrap() = Some((RUNS.into(), rival));
    upgrade(&s).await?;
    assert!(s.work.rival.lock().unwrap().is_none(), "no row was guarded");
    assert_eq!(index(&s.store).await?, expected);

    forget_index(&s.store).await?;
    s.work.commits.store(2, SeqCst);
    let repair = async {
        until("the fill to stop", async || {
            Ok((s.work.commits.load(SeqCst) == 0).then_some(()))
        })
        .await?;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!is_indexed(&s.store).await?);
        s.work.commits.store(usize::MAX, SeqCst);
        anyhow::Ok(())
    };
    tokio::try_join!(upgrade(&s), repair)?;
    assert_eq!(index(&s.store).await?, expected);
    Ok(())
}

/// The clean-up of a long history can end after any row.
#[tokio::test]
async fn a_clean_up_in_passes_of_one_row_leaves_the_same_runs() -> Result<()> {
    let mut found = vec![];
    for small in [false, true] {
        let s = Setup::new(memory()).await?;
        s.fill(&mut Dice(7), 60).await?;
        let mut batch = Commit::default();
        let mut old = 0;
        for (n, row) in (0..).zip(s.store.scan(RUNS, "", None, 100).await?) {
            let mut value = row.value;
            let run = &mut value["run"];
            let end = 1_700_000_100_000_u64;
            let began = run["firedAt"].as_u64().is_some_and(|at| at < end);
            if n % 3 == 0 && began && !run["finishedAt"].is_null() {
                run["finishedAt"] = json!(end);
                old += 1;
            }
            batch.put(RUNS, row.key, value);
        }
        s.store.commit(batch).await?;
        forget_index(&s.store).await?;
        let limits = Limits {
            retention_days: Some(1),
            ..Default::default()
        };
        let engine = Builder::new(s.store.clone()).limits(limits).build()?;
        let mut duties = engine.duties().into_iter();
        let duty = duties.find(|duty| duty.name() == "workflows/clean-up");
        let duty = duty.context("duty")?;
        if small {
            let mut passes = 1;
            while duty.pass(&Budget::new(1, 1)).await? == Next::Now {
                passes += 1;
                ensure!(passes < 500, "it does not end");
            }
            // One for each run in each of the two parts.
            assert!(passes >= 120, "{passes} passes are no small steps");
        } else {
            let next = duty.pass(&Budget::unlimited()).await?;
            assert_ne!(next, Next::Now, "one pass does everything");
        }
        assert!(old > 10 && is_indexed(&s.store).await?);
        let mut counts = vec![];
        let mut ids = vec![];
        for namespace in [RUNS, INDEX, "workflow.steps", "workflow.progress"] {
            let rows = s.store.scan(namespace, "", None, 1000).await?;
            counts.push(rows.len());
            if namespace == RUNS {
                ids.extend(rows.into_iter().map(|row| row.key));
            }
        }
        assert_eq!(counts[0], 62 - old);
        // The two runs that were copied have other names each time.
        ids.retain(|id| id.as_bytes().get(14) != Some(&b'7'));
        assert!(ids.len() > 20);
        let rest = (counts, ids);
        found.push(rest);
    }
    assert_eq!(found[0], found[1]);
    Ok(())
}

/// The payloads of refused calls have a limit for each workflow. The runs stay.
#[tokio::test]
async fn the_history_keeps_only_the_latest_payloads_of_refused_calls() -> Result<()> {
    const LIMIT: usize = 20_000;
    const REFUSED: &str = "workflow.refused";
    let store = memory();
    let stop = json!({"id":"a","key":"a","actionName":"stop","pieceName":CORE,"pieceVersion":"1"});
    let engine = Builder::new(store.clone())
        .limits(Limits {
            max_queued_per_workflow: 1,
            refused_bytes: LIMIT,
            ..Default::default()
        })
        .workflow(flow("flow", Value::Null, vec![stop.clone()])?)?
        .workflow(flow("other", Value::Null, vec![stop])?)?
        .build()?;
    let call = |n: usize, size: usize| json!({"n":n,"text":"x".repeat(size)});
    // Nothing runs, so the first call of each workflow fills its line.
    let mut ids = vec![];
    for id in ["other", "flow"] {
        engine.fire(id, "first", call(0, 3000)).await?;
        for n in 1..4 {
            let run = engine.fire(id, &format!("call {n}"), call(n, 3000)).await?;
            assert_eq!(run.status, Status::Cancelled);
            ids.push(run.id);
        }
    }
    let others = ids.drain(..3).collect::<Vec<_>>();
    for n in 4..40 {
        let run = engine
            .fire("flow", &format!("call {n}"), call(n, 3000))
            .await?;
        ids.push(run.id);
    }
    let kept = async |engine: &Engine, ids: &[String]| -> Result<Vec<usize>> {
        let mut kept = vec![];
        for (n, id) in ids.iter().enumerate() {
            let run = engine.get(id).await?;
            assert_eq!(run.status, Status::Cancelled);
            assert!(run.error.context("reason")?.contains("queued"));
            if run.trigger["text"].is_string() {
                assert_eq!(run.trigger, call(n + 1, 3000));
                kept.push(n);
            }
        }
        Ok(kept)
    };
    // The latest ones, and none of another workflow is gone.
    assert_eq!(kept(&engine, &ids).await?, (33..39).collect::<Vec<_>>());
    assert_eq!(kept(&engine, &others).await?, [0, 1, 2]);
    assert_eq!(engine.list(None, 100).await?.len(), 2 + 3 + 39);

    // The same call is still known, and what is gone cannot run again.
    let again = engine.fire("flow", "call 1", call(1, 3000)).await?;
    assert_eq!(again.id, ids[0]);
    let error = engine.rerun(&ids[0], "again").await.unwrap_err();
    assert!(
        error.to_string().contains("no longer has its payload"),
        "{error}"
    );
    engine.rerun(&ids[38], "again").await?;

    // One that is larger than the limit takes the place of all others.
    let large = engine.fire("flow", "large", call(0, LIMIT)).await?;
    assert!(engine.get(&large.id).await?.trigger["text"].is_null());
    assert_eq!(kept(&engine, &ids).await?, [0; 0]);
    // Small ones count too, so their number has a limit as well.
    for n in 0..50 {
        engine
            .fire("flow", &format!("small {n}"), json!({}))
            .await?;
    }
    let rows = store.scan(REFUSED, "flow/", None, 100).await?;
    assert_eq!(rows.len(), LIMIT / 1024);

    // Nothing is left of the runs that are gone.
    assert_eq!(engine.expire(u64::MAX).await?, 93);
    let duties = engine.duties();
    let duty = duties
        .iter()
        .find(|duty| duty.name() == "workflows/clean-up");
    let duty = duty.context("duty")?;
    while duty.pass(&Budget::unlimited()).await? == Next::Now {}
    assert_eq!(engine.list(None, 100).await?.len(), 3);
    for namespace in [REFUSED, "workflow.refused.bytes"] {
        assert!(
            store.scan(namespace, "", None, 9).await?.is_empty(),
            "{namespace}"
        );
    }
    Ok(())
}
