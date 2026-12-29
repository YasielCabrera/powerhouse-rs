//! What a polling trigger does with its position and with the items it finds.
use crate::support;
use anyhow::{Context, Result};
use ph_extensions::{NodeOptions, PackageEntry};
use ph_store::{Commit, Store};
use ph_workflow::{pieces::Access, *};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};
use support::*;
use tokio::sync::Semaphore;

const PIECE: &str = "@test/piece";
struct Connections;
#[async_trait]
impl Secrets for Connections {
    async fn resolve(&self, _: &str, _: &str, _: &str) -> Result<Secret> {
        Secret::new(json!({"user":"ada","password":"hunter2-secret"}).to_string())
    }
}
/// A step that ends when the test lets it.
struct Gate(Arc<Semaphore>);
#[async_trait]
impl Action for Gate {
    async fn execute(&self, _: Call<'_>) -> std::result::Result<Outcome, Failure> {
        let pass = self.0.acquire().await;
        pass.map_err(|error| Failure::new("Closed", error.to_string()))?
            .forget();
        Ok(Outcome::next(Value::Null))
    }
}
/// The mailbox of a provider, and a workflow for each mail in it.
struct Mailbox {
    folder: tempfile::TempDir,
    store: Arc<dyn Store>,
    gate: Arc<Semaphore>,
    lease_ms: u64,
}
impl Mailbox {
    fn new() -> Result<Self> {
        let mailbox = Self {
            folder: tempfile::tempdir()?,
            store: memory(),
            gate: Arc::new(Semaphore::new(0)),
            lease_ms: 60_000,
        };
        mailbox.has(&[])?;
        Ok(mailbox)
    }
    fn file(&self) -> PathBuf {
        self.folder.path().join("mails.json")
    }
    /// The mails, each with the time that the provider gives it.
    fn has(&self, mails: &[(&str, Value)]) -> Result<()> {
        let mails: Vec<_> = mails
            .iter()
            .map(|(id, at)| json!({"id":id,"at":at}))
            .collect();
        // The worker can read the file at the same time.
        let next = self.folder.path().join("next.json");
        std::fs::write(&next, json!(mails).to_string())?;
        Ok(std::fs::rename(next, self.file())?)
    }
    fn trigger(&self) -> Value {
        json!({"id":"start","pieceName":PIECE,"pieceVersion":"1.0.0","triggerName":"mail",
            "connectionId":"friday","config":{"file":self.file(),"pollEverySeconds":3600}})
    }
    async fn engine(&self, trigger: Value, policy: Value) -> Result<Engine> {
        self.engines(&["mail"], trigger, policy).await
    }
    async fn engines(&self, ids: &[&str], trigger: Value, policy: Value) -> Result<Engine> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let options = NodeOptions {
            project_root: root.join("../..").canonicalize()?,
            ..Default::default()
        };
        let path = root.join("tests/fixtures/piece.mjs");
        let package = json!({"name":PIECE,"version":"1.0.0"});
        let path = path.to_str().context("path")?;
        let entry = PackageEntry::trusted(path, "piece", "piece", package);
        let access = Access::new(BTreeMap::new(), || anyhow::bail!("no identity"));
        let work = json!({"id":"work","key":"work","actionName":"work","pieceName":"example",
            "pieceVersion":"1","config":{}});
        let mut builder = Builder::new(self.store.clone())
            .limits(Limits {
                lease_ms: self.lease_ms,
                ..Default::default()
            })
            .secrets(Connections)
            .piece(entry, options, access)
            .await?
            .action("example", "1", "work", Gate(self.gate.clone()))?;
        for id in ids {
            let mut flow = flow(id, trigger.clone(), vec![work.clone()])?;
            flow.policy = serde_json::from_value(policy.clone())?;
            builder = builder.workflow(flow)?;
        }
        builder.build()
    }
    /// Leave a position as an earlier version stored it.
    async fn lose_position(&self, engine: &Engine, bad: Value) -> Result<()> {
        const VALUES: &str = "workflow.piece.values";
        let good = stored(engine, "lastPoll").await?;
        let rows = self.store.scan(VALUES, "", None, 10).await?;
        let row = rows.into_iter().find(|row| row.value == good);
        let mut batch = Commit::default();
        batch.put(VALUES, row.context("row")?.key, bad);
        self.store.commit(batch).await?;
        Ok(())
    }
    async fn now(&self) -> Result<u64> {
        Ok(self.store.now_ms().await?)
    }
}
async fn stored(engine: &Engine, key: &str) -> Result<Value> {
    Ok(engine.stored_value("mail", key).await?.unwrap_or_default())
}
/// The mails that started a run, in this order.
async fn mails(engine: &Engine) -> Result<Vec<(String, Status)>> {
    let mut runs = engine.list(None, 100).await?;
    runs.sort_by(|a, b| a.id.cmp(&b.id));
    let mail = |run: &Run| run.trigger["id"].as_str().unwrap_or_default().to_owned();
    Ok(runs.iter().map(|run| (mail(run), run.status)).collect())
}

/// The poll of a trigger moves its position, so what it finds must get a run.
#[tokio::test]
async fn a_trigger_does_not_poll_while_its_workflow_is_busy() -> Result<()> {
    let policies = [
        json!({"concurrency":"SINGLETON"}),
        json!({"concurrency":"QUEUE"}),
        json!({"concurrency":"PARALLEL","maxParallelRuns":1}),
    ];
    let checks = policies.map(|policy| async move {
        let mailbox = Mailbox::new()?;
        let mut often = mailbox.trigger();
        often["config"]["pollEverySeconds"] = json!(1);
        let engine = mailbox.engine(often, policy.clone()).await?;
        engine.tick().await?;
        let start = mailbox.now().await?;
        mailbox.has(&[("first", json!(start + 1))])?;
        let stop = ph_extensions::CancellationToken::new();
        let task = tokio::spawn({
            let (engine, stop) = (engine.clone(), stop.clone());
            async move { ph_extensions::Task::run(&engine, stop).await }
        });
        until("the first run", async || {
            let mails = mails(&engine).await?;
            Ok((mails == [("first".into(), Status::Running)]).then_some(()))
        })
        .await?;
        let position = stored(&engine, "lastPoll").await?;
        let polls = stored(&engine, "polls").await?;
        mailbox.has(&[
            ("first", json!(start + 1)),
            ("second", json!(start + 2)),
            ("third", json!(start + 3)),
        ])?;
        // Long enough for some polls.
        tokio::time::sleep(std::time::Duration::from_millis(2000)).await;
        assert_eq!(stored(&engine, "polls").await?, polls, "{policy}");
        assert_eq!(stored(&engine, "lastPoll").await?, position);
        assert_eq!(mails(&engine).await?.len(), 1, "{policy}");

        mailbox.gate.add_permits(1);
        until("the second run", async || {
            let mails = mails(&engine).await?;
            Ok(mails
                .get(1)
                .is_some_and(|(_, status)| *status == Status::Running)
                .then_some(()))
        })
        .await?;
        mailbox.has(&[("fourth", json!(start + 4))])?;
        let polls = stored(&engine, "polls").await?;
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert_eq!(stored(&engine, "polls").await?, polls, "{policy}");

        mailbox.gate.add_permits(3);
        let ended = ["first", "second", "third", "fourth"].map(|id| (id, Status::Succeeded));
        let found = until("the other runs", async || {
            let found = mails(&engine).await?;
            let over = found.iter().all(|(_, status)| status.terminal());
            Ok((over && found.len() >= 4).then_some(found))
        })
        .await?;
        let found: Vec<_> = found.iter().map(|(id, s)| (id.as_str(), *s)).collect();
        assert_eq!(found, ended, "{policy}");
        stop.cancel();
        task.await??;
        Ok(())
    });
    futures::future::try_join_all(checks)
        .await
        .map(|_: Vec<()>| ())
}

/// As in TypeScript, a trigger is its piece, its name and its settings.
#[tokio::test]
async fn an_edit_that_keeps_the_trigger_keeps_its_position() -> Result<()> {
    let same = [
        ("/connectionId", json!("monday")),
        ("/pieceVersion", json!("1.0.1")),
        ("/config/pollEverySeconds", json!(1800)),
        ("/id", json!("other")),
    ];
    let other = [("/config/folder", json!("spam"))];
    for (edits, keeps) in [(&same[..], true), (&other[..], false)] {
        let mailbox = Mailbox::new()?;
        let mut trigger = mailbox.trigger();
        trigger["config"]["folder"] = json!("inbox");
        let engine = mailbox.engine(trigger.clone(), json!({})).await?;
        engine.tick().await?;
        let position = stored(&engine, "lastPoll").await?;
        assert_eq!(stored(&engine, "republished").await?, false);
        // It arrives while nobody can poll.
        let at = mailbox.now().await?.max(position.as_u64().unwrap_or(0) + 1);
        mailbox.has(&[("weekend", json!(at))])?;
        while mailbox.now().await? <= at {
            tokio::task::yield_now().await;
        }

        for (path, value) in edits {
            *trigger.pointer_mut(path).context("path")? = value.clone();
        }
        let engine = mailbox.engine(trigger, json!({})).await?;
        engine.tick().await?;
        assert_eq!(stored(&engine, "republished").await?, keeps);
        let same = stored(&engine, "lastPoll").await? == position;
        assert_eq!(same, keeps, "{edits:?}");
        engine.poll_now("mail").await?;
        assert_eq!(mails(&engine).await?.len(), usize::from(keeps));
    }
    Ok(())
}

/// One item without a proper date must not stop the trigger.
#[tokio::test]
async fn a_position_that_makes_no_sense_is_not_stored() -> Result<()> {
    let mailbox = Mailbox::new()?;
    let engine = mailbox.engine(mailbox.trigger(), json!({})).await?;
    engine.tick().await?;
    let day = 86_400_000;
    let start = mailbox.now().await?;
    mailbox.has(&[("good", json!(start + 1))])?;
    engine.poll_now("mail").await?;
    let good = json!(start + 1);
    assert_eq!(stored(&engine, "lastPoll").await?, good);
    for bad in [Value::Null, json!(start + 2 * day)] {
        mailbox.has(&[("bad", bad.clone())])?;
        engine.poll_now("mail").await?;
        assert_eq!(stored(&engine, "lastPoll").await?, good, "{bad}");
    }
    // The trigger goes on after it.
    mailbox.has(&[("next", json!(start + 2))])?;
    engine.poll_now("mail").await?;
    let last = mails(&engine).await?.pop().context("run")?;
    assert_eq!(last.0, "next");
    Ok(())
}

/// Earlier versions stored every position, and no poll could go on from it.
#[tokio::test]
async fn a_trigger_with_a_lost_position_starts_again() -> Result<()> {
    for bad in [Value::Null, json!(32_503_680_000_000_u64)] {
        let mailbox = Mailbox::new()?;
        let engine = mailbox.engine(mailbox.trigger(), json!({})).await?;
        engine.tick().await?;
        mailbox.lose_position(&engine, bad.clone()).await?;
        engine.poll_now("mail").await?;
        let at = mailbox.now().await? + 1;
        mailbox.has(&[("later", json!(at))])?;
        engine.poll_now("mail").await?;
        assert_eq!(mails(&engine).await?.len(), 1, "{bad}");
    }
    Ok(())
}

/// The position is gone before the piece stores a new one.
#[tokio::test]
async fn a_server_that_stops_during_the_repair_of_a_position_goes_on() -> Result<()> {
    let mut mailbox = Mailbox::new()?;
    mailbox.lease_ms = 1000;
    let engine = mailbox.engine(mailbox.trigger(), json!({})).await?;
    engine.tick().await?;
    mailbox.lose_position(&engine, Value::Null).await?;
    let hold = mailbox.folder.path().join("mails.json.wait");
    std::fs::write(&hold, "")?;
    let poll = tokio::spawn({
        let engine = engine.clone();
        async move { engine.poll_now("mail").await }
    });
    until("the repair", async || {
        let position = engine.stored_value("mail", "lastPoll").await?;
        Ok(position.is_none().then_some(()))
    })
    .await?;
    poll.abort();
    std::fs::remove_file(&hold)?;

    let engine = mailbox.engine(mailbox.trigger(), json!({})).await?;
    until("a position", async || {
        engine.tick().await?;
        engine.stored_value("mail", "lastPoll").await
    })
    .await?;
    let at = mailbox.now().await? + 1;
    mailbox.has(&[("later", json!(at))])?;
    engine.poll_now("mail").await?;
    assert_eq!(mails(&engine).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn a_poll_by_command_leaves_the_rest_to_the_scheduler() -> Result<()> {
    use ph_extensions::Task;
    let mailbox = Mailbox::new()?;
    let policy = json!({"concurrency":"SINGLETON"});
    let engine = mailbox.engine(mailbox.trigger(), policy).await?;
    let stop = ph_extensions::CancellationToken::new();
    let task = tokio::spawn({
        let (engine, stop) = (engine.clone(), stop.clone());
        async move { Task::run(&engine, stop).await }
    });
    until("the trigger", async || {
        let source = mailbox.store.get("workflow.sources", "mail").await?;
        let source = source.value.unwrap_or_default();
        Ok((source["status"] == "ENABLED").then_some(()))
    })
    .await?;
    let start = mailbox.now().await?;
    mailbox.has(&[("a", json!(start + 1)), ("b", json!(start + 2))])?;
    // The slot of the trigger is in an hour. One mail starts a run, and the
    // other one waits for its end.
    engine.poll_now("mail").await?;
    mailbox.gate.add_permits(9);
    until("both mails", async || {
        let mails = mails(&engine).await?;
        let ended = mails.iter().filter(|(_, status)| status.terminal());
        Ok((ended.count() == 2).then_some(()))
    })
    .await?;
    stop.cancel();
    task.await?
}

/// Three workflows with a mailbox each, served one at a time.
#[tokio::test]
async fn passes_of_one_trigger_find_the_same_mails_as_the_loop() -> Result<()> {
    use ph_extensions::Task;
    use ph_rt::duty::{Budget, Next};
    let mut found = vec![];
    for small in [false, true] {
        let mailbox = Mailbox::new()?;
        let engine = mailbox
            .engines(&["mail", "post", "news"], mailbox.trigger(), json!({}))
            .await?;
        let mut duties = engine.duties().into_iter();
        let duty = duties.find(|duty| duty.name() == "workflows/triggers");
        let duty = duty.context("duty")?;
        let pass = async || -> Result<Next> {
            if !small {
                engine.tick().await?;
                return Ok(Next::Change(None));
            }
            let mut passes = 0;
            loop {
                passes += 1;
                assert!(passes < 50, "it does not end");
                let next = duty.pass(&Budget::new(1, 1)).await?;
                if next != Next::Now {
                    assert_eq!(passes, 3);
                    return Ok(next);
                }
            }
        };
        let next = pass().await?;
        if small {
            // The next poll is in an hour.
            let wait = next.at().context("time")?;
            let wait = wait.duration_since(std::time::SystemTime::now())?;
            assert!((3500..=3600).contains(&wait.as_secs()), "{wait:?}");
        }
        let start = mailbox.now().await?;
        mailbox.has(&[("a", json!(start + 1)), ("b", json!(start + 2))])?;
        let rows = mailbox.store.scan("workflow.sources", "", None, 9).await?;
        assert_eq!(rows.len(), 3);
        let mut batch = Commit::default();
        for row in rows {
            let mut source = row.value;
            source["next"] = json!(1);
            batch.put("workflow.sources", row.key, source);
        }
        mailbox.store.commit(batch).await?;
        mailbox.gate.add_permits(9);
        if small {
            // A look after a change waits for a second.
            tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        }
        pass().await?;
        let runs = engine.list(None, 100).await?;
        let mut runs: Vec<_> = runs
            .iter()
            .map(|run| (run.workflow_id.clone(), run.trigger["id"].clone()))
            .collect();
        runs.sort_by_key(|run| format!("{run:?}"));
        found.push(runs);
    }
    assert_eq!(found[0].len(), 6);
    assert_eq!(found[0], found[1]);
    Ok(())
}

/// The time of the next poll is always a date in the future, however long or
/// short the interval of the trigger is.
#[tokio::test]
async fn an_interval_stays_between_a_second_and_a_hundred_years() -> Result<()> {
    const YEAR: u64 = 365 * 86_400;
    let checks = [(0.001, 0..=1), (1e17, 99 * YEAR..=100 * YEAR)];
    let checks = checks.into_iter().map(async |(seconds, expected)| {
        let mailbox = Mailbox::new()?;
        let mut trigger = mailbox.trigger();
        trigger["config"]["pollEverySeconds"] = json!(seconds);
        let engine = mailbox.engine(trigger, json!({})).await?;
        engine.poll_now("mail").await?;
        assert_eq!(stored(&engine, "polls").await?, 1);
        let rows = mailbox.store.scan("workflow.sources", "", None, 9).await?;
        let next = rows[0].value["next"].as_u64().context("next")?;
        let wait = next.saturating_sub(mailbox.now().await?) / 1000;
        assert!(expected.contains(&wait), "{seconds}: {wait}");
        Ok::<_, anyhow::Error>(())
    });
    futures::future::try_join_all(checks).await?;
    Ok(())
}
