//! The histories of runs that wait in a loop. A run that goes on needs all of
//! its records, to know what its steps can read and what its loops did so far.
//! To read them from the store again after each wait makes an item slower the
//! longer the loop runs, so the server also keeps them in memory. The store
//! decides: after a restart, or if anybody else changed the run, the records
//! come from there.
use crate::{
    Engine, Result, Run, Waitpoint, history::size, journal::Job, redact::is_marked,
    sealed::withhold_all,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

/// A shorter history is quickly read.
const RECORDS: usize = 64;
/// The most bytes of all histories together, as JSON.
const BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Default)]
pub(crate) struct Resting(Arc<Mutex<Known>>);
#[derive(Default)]
struct Known {
    /// The oldest one is first.
    rests: VecDeque<Rest>,
    /// By run, while this server executes it or has its history. Another
    /// server can add links to any other run.
    links: BTreeMap<String, Links>,
}
#[derive(Default)]
struct Links {
    /// The links that nobody used yet, and maybe some that failed to be stored.
    open: BTreeSet<String>,
    /// Whether the links from before are in it, too.
    all: bool,
}
struct Rest {
    job: Job,
    bytes: usize,
}
impl Known {
    fn find(&self, run: &str) -> Option<usize> {
        let mut rests = self.rests.iter();
        rests.position(|rest| rest.job.entry.run.id == run)
    }
    fn remove(&mut self, run: &str) -> Option<Job> {
        let at = self.find(run)?;
        self.rests.remove(at).map(|rest| rest.job)
    }
}
impl Resting {
    fn lock(&self) -> MutexGuard<'_, Known> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Take the history of a run, if it still is the one of the store.
    fn take(&self, now: &Job) -> Option<Job> {
        let job = self.lock().remove(&now.entry.run.id)?;
        let run = &job.entry.run;
        let same = (job.revision, job.progressed) == (now.revision, now.progressed)
            && now.saved.fits(run.steps.len(), run.waitpoints.len());
        same.then_some(job)
    }
    /// The size of the history of this run, if it is here.
    pub fn bytes(&self, run: &str) -> Option<usize> {
        let known = self.lock();
        known.find(run).map(|at| known.rests[at].bytes)
    }
    pub fn forget(&self, run: &str) {
        let mut known = self.lock();
        known.remove(run);
        known.links.remove(run);
    }
    /// This server starts or stops to execute the run.
    pub fn settle(&self, run: &str) {
        let mut known = self.lock();
        if known.find(run).is_none() {
            known.links.remove(run);
        }
    }
    /// The links that nobody used yet. None if only the store knows them.
    pub fn links(&self, run: &str) -> Option<Vec<String>> {
        let known = self.lock();
        let links = known.links.get(run).filter(|links| links.all)?;
        Some(links.open.iter().cloned().collect())
    }
    /// All links of the run that were not known, or that changed. A step can
    /// make another one at the same time.
    pub fn note_links<'a>(&self, run: &str, links: impl Iterator<Item = (&'a str, bool)>) {
        let mut known = self.lock();
        let noted = known.links.entry(run.to_owned()).or_default();
        for (key, open) in links {
            if open {
                noted.open.insert(key.to_owned());
            } else {
                noted.open.remove(key);
            }
        }
        noted.all = true;
    }
    /// A step makes this link now.
    pub fn opens(&self, run: &str, key: &str) {
        let mut known = self.lock();
        let links = known.links.entry(run.to_owned()).or_default();
        links.open.insert(key.to_owned());
    }
    fn keep(&self, rest: Rest) {
        // It would only drop the others.
        if rest.bytes > BYTES {
            return;
        }
        let known = &mut *self.lock();
        let rests = &mut known.rests;
        rests.push_back(rest);
        let mut bytes: usize = rests.iter().map(|rest| rest.bytes).sum();
        while bytes > BYTES
            && let Some(oldest) = rests.pop_front()
        {
            bytes -= oldest.bytes;
            known.links.remove(&oldest.job.entry.run.id);
        }
    }
    /// The wait of a run ended. `before` are its revisions until then, and
    /// `job` has the new ones.
    pub fn resumed(&self, before: (u64, u64), job: &Job, waits: &[Waitpoint]) {
        let mut known = self.lock();
        let mut found = known.rests.iter_mut().map(|rest| &mut rest.job);
        let found = found.find(|rest| rest.entry.run.id == job.entry.run.id);
        if let Some(rest) = found.filter(|rest| (rest.revision, rest.progressed) == before) {
            (rest.revision, rest.progressed) = (job.revision, job.progressed);
            rest.entry.run.waitpoints.extend_from_slice(waits);
        }
    }
}
impl Run {
    /// The size of the payload and of what the run answered at its waits.
    pub(crate) fn fixed_bytes(&self) -> Result<usize> {
        // The steps read another copy of it, and the store has a redacted one.
        let mut bytes = 3 * size(&self.trigger)?;
        for response in self.waitpoints.iter().filter_map(|w| w.response.as_ref()) {
            bytes += size(response)?;
        }
        Ok(bytes)
    }
}
impl Engine {
    /// Keep the history of a run that waits, if it is worth it.
    pub(crate) async fn rest(&self, job: Job) -> Result<()> {
        let entry = &job.entry;
        let looping = entry.frames.len() > 1;
        // An earlier version stored the values of its runs in another way.
        if !looping || !job.real || !entry.sealed || entry.run.steps.len() < RECORDS {
            return Ok(());
        }
        let bytes = entry.held() + entry.run.fixed_bytes()?;
        let id = entry.run.id.clone();
        self.resting.keep(Rest { job, bytes });
        // The data of an erased document must not stay here.
        if !self.contains_run(&id).await? {
            self.resting.forget(&id);
        }
        Ok(())
    }
    /// Give the run the history that this server kept. False if it has none.
    pub(crate) async fn rested(&self, job: &mut Job) -> Result<bool> {
        let Some(rest) = self.resting.take(job) else {
            return Ok(false);
        };
        let id = job.entry.run.id.clone();
        job.known = rest.known;
        job.copy = rest.copy;
        // The answer can have brought new secrets.
        if job.known.join(&self.known_to(&id).await?) {
            job.copy = None;
        }
        if let Some(resume) = job.entry.resume.as_mut().filter(|copy| is_marked(copy)) {
            let part = job.entry.answer.as_deref().unwrap_or_default();
            let mut kept = self.kept(&format!("{id}/resume/{part}")).await?;
            let what = "The answer that this run waited for";
            *resume = match kept.remove("") {
                Some(value) => value,
                None => withhold_all(resume.take(), what, false),
            };
        }
        job.trigger_kept = rest.trigger_kept;
        job.waits = rest.entry.run.waitpoints.len();
        let run = &mut job.entry.run;
        run.steps = rest.entry.run.steps;
        run.waitpoints = rest.entry.run.waitpoints;
        run.trigger = rest.entry.run.trigger;
        job.entry.frames = rest.entry.frames;
        job.entry.scope = rest.entry.scope;
        job.entry.sizes = rest.entry.sizes;
        job.complete = true;
        job.real = true;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Builder, CORE, Status, Value, Workflow, json};
    use anyhow::Context;
    use ph_store::{Commit, MemoryStore, Store};

    /// A run that waits in a loop after so many items, with more to come.
    async fn long(items: usize, more: usize) -> Result<(Arc<dyn Store>, Workflow, Engine, String)> {
        let (store, flow, engine, run) = start("waitForWebhook", json!({}), items + more).await?;
        for _ in 0..items {
            answer(&engine, &run).await?;
        }
        Ok((store, flow, engine, run))
    }
    async fn start(
        action: &str,
        config: Value,
        items: usize,
    ) -> Result<(Arc<dyn Store>, Workflow, Engine, String)> {
        let step = |id, action, config| json!({"id":id,"key":id,"pieceName":CORE,"pieceVersion":"1","actionName":action,"config":config});
        let flow: Workflow = serde_json::from_value(json!({"id":"flow","definition":{
            "steps":[step("loop","loop",json!({"items":"{{trigger.payload}}"})),
                step("ask",action,config)],
            "edges":[{"id":"a","from":"start","to":"loop","port":"next"},
                {"id":"b","from":"loop","to":"ask","port":"each"}],
            "trigger":{"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"manual"}}}))?;
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let engine = server(&store, &flow)?;
        let payload = json!((0..items).collect::<Vec<_>>());
        let run = engine.run("flow", "one", payload).await?.id;
        Ok((store, flow, engine, run))
    }
    fn server(store: &Arc<dyn Store>, flow: &Workflow) -> Result<Engine> {
        Builder::new(store.clone())
            .workflow(flow.clone())?
            .public_url("https://example.org")?
            .build()
    }
    async fn answer(engine: &Engine, run: &str) -> Result<Status> {
        let state = engine.state(run).await?;
        let wait = state.waiting.context("no wait")?.waitpoint_id;
        engine
            .resume(run, &wait, json!({"body":"an answer"}))
            .await?;
        Ok(engine.drive(run).await?.status)
    }
    fn kept(engine: &Engine) -> (usize, usize) {
        let known = engine.resting.lock();
        (known.rests.len(), known.links.len())
    }

    #[tokio::test]
    async fn only_a_long_history_of_an_unfinished_run_is_kept() -> Result<()> {
        let (_, _, engine, _) = long(3, 1).await?;
        assert_eq!(kept(&engine), (0, 0));

        let (_, _, engine, run) = long(RECORDS, 1).await?;
        assert_eq!(kept(&engine), (1, 1));
        // Of all links, only the one of this wait is not used yet.
        assert_eq!(engine.resting.links(&run).context("links")?.len(), 1);
        assert_eq!(engine.links(&run).await?.len(), RECORDS + 1);
        assert_eq!(answer(&engine, &run).await?, Status::Succeeded);
        assert_eq!(kept(&engine), (0, 0));

        let (_, _, engine, run) = long(RECORDS, 1).await?;
        engine.cancel(&run).await?;
        let run = engine.drive(&run).await?;
        assert_eq!(run.status, Status::Cancelled);
        assert_eq!(run.steps.len(), RECORDS + 2);
        assert_eq!(kept(&engine), (0, 0));

        let (_, _, engine, run) = long(RECORDS, 1).await?;
        engine.clear_run(&run).await?;
        assert_eq!(kept(&engine), (0, 0));
        Ok(())
    }
    #[tokio::test]
    async fn a_run_knows_the_size_of_what_it_has_in_memory() -> Result<()> {
        let (_, _, engine, _) = long(RECORDS, 1).await?;
        let known = engine.resting.lock();
        let entry = &known.rests[0].job.entry;
        assert!(entry.run.steps[1].output.is_null());
        let real = size(&entry.scope["steps"])? + size(&entry.run.steps)?;
        let held = entry.held();
        // The loop and the step that waits did not end, so they count less.
        assert!(real * 9 / 10 < held && held < real, "{held} of {real}");
        assert!(held < entry.kept.bytes, "{held} of {}", entry.kept.bytes);
        Ok(())
    }
    #[tokio::test]
    async fn the_store_decides_after_another_server_had_the_run() -> Result<()> {
        let (store, flow, engine, run) = long(RECORDS, 3).await?;
        assert_eq!(kept(&engine), (1, 1));
        let other = server(&store, &flow)?;
        assert_eq!(answer(&other, &run).await?, Status::Waiting);
        // An open link of a step that finished on the other server.
        let row = engine.open_links(&run).await?;
        assert!(row.is_empty(), "the first server knows only its own link");
        let key = format!("{run}/other");
        let link = json!({"run":run,"waitpoint":"other","path":"ask","leg":0,"kind":"WEBHOOK",
            "state":"OPEN","tokens":[],"expiresAt":null,"resumeAt":null});
        let mut batch = Commit::default();
        batch.put(crate::links::LINKS, &key, link);
        store.commit(batch).await?;
        assert_eq!(answer(&engine, &run).await?, Status::Waiting);
        let open = engine.open_links(&run).await?;
        assert!(open.iter().any(|row| row.key == key));
        assert_eq!(answer(&engine, &run).await?, Status::Succeeded);
        let done = engine.get(&run).await?;
        assert_eq!(done.waitpoints.len(), RECORDS + 3);
        Ok(())
    }
    #[tokio::test]
    async fn an_answer_that_comes_early_is_used_at_the_next_wait() -> Result<()> {
        let (store, _, engine, run) = long(RECORDS, 3).await?;
        // A link of a step that finished, which nobody waits for.
        let path = engine.get(&run).await?.steps[1].path.clone();
        let key = format!("{run}/early");
        let link = json!({"run":run,"waitpoint":"early","path":path,"leg":0,"kind":"WEBHOOK",
            "state":"OPEN","tokens":[],"expiresAt":null,"resumeAt":null,"early":{"body":"early"}});
        engine.resting.opens(&run, &key);
        let mut batch = Commit::default();
        batch.put(crate::links::LINKS, &key, link);
        store.commit(batch).await?;
        assert_eq!(answer(&engine, &run).await?, Status::Waiting);
        // The wait that ended with it leaves its own link unused.
        assert_eq!(engine.resting.links(&run).context("links")?.len(), 2);
        assert_eq!(answer(&engine, &run).await?, Status::Succeeded);
        let done = engine.get(&run).await?;
        let bodies = done
            .steps
            .iter()
            .filter(|step| step.output["body"] == "early");
        assert_eq!(bodies.count(), 1);
        Ok(())
    }
    #[tokio::test]
    async fn a_loop_with_delays_goes_on_from_memory() -> Result<()> {
        let items = RECORDS + 10;
        let delay = json!({"amount":0.001,"unit":"seconds"});
        let (_, _, engine, run) = start("delay", delay, items).await?;
        let mut most = 0;
        while engine.drive(&run).await?.status != Status::Succeeded {
            most = most.max(kept(&engine).0);
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert_eq!(most, 1);
        let done = engine.get(&run).await?;
        assert_eq!(done.steps[0].output["count"], items);
        assert!(done.waitpoints.iter().all(|wait| wait.resolution.is_some()));
        assert_eq!(kept(&engine), (0, 0));
        Ok(())
    }
    #[tokio::test]
    async fn the_histories_together_have_a_limit() -> Result<()> {
        let (_, _, engine, run) = long(RECORDS, 1).await?;
        let small = {
            let known = engine.resting.lock();
            known.rests[0].job.clone()
        };
        let named = |id: &str| {
            let mut job = small.clone();
            job.entry.run.id = id.into();
            job
        };
        let keep = |id, bytes| {
            engine.resting.keep(Rest {
                job: named(id),
                bytes,
            })
        };
        let ids = || {
            let known = engine.resting.lock();
            let ids = known.rests.iter().map(|rest| rest.job.entry.run.id.clone());
            ids.collect::<Vec<_>>()
        };
        keep("too large", BYTES + 1);
        assert_eq!(ids(), [run.as_str()]);
        keep("large", BYTES);
        assert_eq!(ids(), ["large"]);
        assert_eq!(engine.resting.links(&run), None);
        // The run that was dropped goes on from the store.
        assert_eq!(answer(&engine, &run).await?, Status::Succeeded);
        Ok(())
    }
    #[test]
    fn a_link_that_a_step_makes_during_the_scan_is_not_lost() {
        let resting = Resting::default();
        resting.opens("run", "run/new");
        assert_eq!(resting.links("run"), None);
        resting.note_links("run", [("run/old", true), ("run/used", false)].into_iter());
        let open = Some(vec!["run/new".to_owned(), "run/old".to_owned()]);
        assert_eq!(resting.links("run"), open);
        // The store does not have the new one yet.
        resting.note_links("run", [("run/old", false)].into_iter());
        assert_eq!(resting.links("run"), Some(vec!["run/new".to_owned()]));
        resting.settle("run");
        assert_eq!(resting.links("run"), None);
    }
}
