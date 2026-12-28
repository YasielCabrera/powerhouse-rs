//! The tests of a workflow document that nobody has to publish first. They act
//! for the caller, never for the publisher or for this server.
use super::{editor::Webhook, *};
use crate::{
    CORE, Failure, Policy, Schedule, Step, StepRecord, StepStatus, Steps, Trigger,
    blocks::iso,
    documents::{Draft, uses},
    journal::Test,
    redact::Known,
    references,
    template::References,
    versions::Fit,
};
use ph_sdk::DocumentKey;
use std::collections::{BTreeSet, VecDeque};

/// How long the answer to a test waits for the note of it on the document.
const NOTE_LIMIT: Duration = Duration::from_secs(3);
const NOTE_PAUSE: Duration = Duration::from_millis(20);

/// The last test of a block, as its document records it.
pub(super) enum Sample {
    Untested,
    /// The block is another one now.
    Stale,
    Hidden,
    Failed(String),
    Unknown,
    Output {
        run: String,
        at: String,
        output: Value,
        documents: Option<BTreeSet<String>>,
    },
}
impl Sample {
    fn refusal(&self, block: &str) -> String {
        match self {
            Self::Stale => format!("Test {block} first: it changed since its last test"),
            Self::Hidden => format!("Test {block} first: its last test is not visible to you"),
            Self::Failed(_) => format!("Test {block} first: its last test failed"),
            Self::Unknown => format!(
                "Test {block} again: its last test is INDETERMINATE, so it has no confirmed output"
            ),
            Self::Untested | Self::Output { .. } => format!("Test {block} first"),
        }
    }
}
/// The piece and the name of a block.
type Block<'a> = (&'a str, &'a str);
fn block_of(step: &Step) -> Block<'_> {
    (&step.piece_name, &step.action_name)
}
fn trigger_of(trigger: &Trigger) -> Block<'_> {
    (&trigger.piece_name, &trigger.trigger_name)
}
/// A run gets one item of a trigger, and a test gives the whole list.
fn first(output: Value) -> Option<Value> {
    match output {
        Value::Array(items) => items.into_iter().next(),
        output => Some(output),
    }
}
/// The history of a test only names the documents that it read. The next test
/// needs their data, and gets what the caller can read now.
async fn read_again(
    ctx: &RequestContext,
    output: Value,
    block: &str,
    documents: &mut Option<BTreeSet<String>>,
) -> std::result::Result<Value, String> {
    // A payload that a person wrote can name one, too.
    let ids = references::all(&output).into_iter();
    let ids = ids.filter_map(|reference| reference["documentId"].as_str().map(str::to_owned));
    if let Some(documents) = documents {
        documents.extend(ids);
    }
    let read = async |id: String, branch: String| {
        let key = DocumentKey::new(id, branch);
        let document = ctx.read_document(&key, None);
        let mut document = document.await?.as_ph_document();
        Ok(json!({"header":document["header"].take(),"state":document["state"].take()}))
    };
    let output = references::read(output, read).await;
    output.map_err(|error| format!("The last test of {block} read {error}"))
}
/// The steps with a path to this one.
fn before<'a>(draft: &'a Draft, step: &'a str) -> BTreeSet<&'a str> {
    let mut found = BTreeSet::new();
    let mut queue = VecDeque::from([step]);
    while let Some(next) = queue.pop_front() {
        let edges = draft.flow.definition.edges.iter();
        for edge in edges.filter(|edge| edge.to == next) {
            if found.insert(edge.from.as_str()) {
                queue.push_back(&edge.from);
            }
        }
    }
    found
}
/// What the tested step finds of the blocks before it.
struct Before {
    trigger: Value,
    steps: Value,
    documents: Option<BTreeSet<String>>,
}

impl RuntimeGraph {
    pub(super) async fn draft(&self, ctx: &RequestContext, id: &str) -> Result<Draft> {
        let docs = self.engine.documents.as_ref();
        docs.context("workflow not available")?.draft(ctx, id).await
    }
    /// A test uses the connections of the block, and it changes the document.
    async fn may_test(
        &self,
        ctx: &RequestContext,
        id: &str,
        connections: BTreeSet<(bool, &str)>,
    ) -> Result<()> {
        ensure!(self.may(ctx, id, Change::Decide).await?, Fault::FORBIDDEN);
        let docs = self.engine.documents.as_ref();
        let docs = docs.context("workflow not available")?;
        if let Some(reason) = docs.refusal(&connections, &ctx.subject).await? {
            bail!(Fault::FORBIDDEN.because(reason));
        }
        Ok(())
    }
    pub(super) async fn last_test(
        &self,
        ctx: &RequestContext,
        draft: &Draft,
        id: &str,
        block: Block<'_>,
        known: &mut runs::Known,
    ) -> Result<Sample> {
        let Some((run, at)) = draft.tests.get(id) else {
            return Ok(Sample::Untested);
        };
        // An editor of the document can write any ID there.
        let found = self.engine.find(run).await?.filter(|run| {
            run.workflow_id == draft.flow.id
                && run.test_step.as_deref() == Some(id)
                && run.status.terminal()
        });
        let Some(run) = found else {
            return Ok(Sample::Untested);
        };
        if !self.sees_data(ctx, &run, known).await? {
            return Ok(Sample::Hidden);
        }
        let documents = self.engine.documents_of(&run).await?;
        let steps = self.engine.get(&run.id).await?.steps;
        let Some(step) = steps.iter().find(|step| step.step_id == id) else {
            return Ok(Sample::Untested);
        };
        if (step.piece_name.as_str(), step.block_name.as_str()) != block {
            return Ok(Sample::Stale);
        }
        Ok(match step.status {
            StepStatus::Succeeded => Sample::Output {
                run: run.id,
                at: at.clone(),
                output: step.output.clone(),
                documents,
            },
            StepStatus::Failed => Sample::Failed(step.error.clone().unwrap_or_default()),
            StepStatus::Indeterminate => Sample::Unknown,
            _ => Sample::Untested,
        })
    }
    /// The last outputs of the blocks that this step reads, or which one the
    /// caller has to test first.
    async fn before(
        &self,
        ctx: &RequestContext,
        draft: &Draft,
        step: &Step,
        known: &mut runs::Known,
    ) -> Result<std::result::Result<Before, String>> {
        let reads = References::of(&step.config);
        let mut documents = Some(BTreeSet::new());
        let mut join = |more: Option<BTreeSet<String>>| {
            documents = documents.take().zip(more).map(|(all, more)| &all | &more);
        };
        let mut payload = Value::Null;
        let trigger = draft.flow.definition.trigger.as_ref();
        if let Some(t) = trigger.filter(|_| reads.trigger) {
            let block = trigger_of(t);
            match self.last_test(ctx, draft, &t.id, block, known).await? {
                Sample::Output {
                    output,
                    mut documents,
                    ..
                } => {
                    let known = &mut documents;
                    let output = match read_again(ctx, output, "the trigger", known).await {
                        Ok(output) => output,
                        Err(error) => return Ok(Err(error)),
                    };
                    let Some(item) = first(output) else {
                        let empty = "Test the trigger first: its last test returned no items";
                        return Ok(Err(empty.into()));
                    };
                    payload = item;
                    join(documents);
                }
                other => return Ok(Err(other.refusal("the trigger"))),
            }
        }
        let earlier = before(draft, &step.id);
        let mut steps = json!({});
        for other in &draft.flow.definition.steps {
            let fields = reads.steps.get(&other.key);
            let every = reads.every_step && earlier.contains(other.id.as_str());
            if other.id == step.id || (fields.is_none() && !every) {
                continue;
            }
            if other.skip == Some(true) {
                // As in a run.
                steps[&other.key] = json!({"output":null});
                continue;
            }
            let block = block_of(other);
            let sample = self.last_test(ctx, draft, &other.id, block, known).await?;
            let error_only = fields.is_some_and(|f| f.iter().all(|field| field == "error"));
            match sample {
                Sample::Output {
                    output,
                    mut documents,
                    ..
                } => {
                    let name = format!("\"{}\"", other.key);
                    let output = match read_again(ctx, output, &name, &mut documents).await {
                        Ok(output) => output,
                        Err(error) => return Ok(Err(error)),
                    };
                    steps[&other.key] = json!({"output":output});
                    join(documents);
                }
                Sample::Failed(error) if error_only => {
                    steps[&other.key] = json!({"error":error});
                }
                other_sample => {
                    let name = format!("\"{}\"", other.key);
                    return Ok(Err(other_sample.refusal(&name)));
                }
            }
        }
        Ok(Ok(Before {
            trigger: payload,
            steps,
            documents,
        }))
    }
    pub(super) async fn test_draft_step(
        &self,
        ctx: &RequestContext,
        id: &str,
        step: &str,
    ) -> Result<Value> {
        let mut draft = self.draft(ctx, id).await?;
        let found = draft.flow.definition.steps.iter().find(|s| s.id == step);
        let tested = found.with_context(|| format!("Step \"{step}\" not found"))?;
        let connections = uses(&tested.connection_id, &tested.reactor_connection_id);
        self.may_test(ctx, id, connections).await?;
        // The test did not start, so there is no run.
        let refused = |error: String| {
            json!({"runId":null,"status":"FAILED","error":error,"errorName":null,
                "output":null,"durationMs":0})
        };
        let known = &mut runs::Known::new();
        let before = match self.before(ctx, &draft, tested, known).await? {
            Ok(before) => before,
            Err(error) => return Ok(refused(error)),
        };
        if let Some(problem) = &draft.problem {
            return Ok(refused(problem.clone()));
        }
        let block = self.engine.block(tested);
        if let Err(error) = block.and_then(|block| block.validate(id, tested)) {
            return Ok(refused(error.to_string()));
        }
        // A test runs once, and at once.
        draft.flow.policy = Policy::default();
        for step in &mut draft.flow.definition.steps {
            step.retry = None;
        }
        let test = Test {
            step: step.to_owned(),
            outputs: before.steps,
            documents: before.documents,
            person: Some(ctx.subject.clone()),
            flow: Arc::new(draft.flow),
        };
        let run = self.engine.preview(before.trigger, test).await?;
        let answer = self.tested(ctx, &run.id, known).await?;
        self.test_is_noted(ctx, id, step, &run.id).await?;
        Ok(answer)
    }
    /// The document names the test right after its run ended. The next test can
    /// need it, so the answer waits for it.
    async fn test_is_noted(
        &self,
        ctx: &RequestContext,
        id: &str,
        step: &str,
        run: &str,
    ) -> Result<()> {
        if !self.engine.state(run).await?.status.terminal() {
            return Ok(());
        }
        let end = ph_rt::time::Instant::now() + NOTE_LIMIT;
        while let Ok(draft) = self.draft(ctx, id).await {
            let noted = draft.tests.get(step).is_some_and(|(noted, _)| noted == run);
            if noted || !self.pause(ctx, end, NOTE_PAUSE).await? {
                break;
            }
        }
        Ok(())
    }
    pub(super) async fn test_draft_trigger(
        &self,
        ctx: &RequestContext,
        id: &str,
        a: &Value,
    ) -> Result<Value> {
        let draft = self.draft(ctx, id).await?;
        let trigger = draft.flow.definition.trigger.as_ref();
        let t = trigger.context("Workflow has no trigger")?;
        let connections = uses(&t.connection_id, &t.reactor_connection_id);
        self.may_test(ctx, id, connections.clone()).await?;
        let started = self.engine.store.now_ms().await?;
        let mut documents = BTreeSet::new();
        let sample = match (t.piece_name.as_str(), t.trigger_name.as_str()) {
            (CORE, "manual") => {
                let payload = a.get("payload").filter(|v| !v.is_null());
                Ok(payload.cloned().unwrap_or(json!({})))
            }
            (CORE, "schedule") => Schedule::parse(&t.config)
                .and_then(|schedule| schedule.payload(started, started))
                .map_err(|e| Failure::new("Error", e.to_string())),
            (CORE, "webhook") => {
                let seconds = a["timeoutSeconds"].as_u64().unwrap_or(300).clamp(1, 300);
                let mut limit = Duration::from_secs(seconds);
                if let Some(most) = self.options.wait_limit {
                    limit = limit.min(most);
                }
                let hook = Webhook::Draft(t.config.clone());
                self.engine.webhook_path_of(id, t).await?;
                let waits = self.engine.previews.receive(id, hook, limit);
                let answer = tokio::select! {
                    answer = waits => answer,
                    _ = self.options.shutdown.cancelled() => bail!("Trigger test stopped: the server stops"),
                };
                // This took some time.
                self.may_test(ctx, id, connections).await?;
                answer.map_err(|e| Failure::new("Error", e.to_string()))
            }
            (piece, name) => {
                ensure!(
                    self.engine.trigger_block(t).is_some(),
                    "this server does not have the trigger {name} of {piece} {}",
                    t.piece_version
                );
                let (engine, person) = (&self.engine, &ctx.subject);
                engine
                    .test_draft_hook(&draft.flow, t, person, &mut documents)
                    .await?
            }
        };
        // The history and the answer are without secrets.
        let known = Known::default();
        let sample = sample.map_err(|failure| known.failure(failure));
        let sample = sample.and_then(|output| {
            let output = known.value(&output);
            let size = serde_json::to_vec(&output).map_or(usize::MAX, |bytes| bytes.len());
            match size <= self.engine.limits.output_bytes {
                true => Ok(output),
                false => Err(Failure::new("Error", "sample too large")),
            }
        });
        if let Ok(output) = &sample
            && crate::events::kind(t)
        {
            let items = output
                .as_array()
                .map_or(std::slice::from_ref(output), |v| v);
            documents.extend(items.iter().flat_map(crate::events::documents));
        }
        let run = self
            .trigger_run(ctx, &draft, t, started, sample.as_ref())
            .await?;
        let run_id = run.id.clone();
        self.engine.keep_run(run, &documents).await?;
        self.engine.note_test(id, &t.id, &run_id).await;
        sample.map_err(|failure| anyhow::anyhow!("{failure}"))
    }
    async fn trigger_run(
        &self,
        ctx: &RequestContext,
        draft: &Draft,
        t: &Trigger,
        started: u64,
        sample: std::result::Result<&Value, &Failure>,
    ) -> Result<Run> {
        let failure = sample.err();
        let unknown = failure.is_some_and(|failure| failure.indeterminate);
        let error = failure.map(|failure| failure.message.clone());
        let now = self.engine.store.now_ms().await?;
        let id = Uuid::now_v7().to_string();
        let output = sample.ok().cloned().unwrap_or(Value::Null);
        // An erasure of the document finds the run with this.
        let event = crate::events::kind(t).then(|| first(output.clone()));
        let fits = self.engine.trigger_version(t);
        let (version, version_match, version_note) = Fit::parts(fits, &t.piece_version);
        let step = StepRecord {
            step_id: t.id.clone(),
            piece_name: t.piece_name.clone(),
            piece_version: version,
            block_name: t.trigger_name.clone(),
            key: "trigger".into(),
            status: match failure {
                None => StepStatus::Succeeded,
                Some(_) if unknown => StepStatus::Indeterminate,
                Some(_) => StepStatus::Failed,
            },
            path: t.id.clone(),
            input: t.config.clone(),
            output,
            port: failure.is_none().then(|| "next".into()),
            error_name: failure.map(|failure| failure.name.clone()),
            error: error.clone(),
            attempts: 1,
            started_at: started,
            ended_at: Some(now),
            effect: crate::Effect::Read,
            config_hash: String::new(),
            idempotency_key: id.clone(),
            settled: None,
            version_match,
            version_note,
        };
        let mut steps = Steps::default();
        steps.push(step);
        let flow = &draft.flow;
        Ok(Run {
            workflow_name: self.engine.title(flow),
            workflow_id: flow.id.clone(),
            workflow_version: flow.version.unwrap_or(1),
            drive_id: self.engine.drives(&flow.id).await?.pop_first(),
            trigger_kind: "test".into(),
            test_step: Some(t.id.clone()),
            revision: crate::digest(flow)?,
            status: match failure {
                None => Status::Succeeded,
                Some(_) => Status::Failed,
            },
            fired_at: started,
            deadline: None,
            finished_at: Some(now),
            trigger: event.flatten().unwrap_or(Value::Null),
            steps,
            waiting: None,
            waitpoints: vec![],
            error: error.map(|error| match unknown {
                true => format!("This test is INDETERMINATE: {error}"),
                false => error,
            }),
            error_name: failure.map(|failure| failure.name.clone()),
            previous: None,
            response: None,
            leg: 0,
            parent: None,
            documents_recorded: true,
            publisher: Some(ctx.subject.clone()),
            id,
        })
    }
    /// The address for a sender. It exists before the workflow is published, so
    /// that somebody can test the trigger, and accepts a delivery only then.
    pub(super) async fn draft_webhook(&self, ctx: &RequestContext, id: &str) -> Result<Value> {
        let draft = self.draft(ctx, id).await?;
        let Some(trigger) = &draft.flow.definition.trigger else {
            return Ok(Value::Null);
        };
        let path = self.engine.webhook_path_of(id, trigger).await?;
        Ok(path.map_or(Value::Null, |path| self.webhook_record(id, &path, false)))
    }
    pub(super) async fn draft_output(
        &self,
        ctx: &RequestContext,
        id: &str,
        step: &str,
    ) -> Result<std::result::Result<Value, Value>> {
        let draft = self.draft(ctx, id).await?;
        let d = &draft.flow.definition;
        let trigger = d.trigger.as_ref().filter(|t| t.id == step);
        let found = d.steps.iter().find(|s| s.id == step);
        let (block, version, kind) = match (trigger, found) {
            (Some(t), _) => (trigger_of(t), &t.piece_version, "trigger"),
            (None, Some(s)) => (block_of(s), &s.piece_version, "action"),
            _ => bail!("Step \"{step}\" not found"),
        };
        let known = &mut runs::Known::new();
        if let Sample::Output {
            run, at, output, ..
        } = self.last_test(ctx, &draft, step, block, known).await?
        {
            let sample = match trigger {
                Some(_) => first(output).unwrap_or(Value::Null),
                None => output,
            };
            return Ok(Ok(json!({"sample":sample,"testedAt":at,"runId":run})));
        }
        let (piece, name) = block;
        let config = trigger
            .map(|t| &t.config)
            .or_else(|| found.map(|s| &s.config));
        Ok(Err(
            json!({"pieceName":piece,"pieceVersion":version,"name":name,"kind":kind,"config":config}),
        ))
    }
}
impl Engine {
    /// Tell the editors where the last test of a block is. The test counts also
    /// if this fails.
    pub(crate) async fn note_test(&self, workflow: &str, block: &str, run: &str) {
        let Some(docs) = &self.documents else { return };
        let noted = async {
            let at = iso(self.store.now_ms().await?)?;
            let input = json!({"id":block,"runId":run,"testedAt":at});
            let action = ph_sdk::Action::new("SET_LAST_TEST", input);
            docs.write(workflow, vec![action]).await
        };
        if let Err(error) = noted.await {
            tracing::warn!(workflow, %error, "the last test of a block could not be recorded");
        }
    }
}
