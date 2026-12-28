use super::*;
use crate::{
    CORE, Definition, Resolution, StepRecord, VersionMatch, WaitKind,
    blocks::iso,
    history::{ANSWER, Detail, View},
    index::{Feed, List, Place},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    hash::{DefaultHasher, Hash, Hasher},
};

pub(super) const HIDDEN: &str =
    "This run has data of a document that you cannot read, so only its status is shown";

/// `path` is empty for a step outside loops.
fn step_record(s: &StepRecord, path: Option<&str>) -> Result<Value> {
    let matched = match s.version_match {
        None if s.piece_name == CORE => VersionMatch::Installed,
        matched => matched.unwrap_or(VersionMatch::Exact),
    };
    Ok(json!({
        "stepId":s.step_id,"stepKey":s.key,"key":s.key,"path":path,
        "pieceName":s.piece_name,"blockName":s.block_name,"pieceVersion":s.piece_version,
        "pieceSource":"local","versionMatch":matched,"versionNote":s.version_note,"status":s.status,"input":s.input,"output":s.output,
        "port":s.port,"error":s.error,"errorName":s.error_name,
        "startedAt":iso(s.started_at)?,"endedAt":s.ended_at.map(iso).transpose()?
    }))
}
/// Whether a router with these settings has this port. An expression gives the
/// branches only in a run, so there each number can be one.
fn routes(config: &Value, port: &str) -> bool {
    let Some(number) = port.strip_prefix("branch_") else {
        return matches!(port, "otherwise" | "error");
    };
    if !number.starts_with(|c: char| matches!(c, '1'..='9'))
        || !number.bytes().all(|b| b.is_ascii_digit())
    {
        return false;
    }
    match &config["branches"] {
        Value::Null => false,
        Value::Array(branches) => number.parse::<usize>().is_ok_and(|n| n <= branches.len()),
        _ => true,
    }
}
/// The most edges that the warnings of a run name.
const NAMED: usize = 20;
/// The most bytes of a name in the warning about an edge.
const NAME: usize = 100;

fn cut(name: &str) -> Cow<'_, str> {
    match name.len() > NAME {
        true => format!("{}…", &name[..name.floor_char_boundary(NAME)]).into(),
        false => name.into(),
    }
}
/// The warnings that fit in the answer, and the number of the others.
fn fitting(notes: impl IntoIterator<Item = String>, budget: &mut usize) -> (Vec<String>, usize) {
    let (mut fitting, mut others) = (vec![], 0);
    for note in notes {
        match budget.checked_sub(note.len()) {
            Some(rest) => {
                *budget = rest;
                fitting.push(note);
            }
            None => others += 1,
        }
    }
    (fitting, others)
}
/// A port of a step, in a size that does not depend on its names.
fn exit(step: &str, port: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    (step, port).hash(&mut hasher);
    hasher.finish()
}
/// The edges of a workflow that leave on a port that their block never takes.
/// The steps behind such an edge do not run, and the run can succeed.
#[derive(Default)]
struct Unused {
    /// Where the first ones leave, with the sentence of TypeScript for each.
    named: Vec<(u64, String)>,
    /// Where the others leave.
    others: Vec<u64>,
}
/// Those of each workflow and revision in one answer.
type Flows = BTreeMap<(String, String), Unused>;
impl Unused {
    /// `ports_of` gives the ports of a block that is installed.
    fn of(flow: &Definition, ports_of: impl Fn([&str; 4]) -> Option<Vec<String>>) -> Self {
        let steps: BTreeMap<_, _> = flow.steps.iter().map(|s| (s.id.as_str(), s)).collect();
        let mut known = BTreeMap::new();
        let mut seen = BTreeSet::new();
        let mut unused = Self::default();
        for edge in &flow.edges {
            let trigger = flow.trigger.as_ref().filter(|t| t.id == edge.from);
            let step = steps.get(edge.from.as_str()).copied();
            let step = step.filter(|_| trigger.is_none());
            let (key, block) = if let Some(t) = trigger {
                let block = [&*t.piece_name, &*t.piece_version, &*t.trigger_name];
                ("trigger", block)
            } else if let Some(s) = step {
                let block = [&*s.piece_name, &*s.piece_version, &*s.action_name];
                (&*s.key, block)
            } else {
                continue;
            };
            let [piece, version, name] = block;
            let kind = if step.is_some() { "action" } else { "trigger" };
            let port = edge.port.as_str();
            let takes = match step {
                // A run goes on at this port of a step that is turned off.
                Some(step) if step.skip == Some(true) && port == "next" => true,
                Some(step) if step.is_core("router") => routes(&step.config, port),
                _ => {
                    let ports = known
                        .entry(edge.from.as_str())
                        .or_insert_with(|| ports_of([piece, version, name, kind]));
                    ports
                        .as_ref()
                        .is_none_or(|ports| ports.iter().any(|own| own == port))
                }
            };
            // Two edges can differ only in their conditions.
            if takes || !seen.insert((edge.from.as_str(), edge.to.as_str(), port)) {
                continue;
            }
            let left = exit(&edge.from, port);
            if unused.named.len() == NAMED {
                unused.others.push(left);
                continue;
            }
            let target = steps.get(edge.to.as_str());
            let target = target.map_or("trigger", |step| step.key.as_str());
            let [key, target, port] = [key, target, port].map(cut);
            let [piece, version, name] = block.map(cut);
            let note = format!(
                "Edge from \"{key}\" to \"{target}\" leaves on port \"{port}\", which {piece}@{version} {kind} \"{name}\" never takes"
            );
            unused.named.push((left, note));
        }
        unused
    }
    /// The warnings for one run, as far as they fit in its answer. An edge has
    /// none if its step did leave on this port, for example because another
    /// version of its piece was installed then.
    fn notes(&self, view: &View, budget: &mut usize) -> Vec<String> {
        if self.named.is_empty() {
            return vec![];
        }
        let records = view.run.steps.iter().chain(&view.latest);
        let taken = records.filter_map(|s| Some(exit(&s.step_id, s.port.as_deref()?)));
        let taken: BTreeSet<_> = taken.collect();
        let others = self.others.iter().filter(|left| !taken.contains(*left));
        let named = self.named.iter().filter(|(left, _)| !taken.contains(left));
        let (mut notes, more) = fitting(named.map(|(_, note)| note.clone()), budget);
        let rest = others.count() + more;
        if rest > 0 {
            notes.push(format!(
                "Edges on ports that their blocks never take, not listed here: {rest}"
            ));
        }
        notes
    }
}
impl View {
    /// `unused` has the warnings about edges that this run can never take.
    fn runtime_record(&self, unused: &[String], budget: &mut usize) -> Result<Value> {
        let run = &self.run;
        let mut steps = vec![];
        for step in &run.steps {
            let path = (!step.is_own()).then_some(step.path.as_str());
            steps.push(step_record(step, path)?);
            if step.is_own() && step.is_core_loop() {
                let body = format!("{}[", step.path);
                let last = self.latest.iter().filter(|s| s.path.starts_with(&body));
                for step in last {
                    steps.push(step_record(step, None)?);
                }
            }
        }
        let mut waits = vec![];
        for wait in run.waitpoints.iter().chain(&run.waiting) {
            if wait.kind != WaitKind::Retry {
                let other = self.waited.iter().find(|step| wait.is_of(step));
                let step = other.map_or_else(|| wait.step(run), Ok)?;
                waits.push(wait.record_of(run, step)?);
            }
        }
        let name = if run.workflow_name.is_empty() {
            &run.workflow_id
        } else {
            &run.workflow_name
        };
        let shown = run.steps.iter().chain(&self.latest);
        let fallbacks = shown.filter(|s| s.version_match == Some(VersionMatch::Fallback));
        let fallbacks: BTreeSet<_> = fallbacks
            .map(|s| {
                let (key, version) = (&s.key, &s.piece_version);
                format!("Step \"{key}\" ran {version}, a fallback for the version it pins")
            })
            .collect();
        let (mut warnings, others) = fitting(fallbacks, budget);
        if others > 0 {
            warnings.push(format!(
                "Steps that ran a fallback version, not listed here: {others}"
            ));
        }
        warnings.extend_from_slice(unused);
        let error_name = run.error_name.as_ref().or(self.error_name.as_ref());
        Ok(json!({
            "id":run.id,"runId":run.id,"workflowId":run.workflow_id,"workflowName":name,
            "workflowVersion":run.workflow_version.max(1),
            "triggerKind":run.trigger_kind,"triggerPayload":run.trigger,"status":run.status,
            "error":run.error,"errorName":error_name,
            "startedAt":iso(run.fired_at)?,"endedAt":run.finished_at.map(iso).transpose()?,
            "rerunOf":run.previous,"warnings":warnings.len(),"warningNotes":warnings,"steps":steps,"waitpoints":waits,
            "iterationsTotal":self.iterations
        }))
    }
}
impl Run {
    /// The answer of the runtime schema, with all steps that this value has. It
    /// has no warnings about the edges of the workflow.
    pub fn runtime_record(&self) -> Result<Value> {
        View::of(self.clone()).runtime_record(&[], &mut { usize::MAX })
    }
    fn cursor(&self) -> Result<String> {
        Ok(B64.encode(serde_json::to_vec(&(iso(self.fired_at)?, &self.id))?))
    }
}
fn decode(s: &str) -> Result<(u64, String)> {
    ensure!(s.len() <= 4096, "Invalid runs cursor");
    let (time, id): (String, String) = serde_json::from_slice(&B64.decode(s)?)?;
    Ok((
        chrono::DateTime::parse_from_rfc3339(&time)?
            .timestamp_millis()
            .try_into()?,
        id,
    ))
}

/// Which documents the caller can read, for the time of one request.
pub(super) type Known = BTreeMap<String, bool>;
async fn opens(ctx: &RequestContext, id: &str, known: &mut Known) -> Result<bool> {
    if let Some(answer) = known.get(id) {
        return Ok(*answer);
    }
    let answer = ctx.can_open(id).await?;
    known.insert(id.to_owned(), answer);
    Ok(answer)
}

impl RuntimeGraph {
    /// Whether the caller may see the data of these documents. Data of unknown
    /// documents is only for administrators.
    pub(super) async fn sees_documents(
        &self,
        ctx: &RequestContext,
        documents: Option<&BTreeSet<String>>,
        known: &mut Known,
    ) -> Result<bool> {
        if ctx.is_operator()? {
            return Ok(true);
        }
        let Some(documents) = documents else {
            return Ok(false);
        };
        for id in documents {
            if !opens(ctx, id, known).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    /// The workflow is not checked here. A caller must have read `run` before,
    /// because the documents are recorded before the run gets their data.
    pub(super) async fn sees_data(
        &self,
        ctx: &RequestContext,
        run: &Run,
        known: &mut Known,
    ) -> Result<bool> {
        let documents = self.engine.documents_of(run).await?;
        if !self.sees_documents(ctx, documents.as_ref(), known).await? {
            return Ok(false);
        }
        if run.fired_from_outside() && !ctx.is_operator()? {
            // Whoever started the run chose these names, so they need not be
            // documents.
            for id in crate::events::documents(&run.trigger) {
                if !opens(ctx, &id, known).await? && ctx.is_document(&id).await? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
    async fn may_see(&self, ctx: &RequestContext, run: &Run, known: &mut Known) -> Result<bool> {
        Ok(self.reads(ctx, &run.workflow_id).await? && self.sees_data(ctx, run, known).await?)
    }
    /// The answer of the runtime schema for a run that the caller may see. As in
    /// TypeScript, only a run that waits or ended has warnings about its edges.
    /// A run whose definition the store no longer has gets none.
    async fn record(&self, view: &View, flows: &mut Flows, budget: &mut usize) -> Result<Value> {
        let run = &view.run;
        if run.test_step.is_some() || !(run.status.terminal() || run.paused()) {
            return view.runtime_record(&[], budget);
        }
        let unused = match flows.entry((run.workflow_id.clone(), run.revision.clone())) {
            Entry::Occupied(known) => known.into_mut(),
            Entry::Vacant(place) => {
                let flow = self.engine.pinned(run).await?;
                let unused =
                    flow.map(|flow| Unused::of(&flow.definition, |block| self.ports(block)));
                place.insert(unused.unwrap_or_default())
            }
        };
        let notes = unused.notes(view, budget);
        view.runtime_record(&notes, budget)
    }
    /// A run, if the caller may see it.
    async fn visible(
        &self,
        ctx: &RequestContext,
        id: &str,
        detail: Detail,
        budget: &mut usize,
        known: &mut Known,
    ) -> Result<Option<View>> {
        let before = *budget;
        let Some(mut view) = self.engine.view(id, detail, budget).await? else {
            return Ok(None);
        };
        view.run = self.engine.live(view.run);
        if !self.may_see(ctx, &view.run, known).await? {
            *budget = before;
            return Ok(None);
        }
        view.shrink_run(budget)?;
        Ok(Some(view))
    }
    /// The answer for a run that the caller must not see is the same as for one
    /// that does not exist. The run has no steps.
    pub(super) async fn run_to_change(
        &self,
        ctx: &RequestContext,
        id: &str,
        what: Change,
    ) -> Result<Run> {
        let run = self.engine.find(id).await?;
        let run = run.context("workflow run not found")?;
        ensure!(
            self.may_see(ctx, &run, &mut Known::new()).await?,
            "workflow run not found"
        );
        ensure!(
            self.may(ctx, &run.workflow_id, what).await?,
            Fault::FORBIDDEN
        );
        Ok(run)
    }
    /// The state of a run after the time that a request may wait for it.
    pub(super) async fn result(&self, ctx: &RequestContext, id: &str) -> Result<Value> {
        let settled = |run: &Run| run.status.terminal() || run.paused();
        let _ = self.engine.watch(id, self.limit(), settled).await?;
        self.shown(ctx, id).await
    }
    /// The result of an action. The workflow can have read documents that the
    /// caller may not read.
    pub(super) async fn shown(&self, ctx: &RequestContext, id: &str) -> Result<Value> {
        let mut budget = ANSWER;
        let view = self.engine.view(id, Detail::Iterations, &mut budget);
        let mut view = view.await?.context("workflow run not found")?;
        if !self.sees_data(ctx, &view.run, &mut Known::new()).await? {
            let run = &mut view.run;
            run.trigger = Value::Null;
            run.steps.clear();
            run.waiting = None;
            run.waitpoints.clear();
            run.error = Some(HIDDEN.into());
            run.error_name = None;
            view.error_name = None;
            view.iterations = None;
            view.shrink_run(&mut budget)?;
            return view.runtime_record(&[], &mut budget);
        }
        view.shrink_run(&mut budget)?;
        self.record(&view, &mut Flows::new(), &mut budget).await
    }
    /// Whether the caller can read the workflow of a run, and it is in the
    /// requested drive. A document can have moved since the run.
    async fn wants(&self, ctx: &RequestContext, run: &Place, drive: Option<&str>) -> Result<bool> {
        if !self.reads(ctx, &run.workflow_id).await? {
            return Ok(false);
        }
        let Some(drive) = drive else { return Ok(true) };
        if self.engine.entry(&run.workflow_id).is_none() {
            return Ok(run.drive_id.as_deref() == Some(drive));
        }
        Ok(ctx.can_open(drive).await?
            && self.engine.drives(&run.workflow_id).await?.contains(drive))
    }
    /// The runs that the filters of a list choose. None for a caller who can see
    /// no run.
    async fn matching(
        &self,
        ctx: &RequestContext,
        list: List,
        a: &Value,
        end: Option<(u64, String)>,
    ) -> Result<Option<Feed>> {
        if !self.sees_anything(ctx) {
            return Ok(None);
        }
        let kinds = a["excludeTriggerKinds"].as_array();
        let mut runs = self.engine.groups(list, a["workflowId"].as_str()).await?;
        // For each workflow, whether its runs are in the answer.
        let mut wanted = BTreeMap::new();
        for group in std::mem::take(&mut runs.groups) {
            let place = &group.place;
            if kinds.is_some_and(|kinds| kinds.iter().any(|v| v == &place.trigger_kind)) {
                continue;
            }
            let scope = (place.workflow_id.clone(), place.drive_id.clone());
            let want = match wanted.get(&scope) {
                Some(want) => *want,
                None => self.wants(ctx, place, a["driveId"].as_str()).await?,
            };
            wanted.insert(scope, want);
            if want {
                runs.groups.push(group);
            }
        }
        runs.feed(end).await.map(Some)
    }
    /// Only the runs of one page are read, and those before its end that the
    /// caller must not see. The cursor uses the same timestamp and id pair as
    /// the TypeScript runtime.
    pub(super) async fn runs(&self, ctx: &RequestContext, field: &str, a: &Value) -> Result<Value> {
        // One answer for each document of this request.
        let mut known = Known::new();
        let mut budget = ANSWER;
        let mut flows = Flows::new();
        if field == "run" {
            let (id, detail) = (text(a, "id")?, Detail::Iterations);
            let view = self.visible(ctx, id, detail, &mut budget, &mut known);
            return match view.await? {
                Some(view) => self.record(&view, &mut flows, &mut budget).await,
                None => Ok(Value::Null),
            };
        }
        if let Some(id) = a["workflowId"].as_str() {
            ensure!(self.reads(ctx, id).await?, super::hidden());
        }
        let paging = field == "runsPage";
        let size = match field {
            "runsPage" => &a["paging"]["limit"],
            "waitingRuns" => &a["first"],
            _ => &a["limit"],
        }
        .as_i64()
        .unwrap_or(match field {
            "runsPage" => 25,
            "waitingRuns" => 50,
            _ => 100,
        })
        .clamp(1, if paging { 100 } else { 1000 }) as usize;
        let cursor = a["paging"]["cursor"]
            .as_str()
            .map(decode)
            .transpose()
            .context("Invalid runs cursor")?;
        let list = match field {
            "waitingRuns" => List::Waiting,
            _ => List::All,
        };
        let paged = cursor.is_some();
        let mut runs = self.matching(ctx, list, a, cursor).await?;
        // Neither the size of the page nor its cursor counts a hidden run. As in
        // TypeScript, a list leaves out the steps of loop bodies.
        let mut page = vec![];
        while page.len() <= size
            && let Some(runs) = &mut runs
            && let Some(place) = runs.next().await?
        {
            let view = self.visible(ctx, &place.id, Detail::Own, &mut budget, &mut known);
            if let Some(view) = view.await?
                && (field != "waitingRuns" || view.run.waiting.is_some())
            {
                page.push(view);
            }
        }
        let more = page.len() > size;
        page.truncate(size);
        let next = page.last().map(|view| view.run.cursor()).transpose()?;
        let mut rows = vec![];
        for view in &page {
            rows.push(self.record(view, &mut flows, &mut budget).await?);
        }
        if paging {
            Ok(json!({"items":rows,"hasPreviousPage":paged,"hasNextPage":more,"cursor":next}))
        } else {
            Ok(json!(rows))
        }
    }
    pub(super) async fn resolve_waitpoint(&self, ctx: &RequestContext, a: &Value) -> Result<Value> {
        let id = text(a, "waitpointId")?;
        let run = if self.sees_anything(ctx) {
            self.engine.waiting_for(id).await?
        } else {
            None
        };
        let visible = match &run {
            Some(run) => {
                self.reads(ctx, &run.workflow_id).await?
                    && self.sees_data(ctx, run, &mut Known::new()).await?
            }
            None => false,
        };
        let run = run
            .filter(|_| visible)
            .context("pending waitpoint not found")?;
        ensure!(
            self.may(ctx, &run.workflow_id, Change::Decide).await?,
            Fault::FORBIDDEN
        );
        let approved = a["approved"].as_bool().context("missing decision")?;
        let payload = json!({"body":{"approved":approved,"reason":a["reason"],"decidedBy":ctx.subject.address},
            "queryParams":{"action":if approved{"approve"}else{"disapprove"}},"headers":{}});
        let resumed = self.engine.resume(&run.id, id, payload).await?;
        let w = resumed
            .waitpoints
            .iter()
            .find(|w| w.waitpoint_id == id && w.resolution == Some(Resolution::Consumed))
            .context("decision not persisted")?;
        let step = self.engine.waited_step(&resumed.id, w).await?;
        w.record_of(&resumed, &step)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every piece here leaves its blocks only on `true`.
    fn unused(steps: &[Value], edges: &[[&str; 3]]) -> Unused {
        let edges = edges.iter().enumerate();
        let edges: Vec<_> = edges
            .map(
                |(n, [from, port, to])| json!({"id":n.to_string(),"from":from,"to":to,"port":port}),
            )
            .collect();
        let flow = json!({"steps":steps,"edges":edges});
        let flow: Definition = serde_json::from_value(flow).unwrap();
        Unused::of(&flow, |_| Some(vec!["true".into()]))
    }
    fn step(key: &str, piece: &str, name: &str) -> Value {
        json!({"id":key,"key":key,"pieceName":piece,"pieceVersion":"1.0.0","actionName":name})
    }
    /// A run whose steps left on these ports.
    fn view(left: &[[&str; 2]]) -> View {
        let steps = left.iter().map(|[id, port]| {
            json!({"stepId":id,"key":id,"path":id,"pieceName":"mail","blockName":"send",
                "status":"SUCCEEDED","input":null,"output":null,"port":port,"attempts":1,
                "startedAt":1,"effect":"PURE","configHash":"","idempotencyKey":""})
        });
        let steps: Vec<_> = steps.collect();
        let run = json!({"id":"run","workflowId":"flow","revision":"1","status":"SUCCEEDED",
            "firedAt":1,"trigger":null,"steps":steps});
        View::of(serde_json::from_value(run).unwrap())
    }

    #[test]
    fn the_warnings_about_edges_have_a_limit() {
        let mut one = step("one", "mail", "send");
        one["pieceVersion"] = json!("1".repeat(1_000_000));
        let ports: Vec<_> = (0..4096)
            .map(|n| format!("{n}-{}", "é".repeat(500)))
            .collect();
        let edges: Vec<_> = ports
            .iter()
            .map(|port| ["one", port.as_str(), "two"])
            .collect();
        let unused = unused(&[one, step("two", "mail", "send")], &edges);
        let mut budget = ANSWER;
        let notes = unused.notes(&view(&[]), &mut budget);
        assert_eq!(notes.len(), NAMED + 1);
        let bytes: usize = notes[..NAMED].iter().map(String::len).sum();
        assert!(bytes < NAMED * 500, "{bytes}");
        assert_eq!(budget, ANSWER - bytes);
        assert!(notes[0].starts_with("Edge from \"one\" to \"two\" leaves on port \"0-éé"));
        assert!(notes[NAMED].ends_with("not listed here: 4076"));

        // The rows of a list share one budget.
        let mut budget = bytes + 10;
        assert_eq!(unused.notes(&view(&[]), &mut budget).len(), NAMED + 1);
        let notes = unused.notes(&view(&[]), &mut budget);
        assert_eq!(notes.len(), 1);
        assert!(notes[0].ends_with("not listed here: 4096"));
    }

    #[test]
    fn the_warnings_about_versions_are_part_of_the_answer() {
        let mut view = view(&[["one", "next"], ["two", "next"]]);
        for index in 0..2 {
            view.run.steps.change(index).version_match = Some(VersionMatch::Fallback);
        }
        let notes = |budget: &mut usize| {
            let record = view.runtime_record(&["about an edge".into()], budget);
            record.unwrap()["warningNotes"].take()
        };
        let mut budget = ANSWER;
        let all = notes(&mut budget);
        let bytes = |at: usize| all[at].as_str().unwrap().len();
        assert_eq!(budget, ANSWER - bytes(0) - bytes(1));
        assert_eq!(all[2], "about an edge");
        let mut budget = bytes(0);
        let rest = "Steps that ran a fallback version, not listed here: 1";
        assert_eq!(notes(&mut budget), json!([all[0], rest, "about an edge"]));
        assert_eq!(budget, 0);
    }

    #[test]
    fn an_edge_that_a_run_took_has_no_warning() {
        let steps = ["one", "two", "three"].map(|key| step(key, "mail", "send"));
        let unused = unused(&steps, &[["one", "sent", "two"], ["two", "sent", "three"]]);
        let count = |left: &[[&str; 2]]| {
            let mut budget = ANSWER;
            unused.notes(&view(left), &mut budget).len()
        };
        assert_eq!(count(&[]), 2);
        assert_eq!(count(&[["one", "sent"], ["two", "next"]]), 1);
        assert_eq!(count(&[["one", "sent"], ["two", "sent"]]), 0);
    }

    #[test]
    fn a_step_that_is_turned_off_leaves_on_next() {
        let edges = [["one", "next", "two"], ["one", "sent", "two"]];
        for name in ["branch", "router", "send"] {
            let mut one = step("one", CORE, name);
            let two = step("two", "mail", "send");
            assert_eq!(unused(&[one.clone(), two.clone()], &edges).named.len(), 2);
            one["skip"] = json!(true);
            assert_eq!(unused(&[one, two], &edges).named.len(), 1, "{name}");
        }
    }
}
