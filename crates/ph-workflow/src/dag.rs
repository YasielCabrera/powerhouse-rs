use crate::{
    Definition, Edge, Failure, Frame, Iteration, Journal, Past, Result, Run, Step, StepRecord,
    StepStatus, Value, condition,
    history::{iteration, size},
    json,
};
use anyhow::{Context, bail};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// As in TypeScript, the size of the iterations in the output of a loop. The
/// step records show the others.
const ITERATION_BYTES: usize = 240 * 1024;
/// A limit of the engine, because each loop in a loop needs a frame.
const NESTING: usize = 16;

/// Steps under "each" are executed once for every item. A downstream join
/// reachable on the loop's "next" port belongs to the enclosing graph.
fn reachable(d: &Definition, id: &str, each: bool) -> BTreeSet<String> {
    walk(d, id, each).into_iter().collect()
}
/// The same steps, the nearest first.
fn walk(d: &Definition, id: &str, each: bool) -> Vec<String> {
    let mut queue = d
        .edges
        .iter()
        .filter(|e| e.from == id && (e.port == "each") == each)
        .map(|e| e.to.clone())
        .collect::<VecDeque<_>>();
    let mut seen = vec![];
    while let Some(s) = queue.pop_front() {
        if s == id || seen.contains(&s) {
            continue;
        }
        queue.extend(d.edges.iter().filter(|e| e.from == s).map(|e| e.to.clone()));
        seen.push(s);
    }
    seen
}
pub(crate) fn body(d: &Definition, id: &str) -> BTreeSet<String> {
    let mut each = reachable(d, id, true);
    let after = reachable(d, id, false);
    each.retain(|s| !after.contains(s));
    each
}
/// Refuse a loop whose body has a second way in, or leads back to the loop. Its
/// steps would run at the wrong time, or never. The texts are those of
/// `loopStructure` in TypeScript.
pub(crate) fn check_loops(d: &Definition) -> Result<()> {
    let key = |id: &str| {
        let step = d.steps.iter().find(|s| s.id == id);
        step.map_or_else(|| id.to_owned(), |s| s.key.clone())
    };
    for owner in d.steps.iter().filter(|s| s.is_core("loop")) {
        let name = &owner.key;
        let each = |e: &Edge| e.from == owner.id && e.port == "each";
        let body = walk(d, &owner.id, true);
        let leads_back = |id: &&String| d.edges.iter().any(|e| e.from == **id && e.to == owner.id);
        if let Some(back) = body.iter().find(leads_back) {
            bail!(
                "Step \"{}\" in the body of loop \"{name}\" leads back to the loop; the loop runs its body again for each item by itself",
                key(back)
            );
        }
        let entry = d
            .edges
            .iter()
            .find(|e| body.contains(&e.to) && !body.contains(&e.from) && !each(e));
        let Some(entry) = entry else { continue };
        let (to, from) = (key(&entry.to), key(&entry.from));
        let inside = d
            .edges
            .iter()
            .find(|e| e.to == entry.to && body.contains(&e.from));
        if let Some(inside) = inside {
            bail!(
                "Step \"{to}\" is reached both from \"{}\" in the body of loop \"{name}\" and from \"{from}\" outside it; a loop body can only continue through the loop's \"next\" port",
                key(&inside.from)
            );
        }
        bail!(
            "Step \"{to}\" in the body of loop \"{name}\" is also reached from \"{from}\" outside it"
        );
    }
    Ok(())
}
fn members(d: &Definition, subset: BTreeSet<String>) -> BTreeSet<String> {
    let mut members = subset.clone();
    for loop_step in d
        .steps
        .iter()
        .filter(|s| subset.contains(&s.id) && s.is_core("loop"))
    {
        let body = body(d, &loop_step.id);
        members.retain(|id| !body.contains(id));
    }
    members
}
impl Frame {
    fn new(prefix: String, members: BTreeSet<String>, owner: Option<Iteration>) -> Self {
        Self {
            prefix,
            members,
            cursor: 0,
            done: Default::default(),
            edges: Default::default(),
            owner,
        }
    }
    fn decide(
        &mut self,
        d: &Definition,
        scope: &Value,
        id: &str,
        port: Option<&str>,
    ) -> Result<bool> {
        let mut taken = false;
        for edge in d.edges.iter().filter(|e| e.from == id) {
            let match_port = Some(edge.port.as_str()) == port;
            let active = match_port
                && match edge.condition.as_deref() {
                    Some(s) if !s.is_empty() => condition(scope, s)?,
                    _ => true,
                };
            self.edges.insert(edge.id.clone(), active);
            taken |= active;
        }
        Ok(taken)
    }
    /// Wait for every predecessor. One taken edge suffices for a join.
    pub fn ready(&mut self, d: &Definition) -> Option<(usize, bool)> {
        let n = d.steps.len();
        for offset in 0..n {
            let idx = (self.cursor + offset) % n;
            let step = &d.steps[idx];
            if !self.members.contains(&step.id) || self.done.contains(&step.id) {
                continue;
            }
            let mut pending = false;
            let mut taken = false;
            let mut any = false;
            for e in d.edges.iter().filter(|e| e.to == step.id) {
                any = true;
                match self.edges.get(&e.id) {
                    Some(v) => taken |= v,
                    None if self.members.contains(&e.from) => pending = true,
                    None => {}
                }
            }
            if !pending {
                self.cursor = (idx + 1) % n;
                return Some((
                    idx,
                    taken || (!any && d.trigger.is_none() && self.owner.is_none()),
                ));
            }
        }
        // Unreachable component, including cycles.
        d.steps
            .iter()
            .position(|s| self.members.contains(&s.id) && !self.done.contains(&s.id))
            .map(|idx| (idx, false))
    }
}
/// What later steps can read of a step. As in TypeScript, a step on a branch
/// that was not taken has nothing, and a step that failed has no output.
fn entry(step: &StepRecord) -> Option<Value> {
    match step.status {
        StepStatus::Succeeded | StepStatus::Replayed => Some(json!({"output":step.output})),
        // The author switched it off.
        StepStatus::Skipped if step.port.is_some() => Some(json!({"output":null})),
        StepStatus::Failed => Some(json!({"error":step.error})),
        _ => None,
    }
}
impl StepRecord {
    pub(crate) fn fail(&mut self, failure: Failure) {
        self.status = StepStatus::Failed;
        self.port = Some("error".into());
        self.error = Some(failure.message);
        self.error_name = Some(failure.name);
    }
    /// The error of the run that ends with this step.
    fn failure(&self) -> String {
        let after = match self.attempts {
            0 | 1 => String::new(),
            n => format!(" after {n} attempts"),
        };
        let error = self.error.as_deref().unwrap_or("no reason given");
        format!("Step \"{}\" failed{after}: {error}", self.key)
    }
    fn item(&self, index: usize) -> &Value {
        &self.input["items"][index - 1]
    }
}
impl Iteration {
    fn new(d: &Definition, loop_step: &StepRecord, record: usize) -> Self {
        let body = body(d, &loop_step.step_id);
        let steps = d.steps.iter().filter(|s| body.contains(&s.id));
        // The other fields of the output count, too.
        let empty = loop_output(loop_step, vec![], true);
        Self {
            record,
            index: 1,
            past: Past {
                keys: steps.map(|s| s.key.clone()).collect(),
                bytes: empty.to_string().len(),
                ..Past::default()
            },
        }
    }
    fn forget(&self, scope: &mut Value) {
        if let Some(steps) = scope["steps"].as_object_mut() {
            for key in &self.past.keys {
                steps.remove(key);
            }
        }
    }
    /// Each iteration starts without the values of the one before.
    fn begin(&self, scope: &mut Value, loop_step: &StepRecord) {
        self.forget(scope);
        scope["steps"][&loop_step.key] =
            json!({"output":{"item":loop_step.item(self.index),"index":self.index}});
    }
    fn end(&mut self, scope: &Value, loop_step: &StepRecord) {
        if self.past.truncated {
            return;
        }
        let mut steps = json!({});
        for key in &self.past.keys {
            if let Some(output) = scope["steps"].get(key).and_then(|s| s.get("output")) {
                steps[key] = output.clone();
            }
        }
        let iteration = json!({"index":self.index,"item":loop_step.item(self.index),"steps":steps});
        let bytes = self.past.bytes + iteration.to_string().len() + 1;
        if bytes <= ITERATION_BYTES {
            self.past.bytes = bytes;
            self.past.iterations.push(iteration);
        } else {
            self.past.truncated = true;
        }
    }
}
fn items(loop_step: &StepRecord) -> &[Value] {
    let items = loop_step.input["items"].as_array();
    items.map_or(&[], Vec::as_slice)
}
fn loop_output(loop_step: &StepRecord, iterations: Vec<Value>, truncated: bool) -> Value {
    let items = items(loop_step);
    let mut output = json!({"item":items.last(),"index":items.len(),"count":items.len(),
        "iterations":iterations});
    if truncated {
        output["iterationsTruncated"] = json!(true);
    }
    output
}
impl Journal {
    pub fn new(run: Run, claim: String, d: &Definition, samples: Value) -> Self {
        let frame = Frame::new(
            String::new(),
            members(d, d.steps.iter().map(|s| s.id.clone()).collect()),
            None,
        );
        let scope = first_scope(&run, d, &samples);
        Self {
            run,
            claim,
            frames: vec![frame],
            working: None,
            resume: None,
            started: false,
            kept: Default::default(),
            latest: vec![],
            samples,
            answer: None,
            sealed: true,
            scope,
            sizes: Default::default(),
        }
    }
    /// Choose the first steps. Their conditions can need values that only a
    /// run may have. A repetition gives the same result.
    pub fn enter(&mut self, d: &Definition) -> Result<()> {
        if let (Some(frame), Some(trigger)) = (self.frames.first_mut(), &d.trigger) {
            frame.decide(d, &self.scope, &trigger.id, Some("next"))?;
        }
        Ok(())
    }
    /// Work out from the step records what expressions can read, and what the
    /// loops did so far. The store does not have it.
    pub fn restore(&mut self, d: &Definition) -> Result<()> {
        let mut scope = first_scope(&self.run, d, &self.samples);
        if self.scope.is_object() {
            // This server kept it. Only the variables can have other values.
            self.scope["variables"] = scope["variables"].take();
            return Ok(());
        }
        let steps = &self.run.steps;
        let mut loops = BTreeMap::new();
        let mut open: Vec<Iteration> = vec![];
        let go_on = |it: &mut Iteration, index: usize, scope: &mut Value| {
            while it.index < index {
                it.end(scope, &steps[it.record]);
                it.index += 1;
                it.begin(scope, &steps[it.record]);
            }
        };
        let close = |it: Iteration, scope: &mut Value| {
            let step = &steps[it.record];
            if step.status == StepStatus::Failed {
                it.forget(scope);
            }
            if let Some(entry) = entry(step) {
                scope["steps"][&step.key] = entry;
            }
        };
        for (at, step) in steps.iter().enumerate() {
            // "outer[2]/inner[1]/step" is in two loops.
            let mut depth = 0;
            for (end, _) in step.path.match_indices("]/") {
                let Some((path, index)) = step.path[..end].rsplit_once('[') else {
                    continue;
                };
                let (Some(record), Ok(index)) = (loops.get(path), index.parse()) else {
                    continue;
                };
                if open.get(depth).is_none_or(|it| it.record != *record) {
                    open.drain(depth..)
                        .rev()
                        .for_each(|it| close(it, &mut scope));
                    let it = Iteration::new(d, &steps[*record], *record);
                    it.begin(&mut scope, &steps[*record]);
                    open.push(it);
                }
                if open[depth].index != index {
                    let inner = open.drain(depth + 1..).rev();
                    inner.for_each(|it| close(it, &mut scope));
                    go_on(&mut open[depth], index, &mut scope);
                }
                depth += 1;
            }
            open.drain(depth..)
                .rev()
                .for_each(|it| close(it, &mut scope));
            if step.is_core_loop() {
                loops.insert(step.path.as_str(), at);
            }
            if let Some(entry) = entry(step) {
                scope["steps"][&step.key] = entry;
            }
        }
        let mut active = 0;
        for owner in self.frames.iter_mut().filter_map(|f| f.owner.as_mut()) {
            if open.get(active).is_none_or(|it| it.record != owner.record) {
                open.drain(active..)
                    .rev()
                    .for_each(|it| close(it, &mut scope));
                let it = Iteration::new(d, &steps[owner.record], owner.record);
                it.begin(&mut scope, &steps[owner.record]);
                open.push(it);
            }
            if open[active].index != owner.index {
                let inner = open.drain(active + 1..).rev();
                inner.for_each(|it| close(it, &mut scope));
                go_on(&mut open[active], owner.index, &mut scope);
            }
            owner.past = open[active].past.clone();
            active += 1;
        }
        open.drain(active..)
            .rev()
            .for_each(|it| close(it, &mut scope));
        self.scope = scope;
        self.measure()
    }
    /// Find out how large the values are that a restored run has.
    fn measure(&mut self) -> Result<()> {
        self.sizes.clear();
        for (key, entry) in self.scope["steps"].as_object().into_iter().flatten() {
            self.sizes.insert(key.clone(), size(entry)?);
        }
        for index in self.open_loops().into_keys() {
            let step = &self.run.steps[index];
            self.sizes.insert(step.key.clone(), size(&step.input)?);
        }
        Ok(())
    }
    /// The size of the step records and values that this run has in memory.
    pub fn held(&self) -> usize {
        let steps = self.scope["steps"].as_object().into_iter().flatten();
        let values = steps.filter_map(|(key, _)| self.sizes.get(key));
        self.run.steps.released_bytes() + values.sum::<usize>()
    }
    pub fn completed(&mut self, d: &Definition, index: usize, now: u64) -> Result<()> {
        self.working = None;
        self.resume = None;
        let step = self.run.steps.change(index);
        step.ended_at = Some(now);
        let steps = self.scope["steps"].as_object_mut();
        let steps = steps.context("missing workflow scope")?;
        match entry(step) {
            Some(entry) => {
                self.sizes.insert(step.key.clone(), size(&entry)?);
                steps.insert(step.key.clone(), entry)
            }
            None => steps.remove(&step.key),
        };
        let frame = self.frames.last_mut().context("missing workflow frame")?;
        frame.done.insert(step.step_id.clone());
        let taken = frame.decide(d, &self.scope, &step.step_id, step.port.as_deref())?;
        if step.status == StepStatus::Failed && !taken {
            // As in TypeScript, the test of one step only has its own error.
            match (&self.run.test_step, &step.error) {
                (Some(_), Some(error)) => anyhow::bail!("{error}"),
                _ => anyhow::bail!("{}", step.failure()),
            }
        }
        Ok(())
    }
    pub fn begin_loop(&mut self, d: &Definition, idx: usize, now: u64) -> Result<()> {
        self.working = None;
        let step = &self.run.steps[idx];
        if self.frames.len() > NESTING {
            let error = format!("Loop: more than {NESTING} loops in one another");
            return self.fail_loop(d, idx, Failure::new("LoopLimitExceeded", error), now);
        }
        if items(step).is_empty() {
            let output = loop_output(step, vec![], false);
            return self.end_loop(d, idx, output, now);
        }
        self.sizes.insert(step.key.clone(), size(&step.input)?);
        let it = Iteration::new(d, step, idx);
        let members = members(d, body(d, &step.step_id));
        self.iterate(d, it, members)
    }
    fn iterate(&mut self, d: &Definition, it: Iteration, members: BTreeSet<String>) -> Result<()> {
        let loop_step = &self.run.steps[it.record];
        let prefix = format!("{}[{}]/", loop_step.path, it.index);
        it.begin(&mut self.scope, loop_step);
        let mut child = Frame::new(prefix, members, Some(it));
        child.decide(d, &self.scope, &loop_step.step_id, Some("each"))?;
        self.frames.push(child);
        Ok(())
    }
    pub fn end_iteration(&mut self, d: &Definition, now: u64) -> Result<()> {
        let frame = self.frames.pop().context("missing loop frame")?;
        let mut it = frame.owner.context("missing loop state")?;
        let step = &self.run.steps[it.record];
        it.end(&self.scope, step);
        if it.index < items(step).len() {
            it.index += 1;
            return self.iterate(d, it, frame.members);
        }
        let output = loop_output(step, it.past.iterations, it.past.truncated);
        self.end_loop(d, it.record, output, now)
    }
    /// Lists of runs show the steps of this iteration.
    fn keep_iteration(&mut self, index: usize, count: usize) {
        let last = iteration(&self.run.steps, index, count);
        self.latest.extend(last);
    }
    /// The record of each loop around the current step, and the number of the
    /// item that it is at.
    pub fn open_loops(&self) -> BTreeMap<usize, usize> {
        let owners = self.frames.iter().filter_map(|f| f.owner.as_ref());
        owners.map(|it| (it.record, it.index)).collect()
    }
    /// A step ended the run with success, so the loops around it did their
    /// part, too. They take no further item, and nothing after them runs.
    pub fn stopped(&mut self, now: u64) -> Result<()> {
        while let Some(it) = self.frames.pop_if(|f| f.owner.is_some()) {
            let mut it = it.owner.context("missing loop state")?;
            it.end(&self.scope, &self.run.steps[it.record]);
            let step = self.run.steps.change(it.record);
            step.output = loop_output(step, it.past.iterations, it.past.truncated);
            step.status = StepStatus::Succeeded;
            step.port = Some("next".into());
            step.ended_at = Some(now);
            self.scope["steps"][&step.key] = json!({"output":step.output});
            if self.frames.len() == 1 {
                self.keep_iteration(it.record, it.index);
            }
        }
        Ok(())
    }
    /// The run ends in the middle of its loops.
    pub fn interrupted(&mut self) {
        let mut loops = self.frames.iter().filter_map(|f| f.owner.as_ref());
        if let Some((index, count)) = loops.next().map(|it| (it.record, it.index)) {
            self.keep_iteration(index, count);
        }
        self.frames.clear();
    }
    fn end_loop(&mut self, d: &Definition, index: usize, output: Value, now: u64) -> Result<()> {
        let step = self.run.steps.change(index);
        step.status = StepStatus::Succeeded;
        step.port = Some("next".into());
        step.output = output;
        let count = items(step).len();
        if self.frames.len() == 1 {
            self.keep_iteration(index, count);
        }
        self.completed(d, index, now)
    }
    fn fail_loop(&mut self, d: &Definition, index: usize, error: Failure, now: u64) -> Result<()> {
        let step = self.run.steps.change(index);
        step.fail(error);
        self.completed(d, index, now)
    }
    /// The item that the outermost loop is at, and the number of its items.
    pub fn progress(&self) -> Option<(usize, usize)> {
        let it = self.frames.iter().find_map(|f| f.owner.as_ref())?;
        Some((it.index, items(&self.run.steps[it.record]).len()))
    }
    /// End all loops around the current step with this error. The run can go
    /// on at the error branch of the outermost loop. An inner one would only
    /// reach the same limit again.
    pub fn fail_loops(&mut self, d: &Definition, error: &Failure, now: u64) -> Result<()> {
        while let Some(it) = self.frames.pop_if(|f| f.owner.is_some()) {
            let it = it.owner.context("missing loop state")?;
            it.forget(&mut self.scope);
            if self.frames.len() == 1 {
                return self.fail_loop(d, it.record, error.clone(), now);
            }
            let step = self.run.steps.change(it.record);
            step.fail(error.clone());
            step.ended_at = Some(now);
        }
        Ok(())
    }
    pub(crate) fn step<'a>(&self, d: &'a Definition) -> Result<&'a Step> {
        let record = &self.run.steps[self.working.context("no current step")?];
        d.steps
            .iter()
            .find(|s| s.id == record.step_id)
            .context("step definition unavailable")
    }
}
/// What expressions can read before the first step.
fn first_scope(run: &Run, d: &Definition, samples: &Value) -> Value {
    let mut variables = json!({});
    for v in &d.variables {
        variables[&v.key] = v.value.clone();
    }
    let steps = if samples.is_object() {
        samples.clone()
    } else {
        json!({})
    };
    json!({"trigger":{"payload":run.trigger},"steps":steps,"variables":variables})
}
