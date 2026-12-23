use crate::{
    Definition, Frame, Iteration, Journal, Result, Run, Step, StepRecord, StepStatus, Value,
    condition, json,
};
use anyhow::{Context, ensure};
use std::collections::{BTreeSet, VecDeque};

/// Steps under "each" are executed once for every item. A downstream join
/// reachable on the loop's "next" port belongs to the enclosing graph.
fn reachable(d: &Definition, id: &str, each: bool) -> BTreeSet<String> {
    let mut queue = d
        .edges
        .iter()
        .filter(|e| e.from == id && (e.port == "each") == each)
        .map(|e| e.to.clone())
        .collect::<VecDeque<_>>();
    let mut seen = BTreeSet::new();
    while let Some(s) = queue.pop_front() {
        if s == id || !seen.insert(s.clone()) {
            continue;
        }
        queue.extend(d.edges.iter().filter(|e| e.from == s).map(|e| e.to.clone()))
    }
    seen
}
pub(crate) fn body(d: &Definition, id: &str) -> BTreeSet<String> {
    let mut each = reachable(d, id, true);
    let after = reachable(d, id, false);
    each.retain(|s| !after.contains(s));
    each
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
    fn decide(&mut self, d: &Definition, id: &str, port: Option<&str>) -> Result<bool> {
        let mut taken = false;
        for edge in d.edges.iter().filter(|e| e.from == id) {
            let match_port = Some(edge.port.as_str()) == port;
            let active = match_port
                && match edge.condition.as_deref() {
                    Some(s) if !s.is_empty() => condition(&self.scope, s)?,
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
impl Journal {
    pub fn new(run: Run, claim: String, d: &Definition) -> Result<Self> {
        let mut variables = json!({});
        for v in &d.variables {
            variables[&v.key] = v.value.clone();
        }
        let mut frame = Frame {
            scope: json!({"trigger":{"payload":run.trigger},"steps":{},"variables":variables}),
            prefix: String::new(),
            members: members(d, d.steps.iter().map(|s| s.id.clone()).collect()),
            cursor: 0,
            done: Default::default(),
            edges: Default::default(),
            owner: None,
        };
        if let Some(t) = &d.trigger {
            frame.decide(d, &t.id, Some("next"))?;
        }
        Ok(Self {
            run,
            claim,
            frames: vec![frame],
            working: None,
            resume: None,
            started: false,
        })
    }
    pub fn completed(&mut self, d: &Definition, index: usize, now: u64) -> Result<()> {
        self.working = None;
        self.resume = None;
        let step = &mut self.run.steps[index];
        step.ended_at = Some(now);
        let frame = self.frames.last_mut().context("missing workflow frame")?;
        let steps = frame.scope["steps"].as_object_mut();
        let steps = steps.context("missing workflow scope")?;
        match entry(step) {
            Some(entry) => steps.insert(step.key.clone(), entry),
            None => steps.remove(&step.key),
        };
        frame.done.insert(step.step_id.clone());
        let taken = frame.decide(d, &step.step_id, step.port.as_deref())?;
        if step.status == StepStatus::Failed && !taken {
            anyhow::bail!("{}", step.error.as_deref().unwrap_or("step failed"))
        }
        Ok(())
    }
    pub fn begin_loop(&mut self, d: &Definition, idx: usize, now: u64) -> Result<()> {
        self.working = None;
        let items = self.run.steps[idx].input["items"]
            .as_array()
            .context("loop expects items")?;
        ensure!(items.len() <= 1000, "workflow loop limit exceeded");
        if items.is_empty() {
            let step = &mut self.run.steps[idx];
            step.status = StepStatus::Succeeded;
            step.output = json!({"item":null,"index":0,"count":0,"iterations":[]});
            step.port = Some("next".into());
            return self.completed(d, idx, now);
        }
        self.iterate(
            d,
            Iteration {
                record: idx,
                index: 1,
                iterations: vec![],
            },
        )
    }
    fn iterate(&mut self, d: &Definition, it: Iteration) -> Result<()> {
        ensure!(
            self.frames.len() < 16,
            "nested workflow loop limit exceeded"
        );
        let parent = self.frames.last().context("missing parent frame")?;
        let loop_step = &self.run.steps[it.record];
        let mut child = Frame {
            scope: parent.scope.clone(),
            prefix: format!("{}[{}]/", loop_step.path, it.index),
            members: members(d, body(d, &loop_step.step_id)),
            cursor: 0,
            done: Default::default(),
            edges: Default::default(),
            owner: Some(it),
        };
        let i = child.owner.as_ref().unwrap().index;
        child.scope["steps"][&loop_step.key] =
            json!({"output":{"item":loop_step.input["items"][i-1],"index":i}});
        child.decide(d, &loop_step.step_id, Some("each"))?;
        self.frames.push(child);
        Ok(())
    }
    pub fn end_iteration(&mut self, d: &Definition, now: u64) -> Result<()> {
        let frame = self.frames.pop().context("missing loop frame")?;
        let mut it = frame.owner.context("missing loop state")?;
        let mut steps = json!({});
        // Also the steps of a loop in this one, as in TypeScript.
        let body = body(d, &self.run.steps[it.record].step_id);
        for s in d.steps.iter().filter(|s| body.contains(&s.id)) {
            let entry = frame.scope["steps"].get(&s.key);
            if let Some(output) = entry.and_then(|entry| entry.get("output")) {
                steps[&s.key] = output.clone();
            }
        }
        let step = &mut self.run.steps[it.record];
        let items = step.input["items"]
            .as_array()
            .context("lost iteration data")?;
        let item = &items[it.index - 1];
        it.iterations
            .push(json!({"index":it.index,"item":item,"steps":steps}));
        if it.index < items.len() {
            it.index += 1;
            return self.iterate(d, it);
        }
        let parent = self.frames.last_mut().context("missing loop parent")?;
        for (key, value) in frame.scope["steps"].as_object().context("bad iteration")? {
            parent.scope["steps"][key] = value.clone();
        }
        step.status = StepStatus::Succeeded;
        step.port = Some("next".into());
        step.output =
            json!({"count":it.index,"item":item,"index":it.index,"iterations":it.iterations});
        self.completed(d, it.record, now)
    }
    pub(crate) fn step<'a>(&self, d: &'a Definition) -> Result<&'a Step> {
        let record = &self.run.steps[self.working.context("no current step")?];
        d.steps
            .iter()
            .find(|s| s.id == record.step_id)
            .context("step definition unavailable")
    }
}
