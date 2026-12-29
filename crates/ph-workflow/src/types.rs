use crate::{CORE, Effect, Result, RunResponse, Steps, Value, history::Kept};
use anyhow::ensure;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Workflow {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drive_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
    pub definition: Definition,
    #[serde(default)]
    pub policy: Policy,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Definition {
    pub name: Option<String>,
    pub trigger: Option<Trigger>,
    pub steps: Vec<Step>,
    #[serde(default)]
    pub edges: Vec<Edge>,
    #[serde(default)]
    pub variables: Vec<Variable>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Trigger {
    pub id: String,
    pub piece_name: String,
    pub piece_version: String,
    pub trigger_name: String,
    pub connection_id: Option<String>,
    pub reactor_connection_id: Option<String>,
    #[serde(default)]
    pub config: Value,
    /// Fields of the piece's dynamic props, as the editor resolved them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub property_settings: Option<Vec<PropertySetting>>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Step {
    pub id: String,
    pub key: String,
    pub name: Option<String>,
    pub piece_name: String,
    pub piece_version: String,
    pub action_name: String,
    pub connection_id: Option<String>,
    pub reactor_connection_id: Option<String>,
    #[serde(default)]
    pub config: Value,
    /// Fields of the piece's dynamic props, as the editor resolved them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub property_settings: Option<Vec<PropertySetting>>,
    pub timeout_seconds: Option<u64>,
    pub skip: Option<bool>,
    pub retry: Option<Retry>,
    /// What a second call would do, if the author knows it better than the
    /// package.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<Effect>,
}
impl Step {
    pub fn is_core(&self, action: &str) -> bool {
        self.piece_name == CORE && self.action_name == action
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PropertySetting {
    pub prop: String,
    /// The piece's own props, or the editor's list of descriptors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<Value>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Edge {
    pub id: String,
    pub from: String,
    pub to: String,
    pub port: String,
    pub condition: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Variable {
    pub key: String,
    pub value: Value,
    #[serde(rename = "type")]
    pub kind: Option<String>,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Policy {
    pub concurrency: Concurrency,
    pub max_parallel_runs: Option<usize>,
    pub run_timeout_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_suspension_days: Option<u64>,
    pub default_retry: Option<Retry>,
    pub on_failure: OnFailure,
}
impl Policy {
    /// The retry of steps without their own. One attempt, which a new workflow
    /// document has, counts as not set.
    pub(crate) fn retry(&self) -> Option<&Retry> {
        self.default_retry.as_ref().filter(|r| r.max_attempts > 1)
    }
    /// How many runs of the workflow can be at work at once.
    pub(crate) fn places(&self) -> usize {
        match self.concurrency {
            Concurrency::Parallel => self.max_parallel_runs.unwrap_or(usize::MAX),
            Concurrency::Singleton | Concurrency::Queue => 1,
        }
    }
    /// When a run that starts or resumes at `now` has to be over.
    pub(crate) fn deadline(&self, now: u64) -> Option<u64> {
        self.run_timeout_seconds
            .filter(|seconds| *seconds > 0)
            .map(|seconds| now.saturating_add(seconds.saturating_mul(1000)))
    }
    /// The latest end of a wait that starts at `now`.
    pub(crate) fn wait_limit(&self, now: u64) -> Option<u64> {
        self.max_suspension_days
            .map(|days| now.saturating_add(days.saturating_mul(86_400_000)))
    }
}
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Concurrency {
    Singleton,
    Queue,
    #[default]
    Parallel,
}
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OnFailure {
    Park,
    Notify,
    #[default]
    Ignore,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Retry {
    pub max_attempts: u32,
    pub initial_delay_seconds: f64,
    pub max_delay_seconds: f64,
    pub backoff: Option<String>,
    pub retry_on: Vec<String>,
}
impl Retry {
    pub(crate) fn delay(&self, attempt: u32, name: &str, message: &str) -> Option<u64> {
        if attempt >= self.max_attempts.min(10)
            || (!self.retry_on.is_empty()
                && !self.retry_on.iter().any(|entry| {
                    // Every message contains an empty text.
                    let entry = entry.trim().to_lowercase();
                    !entry.is_empty()
                        && (entry == name.to_lowercase() || message.to_lowercase().contains(&entry))
                }))
        {
            return None;
        }
        let initial = self.initial_delay_seconds.max(0.);
        let m = if self.backoff.as_deref() == Some("EXPONENTIAL") {
            2f64.powi(attempt as i32 - 1)
        } else {
            1.
        };
        Some(
            (1000.
                * (initial * m)
                    .min(self.max_delay_seconds.max(initial))
                    .min(300.)) as u64,
        )
    }
}

pub(crate) fn validate_id(s: &str) -> Result<()> {
    ensure!(
        !s.is_empty() && s.len() <= 255 && !s.chars().any(|c| c.is_control() || "[]/".contains(c)),
        "invalid workflow identifier"
    );
    Ok(())
}
impl Workflow {
    pub fn validate(&self) -> Result<()> {
        validate_id(&self.id)?;
        if let Some(drive) = &self.drive_id {
            validate_id(drive)?;
        }
        ensure!(
            self.version.is_none_or(|n| n > 0 && n <= i32::MAX as u32),
            "invalid workflow version"
        );
        let d = &self.definition;
        ensure!(
            d.steps.len() <= 512
                && d.edges.len() <= 4096
                && serde_json::to_vec(self)?.len() <= 1024 * 1024,
            "workflow size limit"
        );
        let mut ids = BTreeSet::new();
        let mut keys = BTreeSet::new();
        if let Some(t) = &d.trigger {
            validate_id(&t.id)?;
            ids.insert(&t.id);
        }
        for s in &d.steps {
            validate_id(&s.id)?;
            validate_id(&s.key)?;
            ensure!(
                ids.insert(&s.id) && keys.insert(&s.key),
                "duplicate workflow step"
            );
            ensure!(
                !s.action_name.is_empty()
                    && !s.piece_name.is_empty()
                    && !s.piece_version.is_empty(),
                "missing block reference"
            );
        }
        let mut edges = BTreeSet::new();
        for e in &d.edges {
            validate_id(&e.id)?;
            ensure!(
                edges.insert(&e.id)
                    && ids.contains(&e.to)
                    && ids.contains(&e.from)
                    && !e.port.is_empty(),
                "invalid workflow edge"
            );
        }
        let mut names = BTreeSet::new();
        for v in &d.variables {
            validate_id(&v.key)?;
            ensure!(names.insert(&v.key), "duplicate variable");
        }
        ensure!(
            self.policy.max_parallel_runs != Some(0),
            "empty concurrency limit"
        );
        ensure!(
            self.policy.max_suspension_days != Some(0),
            "empty suspension limit"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Status {
    Pending,
    Running,
    Waiting,
    Succeeded,
    Failed,
    Cancelled,
}
impl Status {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StepStatus {
    Running,
    Succeeded,
    Replayed,
    Skipped,
    Waiting,
    Failed,
    Indeterminate,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StepRecord {
    pub step_id: String,
    pub key: String,
    pub path: String,
    pub piece_name: String,
    #[serde(default)]
    pub piece_version: String,
    pub block_name: String,
    pub status: StepStatus,
    pub input: Value,
    pub output: Value,
    pub port: Option<String>,
    pub error: Option<String>,
    pub error_name: Option<String>,
    pub attempts: u32,
    pub started_at: u64,
    pub ended_at: Option<u64>,
    pub effect: Effect,
    pub config_hash: String,
    pub idempotency_key: String,
    /// Set when a person decided the outcome.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled: Option<crate::Settlement>,
    /// How `piece_version`, which ran, fits the version that the workflow
    /// names. None if it is that version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_match: Option<crate::VersionMatch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_note: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WaitKind {
    Delay,
    Webhook,
    Approval,
    Retry,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Waitpoint {
    pub waitpoint_id: String,
    pub step_id: String,
    pub kind: WaitKind,
    pub resume_at: Option<u64>,
    #[serde(default)]
    pub step_path: String,
    /// The position of the step in the run, which makes it quick to find.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) step_index: Option<usize>,
    #[serde(default)]
    pub created_at: u64,
    #[serde(default)]
    pub expires_at: Option<u64>,
    #[serde(default)]
    pub resolved_at: Option<u64>,
    #[serde(default)]
    pub decided_by: Option<String>,
    #[serde(default)]
    pub resolution: Option<Resolution>,
    /// Sent to the request the run held when it paused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<RunResponse>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Resolution {
    Consumed,
    Expired,
    Cancelled,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Run {
    pub id: String,
    pub workflow_id: String,
    #[serde(default)]
    pub workflow_name: String,
    #[serde(default)]
    pub workflow_version: u32,
    #[serde(default)]
    pub drive_id: Option<String>,
    #[serde(default)]
    pub trigger_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_step: Option<String>,
    pub revision: String,
    pub status: Status,
    pub fired_at: u64,
    /// None while the run waits for something other than its next attempt.
    pub deadline: Option<u64>,
    pub finished_at: Option<u64>,
    pub trigger: Value,
    /// The store has these in rows of their own.
    #[serde(default)]
    pub steps: Steps,
    pub waiting: Option<Waitpoint>,
    #[serde(default)]
    pub waitpoints: Vec<Waitpoint>,
    pub error: Option<String>,
    /// Why the run was stopped, with the names that TypeScript uses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_name: Option<String>,
    pub previous: Option<String>,
    /// What the current leg answered. Cleared when the run resumes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<RunResponse>,
    /// Counts resumptions, so a held request knows which part it waits for.
    #[serde(default)]
    pub leg: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<Parent>,
    /// The host records the documents that this run has data of. It did not in
    /// earlier versions.
    #[serde(default)]
    pub documents_recorded: bool,
    /// Who published the workflow document that this run executes, or who tests
    /// a block of its draft. The run has the access of this person until it
    /// ends, also if somebody else publishes the next version. None for a
    /// workflow of the settings.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<ph_sdk::Subject>,
}
pub(crate) fn automatic(trigger_kind: &str) -> bool {
    !matches!(trigger_kind, "manual" | "rerun" | "test")
}
/// Where the runs of a workflow wait for each other. The policy of the
/// published version says nothing about a test of the draft, and such a test
/// must not hold up its runs.
pub(crate) fn queue_of(workflow: &str, tests_draft: bool) -> String {
    match tests_draft {
        true => format!("test/{workflow}"),
        false => workflow.to_owned(),
    }
}
/// The run that called this one, and the wait to end if this one fails.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Parent {
    pub run_id: String,
    pub waitpoint_id: Option<String>,
}
impl Run {
    /// Started by a trigger. An operator started the others, so they say
    /// nothing about the workflow and `onFailure` ignores them.
    pub(crate) fn automatic(&self) -> bool {
        automatic(&self.trigger_kind)
    }
    /// The payload did not come from an event of the Reactor.
    pub(crate) fn fired_from_outside(&self) -> bool {
        matches!(
            self.trigger_kind.as_str(),
            "manual" | "rerun" | "test" | "webhook" | "schedule" | "piece"
        )
    }
    /// The test of a block of a draft, which nobody published.
    pub(crate) fn tests_draft(&self) -> bool {
        self.test_step.is_some() && self.publisher.is_some()
    }
    pub(crate) fn queue(&self) -> String {
        queue_of(&self.workflow_id, self.tests_draft())
    }
    pub fn step(&self, key: &str) -> Option<&StepRecord> {
        self.steps.iter().rev().find(|s| s.key == key)
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Journal {
    pub run: Run,
    pub claim: String,
    pub frames: Vec<Frame>,
    pub working: Option<usize>,
    pub resume: Option<Value>,
    /// The trigger's onStart hook has completed for this run.
    #[serde(default)]
    pub started: bool,
    #[serde(default)]
    pub kept: Kept,
    /// The records of the last iteration of each loop that is not in another.
    #[serde(default)]
    pub latest: Vec<usize>,
    /// The outputs of other steps, for the test of one step.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub samples: Value,
    /// The row with the secrets of `resume`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<String>,
    /// This version stored the run from its start. Earlier ones wrote
    /// `[REDACTED]` into the values that later steps read.
    #[serde(default)]
    pub sealed: bool,
    /// What expressions can read. It follows from the step records.
    #[serde(skip)]
    pub scope: Value,
    /// The size of what `scope` has of each step, by its key. For a loop that
    /// still runs, the size of its items.
    #[serde(skip)]
    pub sizes: BTreeMap<String, usize>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Frame {
    pub prefix: String,
    pub members: BTreeSet<String>,
    pub cursor: usize,
    pub done: BTreeSet<String>,
    pub edges: BTreeMap<String, bool>,
    pub owner: Option<Iteration>,
}
/// The current item of a loop.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Iteration {
    pub record: usize,
    pub index: usize,
    /// What the loop did so far. It follows from the step records.
    #[serde(skip)]
    pub past: Past,
}
#[derive(Debug, Clone, Default)]
pub(crate) struct Past {
    /// The keys of the steps in the body, also of those in a loop in it.
    pub keys: Vec<String>,
    pub iterations: Vec<Value>,
    pub bytes: usize,
    pub truncated: bool,
}
