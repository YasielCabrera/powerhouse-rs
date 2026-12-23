//! A workflow that people edit: its draft, the published version that runs
//! and its status.
//!
//! TypeScript ships this model in its older stored format, so this is a
//! separate implementation of `packages/workflow/document-models/workflow`.
//! `interop/workflow-documents.json` holds the rows of the TypeScript reducer.
pub use super::legacy::Int;
use super::legacy::{self, Change, list, or_null, refuse, text};
use ph_model::{Model, ModelBuilder, ModelType, Result, Value, json};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const ID: &str = "powerhouse/workflow";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
#[ph(name = "WorkflowStatus")]
pub enum Status {
    Draft,
    Enabled,
    Disabled,
    Archived,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RunStatus {
    Pending,
    Running,
    Waiting,
    Succeeded,
    Failed,
    Cancelled,
    Parked,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ConcurrencyMode {
    Singleton,
    Queue,
    Parallel,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum FailureMode {
    Park,
    Notify,
    Ignore,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BackoffKind {
    Fixed,
    Exponential,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PropertyMode {
    #[ph(description = "The field's own control.")]
    Manual,
    #[ph(description = "The author switched the field to a free {{…}} expression.")]
    Expression,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum VariableType {
    Text,
    Number,
    Boolean,
    Json,
    #[ph(
        description = "value is a secret-provider handle (the format of a connection SecretRef.ref), never the plaintext."
    )]
    Secret,
}

#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct RetryPolicy {
    #[ph(
        description = "Attempts, not retries: 1 is no retry. Clamped to 10 by the runtime, since each attempt re-runs a side effect and holds the run's worker slot."
    )]
    pub max_attempts: Int,
    pub backoff: BackoffKind,
    pub initial_delay_seconds: Int,
    pub max_delay_seconds: Int,
    #[ph(
        description = "Error classes that are retryable, matched against the error's class name or anywhere in its message, case-insensitively. EMPTY admits every error: an empty list with maxAttempts > 1 means retry, not never-retry."
    )]
    pub retry_on: Vec<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
pub struct PropertySetting {
    pub prop: String,
    pub mode: PropertyMode,
    #[ph(description = "Resolved DynamicProperties children, options stripped.")]
    pub schema: Option<Value>,
}
#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
#[ph(description = "Reference to the latest test run in the run store.")]
pub struct StepTestRecord {
    pub run_id: String,
    #[ph(scalar = "DateTime")]
    pub tested_at: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[ph(description = "Layout only. The runtime ignores it.")]
pub struct Point {
    pub x: f64,
    pub y: f64,
}
#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
pub struct TriggerBinding {
    #[ph(scalar = "OID")]
    pub id: String,
    #[ph(
        description = "Package name of the trigger's piece, e.g. '@powerhousedao/piece-core' or '@acme/piece-imap'."
    )]
    pub piece_name: String,
    #[ph(description = "Exact semver of the piece, e.g. '1.2.0'.")]
    pub piece_version: String,
    #[ph(description = "Trigger name within the piece, e.g. 'schedule' or 'new_message'.")]
    pub trigger_name: String,
    #[ph(
        scalar = "PHID",
        description = "Connection document id, when the trigger's connector requires one."
    )]
    pub connection_id: Option<String>,
    #[ph(
        scalar = "PHID",
        description = "Reactor connection document id, when the trigger declares requireReactor."
    )]
    pub reactor_connection_id: Option<String>,
    #[ph(description = "Validated against the trigger's configSchema.")]
    pub config: Value,
    pub property_settings: Option<Vec<PropertySetting>>,
    pub last_test: Option<StepTestRecord>,
    #[ph(
        scalar = "DateTime",
        description = "Timestamp of the last real edit; a lastTest before it is stale."
    )]
    pub updated_at: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
#[ph(name = "WorkflowStep")]
pub struct Step {
    #[ph(scalar = "OID")]
    pub id: String,
    #[ph(description = "Author-visible label; unique within the workflow; used in expressions.")]
    pub key: String,
    pub name: String,
    #[ph(
        description = "Package name of the step's piece, e.g. '@powerhousedao/piece-core' or '@activepieces/piece-http'."
    )]
    pub piece_name: String,
    #[ph(description = "Exact semver of the piece, e.g. '0.11.19'.")]
    pub piece_version: String,
    #[ph(description = "Action name within the piece, e.g. 'branch' or 'send_request'.")]
    pub action_name: String,
    #[ph(scalar = "PHID")]
    pub connection_id: Option<String>,
    #[ph(
        scalar = "PHID",
        description = "Reactor connection document id, when the action declares requireReactor."
    )]
    pub reactor_connection_id: Option<String>,
    pub config: Value,
    #[ph(description = "ENFORCED. Per-step override of the workflow default retry policy.")]
    pub retry: Option<RetryPolicy>,
    #[ph(
        description = "ENFORCED. Also raises the cap on each host call the step's piece makes, which is never shorter than the step's own timeout."
    )]
    pub timeout_seconds: Option<Int>,
    #[ph(
        description = "NOT YET ENFORCED. Expression yielding a stable key; two executions with the same key are one side effect. A fire is deduplicated on its trigger operation or a trigger item's _dedupe_key, never on a step expression."
    )]
    pub idempotency_key_expression: Option<String>,
    pub position: Option<Point>,
    pub property_settings: Option<Vec<PropertySetting>>,
    pub last_test: Option<StepTestRecord>,
    #[ph(description = "Skipped steps are passed over at run time.")]
    pub skip: Option<bool>,
    #[ph(
        scalar = "DateTime",
        description = "Timestamp of the last real edit; a lastTest before it is stale."
    )]
    pub updated_at: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[ph(name = "WorkflowEdge")]
pub struct Edge {
    #[ph(scalar = "OID")]
    pub id: String,
    #[ph(
        scalar = "OID",
        description = "Source step id, or the trigger id for the entry edge."
    )]
    pub from: String,
    #[ph(scalar = "OID")]
    pub to: String,
    #[ph(
        description = "Output port of the source, one it declares: 'next' and 'error' for a piece action, 'next' for the trigger, 'true', 'false' and 'error' for a branch."
    )]
    pub port: String,
    #[ph(
        description = "Optional guard expression; the edge is taken only when it evaluates truthy."
    )]
    pub condition: Option<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[ph(name = "WorkflowVariable")]
pub struct Variable {
    #[ph(scalar = "OID")]
    pub id: String,
    #[ph(description = "Name used in expressions.")]
    pub key: String,
    #[ph(description = "The value a run reads as variables.<key>.")]
    pub value: Option<Value>,
    pub description: Option<String>,
    #[ph(description = "Null means untyped; consumers infer the kind of value it holds.")]
    pub r#type: Option<VariableType>,
}
#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
#[ph(name = "WorkflowPolicy")]
pub struct Policy {
    #[ph(
        description = "ENFORCED. SINGLETON drops a firing while a run is active (journaled CANCELLED, not dropped silently); QUEUE serialises; PARALLEL runs concurrently."
    )]
    pub concurrency: ConcurrencyMode,
    #[ph(
        description = "ENFORCED under PARALLEL: how many runs of this workflow may execute at once; null is unbounded. SINGLETON and QUEUE are 1 by definition."
    )]
    pub max_parallel_runs: Option<Int>,
    #[ph(
        description = "ENFORCED. Checked between steps and while a retry waits; past it the run ends CANCELLED."
    )]
    pub run_timeout_seconds: Int,
    #[ph(
        description = "Bounds how long a run may stay suspended on a waitpoint: a waitpoint expires this long after it is created, ending the run CANCELLED with WaitpointExpired. A Delay longer than this is refused."
    )]
    pub max_suspension_days: Int,
    #[ph(description = "ENFORCED. The fallback for a step with no retry of its own.")]
    pub default_retry: RetryPolicy,
    #[ph(
        description = "ENFORCED. What happens to a run whose steps have all failed terminally: PARK takes the trigger out of the supervisor's ENABLED set until the workflow is re-published or re-enabled, NOTIFY logs at error level (the only notification channel this engine has), IGNORE does nothing."
    )]
    pub on_failure: FailureMode,
    #[ph(
        description = "NOT YET ENFORCED per workflow. Retention is a journal-wide sweep on the relational handle, which has no reactor read to resolve a per-workflow window with; PH_WORKFLOWS_RUN_RETENTION_DAYS (30 days by default) is the control that applies."
    )]
    pub retain_runs_days: Int,
    #[ph(
        description = "NOT YET ENFORCED. The run journal is relational; there is no run document model to write."
    )]
    pub journal_as_document: bool,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            concurrency: ConcurrencyMode::Queue,
            max_parallel_runs: None,
            run_timeout_seconds: Int(3600.0),
            max_suspension_days: Int(30.0),
            default_retry: RetryPolicy {
                max_attempts: Int(1.0),
                backoff: BackoffKind::Fixed,
                initial_delay_seconds: Int(5.0),
                max_delay_seconds: Int(300.0),
                retry_on: vec![],
            },
            on_failure: FailureMode::Park,
            retain_runs_days: Int(30.0),
            journal_as_document: false,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
#[ph(
    name = "PublishedWorkflow",
    description = "Snapshot of the draft taken by PUBLISH_WORKFLOW."
)]
pub struct Published {
    #[ph(description = "Draft version the snapshot was taken at.")]
    pub version: Int,
    #[ph(scalar = "DateTime")]
    pub published_at: String,
    pub trigger: Option<TriggerBinding>,
    pub steps: Vec<Step>,
    pub edges: Vec<Edge>,
    pub variables: Vec<Variable>,
    pub policy: Policy,
}
#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
#[ph(
    name = "WorkflowManager",
    description = "What manages a workflow: the document that defines it, and how to name it to a person."
)]
pub struct Manager {
    #[ph(scalar = "PHID")]
    pub document_id: String,
    #[ph(description = "e.g. sektar/integration")]
    pub document_type: String,
    #[ph(description = "e.g. Powerhouse - Google Calendar")]
    pub label: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, ModelType)]
#[serde(rename_all = "camelCase")]
#[ph(name = "WorkflowState")]
pub struct State {
    pub name: String,
    pub description: Option<String>,
    #[ph(description = "Only ENABLED workflows get trigger instances.")]
    pub status: Status,
    #[ph(
        description = "Bumped on every draft edit; REVERT_TO_PUBLISHED resets it to published.version. A run records the version it executed."
    )]
    pub version: Int,
    pub trigger: Option<TriggerBinding>,
    pub steps: Vec<Step>,
    pub edges: Vec<Edge>,
    pub variables: Vec<Variable>,
    pub policy: Policy,
    #[ph(
        description = "Last published snapshot; version !== published.version means unpublished changes."
    )]
    pub published: Option<Published>,
    #[ph(
        description = "Who keeps this workflow as it is, e.g. an app's integration; null: people edit it. Editors show a managed workflow read-only."
    )]
    pub managed_by: Option<Manager>,
    #[ph(
        scalar = "DateTime",
        description = "Denormalised for inspectors; written by the runtime."
    )]
    pub last_run_at: Option<String>,
    pub last_run_status: Option<RunStatus>,
}

macro_rules! inputs {
    ($($name:ident { $($(#[$meta:meta])* $field:ident: $ty:ty),* $(,)? })*) => { $(
        #[derive(Deserialize, ModelType)]
        #[serde(rename_all = "camelCase")]
        #[allow(dead_code)]
        struct $name { $($(#[$meta])* $field: $ty),* }
    )* };
}
// TypeScript names the nested inputs of each operation separately.
macro_rules! settings { ($($name:ident)*) => { inputs! { $($name {
    prop: String, mode: PropertyMode, schema: Option<Value>,
})* } } }
macro_rules! retries { ($($name:ident)*) => { inputs! { $($name {
    max_attempts: Int, backoff: BackoffKind, initial_delay_seconds: Int,
    max_delay_seconds: Int, retry_on: Vec<String>,
})* } } }
settings! {
    SetTriggerPropertySettingInput SetTriggerConfigPropertySettingInput
    AddStepPropertySettingInput SetStepConfigPropertySettingInput
}
retries! { AddStepRetryPolicyInput UpdateStepRetryPolicyInput SetPolicyRetryPolicyInput }
inputs! {
    AddStepPositionInput { x: f64, y: f64 }
    UpdateStepPositionInput { x: f64, y: f64 }
    SetWorkflowName { name: String }
    SetWorkflowDescription { description: Option<String> }
    SetWorkflowStatus { status: Status }
    SetManagedBy {
        #[ph(scalar = "PHID", description = "The managing document; omit to clear")]
        document_id: Option<String>,
        document_type: Option<String>,
        label: Option<String>,
    }
    SetTrigger {
        #[ph(scalar = "OID")] id: String,
        piece_name: String,
        piece_version: String,
        trigger_name: String,
        #[ph(scalar = "PHID")] connection_id: Option<String>,
        #[ph(scalar = "PHID")] reactor_connection_id: Option<String>,
        config: Value,
        property_settings: Option<Vec<SetTriggerPropertySettingInput>>,
    }
    Nothing { #[serde(rename = "_")] unused: Option<bool> }
    SetTriggerConfig {
        config: Value,
        property_settings: Option<Vec<SetTriggerConfigPropertySettingInput>>,
    }
    SetTriggerConnection {
        #[ph(scalar = "PHID")] connection_id: Option<String>,
        #[ph(scalar = "PHID")] reactor_connection_id: Option<String>,
    }
    SetTriggerPieceVersion { piece_version: String }
    AddStep {
        #[ph(scalar = "OID")] id: String,
        key: String,
        name: String,
        piece_name: String,
        piece_version: String,
        action_name: String,
        #[ph(scalar = "PHID")] connection_id: Option<String>,
        #[ph(scalar = "PHID")] reactor_connection_id: Option<String>,
        config: Value,
        retry: Option<AddStepRetryPolicyInput>,
        timeout_seconds: Option<Int>,
        idempotency_key_expression: Option<String>,
        position: Option<AddStepPositionInput>,
        skip: Option<bool>,
        property_settings: Option<Vec<AddStepPropertySettingInput>>,
    }
    UpdateStep {
        #[ph(scalar = "OID")] id: String,
        key: Option<String>,
        name: Option<String>,
        piece_name: Option<String>,
        piece_version: Option<String>,
        action_name: Option<String>,
        #[ph(scalar = "PHID")] connection_id: Option<String>,
        #[ph(scalar = "PHID")] reactor_connection_id: Option<String>,
        config: Option<Value>,
        retry: Option<UpdateStepRetryPolicyInput>,
        timeout_seconds: Option<Int>,
        idempotency_key_expression: Option<String>,
        position: Option<UpdateStepPositionInput>,
        skip: Option<bool>,
    }
    ById { #[ph(scalar = "OID")] id: String }
    SetStepConfig {
        #[ph(scalar = "OID")] id: String,
        config: Value,
        property_settings: Option<Vec<SetStepConfigPropertySettingInput>>,
    }
    AddEdge {
        #[ph(scalar = "OID")] id: String,
        #[ph(scalar = "OID")] from: String,
        #[ph(scalar = "OID")] to: String,
        port: String,
        condition: Option<String>,
    }
    SetVariable {
        #[ph(scalar = "OID")] id: String,
        key: String,
        value: Option<Value>,
        description: Option<String>,
        #[ph(description = "Undefined leaves an existing variable's type unchanged; null clears it.")]
        r#type: Option<VariableType>,
    }
    SetPolicy {
        concurrency: Option<ConcurrencyMode>,
        max_parallel_runs: Option<Int>,
        run_timeout_seconds: Option<Int>,
        max_suspension_days: Option<Int>,
        default_retry: Option<SetPolicyRetryPolicyInput>,
        on_failure: Option<FailureMode>,
        retain_runs_days: Option<Int>,
        journal_as_document: Option<bool>,
    }
    SetLastRun {
        #[ph(scalar = "DateTime")] last_run_at: String,
        last_run_status: RunStatus,
    }
    SetLastTest {
        #[ph(scalar = "OID", description = "Step id or trigger id.")] id: String,
        run_id: String,
        #[ph(scalar = "DateTime")] tested_at: String,
    }
    PublishWorkflow { #[ph(scalar = "DateTime")] published_at: String }
}

/// Whether this is one exact semver version: no `v`, no range, no tag.
pub fn exact_version(version: &str) -> bool {
    let known = |c: u8| c.is_ascii_alphanumeric() || c == b'-';
    let number = |part: &str| {
        !part.is_empty()
            && part.bytes().all(|c| c.is_ascii_digit())
            && (part.len() == 1 || !part.starts_with('0'))
    };
    let (version, build) = match version.split_once('+') {
        Some((version, build)) => (version, Some(build)),
        None => (version, None),
    };
    let (core, tag) = match version.split_once('-') {
        Some((core, tag)) => (core, Some(tag)),
        None => (version, None),
    };
    let core = core.split('.').collect::<Vec<_>>();
    core.len() == 3
        && core.into_iter().all(number)
        && tag.is_none_or(|tag| {
            tag.split('.').all(|part| {
                let digits = part.bytes().all(|c| c.is_ascii_digit());
                !part.is_empty() && part.bytes().all(known) && (!digits || number(part))
            })
        })
        && build.is_none_or(|build| {
            build
                .split('.')
                .all(|part| !part.is_empty() && part.bytes().all(known))
        })
}

/// Check that a block names its piece, one exact version and itself.
fn check_block(code: &str, kind: &str, piece: &Value, version: &Value, name: &Value) -> Change {
    let given = |value: &Value| value.as_str().unwrap_or_default().to_owned();
    let (piece, version) = (given(piece), given(version));
    if piece.is_empty() {
        return refuse(code, format!("The {kind} names no piece"));
    }
    if given(name).is_empty() {
        return refuse(code, format!("The {kind} names no {kind} of {piece}"));
    }
    if !exact_version(&version) {
        return refuse(
            code,
            format!("\"{version}\" is not an exact semver version of {piece}"),
        );
    }
    Ok(())
}

fn property_settings(input: &Value) -> Value {
    let settings = input["propertySettings"].as_array();
    json!(settings.map(|settings| {
        settings
            .iter()
            .map(|s| json!({"prop":s["prop"],"mode":s["mode"],"schema":s["schema"]}))
            .collect::<Vec<_>>()
    }))
}

/// Whether JavaScript writes both values as the same text. It has one type of
/// number, and the order of the keys is lost before a value comes here.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => a == b || a.as_f64() == b.as_f64(),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, a)| b.get(key).is_some_and(|b| same(a, b)))
        }
        _ => a == b,
    }
}

/// Replace the config of a step or trigger. Settings that the input leaves
/// out stay, and null clears them.
fn configure(block: &mut Value, input: &Value, at: &Value) {
    if !same(&block["config"], &input["config"]) {
        block["updatedAt"] = at.clone();
    }
    block["config"] = input["config"].clone();
    if input.get("propertySettings").is_some() {
        block["propertySettings"] = property_settings(input);
    }
}

/// Null or an empty id clears a connection. Without the key it stays.
fn connect(block: &mut Value, input: &Value) {
    for key in ["connectionId", "reactorConnectionId"] {
        if input.get(key).is_some() {
            block[key] = or_null(input, key);
        }
    }
}

fn find<'a>(steps: &'a mut [Value], id: &Value) -> Option<&'a mut Value> {
    steps.iter_mut().find(|step| step["id"] == *id)
}

fn trigger<'a>(state: &'a mut Value, code: &str, reason: &str) -> Change<&'a mut Value> {
    match state.get_mut("trigger").filter(|t| !t.is_null()) {
        Some(trigger) => Ok(trigger),
        None => refuse(code, reason),
    }
}

/// Whether `to` already reaches `from`, so that a new edge closes a cycle.
fn closes_cycle(edges: &[Value], from: &str, to: &str) -> bool {
    let mut seen = BTreeSet::from([to]);
    let mut queue = vec![to];
    while let Some(current) = queue.pop() {
        if current == from {
            return true;
        }
        for edge in edges.iter().filter(|edge| edge["from"] == current) {
            if let Some(next) = text(edge, "to")
                && seen.insert(next)
            {
                queue.push(next);
            }
        }
    }
    false
}

/// What a published version holds besides its number and time.
const PUBLISHED: [&str; 5] = ["trigger", "steps", "edges", "variables", "policy"];

fn change(state: &mut Value, kind: &str, input: &Value, at: &Value) -> Change {
    let id = &input["id"];
    // These operations do not edit the draft, so its version stays.
    let mut edited = !matches!(
        kind,
        "SET_WORKFLOW_NAME"
            | "SET_WORKFLOW_DESCRIPTION"
            | "SET_WORKFLOW_STATUS"
            | "SET_MANAGED_BY"
            | "SET_LAST_RUN"
            | "SET_LAST_TEST"
            | "PUBLISH_WORKFLOW"
            | "REVERT_TO_PUBLISHED"
    );
    match kind {
        "SET_WORKFLOW_NAME" => state["name"] = input["name"].clone(),
        "SET_WORKFLOW_DESCRIPTION" => state["description"] = or_null(input, "description"),
        "SET_WORKFLOW_STATUS" => {
            if input["status"] == "ENABLED" && state["published"].is_null() {
                return refuse(
                    "WORKFLOW_NOT_PUBLISHED",
                    "Publish the workflow before enabling it",
                );
            }
            state["status"] = input["status"].clone();
        }
        "SET_MANAGED_BY" => {
            let given = |key: &str| text(input, key).unwrap_or_default();
            state["managedBy"] = match given("documentId") {
                "" => Value::Null,
                id => json!({"documentId":id,"documentType":given("documentType"),
                    "label":given("label")}),
            };
        }
        "SET_TRIGGER" => {
            let (piece, version, name) = (
                &input["pieceName"],
                &input["pieceVersion"],
                &input["triggerName"],
            );
            check_block("INVALID_TRIGGER_BLOCK", "trigger", piece, version, name)?;
            if !input["config"].is_object() {
                return refuse(
                    "TRIGGER_CONFIG_NOT_OBJECT",
                    "The trigger config must be an object",
                );
            }
            let current = &state["trigger"];
            let unchanged = ["id", "pieceName", "pieceVersion", "triggerName"]
                .iter()
                .all(|key| current[key] == input[key]);
            let previous = |key: &str| match unchanged {
                true => current[key].clone(),
                false => Value::Null,
            };
            let settings = match input.get("propertySettings") {
                None => previous("propertySettings"),
                Some(_) => property_settings(input),
            };
            state["trigger"] = json!({
                "id":id,"pieceName":piece,"pieceVersion":version,"triggerName":name,
                "connectionId":or_null(input,"connectionId"),
                "reactorConnectionId":or_null(input,"reactorConnectionId"),
                "config":input["config"],"propertySettings":settings,
                "lastTest":previous("lastTest"),"updatedAt":at,
            });
        }
        "CLEAR_TRIGGER" => {
            let trigger = trigger(state, "TRIGGER_NOT_SET", "Workflow has no trigger to clear")?;
            let id = std::mem::take(trigger)["id"].take();
            list(state, "edges", "filter")?.retain(|edge| edge["from"] != id);
        }
        "SET_TRIGGER_CONFIG" => {
            let trigger = trigger(
                state,
                "CONFIG_TRIGGER_NOT_SET",
                "Workflow has no trigger to configure",
            )?;
            if !input["config"].is_object() {
                return refuse(
                    "SET_TRIGGER_CONFIG_NOT_OBJECT",
                    "The trigger config must be an object",
                );
            }
            configure(trigger, input, at);
        }
        "SET_TRIGGER_CONNECTION" => {
            let trigger = trigger(
                state,
                "CONNECTION_TRIGGER_NOT_SET",
                "Workflow has no trigger to connect",
            )?;
            connect(trigger, input);
            trigger["updatedAt"] = at.clone();
        }
        "SET_TRIGGER_PIECE_VERSION" => {
            let trigger = trigger(
                state,
                "VERSION_TRIGGER_NOT_SET",
                "Workflow has no trigger to update",
            )?;
            let version = &input["pieceVersion"];
            check_block(
                "INVALID_TRIGGER_PIECE_VERSION",
                "trigger",
                &trigger["pieceName"],
                version,
                &trigger["triggerName"],
            )?;
            edited = trigger["pieceVersion"] != *version;
            if edited {
                trigger["pieceVersion"] = version.clone();
                // A test of the old version says nothing about the new one.
                trigger["lastTest"] = Value::Null;
                trigger["updatedAt"] = at.clone();
            }
        }
        "ADD_STEP" => {
            let steps = list(state, "steps", "some")?;
            if steps.iter().any(|step| step["id"] == *id) {
                return refuse("DUPLICATE_STEP_ID", "A step with this id already exists");
            }
            if steps.iter().any(|step| step["key"] == input["key"]) {
                return refuse("DUPLICATE_STEP_KEY", "A step with this key already exists");
            }
            let (piece, version, name) = (
                &input["pieceName"],
                &input["pieceVersion"],
                &input["actionName"],
            );
            check_block("INVALID_STEP_BLOCK", "action", piece, version, name)?;
            if !input["config"].is_object() {
                return refuse("STEP_CONFIG_NOT_OBJECT", "A step config must be an object");
            }
            steps.push(json!({
                "id":id,"key":input["key"],"name":input["name"],
                "pieceName":piece,"pieceVersion":version,"actionName":name,
                "connectionId":or_null(input,"connectionId"),
                "reactorConnectionId":or_null(input,"reactorConnectionId"),
                "config":input["config"],"retry":input["retry"],
                "timeoutSeconds":input["timeoutSeconds"],
                "idempotencyKeyExpression":or_null(input,"idempotencyKeyExpression"),
                "position":input["position"],"propertySettings":property_settings(input),
                "lastTest":null,"skip":input["skip"],"updatedAt":at,
            }));
        }
        "UPDATE_STEP" => {
            let steps = list(state, "steps", "find")?;
            let Some(index) = steps.iter().position(|step| step["id"] == *id) else {
                return refuse("STEP_NOT_FOUND", "Step not found");
            };
            let mut step = steps[index].clone();
            // Null leaves these as they are. The result must still be valid.
            for key in ["pieceName", "pieceVersion", "actionName"] {
                if !input[key].is_null() {
                    step[key] = input[key].clone();
                }
            }
            check_block(
                "INVALID_UPDATE_BLOCK",
                "action",
                &step["pieceName"],
                &step["pieceVersion"],
                &step["actionName"],
            )?;
            let config = &input["config"];
            if !config.is_null() && !config.is_object() {
                return refuse(
                    "UPDATE_CONFIG_NOT_OBJECT",
                    "A step config must be an object",
                );
            }
            for key in ["key", "name"] {
                let Some(value) = text(input, key).filter(|value| !value.is_empty()) else {
                    continue;
                };
                let taken = |step: &Value| step["key"] == value && step["id"] != *id;
                if key == "key" && steps.iter().any(taken) {
                    return refuse("STEP_KEY_CONFLICT", "Another step already uses this key");
                }
                step[key] = value.into();
            }
            connect(&mut step, input);
            if !config.is_null() {
                step["config"] = config.clone();
            }
            // For these, null clears the field.
            for key in ["retry", "timeoutSeconds", "position", "skip"] {
                if let Some(value) = input.get(key) {
                    step[key] = value.clone();
                }
            }
            if input.get("idempotencyKeyExpression").is_some() {
                step["idempotencyKeyExpression"] = or_null(input, "idempotencyKeyExpression");
            }
            step["updatedAt"] = at.clone();
            steps[index] = step;
        }
        "REMOVE_STEP" => {
            let steps = list(state, "steps", "findIndex")?;
            let Some(index) = steps.iter().position(|step| step["id"] == *id) else {
                return refuse("REMOVE_STEP_NOT_FOUND", "Step not found");
            };
            steps.remove(index);
            list(state, "edges", "filter")?.retain(|edge| edge["from"] != *id && edge["to"] != *id);
        }
        "SET_STEP_CONFIG" => {
            let Some(step) = find(list(state, "steps", "find")?, id) else {
                return refuse("CONFIG_STEP_NOT_FOUND", "Step not found");
            };
            if !input["config"].is_object() {
                return refuse("SET_CONFIG_NOT_OBJECT", "A step config must be an object");
            }
            configure(step, input, at);
        }
        "ADD_EDGE" => {
            let (from, to) = (&input["from"], &input["to"]);
            let known = |state: &Value, id: &Value| {
                let steps = state["steps"].as_array();
                steps.is_some_and(|steps| steps.iter().any(|step| step["id"] == *id))
            };
            let source = known(state, from) || state["trigger"]["id"] == *from;
            let target = known(state, to);
            let edges = list(state, "edges", "some")?;
            if edges.iter().any(|edge| edge["id"] == *id) {
                return refuse("DUPLICATE_EDGE_ID", "An edge with this id already exists");
            }
            if !source {
                return refuse(
                    "EDGE_SOURCE_NOT_FOUND",
                    "Edge source step or trigger not found",
                );
            }
            if !target {
                return refuse("EDGE_TARGET_NOT_FOUND", "Edge target step not found");
            }
            if closes_cycle(
                edges,
                from.as_str().unwrap_or_default(),
                to.as_str().unwrap_or_default(),
            ) {
                return refuse(
                    "EDGE_CYCLE",
                    "Edge would create a cycle in the workflow graph",
                );
            }
            edges.push(json!({"id":id,"from":from,"to":to,"port":input["port"],
                "condition":or_null(input,"condition")}));
        }
        "REMOVE_EDGE" => {
            let edges = list(state, "edges", "findIndex")?;
            let Some(index) = edges.iter().position(|edge| edge["id"] == *id) else {
                return refuse("EDGE_NOT_FOUND", "Edge not found");
            };
            edges.remove(index);
        }
        "SET_VARIABLE" => {
            let variables = list(state, "variables", "find")?;
            let key = &input["key"];
            if variables.iter().any(|v| v["key"] == *key && v["id"] != *id) {
                return refuse(
                    "DUPLICATE_VARIABLE_KEY",
                    format!(
                        "Another variable already uses the key \"{}\"",
                        key.as_str().unwrap_or_default()
                    ),
                );
            }
            let value = &input["value"];
            let existing = find(variables, id);
            let kind = match input.get("type") {
                Some(kind) => kind.clone(),
                None => existing.as_ref().map_or(Value::Null, |v| v["type"].clone()),
            };
            if kind == "SECRET" && !value.is_null() && !value.is_string() {
                return refuse(
                    "SECRET_VARIABLE_VALUE",
                    "A SECRET variable's value must be a secret reference string",
                );
            }
            if let Some(variable) = existing {
                variable["key"] = key.clone();
                variable["value"] = value.clone();
                variable["type"] = kind;
                if input.get("description").is_some() {
                    variable["description"] = or_null(input, "description");
                }
            } else {
                variables.push(json!({"id":id,"key":key,"value":value,
                    "description":or_null(input,"description"),"type":kind}));
            }
        }
        "REMOVE_VARIABLE" => {
            let variables = list(state, "variables", "findIndex")?;
            let Some(index) = variables.iter().position(|v| v["id"] == *id) else {
                return refuse("VARIABLE_NOT_FOUND", "Variable not found");
            };
            variables.remove(index);
        }
        "SET_POLICY" => {
            for key in [
                "concurrency",
                "maxParallelRuns",
                "runTimeoutSeconds",
                "maxSuspensionDays",
                "defaultRetry",
                "onFailure",
                "retainRunsDays",
                "journalAsDocument",
            ] {
                if input[key].is_null() {
                    continue;
                }
                let Some(policy) = state.get_mut("policy").and_then(Value::as_object_mut) else {
                    return refuse(
                        "TYPE_ERROR",
                        format!("Cannot set properties of undefined (setting '{key}')"),
                    );
                };
                policy.insert(key.into(), input[key].clone());
            }
        }
        "SET_LAST_RUN" => {
            for key in ["lastRunAt", "lastRunStatus"] {
                state[key] = input[key].clone();
            }
        }
        "SET_LAST_TEST" => {
            let target = if state["trigger"]["id"] == *id {
                state.get_mut("trigger")
            } else {
                find(list(state, "steps", "find")?, id)
            };
            let Some(target) = target else {
                return refuse("LAST_TEST_TARGET_NOT_FOUND", "Step or trigger not found");
            };
            target["lastTest"] = json!({"runId":input["runId"],"testedAt":input["testedAt"]});
        }
        "PUBLISH_WORKFLOW" => {
            let mut published = json!({"publishedAt":input["publishedAt"]});
            for key in PUBLISHED.into_iter().chain(["version"]) {
                if let Some(value) = state.get(key) {
                    published[key] = value.clone();
                }
            }
            state["published"] = published;
        }
        "REVERT_TO_PUBLISHED" => {
            if state["published"].is_null() {
                return refuse("NOTHING_PUBLISHED", "Workflow has never been published");
            }
            let published = state["published"].clone();
            for key in PUBLISHED.into_iter().chain(["version"]) {
                state[key] = published[key].clone();
            }
        }
        _ => return Ok(()),
    }
    if edited {
        // Without a number this is NaN, which JSON writes as null.
        state["version"] = json!(state["version"].as_i64().map(|version| version + 1));
    }
    Ok(())
}

const MODULES: &[(&str, &str)] = &[
    ("workflow", "Workflow identity and lifecycle status."),
    ("trigger", "Binding of the workflow's single trigger."),
    ("steps", "Step instances of blocks in the workflow graph."),
    (
        "edges",
        "Directed edges between steps (and from the trigger).",
    ),
    ("variables", "Workflow-level inputs and defaults."),
    ("policy", "Execution policy for runs of this workflow."),
    (
        "runtime",
        "Denormalised run info written by the workflow runtime.",
    ),
    (
        "publishing",
        "Draft versus published snapshot of the workflow.",
    ),
];
const TEXTS: legacy::Texts<'_> = &[
    (
        "setWorkflowName",
        "Sets the workflow name.",
        "Sets the workflow name.",
    ),
    (
        "setWorkflowDescription",
        "Sets or clears the workflow description.",
        "Sets or clears the workflow description.",
    ),
    (
        "setWorkflowStatus",
        "Sets the lifecycle status. The trigger supervisor watches this to create or tear down trigger instances.",
        "Sets the lifecycle status. The trigger supervisor watches this to create or tear down trigger instances.",
    ),
    (
        "setManagedBy",
        "Marks the workflow as kept by another document (an app's integration), or clears that with no documentId. Not a draft edit: the version stays.",
        "Marks who manages the workflow.",
    ),
    (
        "setTrigger",
        "Sets or replaces the trigger binding. Omitted propertySettings and lastTest carry over when the id, piece, version and trigger name are unchanged.",
        "Sets or replaces the trigger binding. Omitted propertySettings and lastTest carry over when the id, piece, version and trigger name are unchanged.",
    ),
    (
        "clearTrigger",
        "Removes the trigger binding.",
        "Removes the trigger binding.",
    ),
    (
        "setTriggerConfig",
        "Replaces the trigger's block configuration, and optionally its property settings. The binding and connections stay as they are.",
        "Replaces the trigger's block configuration, and optionally its property settings. The binding and connections stay as they are.",
    ),
    (
        "setTriggerConnection",
        "Sets the trigger's connections. Null clears one; an omitted one stays as it is.",
        "Sets the trigger's connections. Null clears one; an omitted one stays as it is.",
    ),
    (
        "setTriggerPieceVersion",
        "Moves the trigger to another version of its piece, keeping its config, connections and property settings.",
        "Moves the trigger to another version of its piece, keeping its config, connections and property settings.",
    ),
    (
        "addStep",
        "Adds a step to the workflow graph.",
        "Adds a step to the workflow graph.",
    ),
    (
        "updateStep",
        "Updates the provided fields of an existing step.",
        "Updates the provided fields of an existing step.",
    ),
    (
        "removeStep",
        "Removes a step and every edge attached to it.",
        "Removes a step and every edge attached to it.",
    ),
    (
        "setStepConfig",
        "Replaces a step's block configuration, and optionally its property settings.",
        "Replaces a step's block configuration, and optionally its property settings.",
    ),
    (
        "addEdge",
        "Adds an edge. The source may be a step or the trigger; the target must be a step.",
        "Adds an edge. The source may be a step or the trigger; the target must be a step.",
    ),
    ("removeEdge", "Removes an edge.", "Removes an edge."),
    (
        "setVariable",
        "Creates the variable with this id, or updates it (its key included). Keys are unique.",
        "Creates or updates a variable, keyed by its key.",
    ),
    (
        "removeVariable",
        "Removes a variable.",
        "Removes a variable.",
    ),
    (
        "setPolicy",
        "Updates the provided fields of the execution policy.",
        "Updates the provided fields of the execution policy.",
    ),
    (
        "setLastRun",
        "Records the outcome of the most recent run.",
        "Records the outcome of the most recent run.",
    ),
    (
        "setLastTest",
        "Records the latest test run of a step or the trigger. Does not bump version.",
        "Records the latest test run of a step or the trigger. Does not bump version.",
    ),
    (
        "publishWorkflow",
        "Snapshots the draft trigger, steps, edges, variables and policy into published at the current version.",
        "Snapshots the draft trigger, steps, edges, variables and policy into published at the current version.",
    ),
    (
        "revertToPublished",
        "Replaces the draft with the published snapshot and resets version to published.version.",
        "Replaces the draft with the published snapshot and resets version to published.version.",
    ),
];
const ERRORS: legacy::Errors<'_> = &[
    (
        "setWorkflowStatus",
        "WorkflowNotPublishedError",
        "WORKFLOW_NOT_PUBLISHED",
        "ENABLED needs a published snapshot; publish the workflow first.",
    ),
    (
        "setTrigger",
        "InvalidTriggerBlockError",
        "INVALID_TRIGGER_BLOCK",
        "The trigger names no piece or trigger, or its piece version is not an exact semver.",
    ),
    (
        "setTrigger",
        "TriggerConfigNotObjectError",
        "TRIGGER_CONFIG_NOT_OBJECT",
        "The trigger's config is not a JSON object.",
    ),
    (
        "clearTrigger",
        "TriggerNotSetError",
        "TRIGGER_NOT_SET",
        "The workflow has no trigger binding to clear.",
    ),
    (
        "setTriggerConfig",
        "ConfigTriggerNotSetError",
        "CONFIG_TRIGGER_NOT_SET",
        "The workflow has no trigger to configure.",
    ),
    (
        "setTriggerConfig",
        "SetTriggerConfigNotObjectError",
        "SET_TRIGGER_CONFIG_NOT_OBJECT",
        "The trigger's config is not a JSON object.",
    ),
    (
        "setTriggerConnection",
        "ConnectionTriggerNotSetError",
        "CONNECTION_TRIGGER_NOT_SET",
        "The workflow has no trigger to connect.",
    ),
    (
        "setTriggerPieceVersion",
        "VersionTriggerNotSetError",
        "VERSION_TRIGGER_NOT_SET",
        "The workflow has no trigger to update.",
    ),
    (
        "setTriggerPieceVersion",
        "InvalidTriggerPieceVersionError",
        "INVALID_TRIGGER_PIECE_VERSION",
        "The piece version is not an exact semver.",
    ),
    (
        "addStep",
        "DuplicateStepIdError",
        "DUPLICATE_STEP_ID",
        "A step with the given id already exists.",
    ),
    (
        "addStep",
        "DuplicateStepKeyError",
        "DUPLICATE_STEP_KEY",
        "A step with the given key already exists.",
    ),
    (
        "addStep",
        "InvalidStepBlockError",
        "INVALID_STEP_BLOCK",
        "The step names no piece or action, or its piece version is not an exact semver.",
    ),
    (
        "addStep",
        "StepConfigNotObjectError",
        "STEP_CONFIG_NOT_OBJECT",
        "The new step's config is not a JSON object.",
    ),
    (
        "updateStep",
        "StepNotFoundError",
        "STEP_NOT_FOUND",
        "No step exists with the given id.",
    ),
    (
        "updateStep",
        "StepKeyConflictError",
        "STEP_KEY_CONFLICT",
        "Another step already uses the given key.",
    ),
    (
        "updateStep",
        "InvalidUpdateBlockError",
        "INVALID_UPDATE_BLOCK",
        "The update leaves the step with no piece or action, or with a piece version that is not an exact semver.",
    ),
    (
        "updateStep",
        "UpdateConfigNotObjectError",
        "UPDATE_CONFIG_NOT_OBJECT",
        "The step's new config is not a JSON object.",
    ),
    (
        "removeStep",
        "RemoveStepNotFoundError",
        "REMOVE_STEP_NOT_FOUND",
        "No step exists with the given id.",
    ),
    (
        "setStepConfig",
        "ConfigStepNotFoundError",
        "CONFIG_STEP_NOT_FOUND",
        "No step exists with the given id.",
    ),
    (
        "setStepConfig",
        "SetConfigNotObjectError",
        "SET_CONFIG_NOT_OBJECT",
        "The step's config is not a JSON object.",
    ),
    (
        "addEdge",
        "DuplicateEdgeIdError",
        "DUPLICATE_EDGE_ID",
        "An edge with the given id already exists.",
    ),
    (
        "addEdge",
        "EdgeSourceNotFoundError",
        "EDGE_SOURCE_NOT_FOUND",
        "The edge source references no existing step or trigger.",
    ),
    (
        "addEdge",
        "EdgeTargetNotFoundError",
        "EDGE_TARGET_NOT_FOUND",
        "The edge target references no existing step.",
    ),
    (
        "addEdge",
        "EdgeCycleError",
        "EDGE_CYCLE",
        "The edge would create a cycle in the workflow graph.",
    ),
    (
        "removeEdge",
        "EdgeNotFoundError",
        "EDGE_NOT_FOUND",
        "No edge exists with the given id.",
    ),
    (
        "setVariable",
        "SecretVariableValueError",
        "SECRET_VARIABLE_VALUE",
        "A SECRET variable's value must be a secret reference string or null.",
    ),
    (
        "setVariable",
        "DuplicateVariableKeyError",
        "DUPLICATE_VARIABLE_KEY",
        "Another variable already uses the given key.",
    ),
    (
        "removeVariable",
        "VariableNotFoundError",
        "VARIABLE_NOT_FOUND",
        "No variable exists with the given id.",
    ),
    (
        "setLastTest",
        "LastTestTargetNotFoundError",
        "LAST_TEST_TARGET_NOT_FOUND",
        "No step or trigger exists with the given id.",
    ),
    (
        "revertToPublished",
        "NothingPublishedError",
        "NOTHING_PUBLISHED",
        "The workflow has never been published.",
    ),
];

pub fn model() -> Result<Model> {
    let builder = ModelBuilder::new(
        ID,
        "Workflow",
        1,
        State {
            name: String::new(),
            description: None,
            status: Status::Draft,
            version: Int(0.0),
            trigger: None,
            steps: vec![],
            edges: vec![],
            variables: vec![],
            policy: Policy::default(),
            published: None,
            managed_by: None,
            last_run_at: None,
            last_run_status: None,
        },
    )
    .description("Workflow definition: trigger, steps, edges, variables and execution policy for the Powerhouse workflow automation runtime.")
    .author("Powerhouse")
    .website("https://www.powerhouse.inc")
    .extension(".flow")
    .global::<SetWorkflowName>("workflow", "setWorkflowName", |_, _, _| Ok(()))
    .global::<SetWorkflowDescription>("workflow", "setWorkflowDescription", |_, _, _| Ok(()))
    .global::<SetWorkflowStatus>("workflow", "setWorkflowStatus", |_, _, _| Ok(()))
    .global::<SetManagedBy>("workflow", "setManagedBy", |_, _, _| Ok(()))
    .global::<SetTrigger>("trigger", "setTrigger", |_, _, _| Ok(()))
    .global::<Nothing>("trigger", "clearTrigger", |_, _, _| Ok(()))
    .global::<SetTriggerConfig>("trigger", "setTriggerConfig", |_, _, _| Ok(()))
    .global::<SetTriggerConnection>("trigger", "setTriggerConnection", |_, _, _| Ok(()))
    .global::<SetTriggerPieceVersion>("trigger", "setTriggerPieceVersion", |_, _, _| Ok(()))
    .global::<AddStep>("steps", "addStep", |_, _, _| Ok(()))
    .global::<UpdateStep>("steps", "updateStep", |_, _, _| Ok(()))
    .global::<ById>("steps", "removeStep", |_, _, _| Ok(()))
    .global::<SetStepConfig>("steps", "setStepConfig", |_, _, _| Ok(()))
    .global::<AddEdge>("edges", "addEdge", |_, _, _| Ok(()))
    .global::<ById>("edges", "removeEdge", |_, _, _| Ok(()))
    .global::<SetVariable>("variables", "setVariable", |_, _, _| Ok(()))
    .global::<ById>("variables", "removeVariable", |_, _, _| Ok(()))
    .global::<SetPolicy>("policy", "setPolicy", |_, _, _| Ok(()))
    .global::<SetLastRun>("runtime", "setLastRun", |_, _, _| Ok(()))
    .global::<SetLastTest>("runtime", "setLastTest", |_, _, _| Ok(()))
    .global::<PublishWorkflow>("publishing", "publishWorkflow", |_, _, _| Ok(()))
    .global::<Nothing>("publishing", "revertToPublished", |_, _, _| Ok(()));
    legacy::build(legacy::describe(builder, MODULES, TEXTS, ERRORS), change)
}
