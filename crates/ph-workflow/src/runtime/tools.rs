//! The answers for an assistant that builds workflows. Each one comes from the
//! fields of this graph, with the access of the caller.
use super::*;
use crate::{CORE, connections::piece_of, sources::MIN_INTERVAL};
use ph_sdk::GLOBAL;

const MOST_CONNECTORS: usize = 20;
/// The host feeds the triggers of this piece, so it polls none of them.
const REACTOR: &str = "@powerhousedao/piece-reactor";
const EXPRESSIONS: &[&str] = &[
    "Step configs and edge conditions may contain expressions in double braces.",
    "{{trigger.payload.<field>}} reads the trigger payload: for the core manual trigger the payload passed to fireWorkflow; for the reactor piece's document triggers it carries documentId, documentType, driveId and name.",
    "{{steps.<key>.output.<path>}} reads an upstream step's output by that step's key, e.g. {{steps.fetch.output.body.title}}.",
    "The reactor piece's document-create and document-dispatch output a reference { documentId, documentType, branch, revision }, e.g. {{steps.create.output.documentId}}; read the document with document-get to use its state. document-get outputs the document as { header, state }, e.g. {{steps.get.output.state.global.name}} or {{steps.get.output.header.id}}. document-find outputs { results, nextCursor }: each result has a header (and state with includeState), and nextCursor, present while more match, goes in a later find's cursor.",
    "{{variables.<key>}} reads a workflow variable.",
    "'a' || 'b' picks the first non-empty value, e.g. {{trigger.payload.url || 'https://example.com'}}.",
    "A whole-string expression yields the raw value; text around expressions is interpolated.",
];
/// As in TypeScript, but without the `filter` of a Reactor connection, which both
/// servers refuse.
const RULES: &[&str] = &[
    "A workflow is a powerhouse/workflow document. Build it with SET_TRIGGER once, ADD_STEP per step (each with a unique id and key), and ADD_EDGE from the trigger id to the first step and between steps.",
    "An edge must leave on a port its source declares (getWorkflowBlockConfig lists them): 'next' for the trigger and ordinary steps, 'true' and 'false' for the core branch action, 'error' to route a failure. An edge on any other port is never taken, and the run is flagged with a warning.",
    "A step names its block with pieceName, pieceVersion and actionName; the trigger with pieceName, pieceVersion and triggerName. pieceVersion is an exact semver: copy the fields getWorkflowPieceBlocks or listWorkflowCoreBlocks return.",
    "The built-in blocks (manual, schedule and webhook triggers, branch and assert) belong to the piece @powerhousedao/piece-core.",
    "The core router's ports follow its config: 'branch_1' … 'branch_N', one per entry of its branches list in order, then 'otherwise'. The core loop leaves on 'each' into its body, which runs once per item and must not lead out of the body, and on 'next' after the last item; body steps read {{steps.<loop key>.output.item}} and .index.",
    "Steps whose piece needs a connection must set connectionId to a powerhouse/connection document id (see getConnections).",
    "Every step and trigger whose block reports requireReactor (getWorkflowBlockConfig) must set reactorConnectionId to a powerhouse/connection document with authType REACTOR and connectorId @powerhousedao/reactor#reactor (see getConnections); the @powerhousedao/piece-reactor blocks all do. Without one the block gets no reactor access and fails. The connection's config { endpoint: \"local\", access?: \"read\" } decides whether it may write. connectionId stays for credentials; a document block normally needs none.",
    "Runs execute the published snapshot, not the draft. PUBLISH_WORKFLOW only snapshots the draft, so publish again after every edit that should run.",
    "Only ENABLED workflows get trigger instances and can be fired. PUBLISH_WORKFLOW does not enable: to turn a workflow on, dispatch SET_WORKFLOW_STATUS ENABLED after PUBLISH_WORKFLOW (the same batch works). SET_WORKFLOW_STATUS ENABLED is refused until the workflow has been published once.",
];

fn list(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}
fn word<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().unwrap_or_default()
}
/// These fields of an object. One without a value is left out.
fn pick(value: &Value, fields: &[(&str, &str)]) -> Value {
    let given = fields.iter().filter(|(_, own)| !value[*own].is_null());
    let given = given.map(|(name, own)| ((*name).to_owned(), value[*own].clone()));
    Value::Object(given.collect())
}

/// What a person fills in to use a piece.
struct Plan {
    kind: &'static str,
    supported: bool,
    /// Each field, and whether it is a secret.
    fields: Vec<(bool, Value)>,
}
impl Plan {
    fn new(kind: &'static str, supported: bool, fields: Vec<(bool, Value)>) -> Self {
        Self {
            kind,
            supported,
            fields,
        }
    }
    /// The `planFromAuth` of TypeScript.
    fn of(auth: &Value) -> Self {
        if let Value::Array(methods) = auth {
            let mut plans = methods.iter().map(Self::of).collect::<Vec<_>>();
            let usable = plans.iter().position(|p| p.supported && p.kind != "NONE");
            return match plans.is_empty() {
                true => Self::of(&Value::Null),
                false => plans.swap_remove(usable.unwrap_or(0)),
            };
        }
        let field = |name: &str, prop: &Value| {
            let mut field = json!({"name":name,"label":prop["displayName"].as_str().unwrap_or(name),
                "required":prop["required"] == true});
            if prop["description"].is_string() {
                field["description"] = prop["description"].clone();
            }
            field
        };
        let props = list(&auth["props"]);
        let declared = || {
            let secret = |prop: &Value| prop["type"] == "SECRET_TEXT";
            let props = props.iter().filter(|prop| !word(prop, "name").is_empty());
            props.map(move |prop| (secret(prop), field(word(prop, "name"), prop)))
        };
        let mut plan = match auth["type"].as_str() {
            Some("SECRET_TEXT") => {
                let mut value = field("value", auth);
                value["label"] = json!(auth["displayName"].as_str().unwrap_or("Secret"));
                value["required"] = json!(auth["required"] != false);
                Self::new("SECRET_TEXT", true, vec![(true, value)])
            }
            Some("BASIC_AUTH") => {
                let own = |name: &str, title: &str| {
                    let prop = props.iter().find(|prop| prop["name"] == name);
                    field(name, prop.unwrap_or(&json!({"displayName":title})))
                };
                let fields = vec![
                    (false, own("username", "Username")),
                    (true, own("password", "Password")),
                ];
                Self::new("BASIC_AUTH", true, fields)
            }
            Some("CUSTOM_AUTH") => Self::new("CUSTOM_AUTH", true, declared().collect()),
            Some("OAUTH2") => {
                let id = json!({"name":"client_id","label":"Client ID","required":true,
                    "description":"From the OAuth app you registered with the service."});
                let secret =
                    json!({"name":"client_secret","label":"Client secret","required":true});
                let fields = [(false, id), (true, secret)].into_iter().chain(declared());
                Self::new("OAUTH2", true, fields.collect())
            }
            Some("OIDC") => Self::new("OIDC", false, vec![]),
            None | Some("NONE") => Self::new("NONE", true, vec![]),
            Some(_) => Self::new("UNKNOWN", false, vec![]),
        };
        plan.supported &= word(auth, "unsupported").is_empty();
        // The values of the config come first.
        plan.fields.sort_by_key(|(secret, _)| *secret);
        plan
    }
    /// The names of the required fields without a value.
    fn missing(&self, secrets: bool, has: impl Fn(&str) -> bool) -> Vec<&str> {
        let fields = self.fields.iter();
        let fields =
            fields.filter(|(secret, field)| *secret == secrets && field["required"] == true);
        let names = fields.map(|(_, field)| word(field, "name"));
        names.filter(|name| !has(name)).collect()
    }
}

/// The fields that `ADD_STEP` or `SET_TRIGGER` takes for a block.
fn pinned(block: &Value) -> Value {
    let name = match block["kind"] == "trigger" {
        true => "triggerName",
        false => "actionName",
    };
    let names = [("pieceName", "pieceName"), ("pieceVersion", "pieceVersion")];
    pick(block, &[names[0], names[1], (name, "name")])
}
fn describe_prop(prop: &Value) -> Value {
    let fields = [
        ("name", "name"),
        ("label", "displayName"),
        ("type", "type"),
        ("required", "required"),
        ("default", "defaultValue"),
    ];
    let mut out = pick(prop, &fields);
    if !word(prop, "description").is_empty() {
        out["description"] = prop["description"].clone();
    }
    if let Some(options) = prop["staticOptions"].as_array() {
        out["options"] = options.iter().map(|o| o["value"].clone()).collect();
    }
    if prop["hasDynamicResolver"] == true {
        out["dynamicOptions"] = json!(true);
    }
    out
}

impl RuntimeGraph {
    /// Ask the graph as the caller, with its checks and without its tokens.
    async fn ask(&self, ctx: &RequestContext, field: &str, arguments: Value) -> Result<Value> {
        let request = FieldRequest {
            field: field.into(),
            arguments,
            ..Default::default()
        };
        self.resolve(ctx, request).await
    }
    /// The answer of one of the tools for an assistant.
    pub async fn tool(&self, ctx: &RequestContext, name: &str, a: &Value) -> Result<Value> {
        match name {
            "getConnectors" => self.connectors(ctx, word(a, "query")).await,
            "getConnections" => self.connection_health(ctx).await,
            "checkConnection" => {
                let checked = json!({"connectionId":text(a, "connectionId")?});
                let checked = self.ask(ctx, name, checked).await?;
                Ok(json!({"ok":checked["ok"],"detail":checked["detail"],
                    "accountLabel":checked["accountLabel"]}))
            }
            "getWorkflowPieceBlocks" => {
                let piece = text(a, "packageName")?;
                let mut out = json!({"packageName":piece});
                for (kind, key) in [("action", "actions"), ("trigger", "triggers")] {
                    let blocks = self.blocks_of(ctx, piece, kind).await?;
                    let blocks = blocks.iter().map(|block| {
                        let mut row = pinned(block);
                        for own in ["displayName", "description", "strategy", "unsupported"] {
                            if !block[own].is_null() {
                                row[own] = block[own].clone();
                            }
                        }
                        row
                    });
                    out[key] = blocks.collect();
                }
                Ok(out)
            }
            "getWorkflowBlockConfig" => {
                let mut out = pinned(a);
                let Some(form) = self.form(ctx, a).await? else {
                    out["error"] = json!(
                        "Unknown block. Use getConnectors and getWorkflowPieceBlocks to find valid blocks (documents live in @powerhousedao/piece-reactor), or listWorkflowCoreBlocks for built-ins."
                    );
                    return Ok(out);
                };
                merge(&mut out, form);
                Ok(out)
            }
            "listWorkflowCoreBlocks" => {
                let mut blocks = vec![];
                for kind in ["trigger", "action"] {
                    for block in self.blocks_of(ctx, CORE, kind).await? {
                        let Some(form) = self.form(ctx, &block).await? else {
                            continue;
                        };
                        let own = ["title", "kind", "props", "ports"].map(|key| (key, key));
                        let mut row = pinned(&block);
                        merge(&mut row, pick(&form, &own));
                        blocks.push(row);
                    }
                }
                Ok(json!({"blocks":blocks,"expressions":EXPRESSIONS,"rules":RULES}))
            }
            "listWorkflowRuns" => {
                let scope = json!({"workflowId":a["workflowId"],"driveId":a["driveId"],
                    "limit":a["limit"].as_u64().unwrap_or(10)});
                let runs = self.ask(ctx, "runs", scope).await?;
                let runs = list(&runs).iter().map(|run| {
                    let steps = list(&run["steps"]).iter();
                    // The rows of a loop would repeat its steps.
                    let steps = steps.filter(|step| step["path"].is_null());
                    let steps = steps.map(
                        |s| json!({"key":s["stepKey"],"status":s["status"],"error":s["error"]}),
                    );
                    json!({"id":run["id"],"workflowId":run["workflowId"],
                        "workflowName":run["workflowName"],"status":run["status"],
                        "error":run["error"],"triggerKind":run["triggerKind"],
                        "startedAt":run["startedAt"],"endedAt":run["endedAt"],
                        "steps":steps.collect::<Vec<_>>()})
                });
                Ok(json!({"runs":runs.collect::<Vec<_>>()}))
            }
            "fireWorkflow" => {
                let payload = match &a["payload"] {
                    Value::Null => json!({}),
                    payload => payload.clone(),
                };
                let fired = json!({"workflowId":text(a, "workflowId")?,"payload":payload});
                let run = self.ask(ctx, "fire", fired).await?;
                Ok(json!({"runId":run["runId"],"status":run["status"],"error":run["error"]}))
            }
            _ => bail!("unknown workflow tool"),
        }
    }
    /// The actions or triggers of the newest version of a piece.
    async fn blocks_of(&self, ctx: &RequestContext, piece: &str, kind: &str) -> Result<Vec<Value>> {
        let (field, key) = match kind {
            "trigger" => ("pieceTriggers", "triggers"),
            _ => ("pieceActions", "actions"),
        };
        let found = self.ask(ctx, field, json!({"packageName":piece})).await?;
        ensure!(
            !found.is_null(),
            Fault::BAD_USER_INPUT.because(format!(
                "This server has no piece \"{piece}\". Use getConnectors to find one"
            ))
        );
        let blocks = list(&found[key]).iter().map(|block| {
            let mut block = block.clone();
            block["pieceName"] = found["name"].clone();
            block["pieceVersion"] = found["version"].clone();
            block["kind"] = json!(kind);
            block
        });
        Ok(blocks.collect())
    }
    /// What an author fills in for a block, or nothing for an unknown one.
    async fn form(&self, ctx: &RequestContext, block: &Value) -> Result<Option<Value>> {
        let found = self.ask(ctx, "blockDescriptor", json!({"block":block}));
        let found = found.await?;
        let kind = text(block, "kind")?;
        let entry = &found[kind];
        if entry.is_null() {
            return Ok(None);
        }
        let core = block["pieceName"] == CORE;
        let own = word(entry, "displayName");
        // The core blocks belong to no piece worth naming.
        let title = match core {
            true => own.to_owned(),
            false => format!("{} · {own}", word(&found, "displayName")),
        };
        let mut props = list(&entry["props"])
            .iter()
            .map(describe_prop)
            .collect::<Vec<_>>();
        if entry["strategy"] == "POLLING" && !core && block["pieceName"] != REACTOR {
            let least = MIN_INTERVAL.as_secs();
            let description = format!(
                "How often the reactor checks this trigger; {least} at the least. Omit to follow the piece's own cadence."
            );
            props.push(
                json!({"name":"pollEverySeconds","label":"Poll every (seconds)","type":"NUMBER",
                "required":false,"description":description}),
            );
        }
        let ports = list(&entry["ports"]).iter().filter(|port| *port != "error");
        Ok(Some(json!({
            "title":title,"kind":if kind == "trigger" { "trigger" } else { "step" },
            "requiresConnection":!found["auth"].is_null() && entry["requireAuth"] == true,
            "requireReactor":entry["requireReactor"],"props":props,
            "ports":ports.collect::<Vec<_>>(),
        })))
    }
    /// The newest version of each piece.
    async fn newest_pieces(&self, ctx: &RequestContext) -> Result<Vec<Value>> {
        let mut pieces = self.ask(ctx, "pieceCatalog", json!({})).await?;
        let mut pieces = std::mem::take(pieces.as_array_mut().context("no catalog")?);
        pieces.retain(|piece| {
            self.latest(word(piece, "name"))
                .as_deref()
                .is_none_or(|v| piece["version"] == v)
        });
        Ok(pieces)
    }
    async fn connectors(&self, ctx: &RequestContext, query: &str) -> Result<Value> {
        let query = query.trim().to_lowercase();
        let mut found = vec![];
        let pieces = self.newest_pieces(ctx).await?;
        let total = pieces.len();
        for piece in pieces {
            let name = word(&piece, "name");
            let actions = self.blocks_of(ctx, name, "action").await?;
            let triggers = self.blocks_of(ctx, name, "trigger").await?;
            let words = |value: &Value| {
                let words = ["name", "displayName", "description"].map(|key| word(value, key));
                words.join(" ").to_lowercase()
            };
            let own = words(&piece);
            let blocks = actions.iter().chain(&triggers).map(words);
            let all = blocks.fold(own.clone(), |all, block| all + " " + &block);
            let has = |text: &str| query.split_whitespace().all(|word| text.contains(word));
            // The best match first: the piece itself, then what it does.
            let rank = match query.as_str() {
                "" => 1,
                query if query == name.to_lowercase() => 0,
                _ if has(&own) => 1,
                _ if has(&all) => 2,
                _ => continue,
            };
            found.push((rank, piece, actions, triggers));
        }
        found.sort_by_key(|(rank, ..)| *rank);
        // The name of a package is an answer and no search.
        if found.first().is_some_and(|(rank, ..)| *rank == 0) {
            found.truncate(1);
        }
        let matches = found.len();
        found.truncate(MOST_CONNECTORS);
        let connectors = found.iter().map(|(_, piece, actions, triggers)| {
            let name = word(piece, "name");
            let short = name.rsplit('/').next().unwrap_or(name);
            let short = short.strip_prefix("piece-").unwrap_or(short);
            let plan = Plan::of(&piece["auth"]);
            let fields = plan.fields.iter().map(|(secret, field)| {
                let mut field = field.clone();
                field["secret"] = json!(secret);
                field
            });
            let names = |blocks: &[Value]| blocks.iter().map(|b| b["name"].clone()).collect::<Value>();
            let mut out = json!({"connectorId":format!("{name}#{short}"),"pieceName":name,
                "displayName":piece["displayName"],"description":piece["description"],
                "version":piece["version"],"authType":plan.kind,"supported":plan.supported,
                "fields":fields.collect::<Vec<_>>(),"actions":names(actions),"triggers":names(triggers)});
            if plan.kind == "OAUTH2" {
                out["signIn"] = json!("oauth2");
            }
            out
        });
        let connectors = connectors.collect::<Vec<_>>();
        Ok(
            json!({"total":total,"matches":matches,"truncated":matches > connectors.len(),
            "connectors":connectors}),
        )
    }
    /// The connections, and which required values each one still misses.
    async fn connection_health(&self, ctx: &RequestContext) -> Result<Value> {
        let pieces = self.newest_pieces(ctx).await?;
        let mut connections = self.ask(ctx, "connections", json!({})).await?;
        let rows = connections.as_array_mut().context("no connections")?;
        for row in rows.iter_mut() {
            let id = text(row, "id")?.to_owned();
            row["accountLabel"] = row["accountLabel"].take();
            row["missingSecrets"] = json!([]);
            row["missingConfig"] = json!([]);
            // The status of a connection of the settings says enough.
            let Some(docs) = self
                .engine
                .documents
                .as_ref()
                .filter(|docs| docs.covers(&id))
            else {
                continue;
            };
            let Ok(doc) = docs.connection(&id, Some(&ctx.subject)).await else {
                continue;
            };
            let state = &doc.state[GLOBAL];
            let package = piece_of(word(row, "connectorId"));
            let piece = pieces.iter().find(|piece| piece["name"] == package);
            let plan = Plan::of(piece.map_or(&Value::Null, |piece| &piece["auth"]));
            let refs = list(&state["secretRefs"]);
            let secrets = plan.missing(true, |name| refs.iter().any(|r| r["name"] == name));
            let config = plan.missing(false, |name| {
                !matches!(&state["config"][name], Value::Null) && state["config"][name] != ""
            });
            row["missingSecrets"] = json!(secrets);
            row["missingConfig"] = json!(config);
        }
        Ok(json!({"connections":connections}))
    }
}
fn merge(target: &mut Value, more: Value) {
    if let (Some(target), Value::Object(mut more)) = (target.as_object_mut(), more) {
        target.append(&mut more);
    }
}
