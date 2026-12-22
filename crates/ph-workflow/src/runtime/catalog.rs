use super::*;
use crate::CORE;
use std::collections::BTreeMap;

fn nodes(v: &Value, depth: usize) -> Vec<Value> {
    if depth > 8 {
        return vec![];
    }
    let one = |k: &str, v: &Value| {
        let kind = match v {
            Value::Object(_) => "object",
            Value::Array(_) => "array",
            Value::Number(_) => "number",
            Value::Bool(_) => "boolean",
            Value::String(_) => "string",
            Value::Null => "null",
        };
        let mut node = json!({"name":k,"type":kind});
        let children = nodes(v, depth + 1);
        if !children.is_empty() {
            node["children"] = json!(children);
        }
        node
    };
    match v {
        Value::Array(v) => v.first().map(|n| one("0", n)).into_iter().collect(),
        Value::Object(v) => v.iter().map(|(k, v)| one(k, v)).collect(),
        _ => vec![],
    }
}
fn builtin(name: &str) -> Value {
    let (display, props, shape) = match name {
        "branch" => (
            "Branch",
            json!({"left":"SHORT_TEXT","operator":"STATIC_DROPDOWN","right":"SHORT_TEXT"}),
            json!({"result":true}),
        ),
        "assert" => (
            "Assert",
            json!({"value":"SHORT_TEXT","allowValues":"ARRAY","rejectValues":"ARRAY"}),
            json!({"value":""}),
        ),
        "router" => (
            "Router",
            json!({"branches":"ARRAY"}),
            json!({"branch":"","index":0}),
        ),
        "loop" => (
            "Loop",
            json!({"items":"ARRAY"}),
            json!({"iterations":[],"item":null}),
        ),
        "approval" => (
            "Request approval",
            json!({"title":"SHORT_TEXT","body":"LONG_TEXT","approvers":"ARRAY","reasonRequiredOn":"STATIC_DROPDOWN"}),
            json!({"approved":false,"reason":"","decidedBy":"","decidedAt":""}),
        ),
        "delay" => (
            "Delay",
            json!({"mode":"STATIC_DROPDOWN","amount":"NUMBER","unit":"STATIC_DROPDOWN","until":"DATE_TIME"}),
            json!({"resumedAt":""}),
        ),
        "manual" => ("Manual trigger", json!({"inputs":"ARRAY"}), json!({})),
        "schedule" => (
            "Schedule",
            json!({"mode":"STATIC_DROPDOWN","timezone":"SHORT_TEXT","cron":"SHORT_TEXT"}),
            json!({"scheduledFor":"","firedAt":"","timezone":""}),
        ),
        "webhook" => (
            "Webhook",
            json!({}),
            json!({"body":{},"headers":{},"queryParams":{},"method":""}),
        ),
        "waitForWebhook" => (
            "Wait for webhook",
            json!({}),
            json!({"body":{},"headers":{},"queryParams":{}}),
        ),
        _ => ("Stop", json!({}), Value::Null),
    };
    let mut fields = json!({});
    for (key, ty) in props.as_object().unwrap() {
        fields[key] = json!({"type":ty,"displayName":key,"required":matches!(key.as_str(),"value"|"items"|"title"|"branches")});
    }
    json!({"displayName":display,"props":fields,"sampleData":shape,"requireAuth":false})
}
const ACTIONS: &[&str] = &[
    "branch",
    "router",
    "loop",
    "assert",
    "delay",
    "approval",
    "stop",
    "waitForWebhook",
];
const TRIGGERS: &[&str] = &["manual", "schedule", "webhook"];
type Entries = BTreeMap<(String, String), Vec<Value>>;
fn entry(piece: &str, version: &str, kind: &str, name: &str, mut meta: Value) -> Value {
    if !meta.is_object() {
        meta = json!({});
    }
    let title = if piece == CORE {
        "Core"
    } else {
        piece.rsplit('/').next().unwrap_or(piece)
    };
    let strategy = if kind == "trigger" {
        Some(match name {
            "manual" => "MANUAL",
            "schedule" => "POLLING",
            _ => "WEBHOOK",
        })
    } else {
        None
    };
    let mut out = json!({"pieceName":piece,"pieceVersion":version,"pieceDisplayName":title,"logoUrl":"","displayName":name,
        "description":"","audience":null,"kind":kind,"strategy":strategy,"name":name,"props":{}});
    out.as_object_mut()
        .unwrap()
        .append(meta.as_object_mut().unwrap());
    out
}
impl RuntimeGraph {
    fn entries(&self) -> Entries {
        let mut map = Entries::new();
        let core = map.entry((CORE.into(), "1".into())).or_default();
        for (kind, list) in [("action", ACTIONS), ("trigger", TRIGGERS)] {
            for name in list {
                core.push(entry(CORE, "1", kind, name, builtin(name)));
            }
        }
        for ((piece, version, name), action) in &self.engine.blocks {
            map.entry((piece.clone(), version.clone()))
                .or_default()
                .push(entry(piece, version, "action", name, action.descriptor()));
        }
        for ((piece, version, name), trigger) in &self.engine.piece_triggers {
            map.entry((piece.clone(), version.clone()))
                .or_default()
                .push(entry(
                    piece,
                    version,
                    "trigger",
                    name,
                    trigger.descriptor.clone(),
                ));
        }
        map
    }
    fn descriptor(&self, b: &Value) -> Result<Value> {
        let (piece, version, name, kind) = (
            text(b, "pieceName")?,
            text(b, "pieceVersion")?,
            text(b, "name")?,
            text(b, "kind")?,
        );
        if piece == CORE {
            ensure!(
                if kind == "trigger" {
                    TRIGGERS.contains(&name)
                } else {
                    kind == "action" && ACTIONS.contains(&name)
                },
                "unknown core block"
            );
            return Ok(entry(CORE, version, kind, name, builtin(name)));
        }
        if kind == "trigger" {
            let t = self
                .engine
                .piece_triggers
                .get(&(piece.into(), version.into(), name.into()))
                .context("trigger not available")?;
            return Ok(entry(piece, version, kind, name, t.descriptor.clone()));
        }
        let action = self
            .engine
            .blocks
            .get(&(piece.into(), version.into(), name.into()))
            .filter(|_| kind == "action")
            .context("block not available")?;
        Ok(entry(piece, version, kind, name, action.descriptor()))
    }
    /// The options of a piece come from its code, which can use a credential.
    /// Options that it reads from the Reactor have the access of this host.
    fn may_run_options(&self, ctx: &RequestContext, desc: &Value, a: &Value) -> Result<()> {
        if a["block"]["pieceName"] == CORE || ctx.is_operator()? {
            return Ok(());
        }
        ensure!(desc["requireReactor"].is_null(), Fault::FORBIDDEN);
        self.write(ctx, a["workflowId"].as_str().context(Fault::FORBIDDEN)?)
    }
    pub(super) async fn catalog(
        &self,
        ctx: &RequestContext,
        field: &str,
        a: &Value,
    ) -> Result<Value> {
        let block = &a["block"];
        Ok(match field {
            "blockDescriptor" => self.descriptor(block)?,
            "blockOptions" => {
                let desc = self.descriptor(block)?;
                self.may_run_options(ctx, &desc, a)?;
                let prop = text(a, "propName")?;
                let reference = (
                    text(block, "pieceName")?.to_owned(),
                    text(block, "pieceVersion")?.to_owned(),
                    text(block, "name")?.to_owned(),
                );
                let flow = a["workflowId"].as_str();
                let secret =
                    if let Some(id) = a["connectionId"].as_str() {
                        let f = self
                            .engine
                            .workflow(flow.context("workflowId required for a connection")?)?;
                        ensure!(
                            f.definition.steps.iter().any(|s| s.connection_id.as_deref()
                                == Some(id)
                                && s.piece_name == reference.0
                                && s.piece_version == reference.1
                                && s.action_name == reference.2)
                                || f.definition.trigger.as_ref().is_some_and(|t| t
                                    .connection_id
                                    .as_deref()
                                    == Some(id)
                                    && t.piece_name == reference.0
                                    && t.piece_version == reference.1
                                    && t.trigger_name == reference.2),
                            "connection has not been bound to this block"
                        );
                        Some(self.engine.secrets.resolve(&f.id, &reference.0, id).await?)
                    } else {
                        None
                    };
                let action = if block["kind"] == "trigger" {
                    self.engine
                        .piece_triggers
                        .get(&reference)
                        .map(|t| t as &dyn crate::Action)
                } else {
                    self.engine.blocks.get(&reference).map(|a| a.as_ref())
                };
                if let Some(action) = action
                    && let Some(out) = action
                        .options_for(
                            flow,
                            prop,
                            &a["input"],
                            a["searchValue"].as_str(),
                            secret.as_ref(),
                        )
                        .await?
                {
                    return Ok(out);
                }
                let values = match prop {
                    "unit" => vec!["seconds", "minutes", "hours", "days"],
                    "reasonRequiredOn" => vec!["none", "reject", "both"],
                    "mode" if block["name"] == "schedule" => vec!["interval", "cron"],
                    "mode" if block["name"] == "delay" => vec!["for", "until"],
                    _ => return Ok(desc["props"][prop]["options"].clone()),
                };
                json!({"options":values.into_iter().map(|v|json!({"label":v,"value":v})).collect::<Vec<_>>()})
            }
            "blockOutputTree" => {
                let desc = self.descriptor(block)?;
                if !desc["outputTree"].is_null() {
                    desc["outputTree"].clone()
                } else {
                    let fields = nodes(&desc["sampleData"], 0);
                    json!({"source":if fields.is_empty(){"none"}else if block["pieceName"]==CORE{"static"}else{"sample"},"nodes":fields})
                }
            }
            "stepOutputTree" => {
                let id = text(a, "workflowId")?;
                let step = text(a, "stepId")?;
                let f = self.engine.workflow(id)?;
                let which = if f.definition.trigger.as_ref().is_some_and(|t| t.id == step) {
                    None
                } else {
                    Some(step)
                };
                match self.engine.sample(id, which).await? {
                    Some(sample)
                        if self
                            .sees_documents(ctx, sample.documents.as_ref(), &mut Default::default())
                            .await? =>
                    {
                        let output = sample.output;
                        json!({"source":"test","nodes":nodes(&output,0),"sample":output})
                    }
                    _ => json!({"source":"none","nodes":[]}),
                }
            }
            "blockResolutions" => {
                let flow = self.engine.workflow(text(a, "workflowId")?)?;
                let row = |id: &str, piece: &str, version: &str, name: &str, kind: &str| {
                    let b =
                        json!({"pieceName":piece,"pieceVersion":version,"name":name,"kind":kind});
                    let known = self.descriptor(&b).is_ok();
                    json!({"stepId":id,"pieceName":piece,"pieceVersion":version,"name":name,"kind":kind,
                        "resolvedVersion":known.then_some(version),"source":known.then_some("local"),
                        "match":if known{"exact"}else{"missing"}})
                };
                let mut result = vec![];
                if let Some(t) = &flow.definition.trigger {
                    result.push(row(
                        &t.id,
                        &t.piece_name,
                        &t.piece_version,
                        &t.trigger_name,
                        "trigger",
                    ));
                }
                for s in &flow.definition.steps {
                    result.push(row(
                        &s.id,
                        &s.piece_name,
                        &s.piece_version,
                        &s.action_name,
                        "action",
                    ));
                }
                json!(result)
            }
            _ => self.pieces(field, a)?,
        })
    }
}

impl RuntimeGraph {
    fn pieces(&self, field: &str, a: &Value) -> Result<Value> {
        let catalog = self.entries();
        let mut list = vec![];
        let count = catalog.len();
        let search = a["query"].as_str().unwrap_or("").trim().to_lowercase();
        let limit = a["limit"].as_u64().unwrap_or(25).min(250) as usize;
        let mut matches = vec![];
        let local = a["sources"]
            .as_array()
            .is_none_or(|s| s.is_empty() || s.iter().any(|v| v == "local"));
        for ((name, version), blocks) in catalog.into_iter().rev() {
            let display = blocks[0]["pieceDisplayName"].as_str().unwrap_or(&name);
            let categories = if name == CORE {
                vec!["Core"]
            } else {
                vec!["Local"]
            };
            let actions = blocks
                .iter()
                .filter(|v| v["kind"] == "action")
                .collect::<Vec<_>>();
            let triggers = blocks
                .iter()
                .filter(|v| v["kind"] == "trigger")
                .collect::<Vec<_>>();
            let mut meta = json!({"name":name,"pieceName":name,"displayName":display,"version":version,"pieceVersion":version,
            "description":"","logoUrl":"","source":"local","categories":categories,"auth":null});
            if field == "pieceCatalog" {
                meta["actions"] = json!(actions.len());
                meta["triggers"] = json!(triggers.len());
                list.push(meta);
            } else if field == "searchPieces" && local && matches.len() < limit {
                let category = a["categories"]
                    .as_array()
                    .is_none_or(|c| c.is_empty() || c.iter().any(|v| v == categories[0]));
                if !category {
                    continue;
                }
                let named = (!search.is_empty())
                    && format!("{name} {display}").to_lowercase().contains(&search);
                let hits = blocks
                    .iter()
                    .filter(|b| {
                        b["kind"] == a["kind"]
                            && (named
                                || format!(
                                    "{} {} {}",
                                    b["name"], b["displayName"], b["description"]
                                )
                                .to_lowercase()
                                .contains(&search))
                    })
                    .collect::<Vec<_>>();
                if !hits.is_empty() {
                    meta["namedPiece"] = json!(named);
                    meta["blocks"] = json!(hits);
                    matches.push(meta);
                }
            } else if a["packageName"] == name
                && a["version"]
                    .as_str()
                    .is_none_or(|v| name == CORE || v == version)
            {
                if field != "pieceTriggers" {
                    meta["actions"] = json!(actions);
                }
                if field != "pieceActions" {
                    meta["triggers"] = json!(triggers);
                }
                return Ok(meta);
            }
        }
        Ok(match field {
            "pieceCatalog" => json!(list),
            "searchPieces" => json!({"status":"ready","pieces":matches,"indexedPieces":count}),
            _ => Value::Null,
        })
    }
}
