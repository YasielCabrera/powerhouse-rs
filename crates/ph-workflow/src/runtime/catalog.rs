use super::*;
use crate::{CORE, redact::Known};
use std::{collections::BTreeMap, sync::LazyLock};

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
/// Examples of what the core blocks give to later steps.
fn core_output(name: &str) -> Value {
    match name {
        "branch" => json!({"result":true}),
        "assert" => json!({"value":""}),
        "router" => json!({"branch":"","index":0}),
        "loop" => json!({"iterations":[],"item":null}),
        "approval" => json!({"approved":false,"reason":"","decidedBy":"","decidedAt":""}),
        "delay" => json!({"resumedAt":""}),
        "schedule" => json!({"scheduledFor":"","firedAt":"","timezone":""}),
        "webhook" => json!({"body":{},"headers":{},"queryParams":{},"method":""}),
        "waitForWebhook" => json!({"body":{},"headers":{},"queryParams":{}}),
        _ => Value::Null,
    }
}

/// The descriptor of each installed piece by its name and version, in the shape
/// of TypeScript.
pub(super) type Pieces = BTreeMap<(String, String), Value>;
/// `interop/block-forms.mjs` takes it from TypeScript.
static CORE_PIECE: LazyLock<Value> = LazyLock::new(|| {
    let text = include_str!("../../schema/core-blocks.json");
    serde_json::from_str(text).expect("valid core blocks")
});
const LISTS: [(&str, &str); 2] = [("action", "actions"), ("trigger", "triggers")];

pub(super) fn installed(engine: &Engine) -> Pieces {
    let mut pieces = Pieces::new();
    for (name, version, block) in engine.piece_blocks() {
        pieces.insert((name.into(), version.into()), block.piece().clone());
    }
    let title = |piece: &str| piece.rsplit('/').next().unwrap_or(piece).to_owned();
    let empty = |piece: &str| json!({"displayName":title(piece),"actions":[],"triggers":[]});
    for (key, own) in &engine.described {
        let known = pieces.entry(key.clone()).or_insert_with(|| empty(&key.0));
        for (field, value) in own.as_object().into_iter().flatten() {
            known[field] = value.clone();
        }
    }
    // The host can register actions in Rust, and add blocks to a piece.
    let actions = engine.blocks.iter();
    let actions = actions.map(|(key, action)| (key, "actions", action.descriptor()));
    let triggers = engine.piece_triggers.iter();
    let triggers = triggers.map(|(key, trigger)| (key, "triggers", trigger.descriptor.clone()));
    for ((piece, version, name), key, own) in actions.chain(triggers) {
        let known = pieces
            .entry((piece.clone(), version.clone()))
            .or_insert_with(|| empty(piece));
        if named(&known[key], name).is_some() {
            continue;
        }
        let mut entry = json!({"name":name,"displayName":name,"requireAuth":false,
            "ports":["next","error"],"props":[]});
        if let (Some(entry), Value::Object(mut own)) = (entry.as_object_mut(), own) {
            entry.append(&mut own);
        }
        known[key].as_array_mut().unwrap().push(entry);
    }
    let version = CORE_PIECE["source"]["version"].as_str().unwrap();
    pieces.insert((CORE.into(), version.into()), CORE_PIECE.clone());
    pieces
}
fn list(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}
fn named<'a>(entries: &'a Value, name: &str) -> Option<&'a Value> {
    list(entries).iter().find(|entry| entry["name"] == name)
}
/// The text of a field, or else this one.
fn or<'a>(value: &'a Value, other: &'a str) -> &'a str {
    value.as_str().filter(|s| !s.is_empty()).unwrap_or(other)
}
/// As in JavaScript, a field without a value is left out.
fn put(target: &mut Value, key: &str, value: &Value) {
    if !value.is_null() {
        target[key] = value.clone();
    }
}
/// The sign-in of a piece, with the reason why a method cannot be used.
fn client_auth(auth: &Value) -> Value {
    if let Value::Array(methods) = auth {
        return methods.iter().map(client_auth).collect();
    }
    let mut auth = auth.clone();
    if !auth["unsupported"].is_null() {
        auth["unsupported"] = auth["unsupported"]["reason"].clone();
    }
    auth
}
/// The fields of a block in `pieceDetail`, which has some of the names of a
/// published listing.
const DETAILS: &[(&str, &str)] = &[
    ("name", "name"),
    ("displayName", "displayName"),
    ("props", "props"),
    ("requireAuth", "requireAuth"),
    ("requireReactor", "requireReactor"),
    ("outputSchema", "outputSchema"),
    ("defaultTimeoutSeconds", "defaultTimeoutSeconds"),
    ("defaultRetry", "defaultRetry"),
    ("audience", "audience"),
    ("strategy", "type"),
    ("sampleData", "sampleData"),
    ("testStrategy", "testStrategy"),
    ("handshake", "handshakeConfiguration"),
    ("renew", "renewConfiguration"),
];
/// An installed piece as the editor lists it.
struct Listed<'a> {
    name: &'a str,
    version: &'a str,
    piece: &'a Value,
}
impl Listed<'_> {
    fn title(&self) -> &str {
        or(&self.piece["displayName"], self.name)
    }
    /// Why this block, or this piece, cannot run here.
    fn refusal<'a>(&'a self, entry: &'a Value) -> &'a Value {
        let whole = &self.piece["unsupported"]["reason"];
        if whole.is_null() {
            &entry["unsupported"]["reason"]
        } else {
            whole
        }
    }
    /// What the catalog, the search and the details have in common.
    fn summary(&self) -> Value {
        let text = |key: &str| or(&self.piece[key], "");
        json!({"displayName":self.title(),"description":text("description"),
            "logoUrl":text("logoUrl"),"categories":list(&self.piece["categories"])})
    }
    fn catalog(&self) -> Value {
        let mut out = self.summary();
        out["name"] = json!(self.name);
        out["version"] = json!(self.version);
        out["source"] = json!("local");
        out["auth"] = client_auth(&self.piece["auth"]);
        out["actionCount"] = json!(list(&self.piece["actions"]).len());
        out["triggerCount"] = json!(list(&self.piece["triggers"]).len());
        put(&mut out, "unsupported", self.refusal(&Value::Null));
        out
    }
    /// The answer of `pieceActions` or `pieceTriggers`.
    fn blocks(&self, key: &str) -> Value {
        let mut entries = list(&self.piece[key]).iter().collect::<Vec<_>>();
        // The blocks that are only for agents come last.
        entries.sort_by_key(|entry| entry["audience"] == "ai");
        let entries = entries.into_iter().map(|entry| {
            let mut out = json!({"name":entry["name"],"displayName":entry["displayName"],
                "description":or(&entry["description"],"")});
            if key == "actions" {
                out["audience"] = entry["audience"].clone();
            } else {
                out["strategy"] = entry["strategy"].clone();
            }
            put(&mut out, "unsupported", self.refusal(entry));
            out
        });
        json!({"name":self.name,"displayName":self.title(),"version":self.version,
            key:entries.collect::<Vec<_>>(),"auth":client_auth(&self.piece["auth"])})
    }
    fn detail(&self) -> Value {
        let mut out = self.summary();
        out["name"] = json!(self.name);
        out["version"] = json!(self.version);
        out["auth"] = client_auth(&self.piece["auth"]);
        for (_, key) in LISTS {
            let mut entries = json!({});
            for entry in list(&self.piece[key]) {
                let mut block = json!({"description":or(&entry["description"],"")});
                for (own, published) in DETAILS {
                    put(&mut block, published, &entry[*own]);
                }
                entries[or(&entry["name"], "")] = block;
            }
            out[key] = entries;
        }
        out
    }
    /// The blocks of this kind that have the words, or all if the piece has them.
    fn matching(&self, kind: &str, search: &str) -> Option<Value> {
        let key = LISTS.iter().find(|(name, _)| *name == kind)?.1;
        let has = |text: String| text.to_lowercase().contains(search);
        let whole = !search.is_empty() && has(format!("{} {}", self.name, self.title()));
        let mut hits = vec![];
        for entry in list(&self.piece[key]) {
            let text = |key: &str| or(&entry[key], "");
            let (name, title) = (text("name"), text("displayName"));
            let description = text("description");
            if !whole && !has(format!("{name} {title} {description}")) {
                continue;
            }
            hits.push(
                json!({"pieceName":self.name,"pieceVersion":self.version,"name":name,
                "pieceDisplayName":self.title(),"logoUrl":or(&self.piece["logoUrl"],""),
                "displayName":title,"description":description,"kind":kind,
                "strategy":entry["strategy"],"unsupported":self.refusal(entry)}),
            );
        }
        let mut out = self.summary();
        out["pieceName"] = json!(self.name);
        out["pieceVersion"] = json!(self.version);
        out["source"] = json!("local");
        out["unsupported"] = self.refusal(&Value::Null).clone();
        out["namedPiece"] = json!(whole);
        out["blocks"] = json!(hits);
        (!hits.is_empty()).then_some(out)
    }
}
impl RuntimeGraph {
    /// By title, and the versions of a piece from the last to the first.
    fn listed(&self) -> Vec<Listed<'_>> {
        let pieces = self.pieces.iter().rev();
        let mut pieces = pieces
            .map(|((name, version), piece)| Listed {
                name,
                version,
                piece,
            })
            .collect::<Vec<_>>();
        pieces.sort_by_key(|piece| piece.title().to_lowercase());
        pieces
    }
    /// The newest installed version of a piece.
    pub(super) fn latest(&self, piece: &str) -> Option<&str> {
        let versions = self.pieces.keys().filter(|(name, _)| name == piece);
        let versions = versions.map(|(_, version)| version.as_str());
        // Without a valid version it is no candidate, as in TypeScript.
        let versions = versions.filter_map(|v| Some((semver::Version::parse(v).ok()?, v)));
        versions.max().map(|(_, version)| version)
    }
    /// A block and its piece. Every version of the core piece is the one here.
    fn block(&self, b: &Value) -> Result<Option<(Listed<'_>, &Value)>> {
        let (piece, version) = (text(b, "pieceName")?, text(b, "pieceVersion")?);
        let (name, kind) = (text(b, "name")?, text(b, "kind")?);
        let found = self
            .listed()
            .into_iter()
            .find(|p| p.name == piece && (piece == CORE || p.version == version));
        let key = LISTS.iter().find(|(name, _)| *name == kind);
        Ok(found
            .zip(key)
            .and_then(|(piece, (_, key))| Some((named(&piece.piece[*key], name)?, piece)))
            .map(|(entry, piece)| (piece, entry)))
    }
    fn descriptor(&self, b: &Value) -> Result<Value> {
        let Some((piece, entry)) = self.block(b)? else {
            return Ok(Value::Null);
        };
        // No form for a block that cannot run.
        if let Some(reason) = piece.refusal(entry).as_str() {
            let (name, kind) = (text(b, "name")?, text(b, "kind")?);
            bail!("The {kind} \"{name}\" of \"{}\": {reason}", piece.name);
        }
        let mut out = json!({"auth":client_auth(&piece.piece["auth"])});
        put(&mut out, "displayName", &piece.piece["displayName"]);
        put(&mut out, "logoUrl", &piece.piece["logoUrl"]);
        put(&mut out, text(b, "kind")?, entry);
        Ok(out)
    }
    /// The authored shape of what a block gives to later steps.
    fn output_tree(&self, block: &Value, config: &Value) -> Result<Value> {
        let core = block["pieceName"] == CORE;
        if core && block["kind"] == "trigger" && block["name"] == "manual" {
            let fields = crate::manual::output(config);
            let source = if fields.is_empty() { "none" } else { "static" };
            return Ok(json!({"source":source,"nodes":fields}));
        }
        let desc = self.block(block)?.map_or(&Value::Null, |(_, entry)| entry);
        if !desc["outputTree"].is_null() {
            return Ok(desc["outputTree"].clone());
        }
        let sample = if core {
            core_output(or(&desc["name"], ""))
        } else {
            desc["sampleData"].clone()
        };
        let fields = nodes(&sample, 0);
        let source = if fields.is_empty() {
            "none"
        } else if core {
            "static"
        } else {
            "sample"
        };
        Ok(json!({"source":source,"nodes":fields}))
    }
    /// The options of a piece come from its code, which can use a credential.
    /// Options that it reads from the Reactor have the access of this host.
    async fn may_run_options(&self, ctx: &RequestContext, desc: &Value, a: &Value) -> Result<()> {
        if a["block"]["pieceName"] == CORE || ctx.is_operator()? {
            return Ok(());
        }
        ensure!(desc["requireReactor"].is_null(), Fault::FORBIDDEN);
        let id = a["workflowId"].as_str().context(Fault::FORBIDDEN)?;
        self.starts(ctx, id).await
    }
    /// Whether the options are for a block that is in no workflow of the settings.
    pub(super) fn edits_document(&self, a: &Value) -> bool {
        let Some(docs) = &self.engine.documents else {
            return false;
        };
        a["workflowId"].as_str().is_none_or(|id| docs.covers(id))
    }
    /// The options have the access of the caller, also for what they read from
    /// the Reactor.
    async fn document_options(
        &self,
        ctx: &RequestContext,
        block: &(String, String, String),
        kind: &Value,
        a: &Value,
    ) -> Result<Option<Value>> {
        let docs = self.engine.documents.as_ref();
        let docs = docs.context("no workflow documents")?;
        // Only the list of callable workflows needs the document.
        let mut flow = None;
        if let Some(id) = a["workflowId"].as_str()
            && self.engine.is_known(id)
            && self.reads(ctx, id).await?
        {
            flow = Some(id);
        }
        let connection = a["reactorConnectionId"].as_str();
        if let Some(id) = connection {
            docs.reactor(&ctx.subject, Some(id), false).await?;
        }
        let secret = match a["connectionId"].as_str() {
            Some(id) => {
                let person = Some(&ctx.subject);
                self.engine
                    .document_credential(id, &block.0, person)
                    .await?
            }
            None => {
                let named = flow.is_some() || connection.is_some();
                ensure!(named || ctx.can_contribute()?, Fault::FORBIDDEN);
                None
            }
        };
        let editing = crate::Editing {
            engine: &self.engine,
            person: &ctx.subject,
            connection,
            flow,
        };
        let secret = secret.as_ref();
        self.options(block, kind, flow, a, secret, Some(&editing))
            .await
    }
    async fn options(
        &self,
        block: &(String, String, String),
        kind: &Value,
        flow: Option<&str>,
        a: &Value,
        secret: Option<&crate::Secret>,
        editing: Option<&crate::Editing<'_>>,
    ) -> Result<Option<Value>> {
        let action = if kind == "trigger" {
            let trigger = self.engine.piece_triggers.get(block);
            trigger.map(|t| t as &dyn crate::Action)
        } else {
            self.engine.blocks.get(block).map(|a| a.as_ref())
        };
        let Some(action) = action else {
            return Ok(None);
        };
        let (prop, search) = (text(a, "propName")?, a["searchValue"].as_str());
        action
            .options_for(flow, prop, &a["input"], search, secret, editing)
            .await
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
                let (_, desc) = self.block(block)?.context("block not available")?;
                let edits_document = self.edits_document(a);
                if !edits_document {
                    self.may_run_options(ctx, desc, a).await?;
                }
                let prop = text(a, "propName")?;
                let reference = (
                    text(block, "pieceName")?.to_owned(),
                    text(block, "pieceVersion")?.to_owned(),
                    text(block, "name")?.to_owned(),
                );
                let flow = a["workflowId"].as_str();
                let secret =
                    if let Some(id) = a["connectionId"].as_str().filter(|_| !edits_document) {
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
                let secret = secret.as_ref();
                let kind = &block["kind"];
                let found = match edits_document {
                    true => self.document_options(ctx, &reference, kind, a).await?,
                    false => {
                        self.options(&reference, kind, flow, a, secret, None)
                            .await?
                    }
                };
                if let Some(options) = found {
                    return Ok(options);
                }
                let options = named(&desc["props"], prop).map(|p| &p["staticOptions"]);
                match options {
                    Some(options) if !options.is_null() => json!({"options":options}),
                    _ => Value::Null,
                }
            }
            "blockOutputTree" => self.output_tree(block, &a["config"])?,
            "stepOutputTree" => {
                let id = text(a, "workflowId")?;
                let step = text(a, "stepId")?;
                if self.engine.is_document(id) {
                    return match self.draft_output(ctx, id, step).await? {
                        Ok(mut tested) => {
                            tested["source"] = json!("test");
                            tested["nodes"] = json!(nodes(&tested["sample"], 0));
                            Ok(tested)
                        }
                        Err(block) => self.output_tree(&block, &block["config"]),
                    };
                }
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
                        // Earlier versions stored it as it was.
                        let output = Known::default().value(&sample.output);
                        json!({"source":"test","nodes":nodes(&output,0),"sample":output})
                    }
                    _ => json!({"source":"none","nodes":[]}),
                }
            }
            "blockResolutions" => {
                let id = text(a, "workflowId")?;
                let definition = if self.engine.is_document(id) {
                    self.draft(ctx, id).await?.flow.definition
                } else {
                    self.engine.workflow(id)?.definition.clone()
                };
                let row = |id: &str, piece: &str, version: &str, name: &str, kind: &str| {
                    let b =
                        json!({"pieceName":piece,"pieceVersion":version,"name":name,"kind":kind});
                    let found = self
                        .block(&b)
                        .ok()
                        .flatten()
                        .map(|(piece, _)| piece.version);
                    let mut row = json!({"stepId":id,"pieceName":piece,"pieceVersion":version,"name":name,"kind":kind,
                        "resolvedVersion":found,"source":found.map(|_|"local"),
                        "match":if found.is_some(){"exact"}else{"missing"}});
                    let latest = self.latest(piece);
                    row["latestVersion"] = json!(latest);
                    if piece == CORE && found.is_some() {
                        row["match"] = json!("installed");
                    }
                    let has = |version| {
                        let key = (piece.to_owned(), String::from(version));
                        self.pieces.contains_key(&key)
                    };
                    row["note"] = json!(match (found, latest) {
                        (Some(own), _) if own != version => Some(format!(
                            "Runs the installed {own}; the block pins {version}"
                        )),
                        (Some(_), _) => None,
                        (None, None) => Some(format!("No source has the piece {piece}")),
                        (None, Some(own)) if piece == CORE =>
                            Some(format!("{piece}@{own} has no {kind} \"{name}\"")),
                        (None, Some(_)) if has(version) =>
                            Some(format!("{piece}@{version} has no {kind} \"{name}\"")),
                        // This server runs no other version than the pinned one.
                        (None, Some(own)) => Some(format!(
                            "Pinned {version} is not available; this server has {own}"
                        )),
                    });
                    row
                };
                let mut result = vec![];
                if let Some(t) = &definition.trigger {
                    result.push(row(
                        &t.id,
                        &t.piece_name,
                        &t.piece_version,
                        &t.trigger_name,
                        "trigger",
                    ));
                }
                for s in &definition.steps {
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
        let pieces = self.listed();
        if field == "pieceCatalog" {
            return Ok(pieces.iter().map(Listed::catalog).collect());
        }
        if field == "searchPieces" {
            let search = a["query"].as_str().unwrap_or("").trim().to_lowercase();
            let limit = a["limit"].as_u64().unwrap_or(25).min(250) as usize;
            // An empty filter permits everything.
            let permits = |filter: &str, own: &[Value]| {
                let wanted = list(&a[filter]);
                wanted.is_empty() || own.iter().any(|v| wanted.contains(v))
            };
            let kind = a["kind"].as_str().unwrap_or_default();
            let matches = pieces
                .iter()
                .filter(|p| {
                    permits("sources", &[json!("local")])
                        && permits("categories", list(&p.piece["categories"]))
                })
                .filter_map(|p| p.matching(kind, &search))
                .take(limit)
                .collect::<Vec<_>>();
            return Ok(json!({"status":"ready","pieces":matches,"indexedPieces":pieces.len()}));
        }
        let version = a["version"].as_str();
        let found = pieces.iter().find(|p| {
            a["packageName"] == p.name
                && (p.name == CORE || version.is_none_or(|version| version == p.version))
        });
        Ok(found.map_or(Value::Null, |piece| match field {
            "pieceActions" => piece.blocks("actions"),
            "pieceTriggers" => piece.blocks("triggers"),
            _ => piece.detail(),
        }))
    }
}
