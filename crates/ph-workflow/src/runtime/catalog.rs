use super::{
    outputs::{self, Fields, nodes},
    *,
};
use crate::{
    CORE,
    events::REACTOR,
    installed::Installed,
    redact::Known,
    versions::{Fit, is_host_bound},
};
use std::{cmp::Reverse, collections::BTreeMap, sync::LazyLock};

/// The descriptor of each installed piece by its name and version, in the shape
/// of TypeScript.
pub(crate) type Pieces = BTreeMap<(String, String), Value>;
/// `interop/block-forms.mjs` takes it from TypeScript.
pub(super) static CORE_PIECE: LazyLock<Value> = LazyLock::new(|| {
    let text = include_str!("../../schema/core-blocks.json");
    serde_json::from_str(text).expect("valid core blocks")
});
/// As in TypeScript, how many blocks of one piece a search shows.
const BLOCKS: usize = 50;
const LISTS: [(&str, &str); 2] = [("action", "actions"), ("trigger", "triggers")];

pub(crate) fn installed(installed: &Installed) -> Pieces {
    let mut pieces = Pieces::new();
    for (key, block) in &installed.pieces {
        pieces.insert(key.clone(), block.piece().clone());
    }
    let title = |piece: &str| piece.rsplit('/').next().unwrap_or(piece).to_owned();
    let empty = |piece: &str| json!({"displayName":title(piece),"actions":[],"triggers":[]});
    for (key, own) in &installed.described {
        let known = pieces.entry(key.clone()).or_insert_with(|| empty(&key.0));
        for (field, value) in own.as_object().into_iter().flatten() {
            known[field] = value.clone();
        }
    }
    // The host can register actions in Rust, and add blocks to a piece.
    let actions = installed.blocks.iter();
    let actions = actions.map(|(key, action)| (key, "actions", action.descriptor()));
    let triggers = installed.triggers.iter();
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
    /// The blocks of this kind that match the words, with the best one first.
    fn matching(&self, kind: &str, query: &[String]) -> Option<(search::Match, Value)> {
        let key = LISTS.iter().find(|(name, _)| *name == kind)?.1;
        let entries = list(&self.piece[key]);
        let categories = list(&self.piece["categories"]).iter();
        let piece = search::Piece {
            name: self.name,
            title: self.title(),
            description: or(&self.piece["description"], ""),
            categories: categories.filter_map(Value::as_str).collect(),
            blocks: entries
                .iter()
                .map(|entry| search::Block {
                    name: or(&entry["name"], ""),
                    title: or(&entry["displayName"], ""),
                    description: or(&entry["description"], ""),
                })
                .collect(),
        };
        let found = piece.find(query)?;
        let hits = found.blocks.iter().take(BLOCKS).map(|at| {
            let (entry, block) = (&entries[*at], &piece.blocks[*at]);
            json!({"pieceName":self.name,"pieceVersion":self.version,"name":block.name,
                "pieceDisplayName":self.title(),"logoUrl":or(&self.piece["logoUrl"],""),
                "displayName":block.title,"description":block.description,"kind":kind,
                "strategy":entry["strategy"],"unsupported":self.refusal(entry)})
        });
        let mut out = self.summary();
        out["pieceName"] = json!(self.name);
        out["pieceVersion"] = json!(self.version);
        out["source"] = json!("local");
        out["unsupported"] = self.refusal(&Value::Null).clone();
        out["namedPiece"] = json!(found.named);
        out["blocks"] = hits.collect();
        Some((found, out))
    }
}
/// By title, and the versions of a piece from the last to the first.
fn listed(pieces: &Pieces) -> Vec<Listed<'_>> {
    let pieces = pieces.iter();
    let mut pieces = pieces
        .map(|((name, version), piece)| Listed {
            name,
            version,
            piece,
        })
        .collect::<Vec<_>>();
    // One that is no semantic version is older than all others.
    let age = |version| Reverse((semver::Version::parse(version).ok(), version));
    pieces.sort_by_cached_key(|piece| (piece.name, age(piece.version)));
    // All versions of a piece are where the title of the newest one is.
    let mut titles = BTreeMap::new();
    for piece in &pieces {
        let title = || piece.title().to_lowercase();
        titles.entry(piece.name).or_insert_with(title);
    }
    pieces.sort_by(|a, b| (&titles[a.name], a.name).cmp(&(&titles[b.name], b.name)));
    pieces
}
impl RuntimeGraph {
    fn known(&self) -> Arc<Pieces> {
        self.engine.installed().catalog()
    }
    /// Only the newest version of each piece, because a new step gets that one.
    /// As in TypeScript, the core blocks are not among them. The editor has its
    /// own list of these.
    fn search(&self, known: &Pieces, a: &Value) -> Value {
        let query = search::tokens(a["query"].as_str().unwrap_or(""));
        let limit = a["limit"].as_i64().unwrap_or(20).clamp(1, 50) as usize;
        // An empty filter permits everything.
        let permits = |filter: &str, own: &[Value]| {
            let wanted = list(&a[filter]);
            wanted.is_empty() || own.iter().any(|v| wanted.contains(v))
        };
        let kind = a["kind"].as_str().unwrap_or_default();
        let mut pieces = listed(known);
        pieces.dedup_by_key(|piece| piece.name);
        pieces.retain(|piece| piece.name != CORE);
        let allowed = pieces.iter().filter(|p| {
            permits("sources", &[json!("local")])
                && permits("categories", list(&p.piece["categories"]))
        });
        let mut found: Vec<_> = allowed
            .filter_map(|piece| {
                let (found, out) = piece.matching(kind, &query)?;
                let refused = !out["unsupported"].is_null();
                Some((search::order(found.score, refused, piece.title()), out))
            })
            .collect();
        found.sort_by(|a, b| a.0.cmp(&b.0));
        let found: Vec<_> = found.into_iter().take(limit).map(|(_, out)| out).collect();
        json!({"status":"ready","pieces":found,"indexedPieces":pieces.len(),"error":null})
    }
    /// The newest installed version of a piece.
    pub(super) fn latest(&self, piece: &str) -> Option<String> {
        let known = self.known();
        let versions = known.keys().filter(|(name, _)| name == piece);
        let versions = versions.map(|(_, version)| version.as_str());
        // Without a valid version it is no candidate, as in TypeScript.
        let versions = versions.filter_map(|v| Some((semver::Version::parse(v).ok()?, v)));
        versions.max().map(|(_, version)| version.to_owned())
    }
    /// The installed version that runs a block.
    fn resolution(&self, [piece, version, name, kind]: [&str; 4]) -> Fit {
        if piece != CORE {
            return self.engine.resolve_block(kind, piece, version, name);
        }
        let core = CORE_PIECE["source"]["version"].as_str().unwrap_or_default();
        let has = LISTS.iter().any(|(own, list)| {
            let known = Some(&*CORE_PIECE);
            *own == kind && known.is_some_and(|known| named(&known[*list], name).is_some())
        });
        Fit::installed(piece, (kind, name), version, has.then_some(core), core)
    }
    /// The ports that an edge can leave this block on. None for a block that is
    /// not installed.
    pub(super) fn ports(&self, block: [&str; 4]) -> Option<Vec<String>> {
        let [piece, _, name, kind] = block;
        let own = |entry: &Value| {
            let ports = list(&entry["ports"]).iter().filter_map(Value::as_str);
            ports.map(str::to_owned).collect::<Vec<_>>()
        };
        if piece == CORE {
            let (_, key) = LISTS.iter().find(|(name, _)| *name == kind)?;
            return named(&CORE_PIECE[*key], name).map(own);
        }
        let version = self.resolution(block).version?;
        if kind == "trigger" {
            return Some(vec!["next".into()]);
        }
        let known = self.known();
        let piece = known.get(&(piece.to_owned(), version))?;
        let ports = own(named(&piece["actions"], name)?);
        // The descriptor of a piece can leave out the usual ones.
        Some(match ports.is_empty() {
            true => vec!["next".into(), "error".into()],
            false => ports,
        })
    }
    /// A block and the version of its piece that runs it.
    fn block<'a>(&self, known: &'a Pieces, b: &Value) -> Result<Option<(Listed<'a>, &'a Value)>> {
        let (piece, version) = (text(b, "pieceName")?, text(b, "pieceVersion")?);
        let (name, kind) = (text(b, "name")?, text(b, "kind")?);
        let Some((_, key)) = LISTS.iter().find(|(name, _)| *name == kind) else {
            return Ok(None);
        };
        let Some(version) = self.resolution([piece, version, name, kind]).version else {
            return Ok(None);
        };
        let mut pieces = listed(known).into_iter();
        let found = pieces.find(|p| p.name == piece && p.version == version);
        Ok(found
            .and_then(|piece| Some((named(&piece.piece[*key], name)?, piece)))
            .map(|(entry, piece)| (piece, entry)))
    }
    fn descriptor(&self, b: &Value) -> Result<Value> {
        let known = self.known();
        let Some((piece, entry)) = self.block(&known, b)? else {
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
        if block["pieceName"] == REACTOR {
            let (kind, name) = (or(&block["kind"], ""), or(&block["name"], ""));
            // An expression gets its value only in a run.
            let fixed = |field: &str| {
                let value = config[field].as_str().map(str::trim);
                value.filter(|value| !value.is_empty() && !value.contains("{{"))
            };
            let fields = match (name, fixed("documentType"), fixed("actionType")) {
                ("document-get", Some(document), _) => self.state_fields(document),
                ("document-event", Some(document), Some(action)) => {
                    self.input_fields(document, action)
                }
                _ => Fields::default(),
            };
            if let Some(mut tree) = outputs::reactor(kind, name, fields.nodes) {
                if fields.truncated {
                    tree["truncated"] = json!(true);
                }
                return Ok(tree);
            }
        }
        let known = self.known();
        let desc = self
            .block(&known, block)?
            .map_or(&Value::Null, |(_, entry)| entry);
        if !desc["outputTree"].is_null() {
            return Ok(desc["outputTree"].clone());
        }
        Ok(match core {
            true => outputs::core(or(&desc["name"], "")),
            false => outputs::of_piece(desc),
        })
    }
    /// The fields that the state of this document type has.
    fn state_fields(&self, kind: &str) -> Fields {
        let Some(docs) = &self.engine.documents else {
            return Fields::default();
        };
        let registry = docs.registry();
        let fields = registry.latest(kind).map(|model| {
            let schema = &model.specification()["state"]["global"]["materialized"]["schema"];
            let name = model.definition()["model"]["name"].as_str();
            outputs::state_fields(
                schema.as_str().unwrap_or_default(),
                name.unwrap_or_default(),
            )
        });
        fields.unwrap_or_default()
    }
    /// The fields that the input of this action has.
    fn input_fields(&self, kind: &str, action: &str) -> Fields {
        let Some(docs) = &self.engine.documents else {
            return Fields::default();
        };
        let registry = docs.registry();
        let fields = registry.latest(kind).and_then(|model| {
            let operation = model.operation(action)?;
            let specification = model.api_specification();
            let modules = list(&specification["modules"]).iter();
            let mut all = modules.flat_map(|module| list(&module["operations"]));
            let shown = all.find(|shown| shown["id"] == operation["id"])?;
            Some(outputs::input_fields(
                shown["schema"].as_str()?,
                shown["name"].as_str()?,
            ))
        });
        fields.unwrap_or_default()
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
        let (piece, pinned, name) = block;
        let found = kind
            .as_str()
            .map(|kind| self.resolution([piece, pinned, name, kind]));
        let Some(version) = found.and_then(|found| found.version) else {
            return Ok(None);
        };
        let block = &(piece.clone(), version, name.clone());
        let installed = self.engine.installed();
        let action = if kind == "trigger" {
            let trigger = installed.triggers.get(block);
            trigger.map(|t| t.as_ref() as &dyn crate::Action)
        } else {
            installed.blocks.get(block).map(|a| a.as_ref())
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
                let known = self.known();
                let (_, desc) = self.block(&known, block)?.context("block not available")?;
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
                            let fields = |kind: &str| self.state_fields(kind);
                            let limit = self.engine.limits.output_bytes;
                            let shapes = outputs::Shapes::new(&fields, limit);
                            let sample = tested["sample"].take();
                            tested["nodes"] = json!(outputs::with_documents(&sample, 0, &shapes));
                            tested["sample"] = outputs::shape(sample, &shapes);
                            if shapes.truncated.get() {
                                tested["truncated"] = json!(true);
                            }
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
                    let found = self.resolution([piece, version, name, kind]);
                    let source = found.version.is_some().then_some("local");
                    json!({"stepId":id,"pieceName":piece,"pieceVersion":version,"name":name,"kind":kind,
                        "resolvedVersion":found.version,"source":source,"match":found.matched,
                        "note":found.note,"latestVersion":self.latest(piece)})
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
        let known = self.known();
        let pieces = listed(&known);
        if field == "pieceCatalog" {
            return Ok(pieces.iter().map(Listed::catalog).collect());
        }
        if field == "searchPieces" {
            return Ok(self.search(&known, a));
        }
        let version = a["version"].as_str();
        let found = pieces.iter().find(|p| {
            a["packageName"] == p.name
                && (is_host_bound(p.name) || version.is_none_or(|version| version == p.version))
        });
        Ok(found.map_or(Value::Null, |piece| match field {
            "pieceActions" => piece.blocks("actions"),
            "pieceTriggers" => piece.blocks("triggers"),
            _ => piece.detail(),
        }))
    }
}
