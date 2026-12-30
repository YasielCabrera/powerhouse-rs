use crate::{
    Apart, Contents, Document, GroupMark, History, Link, MemberChange, Membership, Retractions,
    Targets, genesis_rank, is_header, model_at, runs_apart, targets, upgrades,
};
use anyhow::{Context, Result, bail, ensure};
use ph_drive::document_drive::{self, NodeChange};
use ph_model::{Edit, Model, ModelError, Registry};
use ph_policy::{Conditions, Groups, PolicyError, Request, Subject, apply_auth, evaluate};
use ph_wire::Fault;
use ph_wire::{
    AUTH, Action, DOCUMENT, DocumentKey, GLOBAL, LOCAL, Operation, parse_millis, state_hash,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

/// The reason of an operation after the deletion of its document.
pub const DOCUMENT_DELETED: &str = "document deleted";
/// Persist the verified address at admission. A self-asserted address in a
/// signature is insufficient evidence of the right to act for that account.
pub type SubjectBindings = BTreeMap<String, String>;

#[derive(Default, Debug, Clone)]
pub struct Evidence {
    pub bindings: SubjectBindings,
    pub groups: BTreeMap<String, Membership>,
}

impl Evidence {
    pub fn subject(&self, op: &Operation) -> Subject {
        Subject {
            address: self.bindings.get(&op.id).cloned(),
            key: op.action.signer_key().map(str::to_owned),
        }
    }
    pub fn marks(&self) -> BTreeMap<String, GroupMark> {
        let groups = self.groups.iter();
        groups
            .map(|(id, members)| (id.clone(), members.mark()))
            .collect()
    }
    /// The groups of the signer at this operation. A decision asks about no
    /// other member, so the lists have none.
    pub fn groups_at(&self, op: &Operation) -> Groups {
        let Some(address) = self.bindings.get(&op.id) else {
            return Groups::new();
        };
        let lower = address.to_lowercase();
        let groups = self.groups.iter();
        groups
            .filter(|(_, members)| members.has(&lower, op))
            .map(|(id, _)| (id.clone(), json!({"members":[address]})))
            .collect()
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase")]
pub struct ReplayOptions {
    pub document_decisions: bool,
    pub auth_enforcement: bool,
    pub auth_groups: bool,
    pub auth_conditions: bool,
}

impl Default for ReplayOptions {
    fn default() -> Self {
        Self {
            document_decisions: true,
            auth_enforcement: true,
            auth_groups: true,
            auth_conditions: true,
        }
    }
}
impl ReplayOptions {
    /// Matches featureFlagFingerprint for this branch of the protocol.
    /// Targeted undo is always enabled and therefore omitted.
    pub fn fingerprint(self) -> String {
        [
            ("authConditions", self.auth_conditions),
            ("authEnforcement", self.auth_enforcement),
            ("authGroups", self.auth_groups),
            ("documentDecisions", self.document_decisions),
        ]
        .into_iter()
        .filter_map(|(name, on)| on.then_some(name))
        .collect::<Vec<_>>()
        .join(",")
    }
    pub fn check(&self) -> Result<()> {
        ensure!(
            !self.auth_conditions || self.auth_groups,
            "authConditions requires authGroups"
        );
        ensure!(
            !self.auth_groups || self.auth_enforcement,
            "authGroups requires authEnforcement"
        );
        ensure!(
            !self.auth_enforcement || self.document_decisions,
            "authEnforcement requires documentDecisions"
        );
        Ok(())
    }
}

#[derive(Debug)]
pub struct Projection {
    pub document: Document,
    /// One row per effective physical occurrence, including denied operations.
    pub rows: Vec<Operation>,
    pub targets: BTreeMap<String, Targets>,
    pub applied: HashSet<String>,
    pub dispatches: BTreeMap<String, Vec<Value>>,
    /// The changes of the members that these rows of a group made.
    pub membership: Vec<MemberChange>,
    /// The changes of the links that these rows made, in their order.
    pub links: Vec<Link>,
    /// Whether this document also decides about later operations. After an
    /// upgrade, a decision can depend on what only a replay knows.
    pub(crate) continues: bool,
    /// The scopes whose hash in the document is the one of their state.
    pub(crate) hashed: BTreeSet<String>,
}
impl Projection {
    fn new(document: Document, targets: BTreeMap<String, Targets>, rows: usize) -> Self {
        // A document that took an operation before has the hashes of its state.
        let hashed = match document.revisions.is_empty() {
            true => BTreeSet::new(),
            false => document.hashes.keys().cloned().collect(),
        };
        Self {
            document,
            hashed,
            rows: Vec::with_capacity(rows),
            targets,
            applied: HashSet::new(),
            dispatches: BTreeMap::new(),
            membership: vec![],
            links: vec![],
            continues: true,
        }
    }
    /// The hash of the present state of a scope. Only a change needs a new one.
    fn hash(&mut self, scope: &str) -> Result<String> {
        if !self.hashed.contains(scope) || !self.document.hashes.contains_key(scope) {
            let hash = self.document.scope_hash(scope)?;
            self.document.hashes.insert(scope.into(), hash);
            self.hashed.insert(scope.into());
        }
        Ok(self.document.hash(scope).to_owned())
    }
}
/// What an accepted row did.
#[derive(Default)]
struct Applied {
    dispatches: Vec<Value>,
    /// Whether the state of its scope can be another one now.
    changed: bool,
    nodes: Option<NodeChange>,
}

/// What a replay knows before it reduces the first row of an upgraded document.
#[derive(Default)]
pub(crate) struct Decisions {
    /// The reason of each refused operation, by its ID.
    denied: HashMap<String, String>,
    /// The policy that the last operation in time left.
    auth: Value,
    /// Whether a condition read the content of the document.
    reads_content: bool,
    /// The model version for each operation of the content, by its ID.
    versions: HashMap<String, u32>,
}

/// What the reduction of an edit needs beside the document.
struct Edits<'a> {
    /// The document after its first upgrade, or before a suffix.
    seed: Option<Document>,
    /// Retraction targets, also those that did not arrive yet.
    named: HashSet<(String, String)>,
    decided: Option<&'a Decisions>,
    reduction: Reduction,
}

/// What the reduction of one row leaves for the next one.
struct Reduction {
    /// The version of the model that accepted the present state of each scope,
    /// so that no reducer checks it again. It is the result of an upgrade or of
    /// the last reducer. A state of a store or of a snapshot is not in here.
    checked: BTreeMap<String, u32>,
    /// The answers of the model to the next rows, by the ID of each. They
    /// belong to the present state.
    ahead: VecDeque<(String, ph_model::Result<Edit>)>,
    /// The most rows for one call of the model.
    most: usize,
}
impl Default for Reduction {
    fn default() -> Self {
        Self {
            checked: BTreeMap::new(),
            ahead: VecDeque::new(),
            most: 256,
        }
    }
}
impl Reduction {
    /// An upgrade checks both states.
    fn upgraded(document: &Document) -> Self {
        let scopes = [GLOBAL, LOCAL].map(|scope| (scope.to_owned(), document.version()));
        Self {
            checked: match document.is_apart() {
                true => BTreeMap::new(),
                false => scopes.into(),
            },
            ..Self::default()
        }
    }
    /// The answer to this row, if the model reduces several rows at once. The
    /// other rows are the ones that probably change the document next.
    fn answer<'r, N: Iterator<Item = &'r Operation>>(
        &mut self,
        model: &Model,
        op: &Operation,
        state: &Value,
        next: impl FnOnce() -> N,
    ) -> Result<Option<ph_model::Result<Edit>>> {
        let takes = |a: &Action| model.takes_batch(&a.scope, &a.kind);
        if !takes(&op.action) {
            self.ahead.clear();
            return Ok(None);
        }
        if self.ahead.front().is_some_and(|(id, _)| *id != op.id) {
            // A row before this one was denied unexpectedly.
            self.ahead.clear();
            self.most /= 2;
        }
        if self.ahead.is_empty() && self.most > 1 {
            let next = next()
                .filter(|row| !is_header(&row.action.kind) && row.action.kind != "NOOP")
                .take_while(|row| takes(&row.action));
            let mut ids = vec![op.id.clone()];
            let mut actions = vec![serde_json::to_value(&op.action)?];
            for row in next.take(self.most - 1) {
                ids.push(row.id.clone());
                actions.push(serde_json::to_value(&row.action)?);
            }
            if actions.len() > 1 {
                let answers = model.reduce_batch(state, &actions);
                // A batch that ends early needs more time than it saves.
                self.most = match answers.len() {
                    0 => 1,
                    all if all == actions.len() => 256.min(self.most * 2),
                    1 | 2 => self.most / 4,
                    _ => self.most,
                };
                self.ahead = ids.into_iter().zip(answers).collect();
            }
        }
        Ok(self.ahead.pop_front().map(|(_, answer)| answer))
    }
}

pub struct Replay<'a> {
    pub registry: &'a Registry,
    pub options: ReplayOptions,
}

impl<'a> Replay<'a> {
    pub fn new(registry: &'a Registry) -> Self {
        Self {
            registry,
            options: ReplayOptions::default(),
        }
    }

    pub fn derive(
        &self,
        key: &DocumentKey,
        history: &History,
        evidence: &Evidence,
    ) -> Result<Projection> {
        let mut projection = self.derive_apart(key, history, evidence)?;
        projection.document.join()?;
        Ok(projection)
    }
    /// `derive` for a store. The nodes of a document-drive stay apart from the
    /// state, and the links have what each row did to them.
    pub fn derive_apart(
        &self,
        key: &DocumentKey,
        history: &History,
        evidence: &Evidence,
    ) -> Result<Projection> {
        self.options.check()?;
        let mut rows = history.effective();
        let first = *rows.first().context(Fault::DOCUMENT_NOT_FOUND)?;
        let document = Document::genesis(key, first, self.registry)?;
        let (revisions, targets) = (history.revisions(), BTreeMap::new());
        if !rows.iter().any(|row| upgrades::is_migration(&row.action)) {
            return self.reduce_ordered(document, rows, revisions, targets, evidence, None);
        }
        // Permissions follow the time. The place of an accepted upgrade among
        // the revisions then selects the reducer of each row.
        let mut decisions = self.decide(document.clone(), &rows, evidence)?;
        decisions.versions =
            upgrades::arrange(history, &mut rows, |id| decisions.denied.contains_key(id))?;
        let decided = Some(&decisions);
        let mut p = self.reduce_ordered(document, rows, revisions, targets, evidence, decided)?;
        p.continues = !decisions.reads_content && p.document.state[AUTH] == decisions.auth;
        Ok(p)
    }

    /// Decide about every row in the order of time. An upgrade to a later
    /// version changes no content here: as in TypeScript, a condition reads
    /// the document as the first version reduces it.
    fn decide(
        &self,
        document: Document,
        rows: &[&Operation],
        evidence: &Evidence,
    ) -> Result<Decisions> {
        let brings_policy = |a: &Action| a.scope == AUTH || a.kind == "UPGRADE_DOCUMENT";
        let mut decisions = Decisions {
            reads_content: self.options.auth_conditions
                && rows.iter().any(|row| {
                    brings_policy(&row.action) && ph_policy::reads_document(&row.action.input)
                }),
            ..Default::default()
        };
        let mut p = Projection::new(document, BTreeMap::new(), 0);
        let mut edits = Edits::new(None);
        for (n, row) in rows.iter().enumerate() {
            let a = &row.action;
            let content = matches!(a.scope.as_str(), GLOBAL | LOCAL);
            let mut op = fresh(row);
            op.denied_reason = self.refusal(&p.document, row, evidence, None);
            if let Some(reason) = &op.denied_reason {
                decisions.denied.insert(op.id.clone(), reason.clone());
            } else if a.scope == AUTH {
                if let Ok(auth) = change_policy(&p.document, a)? {
                    p.document.state[AUTH] = auth;
                }
            } else if upgrades::is_migration(a) {
                p.document.adopt_policy(a);
            } else if a.kind == "UPGRADE_DOCUMENT" {
                if self.upgrade(&mut p.document, a)? {
                    edits.reduction = Reduction::upgraded(&p.document);
                }
                edits.seed.get_or_insert_with(|| p.document.clone());
            } else if a.kind == "DELETE_DOCUMENT" {
                p.document.delete(a)?;
            } else if content && decisions.reads_content {
                ensure!(p.document.ready(), "missing genesis upgrade");
                self.edit(&mut p, &mut edits, &mut op, &rows[n + 1..], evidence)?;
            }
            if content && decisions.reads_content {
                p.rows.push(op);
            }
        }
        decisions.auth = p.document.state[AUTH].take();
        Ok(decisions)
    }

    /// Both cold replay and the guarded append path execute this same loop.
    /// Targets from the prefix survive until an accepted content edit supplies
    /// a new undo target. A retraction in a suffix reduces the suffix again, so
    /// its target must not be in the prefix.
    pub(crate) fn reduce_ordered(
        &self,
        document: Document,
        rows: Vec<&Operation>,
        revisions: BTreeMap<String, u32>,
        previous: BTreeMap<String, Targets>,
        evidence: &Evidence,
        decided: Option<&Decisions>,
    ) -> Result<Projection> {
        let group = document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE;
        // Members of the first state count from the first operation on.
        let mut members = match document.revision(GLOBAL) {
            0 => Value::Null,
            _ => document.state[GLOBAL]["members"].clone(),
        };
        let mut p = Projection::new(document, previous, rows.len());
        let mut edits = Edits::new(decided);
        if p.document.ready() && rows.iter().any(|row| row.action.kind == "RETRACT") {
            edits.seed = Some(p.document.clone());
        }
        for (n, row) in rows.iter().enumerate() {
            let mut op = fresh(row);
            let a = &op.action;
            let scope = &a.scope;
            let id = &a.id;
            let kind = a.kind.as_str();
            let mut dispatched = Vec::new();
            if !p.document.ready() {
                ensure!(
                    matches!(kind, "CREATE_DOCUMENT" | "UPGRADE_DOCUMENT") && scope == DOCUMENT,
                    "missing genesis upgrade"
                );
            }
            op.denied_reason = self.refusal(&p.document, &op, evidence, decided);
            if op.denied_reason.is_none() {
                match scope.as_str() {
                    DOCUMENT => match kind {
                        "CREATE_DOCUMENT" => {
                            ensure!(p.rows.is_empty(), Fault::DOCUMENT_ALREADY_EXISTS)
                        }
                        "UPGRADE_DOCUMENT" => {
                            let again = p.document.ready();
                            if self.upgrade(&mut p.document, a)? {
                                edits.reduction = Reduction::upgraded(&p.document);
                                p.hashed.clear();
                                p.links.extend(p.document.listed_nodes(again));
                            }
                            edits.seed.get_or_insert_with(|| p.document.clone());
                        }
                        "DELETE_DOCUMENT" => p.document.delete(a)?,
                        kind if ph_drive::FOLDER_ACTIONS.contains(&kind)
                            && p.document.header.document_type != document_drive::ID =>
                        {
                            p.links.extend(Link::of(None, p.document.place(a)?));
                        }
                        "ADD_RELATIONSHIP" | "REMOVE_RELATIONSHIP" | "UPDATE_RELATIONSHIP" => {
                            match p.document.change_relationship(a) {
                                Err(err) => op.error = Some(err.to_string()),
                                Ok(edge) => {
                                    p.links.extend(Link::of(edge, p.document.place(a)?));
                                }
                            }
                        }
                        // The reducers of both drives run in any scope.
                        _ if matches!(
                            p.document.header.document_type.as_str(),
                            ph_drive::DRIVE | document_drive::ID
                        ) =>
                        {
                            let version = p.document.version();
                            let reduction = &mut edits.reduction;
                            let none = |_: &Document, _| std::iter::empty();
                            let document = &mut p.document;
                            let applied =
                                self.apply_row(document, reduction, &mut op, version, none)?;
                            dispatched = applied.dispatches;
                            if op.error.is_none() {
                                let row = p.document.place(&op.action)?;
                                p.links.extend(Link::of(None, row));
                            }
                        }
                        _ => bail!("invalid document action {kind}"),
                    },
                    ph_wire::HEADER => {
                        ensure!(
                            matches!(kind, "SET_SLUG" | "SET_PREFERRED_EDITOR"),
                            "invalid header operation"
                        );
                        if let Err(error) = p.document.header.apply(a) {
                            op.error = Some(error.to_string());
                        } else {
                            p.applied.insert(id.clone());
                        }
                    }
                    AUTH => match change_policy(&p.document, a)? {
                        Ok(auth) => {
                            p.document.state[AUTH] = auth;
                            p.hashed.remove(AUTH);
                        }
                        Err(error) => {
                            op.error_name = Some(error.name().into());
                            op.error = Some(error.to_string());
                        }
                    },
                    GLOBAL | LOCAL => {
                        let later = &rows[n + 1..];
                        dispatched = self.edit(&mut p, &mut edits, &mut op, later, evidence)?;
                    }
                    _ => bail!("unsupported operation scope {scope}"),
                }
            }
            // TypeScript stores no error for an empty message. The row still
            // changed nothing, which `applied` records above.
            if op.error.as_deref() == Some("") {
                op.error = None;
                op.error_code = None;
                op.error_name = None;
            }
            if !dispatched.is_empty() {
                p.dispatches.insert(op.id.clone(), dispatched);
            }
            let scope = &op.action.scope;
            if scope == GLOBAL && group && p.document.state[GLOBAL]["members"] != members {
                let next = &p.document.state[GLOBAL]["members"];
                p.membership
                    .extend(MemberChange::between(&op, &members, next));
                members.clone_from(next);
            }
            p.document
                .header
                .last_modified_at_utc_iso
                .clone_from(&op.action.timestamp_utc_ms);
            op.hash = if scope == DOCUMENT {
                String::new()
            } else if scope == ph_wire::HEADER {
                // This scope edits header.meta and header.slug. There is no
                // state.header. hashDocumentStateForScope uses the empty string.
                state_hash(&json!(""))?
            } else {
                p.hash(scope)?
            };
            p.document.hashes.insert(scope.clone(), op.hash.clone());
            // TypeScript hashes the state of this scope for the operations of a
            // model, and for each one that a policy refused.
            let hashed = op.denied_reason.is_some() || op.action.target_field().is_none();
            if scope == DOCUMENT && hashed {
                op.hash = p.document.scope_hash(DOCUMENT)?;
            }
            p.rows.push(op);
        }
        p.document.revisions = revisions;
        for scope in [GLOBAL, LOCAL] {
            let rows: Vec<_> = p.rows.iter().filter(|r| r.action.scope == scope).collect();
            let next = targets(&rows, &p.applied);
            let present = p.targets.entry(scope.into()).or_default();
            // Without an edit to undo here, the search goes on in the prefix.
            if next.undo_target.is_some() {
                *present = next;
            } else if next.redo_target.is_some() {
                present.redo_target = next.redo_target;
            }
            if p.document.ready() {
                p.hash(scope)?;
            }
        }
        Ok(p)
    }

    /// Reduce an operation of the content. A retraction, or the arrival of
    /// what an earlier one named, reduces its scope again.
    fn edit(
        &self,
        p: &mut Projection,
        edits: &mut Edits,
        op: &mut Operation,
        later: &[&Operation],
        evidence: &Evidence,
    ) -> Result<Vec<Value>> {
        let a = &op.action;
        let mut rewritten = edits.named.contains(&(a.scope.clone(), a.id.clone()));
        if a.kind == "RETRACT" {
            rewritten = true;
            if let Some(target) = a.input["target"].as_str() {
                edits.named.insert((a.scope.clone(), target.to_owned()));
            }
        }
        if rewritten {
            self.rebuild_scope(p, edits, op)?;
            edits.reduction.checked.remove(&op.action.scope);
            return Ok(Vec::new());
        }
        let Edits {
            named,
            decided,
            reduction,
            ..
        } = edits;
        let decided = *decided;
        let version = version_of(op, &p.document, decided);
        // The rows that change the content next, if the permissions stay so.
        let next = |document: &Document, most| {
            let plain = |row: &&Operation| {
                let a = &row.action;
                a.scope == ph_wire::HEADER
                    || matches!(a.scope.as_str(), GLOBAL | LOCAL)
                        && a.kind != "RETRACT"
                        && !named.contains(&(a.scope.clone(), a.id.clone()))
                        && version_of(row, document, decided) == version
            };
            let later = later.iter().copied().take_while(plain);
            let accepted = later.filter(|row| {
                row.action.scope != ph_wire::HEADER
                    && self.refusal(document, row, evidence, decided).is_none()
            });
            accepted.take(most).collect::<Vec<_>>().into_iter()
        };
        let applied = self.apply_row(&mut p.document, reduction, op, version, next)?;
        if applied.changed {
            p.hashed.remove(&op.action.scope);
        }
        if op.error.is_none() {
            p.applied.insert(op.action.id.clone());
            let row = p.document.place(&op.action)?;
            let nodes = applied.nodes;
            if row.is_some() || nodes.is_some() {
                p.links.push(Link {
                    edge: None,
                    row,
                    nodes,
                });
            }
        }
        Ok(applied.dispatches)
    }

    /// Run an upgrade, and keep the nodes of a drive apart. Whether it did
    /// anything.
    fn upgrade(&self, document: &mut Document, action: &Action) -> Result<bool> {
        let version = document.version();
        if action.input["fromVersion"] != action.input["toVersion"] {
            document.join()?;
        }
        document.upgrade(action, self.registry)?;
        document.split(self.registry)?;
        Ok(version == 0 || document.version() != version)
    }

    /// Why a policy refuses this row. The rows that create the document need no
    /// permission.
    fn refusal(
        &self,
        doc: &Document,
        op: &Operation,
        evidence: &Evidence,
        decided: Option<&Decisions>,
    ) -> Option<String> {
        if genesis_rank(op) < 2 {
            return None;
        }
        match decided {
            Some(decisions) => decisions.denied.get(&op.id).cloned(),
            None => self.denied(doc, op, evidence),
        }
    }

    fn denied(&self, doc: &Document, op: &Operation, evidence: &Evidence) -> Option<String> {
        if self.options.document_decisions && doc.deleted() {
            return Some(DOCUMENT_DELETED.into());
        }
        if !self.options.auth_enforcement {
            return None;
        }
        let a = &op.action;
        let groups = self.options.auth_groups.then(|| evidence.groups_at(op));
        // The path of a condition does not go into a list, so the nodes of a
        // drive that are apart decide nothing.
        let conditions = self.options.auth_conditions.then_some(Conditions {
            scope_state: &doc.state[&a.scope],
            action_input: Some(&a.input),
        });
        evaluate(
            &doc.state[AUTH],
            &evidence.subject(op),
            Request::execute(&a.scope, &a.kind),
            groups.as_ref(),
            conditions,
        )
        .denied_reason()
        .map(str::to_owned)
    }

    /// A rule scope can name an operation before it arrives. On either end
    /// of that reference, resolve the graph for the prefix just observed.
    fn rebuild_scope(&self, p: &mut Projection, edits: &Edits, op: &mut Operation) -> Result<()> {
        let scope = op.action.scope.clone();
        let mut document = edits.seed.clone().context("missing seed")?;
        let rows: Vec<_> = p
            .rows
            .iter()
            .chain(std::iter::once(&*op))
            .filter(|r| r.action.scope == scope)
            .collect();
        let resolved = Retractions::resolve(&rows);
        let mut last_error = None;
        let mut reduction = match p.rows.first() {
            Some(first) if genesis_rank(first) < 2 => Reduction::upgraded(&document),
            _ => Reduction::default(),
        };
        let stays = |row: &Operation| {
            row.action.kind != "RETRACT"
                && row.denied_reason.is_none()
                && !resolved.suppressed.contains(row.action.id.as_str())
        };
        let moves =
            |row: &Operation| upgrades::is_migration(&row.action) && row.denied_reason.is_none();
        let all: Vec<_> = p.rows.iter().chain(std::iter::once(&*op)).collect();
        for (n, row) in all.iter().enumerate() {
            if moves(row) && self.upgrade(&mut document, &row.action)? {
                reduction = Reduction::upgraded(&document);
            }
            if row.action.scope != scope {
                continue;
            }
            p.applied.remove(&row.action.id);
            if !stays(row) {
                continue;
            }
            // Its reducer gets nothing that the first time found out.
            let mut again = (*row).clone();
            again.hash.clear();
            again.error = None;
            again.error_code = None;
            again.error_name = None;
            let version = version_of(&again, &document, edits.decided);
            let next = |document: &Document, most| {
                let same = |row: &&Operation| {
                    !moves(row) && version_of(row, document, edits.decided) == version
                };
                let later = all[n + 1..].iter().copied().take_while(same);
                let rows = later.filter(|row| row.action.scope == scope && stays(row));
                rows.take(most).collect::<Vec<_>>().into_iter()
            };
            self.apply_row(&mut document, &mut reduction, &mut again, version, next)?;
            if again.error.is_none() {
                p.applied.insert(again.action.id.clone());
            }
            if row.id == op.id {
                last_error = again.error;
            }
        }
        op.error = last_error;
        p.document.state[&scope] = document.state[&scope].take();
        p.hashed.remove(&scope);
        if scope == GLOBAL
            && let (Some(before), Some(after)) = (p.document.contents(), document.contents())
        {
            let (first, nodes) = (before.first.clone(), after.nodes.clone());
            let changes = nodes.since(&before.nodes);
            p.links.extend(changes.into_iter().map(Link::nodes));
            p.document.set_contents(Contents { nodes, first });
        }
        Ok(())
    }

    /// `next` has the rows that probably come after this one. Only a model that
    /// reduces several at once asks for them.
    fn apply_row<'r, N: Iterator<Item = &'r Operation>>(
        &self,
        doc: &mut Document,
        reduction: &mut Reduction,
        op: &mut Operation,
        version: u32,
        next: impl FnOnce(&Document, usize) -> N,
    ) -> Result<Applied> {
        let a = &op.action;
        if is_header(&a.kind) {
            let name = doc.header.name.clone();
            if let Err(err) = doc.header.apply(a) {
                op.error = Some(err.to_string());
            } else if a.kind == "SET_NAME" {
                // Also when the name is equal: the drive numbers it again.
                let at = parse_millis(&a.timestamp_utc_ms)?;
                doc.renames.push((at, name));
            }
            return Ok(Applied::default());
        }
        if matches!(a.kind.as_str(), "NOOP" | "RETRACT") {
            return Ok(Applied::default());
        }
        let model = model_at(self.registry, &doc.header.document_type, version)?;
        let too_deep = || {
            Fault::WRITE_REFUSED.because(format!(
                "the state has more than {MAX_STATE_LEVELS} levels of lists and objects"
            ))
        };
        let action = serde_json::to_value(a)?;
        let reduced = if let (GLOBAL, Apart::Here(contents)) = (a.scope.as_str(), &mut doc.apart) {
            // A node is at the third level of the state.
            ensure!(has_levels(&a.input, MAX_STATE_LEVELS - 2), too_deep());
            let rest = &mut doc.state[GLOBAL];
            document_drive::reduce_apart(rest, &mut contents.nodes, &action).map(|row| Applied {
                dispatches: row.dispatches,
                changed: row.changed,
                nodes: row.change,
            })
        } else {
            ensure!(
                a.scope != GLOBAL || !doc.is_apart(),
                "the nodes of drive {} are missing",
                doc.header.id
            );
            let most = reduction.most;
            let answer = reduction.answer(model, op, &doc.state, || next(doc, most))?;
            // The reducer of a document-drive reads only its own scope.
            let mut known = reduction.checked.get(&a.scope) == Some(&version);
            let reduced = if let Some(answer) = answer {
                let good = answer.is_ok();
                let state = &mut doc.state[&a.scope];
                let applied = model.apply(state, &mut known, &action, answer);
                if good && applied.is_err() {
                    // The next answers belong to the state after this one.
                    reduction.ahead.clear();
                }
                applied
            } else if runs_apart(self.registry, &doc.header.document_type) {
                let state = &doc.state[&a.scope];
                let reduced = model.reduce_checked(state, &mut known, &action, &Value::Null);
                reduced.map(|transition| {
                    doc.state[&a.scope] = transition.state;
                    transition.dispatches
                })
            } else {
                // A state can be large, so the context borrows it.
                let mut context = json!({});
                context["state"] = doc.state.take();
                let state = &context["state"][&a.scope];
                let reduced = model.reduce_checked(state, &mut known, &action, &context);
                doc.state = context["state"].take();
                reduced.map(|transition| {
                    doc.state[&a.scope] = transition.state;
                    transition.dispatches
                })
            };
            if known {
                reduction.checked.insert(a.scope.clone(), version);
            }
            if reduced.is_ok() {
                let state = &doc.state[&a.scope];
                ensure!(has_levels(state, MAX_STATE_LEVELS), too_deep());
            }
            reduced.map(|dispatches| Applied {
                dispatches,
                changed: true,
                nodes: None,
            })
        };
        match reduced {
            Ok(applied) => Ok(applied),
            Err(ModelError::Domain(error)) => {
                op.error_name = declared_error(model, &a.kind, &error.code);
                op.error_code = Some(error.code);
                op.error = Some(error.message);
                Ok(Applied::default())
            }
            Err(error @ ModelError::Invalid(_)) => {
                op.error_name = Some("InvalidActionInputError".into());
                op.error = Some(error.to_string());
                Ok(Applied::default())
            }
            Err(error) => Err(error.into()),
        }
    }
}

/// The name of the error that the operation declares with this code.
fn declared_error(model: &Model, action_type: &str, code: &str) -> Option<String> {
    let mut errors = model.operation(action_type)?["errors"].as_array()?.iter();
    let error = errors.find(|error| error["code"] == code)?;
    error["name"].as_str().map(str::to_owned)
}

/// A state between two edits of one job never reaches the store, which has a
/// lower limit. Without this one it could need more stack than a thread has.
const MAX_STATE_LEVELS: usize = 500;
/// Whether at most `most` lists and objects are in each other.
fn has_levels(value: &Value, most: usize) -> bool {
    match value {
        Value::Object(_) | Value::Array(_) if most == 0 => false,
        Value::Object(fields) => fields.values().all(|value| has_levels(value, most - 1)),
        Value::Array(items) => items.iter().all(|value| has_levels(value, most - 1)),
        _ => true,
    }
}

impl<'a> Edits<'a> {
    fn new(decided: Option<&'a Decisions>) -> Self {
        Self {
            seed: None,
            named: HashSet::new(),
            decided,
            reduction: Reduction::default(),
        }
    }
}

/// The version of the model that reduces this row.
fn version_of(op: &Operation, doc: &Document, decided: Option<&Decisions>) -> u32 {
    let version = decided.and_then(|all| all.versions.get(&op.id));
    version.copied().unwrap_or_else(|| doc.version())
}

/// The row without the results of an earlier replay.
fn fresh(row: &Operation) -> Operation {
    let mut op = row.clone();
    op.denied_reason = None;
    op.error = None;
    op.error_code = None;
    op.error_name = None;
    op
}

/// The policy after this action, or why the action changes nothing.
fn change_policy(doc: &Document, a: &Action) -> Result<Result<Value, PolicyError>> {
    ensure!(
        ph_policy::AUTH_ACTION_TYPES.contains(&a.kind.as_str()),
        "invalid auth operation"
    );
    Ok(apply_auth(
        &doc.header.id,
        &doc.header.document_type,
        &doc.header.sig["publicKey"],
        &doc.state[AUTH],
        &serde_json::to_value(a)?,
    ))
}
