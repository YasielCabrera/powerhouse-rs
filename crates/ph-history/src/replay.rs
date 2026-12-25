use crate::{
    Document, GroupMark, History, Link, MemberChange, Membership, Retractions, Targets, is_header,
    merged_order, model_at, targets,
};
use anyhow::{Context, Result, bail, ensure};
use ph_drive::document_drive;
use ph_model::{ModelError, Registry};
use ph_policy::{Conditions, Groups, Request, Subject, apply_auth, evaluate};
use ph_wire::Fault;
use ph_wire::{
    AUTH, Action, DOCUMENT, DocumentKey, GLOBAL, LOCAL, Operation, parse_millis, state_hash,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};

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
        self.options.check()?;
        let mut rows = history.effective();
        let first = *rows.first().context(Fault::DOCUMENT_NOT_FOUND)?;
        let document = Document::genesis(key, first, self.registry)?;
        let upgrades: Vec<_> = rows
            .iter()
            .copied()
            .filter(|r| is_migration(&r.action))
            .collect();
        if !upgrades.is_empty() {
            // An explicit scope revision is a stronger boundary than wall time.
            rows.sort_by(|a, b| {
                segment(a, &upgrades)
                    .cmp(&segment(b, &upgrades))
                    .then_with(|| merged_order(a, b))
            });
        }
        self.reduce_ordered(
            document,
            rows,
            history.revisions(),
            BTreeMap::new(),
            evidence,
        )
    }

    /// Both cold replay and the guarded append path execute this same loop.
    /// A suffix can contain no retractions. Targets from the prefix survive
    /// until an accepted content edit supplies a new undo target.
    pub(crate) fn reduce_ordered(
        &self,
        document: Document,
        rows: Vec<&Operation>,
        revisions: BTreeMap<String, u32>,
        previous: BTreeMap<String, Targets>,
        evidence: &Evidence,
    ) -> Result<Projection> {
        let key = document.key();
        let group = document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE;
        // Members of the first state count from the first operation on.
        let mut members = match document.revision(GLOBAL) {
            0 => Value::Null,
            _ => document.state[GLOBAL]["members"].clone(),
        };
        let mut p = Projection {
            document,
            rows: Vec::with_capacity(rows.len()),
            targets: previous,
            applied: HashSet::new(),
            dispatches: BTreeMap::new(),
            membership: vec![],
            links: vec![],
        };
        let mut seed = None;
        let mut named = HashSet::new();
        for row in rows {
            let mut op = row.clone();
            op.denied_reason = None;
            op.error = None;
            op.error_code = None;
            op.error_name = None;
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
            if !matches!(kind, "CREATE_DOCUMENT")
                && !(kind == "UPGRADE_DOCUMENT" && a.input["fromVersion"] == 0)
            {
                op.denied_reason = self.denied(&p.document, &op, evidence);
            }
            if op.denied_reason.is_none() {
                match scope.as_str() {
                    DOCUMENT => match kind {
                        "CREATE_DOCUMENT" => {
                            ensure!(p.rows.is_empty(), Fault::DOCUMENT_ALREADY_EXISTS)
                        }
                        "UPGRADE_DOCUMENT" => {
                            p.document.upgrade(a, self.registry)?;
                            if seed.is_none() {
                                seed = Some(p.document.clone());
                            }
                        }
                        "DELETE_DOCUMENT" => {
                            ensure!(
                                a.input["documentId"] == key.document_id,
                                "deletion target mismatch"
                            );
                            p.document.state[DOCUMENT]["isDeleted"] = true.into();
                            p.document.keep_slug = a.input["keepSlug"] == true;
                            p.document.state[DOCUMENT]["deletedAtUtcIso"] =
                                a.timestamp_utc_ms.clone().into();
                        }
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
                            dispatched = self.apply_row(&mut p.document, &mut op)?;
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
                    AUTH => {
                        ensure!(
                            ph_policy::AUTH_ACTION_TYPES.contains(&kind),
                            "invalid auth operation"
                        );
                        match apply_auth(
                            &key.document_id,
                            &p.document.header.document_type,
                            &p.document.header.sig["publicKey"],
                            &p.document.state[AUTH],
                            &serde_json::to_value(a)?,
                        ) {
                            Ok(auth) => p.document.state[AUTH] = auth,
                            Err(error) => {
                                op.error_name = Some(error.name().into());
                                op.error = Some(error.to_string());
                            }
                        }
                    }
                    GLOBAL | LOCAL => {
                        let rewritten =
                            kind == "RETRACT" || named.contains(&(scope.clone(), id.clone()));
                        if let Some(target) = a.input.get("target").and_then(Value::as_str)
                            && kind == "RETRACT"
                        {
                            named.insert((scope.clone(), target.to_owned()));
                        }
                        if rewritten {
                            self.rebuild_scope(
                                &mut p,
                                seed.as_ref().context("missing seed")?,
                                &mut op,
                            )?;
                        } else {
                            dispatched = self.apply_row(&mut p.document, &mut op)?;
                            if op.error.is_none() {
                                p.applied.insert(op.action.id.clone());
                                let row = p.document.place(&op.action)?;
                                p.links.extend(Link::of(None, row));
                            }
                        }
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
                state_hash(&p.document.state[scope])?
            };
            p.document.hashes.insert(scope.clone(), op.hash.clone());
            p.rows.push(op);
        }
        p.document.revisions = revisions;
        for scope in [GLOBAL, LOCAL] {
            let rows: Vec<_> = p.rows.iter().filter(|r| r.action.scope == scope).collect();
            let next = targets(&rows, &p.applied);
            if next.undo_target.is_some() || !p.targets.contains_key(scope) {
                p.targets.insert(scope.into(), next);
            }
            if p.document.ready() {
                p.document
                    .hashes
                    .insert(scope.into(), state_hash(&p.document.state[scope])?);
            }
        }
        Ok(p)
    }

    fn denied(&self, doc: &Document, op: &Operation, evidence: &Evidence) -> Option<String> {
        if self.options.document_decisions && doc.deleted() {
            return Some("document deleted".into());
        }
        if !self.options.auth_enforcement {
            return None;
        }
        let a = &op.action;
        let groups = self.options.auth_groups.then(|| evidence.groups_at(op));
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
    fn rebuild_scope(&self, p: &mut Projection, seed: &Document, op: &mut Operation) -> Result<()> {
        let scope = op.action.scope.clone();
        let mut document = seed.clone();
        let rows: Vec<_> = p
            .rows
            .iter()
            .chain(std::iter::once(&*op))
            .filter(|r| r.action.scope == scope)
            .collect();
        let resolved = Retractions::resolve(&rows);
        let mut last_error = None;
        for row in p.rows.iter().chain(std::iter::once(&*op)) {
            if is_migration(&row.action) && row.denied_reason.is_none() {
                document.upgrade(&row.action, self.registry)?;
            }
            if row.action.scope != scope {
                continue;
            }
            p.applied.remove(&row.action.id);
            if row.action.kind == "RETRACT"
                || row.denied_reason.is_some()
                || resolved.suppressed.contains(row.action.id.as_str())
            {
                continue;
            }
            let mut next = row.clone();
            next.error = None;
            self.apply_row(&mut document, &mut next)?;
            if next.error.is_none() {
                p.applied.insert(next.action.id.clone());
            }
            if row.id == op.id {
                last_error = next.error;
            }
        }
        op.error = last_error;
        p.document.state[&scope] = document.state[&scope].take();
        Ok(())
    }

    fn apply_row(&self, doc: &mut Document, op: &mut Operation) -> Result<Vec<Value>> {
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
            return Ok(Vec::new());
        }
        if matches!(a.kind.as_str(), "NOOP" | "RETRACT") {
            return Ok(Vec::new());
        }
        let model = model_at(self.registry, &doc.header.document_type, doc.version())?;
        let context = json!({"header":doc.header,"state":doc.state,"operation":op,"initialState":doc.initial_state});
        match model.reduce(&doc.state[&a.scope], &serde_json::to_value(a)?, &context) {
            Ok(transition) => {
                ensure!(
                    has_levels(&transition.state, MAX_STATE_LEVELS),
                    Fault::WRITE_REFUSED.because(format!(
                        "the state has more than {MAX_STATE_LEVELS} levels of lists and objects"
                    ))
                );
                doc.state[&a.scope] = transition.state;
                Ok(transition.dispatches)
            }
            Err(ModelError::Domain(error)) => {
                op.error_code = Some(error.code);
                op.error_name = Some(error.message.clone());
                op.error = Some(error.message);
                Ok(Vec::new())
            }
            Err(error @ ModelError::Invalid(_)) => {
                op.error_name = Some("InvalidActionInputError".into());
                op.error = Some(error.to_string());
                Ok(Vec::new())
            }
            Err(error) => Err(error.into()),
        }
    }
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

pub(crate) fn is_migration(a: &Action) -> bool {
    a.scope == DOCUMENT
        && a.kind == "UPGRADE_DOCUMENT"
        && a.input["fromVersion"].as_u64().is_some_and(|v| v > 0)
}

fn segment(op: &Operation, upgrades: &[&Operation]) -> usize {
    if crate::genesis_rank(op) < 2 {
        return 0;
    }
    let mut position = 1;
    for upgrade in upgrades {
        if op.id == upgrade.id {
            return position + 1;
        }
        let before = if op.action.scope == DOCUMENT {
            op.index < upgrade.index
        } else if let Some(revision) = upgrade
            .action
            .input
            .get("revision")
            .filter(|v| v.is_object())
        {
            u64::from(op.index) < revision[&op.action.scope].as_u64().unwrap_or(0)
        } else {
            parse_millis(&op.timestamp_utc_ms).ok() < parse_millis(&upgrade.timestamp_utc_ms).ok()
        };
        if before {
            break;
        }
        position += 2;
    }
    position
}
