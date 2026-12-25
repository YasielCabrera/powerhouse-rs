use crate::{
    Conditions, GROUP_DOCUMENT_TYPE, Groups, MAX_AUTH_GRANTS, Request, Subject, evaluate,
    mentioned_group_ids, referenced_group_ids,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

/// Only after the host has admitted this subject to the document.
pub fn always_readable(scope: &str) -> bool {
    matches!(scope, "document" | "auth")
}

/// The standard domain scopes exist even before their first operation is stored.
pub fn domain_scopes(state: &Value) -> impl Iterator<Item = &str> {
    ["global", "local"].into_iter().chain(
        state
            .as_object()
            .into_iter()
            .flat_map(|object| object.keys())
            .map(String::as_str)
            .filter(|scope| !matches!(*scope, "global" | "local") && !always_readable(scope)),
    )
}

fn reads_state(node: &Value, scope: &str) -> bool {
    reads(node, |read| read == scope)
}

/// Whether a grant of these rules depends on the content of the document.
pub fn reads_on_state(auth: &Value) -> bool {
    reads_document(&auth["grants"])
}

/// Whether a condition in this value, such as the input of an action, reads
/// the content of the document.
pub fn reads_document(value: &Value) -> bool {
    reads(value, |_| true)
}

fn reads(node: &Value, wanted: impl Fn(&str) -> bool) -> bool {
    let mut pending = vec![node];
    while let Some(next) = pending.pop() {
        match next {
            Value::Array(values) => pending.extend(values),
            Value::Object(object) => {
                if let Some(path) = next["attr"].as_str() {
                    if path
                        .strip_prefix("doc.")
                        .and_then(|suffix| suffix.split('.').next())
                        .is_some_and(&wanted)
                    {
                        return true;
                    }
                } else {
                    pending.extend(object.values());
                }
            }
            _ => {}
        }
    }
    false
}

fn needs_state(state: &Value, scope: &str) -> bool {
    state.get(scope).is_none()
        && state["auth"]["grants"].as_array().is_some_and(|grants| {
            grants.iter().any(|grant| {
                reads_state(&grant["where"], scope) || reads_state(&grant["principal"], scope)
            })
        })
}

/// A host with a narrowed view should hydrate these before computing visibility.
pub fn unheld_scopes_read_on_state(state: &Value) -> Vec<&str> {
    domain_scopes(state)
        .filter(|scope| needs_state(state, scope))
        .collect()
}

/// Append-only, sorted reverse index of submitted auth inputs. A later
/// removal, denial or reducer error does not erase a historical reference.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub struct GroupReferences(BTreeMap<String, BTreeSet<String>>);

impl GroupReferences {
    pub fn observe(&mut self, document_id: &str, action: &Value) {
        if action["scope"] != "auth" {
            return;
        }
        for group in mentioned_group_ids(action) {
            self.0
                .entry(group)
                .or_default()
                .insert(document_id.to_owned());
        }
    }

    pub fn referencers(&self, group_id: &str) -> impl Iterator<Item = &str> {
        self.0
            .get(group_id)
            .into_iter()
            .flatten()
            .map(String::as_str)
    }

    /// Look up full current state on the main branch. Only a non-group
    /// document that serves a real domain scope can publish the group's roster.
    pub fn serves_roster<'d>(
        &self,
        group_id: &str,
        gate: &ReadGate<'_>,
        mut lookup: impl FnMut(&str) -> Option<(&'d str, &'d Value)>,
    ) -> bool {
        gate.groups.is_some()
            && self
                .referencers(group_id)
                .take(MAX_AUTH_GRANTS)
                .filter_map(&mut lookup)
                .any(|(kind, state)| kind != GROUP_DOCUMENT_TYPE && gate.visible(state))
    }
}

/// Apply the same policy to snapshots, events and outgoing sync envelopes.
/// Supply a complete current state to evaluate conditions before narrowing it.
#[derive(Debug, Clone, Copy)]
pub struct ReadGate<'a> {
    pub subject: &'a Subject,
    pub groups: Option<&'a Groups>,
    pub conditions: bool,
    pub withhold_uninitialized: bool,
}

impl<'a> ReadGate<'a> {
    pub fn new(subject: &'a Subject) -> Self {
        Self {
            subject,
            groups: None,
            conditions: true,
            withhold_uninitialized: false,
        }
    }

    pub fn allows(&self, state: &Value, scope: &str) -> bool {
        if always_readable(scope) {
            return true;
        }
        let auth = &state["auth"];
        if self.withhold_uninitialized && auth["version"].as_f64().is_none_or(|v| v == 0.) {
            return false;
        }
        if self.conditions && needs_state(state, scope) {
            return false;
        }
        let conditions = self.conditions.then_some(Conditions {
            scope_state: &state[scope],
            action_input: None,
        });
        evaluate(
            auth,
            self.subject,
            Request::read(scope),
            self.groups,
            conditions,
        )
        .allowed()
    }

    pub fn visible(&self, state: &Value) -> bool {
        state.is_object() && domain_scopes(state).any(|scope| self.allows(state, scope))
    }

    pub fn filter(&self, state: &Value) -> Option<Value> {
        self.filter_state(state, false)
    }

    /// For a group document, the membership audience may additionally read
    /// `global`. The group's own grants still control every other domain scope.
    pub fn filter_group<'d>(
        &self,
        state: &Value,
        group_id: &str,
        references: &GroupReferences,
        lookup: impl FnMut(&str) -> Option<(&'d str, &'d Value)>,
    ) -> Option<Value> {
        let audience =
            !self.allows(state, "global") && references.serves_roster(group_id, self, lookup);
        self.filter_state(state, audience)
    }

    fn filter_state(&self, state: &Value, publish_roster: bool) -> Option<Value> {
        if !publish_roster && !self.visible(state) {
            return None;
        }
        Some(Value::Object(
            state
                .as_object()?
                .iter()
                .filter(|(scope, _)| {
                    (publish_roster && scope.as_str() == "global") || self.allows(state, scope)
                })
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ))
    }

    /// Snapshot-only lookup, where historical references are unavailable.
    /// Prefer `GroupReferences::serves_roster` for replicated histories.
    pub fn serves_roster<'d>(
        &self,
        group_id: &str,
        referencers: impl IntoIterator<Item = (&'d str, &'d Value)>,
    ) -> bool {
        self.groups.is_some()
            && referencers
                .into_iter()
                .take(MAX_AUTH_GRANTS)
                .any(|(kind, state)| {
                    kind != GROUP_DOCUMENT_TYPE
                        && referenced_group_ids(&state["auth"])
                            .iter()
                            .any(|id| id == group_id)
                        && self.visible(state)
                })
    }
}
