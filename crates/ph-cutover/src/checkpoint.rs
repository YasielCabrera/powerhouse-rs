//! A comparison of a known, readable collection, independent of a backend's
//! ordinals, cursor spelling and relationship index insertion timestamps.
use anyhow::{Context, Result, ensure};
use ph_remote::{Client, DocumentKey, Filter};
use ph_wire::digest;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Scope {
    /// The main drive, plus any detached documents or other branches to cover.
    pub drive: String,
    #[serde(default)]
    pub include: Vec<DocumentKey>,
    /// Pin model versions before the rehearsal. Unknown versions stop it.
    pub models: BTreeMap<String, BTreeSet<u32>>,
    #[serde(default = "default_page")]
    pub page_size: u32,
}
fn default_page() -> u32 {
    100
}
impl Scope {
    pub fn validate(&self) -> Result<()> {
        ph_wire::validate_name(&self.drive)?;
        for key in &self.include {
            key.validate()?;
        }
        ensure!(
            (1..=1000).contains(&self.page_size),
            "invalid pilot page size"
        );
        ensure!(!self.models.is_empty(), "missing pilot allow-list");
        for (id, versions) in &self.models {
            ph_wire::validate_name(id)?;
            ensure!(
                !versions.is_empty() && !versions.contains(&0),
                "invalid model versions"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Entry {
    pub key: DocumentKey,
    pub document_type: String,
    pub version: u32,
    pub view: String,
    pub history: String,
    pub relationships: String,
    pub revisions: BTreeMap<String, u32>,
    pub operations: usize,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Checkpoint {
    pub profile: String,
    pub documents: Vec<Entry>,
}
impl Checkpoint {
    pub fn digest(&self) -> Result<String> {
        digest(&json!(self))
    }
    pub fn compare(&self, other: &Self) -> Result<()> {
        ensure!(self.profile == other.profile, "profile mismatch");
        ensure!(
            self.documents.len() == other.documents.len(),
            "membership mismatch"
        );
        for (a, b) in self.documents.iter().zip(&other.documents) {
            ensure!(a.key == b.key, "document identity mismatch");
            let key = &a.key;
            ensure!(
                a.document_type == b.document_type && a.version == b.version,
                "model mismatch at {key:?}"
            );
            ensure!(
                a.revisions == b.revisions && a.operations == b.operations,
                "revision mismatch at {key:?}"
            );
            ensure!(a.history == b.history, "signed history mismatch at {key:?}");
            ensure!(a.view == b.view, "authorized state mismatch at {key:?}");
            ensure!(
                a.relationships == b.relationships,
                "relationship mismatch at {key:?}"
            );
        }
        Ok(())
    }
}

fn advance(cursor: &mut String, prior: &mut BTreeSet<String>, next: Option<&str>) -> Result<bool> {
    let Some(value) = next else { return Ok(false) };
    ensure!(
        value.len() <= 4096 && prior.len() < 100_000 && prior.insert(value.to_owned()),
        "cursor cycle or excessive traversal"
    );
    *cursor = value.to_owned();
    Ok(true)
}

async fn capture_document(
    client: &Client,
    key: &DocumentKey,
    scope: &Scope,
    queue: &mut VecDeque<DocumentKey>,
) -> Result<Entry> {
    let mut doc = client.read(key, None, None).await?;
    ensure!(
        doc.document.id == key.document_id,
        "expected an immutable document id"
    );
    let version = doc.document.state["document"]["version"]
        .as_u64()
        .and_then(|n| u32::try_from(n).ok())
        .context("document scope unavailable")?;
    let model = &doc.document.document_type;
    ensure!(
        scope
            .models
            .get(model)
            .is_some_and(|versions| versions.contains(&version)),
        "model version outside the pilot: {model} v{version}"
    );
    for name in ["auth", "global", "local"] {
        ensure!(
            doc.document.state.get(name).is_some(),
            "incomplete administrative view, missing {name}"
        );
    }
    doc.child_ids.sort();
    doc.document
        .revisions_list
        .sort_by(|a, b| a.scope.cmp(&b.scope));
    let revisions: BTreeMap<_, _> = doc
        .document
        .revisions_list
        .iter()
        .map(|r| (r.scope.clone(), r.revision))
        .collect();
    ensure!(
        revisions.len() == doc.document.revisions_list.len(),
        "duplicate scope revision"
    );
    let mut streams = BTreeMap::<String, Vec<Value>>::new();
    let mut cursor = String::new();
    let mut prior = BTreeSet::new();
    let mut operations = 0;
    loop {
        let page = client
            .operations(key, &Filter::default(), &cursor, scope.page_size)
            .await?;
        for op in &page.items {
            op.validate(key)?;
            ph_signing::verify_for(&key.document_id, &key.branch, &op.action)?;
            let delegation = ph_identity::verify_delegated_action(&json!(op.action), None)?;
            ensure!(
                delegation.is_none_or(|d| {
                    d.covers(&key.document_id, op.action.input["workflowId"].as_str())
                }),
                "delegation for another resource"
            );
            let stream = streams.entry(op.action.scope.clone()).or_default();
            ensure!(
                stream.len() == op.index as usize,
                "operation gap in {}",
                op.action.scope
            );
            stream.push(json!(op));
            operations += 1;
        }
        let next = page.next(&cursor)?;
        if !advance(&mut cursor, &mut prior, next)? {
            break;
        }
    }
    ensure!(streams.contains_key("document"), "missing signed genesis");
    for (name, rows) in &streams {
        ensure!(
            revisions.get(name).copied().map(|v| v as usize) == Some(rows.len()),
            "unexpected stream {name}"
        );
    }
    for (name, revision) in &revisions {
        ensure!(
            streams.get(name).map_or(0, Vec::len) == *revision as usize,
            "incomplete operation page for scope {name}"
        );
    }
    let mut edges = BTreeMap::new();
    cursor.clear();
    prior.clear();
    loop {
        let page = client
            .edges(key, false, None, &cursor, scope.page_size)
            .await?;
        for edge in &page.items {
            ensure!(
                edge.source_id == key.document_id,
                "relationship source mismatch"
            );
            let edge_id = digest(&json!([
                edge.source_id,
                edge.target_id,
                edge.relationship_type
            ]))?;
            ensure!(
                edges.insert(edge_id, edge.metadata.clone()).is_none(),
                "duplicate relationship"
            );
            if matches!(edge.relationship_type.as_str(), "child" | "drive/child") {
                queue.push_back(DocumentKey::new(&edge.target_id, &key.branch));
            }
        }
        let next = page.next(&cursor)?;
        if !advance(&mut cursor, &mut prior, next)? {
            break;
        }
    }
    for id in &doc.child_ids {
        queue.push_back(DocumentKey::new(id, &key.branch));
    }
    Ok(Entry {
        key: key.clone(),
        document_type: model.clone(),
        version,
        view: digest(&json!(doc))?,
        history: digest(&json!(streams))?,
        relationships: digest(&json!(edges))?,
        revisions,
        operations,
    })
}

/// Use a caller entitled to inspect every scope on this collection. Comparison
/// never writes the document payload or signatures to the cutover journal.
pub async fn capture(client: &Client, scope: &Scope) -> Result<Checkpoint> {
    scope.validate()?;
    let client = client.for_drive(&scope.drive)?;
    let mut seen = BTreeSet::new();
    let mut queue = VecDeque::from([DocumentKey::main(&scope.drive)]);
    queue.extend(scope.include.iter().cloned());
    let mut documents = vec![];
    while let Some(key) = queue.pop_front() {
        if !seen.insert(key.clone()) {
            continue;
        }
        ensure!(seen.len() <= 100_000, "pilot exceeds the collection limit");
        let entry = capture_document(&client, &key, scope, &mut queue)
            .await
            .with_context(|| format!("inspect {key:?}"))?;
        documents.push(entry);
    }
    documents.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(Checkpoint {
        profile: digest(&json!(scope))?,
        documents,
    })
}

/// The caller fences external write paths and drains side effects before
/// switching. Repeat the observations so a moving tail cannot pass once.
pub async fn compare(source: &Client, candidate: &Client, scope: &Scope) -> Result<Checkpoint> {
    let (left, right) = tokio::try_join!(capture(source, scope), capture(candidate, scope))?;
    left.compare(&right)?;
    let (a, b) = tokio::try_join!(capture(source, scope), capture(candidate, scope))?;
    left.compare(&a)?;
    right.compare(&b)?;
    Ok(left)
}
