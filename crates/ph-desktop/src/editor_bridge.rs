//! The editor sees authorized snapshots. Private keys, credentials, storage
//! handles and network clients remain in the native process.
use crate::{catalog::Catalog, workspace::Preferences};
use anyhow::{Result, ensure};
use ph_drive::{Kind, Node};
use ph_runtime::Runtime;
use ph_sdk::{
    Action, ActionCandidate, Client, Document, DocumentKey, OperationFilter, reactor::unless_closed,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) fn id(package: &str, editor: &ph_packages::Extension) -> String {
    let name = editor.options["editorId"]
        .as_str()
        .unwrap_or(&editor.export);
    json!([package, name]).to_string()
}
pub(crate) fn available<'a>(
    packages: &'a ph_runtime::Packages,
    model: &'a str,
) -> impl Iterator<Item = (String, &'a ph_packages::Extension)> {
    packages.iter().flat_map(move |pkg| {
        pkg.extensions
            .iter()
            .filter(move |e| {
                e.kind == "editor"
                    && e.options["documentTypes"]
                        .as_array()
                        .is_some_and(|types| types.iter().any(|t| t == model))
            })
            .map(move |e| (id(&pkg.name, e), e))
    })
}

pub(crate) fn active<'a>(
    packages: &'a ph_runtime::Packages,
    editors: &BTreeMap<String, String>,
    ty: &'a str,
) -> Option<&'a ph_packages::Extension> {
    let ids = available(packages, ty).map(|(id, _)| id);
    let place = choice(ids, editors.get(ty))?;
    available(packages, ty).nth(place).map(|(_, editor)| editor)
}
/// The place of the editor that the person chose. An empty name is the native
/// editor. The package of a choice can be gone, and then the first one is used.
pub(crate) fn choice(ids: impl Iterator<Item = String>, chosen: Option<&String>) -> Option<usize> {
    let ids: Vec<_> = ids.collect();
    let known = |chosen: &String| ids.iter().position(|id| id == chosen);
    let place = match chosen {
        Some(native) if native.is_empty() => return None,
        chosen => chosen.and_then(known).unwrap_or_default(),
    };
    (place < ids.len()).then_some(place)
}

pub(crate) async fn snapshot(
    rt: &Runtime,
    prefs: &Preferences,
    selected: Option<&Document>,
    drive: Option<&Document>,
    catalog: &Catalog,
) -> Result<Option<Value>> {
    let Some(doc) = selected else { return Ok(None) };
    let ty = &doc.header.document_type;
    let Some(editor) = active(&rt.packages, &prefs.editors, ty) else {
        return Ok(None);
    };
    let mut packet = json!({"document": doc.as_ph_document()});
    // The toolbar of an editor asks for it. The address stays in the app.
    if drive.is_some_and(|d| prefs.peers.iter().any(|peer| peer.drive == d.header.id)) {
        packet["switchboard"] = json!(true);
    }
    if editor.options["attachments"] == true {
        packet["attachments"] = json!(true);
    }
    let mut types = BTreeSet::from([doc.header.document_type.clone()]);
    let file = |node: &&Node| node.kind == Kind::File;
    if editor.options["readDrive"] == true
        && let Some(drive) = drive
        && drive.header.branch == doc.header.branch
        && let nodes = catalog.nodes()
        && nodes.iter().filter(file).any(|n| n.id == doc.header.id)
        && let view = rt.client.read()
        // Only such an editor gets the links of the drive.
        && let Some(drive) = unless_closed(view.get(&drive.key()).await)?.flatten()
    {
        let mut allowed = BTreeSet::new();
        let mut siblings = vec![];
        types.insert(drive.header.document_type.clone());
        for node in nodes.iter().filter(file) {
            let key = DocumentKey::new(&node.id, &drive.header.branch);
            let Some(found) = unless_closed(view.get(&key).await)?.flatten() else {
                continue;
            };
            types.insert(found.header.document_type.clone());
            allowed.insert(&node.id);
            if found.header.id != doc.header.id {
                siblings.push(found.as_ph_document());
            }
        }
        packet["drive"] = drive.as_ph_document();
        packet["folderId"] = json!(prefs.folder);
        packet["nodes"] = json!(
            nodes
                .iter()
                .filter(|n| n.kind == Kind::Folder || allowed.contains(&n.id))
                .collect::<Vec<_>>()
        );
        packet["driveDocuments"] = json!(siblings);
    }
    packet["models"] = json!(
        rt.reactor()
            .registry()
            .iter()
            .filter(|m| types.contains(m.id()))
            .map(|m| json!({"version":m.version(), "definition":m.definition(), "from":m.upgrade_from()}))
            .collect::<Vec<_>>()
    );
    if rt.account.expires_at.is_some() {
        packet["user"] = json!({"address":rt.account.address, "chainId":rt.account.chain_id, "networkId":rt.account.network_id});
    }
    Ok(Some(packet))
}

/// Read operations for the current document. The caller cannot supply a
/// target or impersonate another subject by changing an IPC payload.
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "method", rename_all = "camelCase", deny_unknown_fields)]
pub enum EditorQuery {
    Attachment {
        operation: String,
        input: Value,
    },
    Evaluate {
        candidates: Vec<ActionCandidate>,
    },
    Describe,
    UndoRedo {
        scope: String,
    },
    Operations {
        filter: OperationFilter,
        offset: usize,
        limit: usize,
    },
}
impl EditorQuery {
    pub(crate) async fn run(self, ws: &mut crate::Workspace, key: &DocumentKey) -> Result<Value> {
        let view = ws.runtime.client.read();
        let doc = view.require(key).await?;
        match self {
            Self::Attachment { operation, input } => ws.editor_file(&doc, &operation, input).await,
            Self::Evaluate { candidates } => {
                ensure!(candidates.len() <= 256, "too many candidates");
                let mut result = view.evaluate_actions(key, &candidates).await?;
                // A "yes" here must never promise a write unavailable to editors.
                for (c, decision) in candidates.iter().zip(&mut result.evaluations) {
                    if reserved(&c.scope) {
                        *decision = ph_sdk::Evaluation::Deny {
                            reason: "reserved scope".into(),
                        };
                    }
                }
                let count = result
                    .evaluations
                    .iter()
                    .filter(|d| matches!(d, ph_sdk::Evaluation::Allow))
                    .count();
                let total = candidates.len();
                result.all_allowed = total > 0 && count == total;
                result.any_allowed = count > 0;
                result.all_denied = total > 0 && count == 0;
                result.any_denied = count < total;
                Ok(json!(result))
            }
            Self::Describe => Ok(json!(view.describe(key).await?)),
            Self::UndoRedo { scope } => Ok(json!(view.undo_redo_availability(key, &scope).await?)),
            Self::Operations {
                filter,
                offset,
                limit,
            } => {
                ensure!((1..=1000).contains(&limit), "invalid history page");
                let rows = view.operations(key, &filter).await?;
                let total = rows.len();
                let page = rows
                    .into_iter()
                    .skip(offset)
                    .take(limit)
                    .map(|row| row.operation)
                    .collect::<Vec<_>>();
                let mut result = json!({"results":page,"totalCount":total});
                if offset.saturating_add(limit) < total {
                    result["nextCursor"] = json!((offset + limit).to_string());
                }
                Ok(result)
            }
        }
    }
}
pub(crate) fn reserved(scope: &str) -> bool {
    matches!(scope, ph_sdk::AUTH | ph_sdk::DOCUMENT | ph_sdk::HEADER)
}
pub(crate) async fn write(
    client: &Client,
    key: &DocumentKey,
    actions: Vec<Action>,
) -> Result<Value> {
    ensure!((1..=256).contains(&actions.len()), "invalid edit group");
    ensure!(
        !actions.iter().any(|a| reserved(&a.scope)),
        "reserved scope"
    );
    client.read().require(key).await?;
    let job = client.execute(key, actions).await?.readable().await?;
    job.ensure_success()?;
    let document = client.read().require(key).await?;
    let mut reply = ph_sdk::DispatchOutcome::from_job(document, &job).editor_result();
    reply["receipt"] = json!({"documentId":key.document_id,"branch":key.branch,"token":job.consistency_token,"job":ph_sdk::job_info(&job)});
    Ok(reply)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, Config, Workspace};
    use std::sync::mpsc::channel;

    /// A package can be gone, and the person must still see an editor.
    #[test]
    fn an_unknown_choice_is_the_first_editor() {
        let ids = || ["a", "b"].map(str::to_owned).into_iter();
        for (chosen, place) in [
            (None, Some(0)),
            (Some("b"), Some(1)),
            (Some("gone"), Some(0)),
            (Some(""), None),
        ] {
            let chosen = chosen.map(str::to_owned);
            assert_eq!(choice(ids(), chosen.as_ref()), place, "{chosen:?}");
        }
        assert_eq!(choice(std::iter::empty(), Some(&"gone".into())), None);
    }
    #[tokio::test]
    async fn switching_editors_invalidates_queued_calls_and_recomputes_drive_access() -> Result<()>
    {
        let temp = tempfile::tempdir()?;
        let manifest = temp.path().join("powerhouse.json");
        std::fs::write(temp.path().join("editor.js"), "void 0")?;
        std::fs::write(&manifest,json!({
            "formatVersion":1,"hostApi":1,"name":"example/view",
            "artifacts":[{"path":"editor.js","sha256":ph_packages::sha256(b"void 0")}],
            "extensions":[
                {"kind":"editor","path":"editor.js","export":"First","options":{"documentTypes":["lab/sprint"],"readDrive":true}},
                {"kind":"editor","path":"editor.js","export":"Second","options":{"documentTypes":["lab/sprint"],"readDrive":false}}
            ]}).to_string())?;
        let mut config = Config::at(temp.path().join("db"));
        config.packages.push(manifest);
        let mut workspace = Workspace::open(Runtime::open(config.clone()).await?).await?;
        workspace.demo().await?;
        let key = workspace.prefs.selected.clone().unwrap();
        let epoch = workspace.prefs.editor_epoch;
        let second = available(&workspace.runtime.packages, "lab/sprint")
            .nth(1)
            .unwrap()
            .0;
        assert!(
            workspace
                .snapshot()
                .await?
                .editor_context
                .unwrap()
                .get("drive")
                .is_some()
        );
        workspace
            .apply(Command::SelectEditor(key.clone(), Some(second.clone())))
            .await?;
        assert!(
            workspace
                .snapshot()
                .await?
                .editor_context
                .unwrap()
                .get("drive")
                .is_none()
        );
        let (tx, rx) = channel();
        workspace
            .apply(Command::EditorRead(
                key.clone(),
                epoch,
                EditorQuery::Describe,
                tx,
            ))
            .await?;
        assert_eq!(rx.try_recv()?["error"], "Editor selection changed");
        let (tx, rx) = channel();
        assert!(
            workspace
                .apply(Command::Dispatch(
                    key.clone(),
                    epoch,
                    vec![Action::new("SET_GOAL", json!({"goal":"old view"}))],
                    tx
                ))
                .await
                .is_err()
        );
        assert_eq!(rx.try_recv()?["error"], "Editor selection changed");
        workspace.close().await?;
        let mut reopened = Workspace::open(Runtime::open(config).await?).await?;
        assert_eq!(reopened.prefs.editors["lab/sprint"], second);
        assert!(
            reopened
                .snapshot()
                .await?
                .editor_context
                .unwrap()
                .get("drive")
                .is_none()
        );
        reopened.apply(Command::SelectEditor(key, None)).await?;
        assert!(reopened.snapshot().await?.editor_context.is_none());
        reopened.close().await
    }

    #[tokio::test]
    async fn drive_is_opt_in_and_bounded_to_the_active_collection() -> Result<()> {
        for read_drive in [false, true] {
            let temp = tempfile::tempdir()?;
            let manifest = temp.path().join("powerhouse.json");
            std::fs::write(temp.path().join("editor.js"), "void 0")?;
            std::fs::write(
                &manifest,
                json!({
                    "formatVersion":1,"hostApi":1,"name":"test/editor",
                    "artifacts":[{"path":"editor.js","sha256":ph_packages::sha256(b"void 0")}],
                    "extensions":[{"kind":"editor","path":"editor.js","export":"Test","options":{
                        "documentTypes":["lab/sprint"],"readDrive":read_drive}}]
                })
                .to_string(),
            )?;
            let mut config = Config::in_memory();
            config.packages.push(manifest);
            let mut workspace = Workspace::open(Runtime::open(config).await?).await?;
            workspace.demo().await?;
            let external = workspace
                .runtime
                .client
                .create_named("lab/sprint", "Outside the drive")
                .await?;
            let packet = workspace.snapshot().await?.editor_context.unwrap();
            assert_eq!(packet.get("drive").is_some(), read_drive);
            assert_eq!(packet.get("nodes").is_some(), read_drive);
            assert_eq!(packet.get("driveDocuments").is_some(), read_drive);
            assert!(!packet.to_string().contains(&external.header.id));
            assert!(
                packet["models"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["definition"]["model"]["documentType"] == "lab/sprint")
            );
            if read_drive {
                assert_eq!(packet["driveDocuments"].as_array().unwrap().len(), 2);
            } else {
                assert_eq!(packet["models"].as_array().unwrap().len(), 1);
            }
            workspace.apply(Command::Select(external.key())).await?;
            let packet = workspace.snapshot().await?.editor_context.unwrap();
            assert!(packet.get("drive").is_none());
            workspace.close().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn editor_rechecks_selection_and_rejects_administrative_actions() -> Result<()> {
        let mut workspace = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
        workspace.demo().await?;
        let key = workspace.prefs.selected.clone().unwrap();
        let first = workspace.runtime.store().head().await?;
        for scope in [ph_sdk::HEADER, ph_sdk::AUTH, ph_sdk::DOCUMENT] {
            let (tx, rx) = channel();
            let cmd = Command::Dispatch(
                key.clone(),
                workspace.prefs.editor_epoch,
                vec![Action::scoped(scope, "SET_NAME", json!({"name":"unsafe"}))],
                tx,
            );
            assert!(workspace.apply(cmd).await.is_err());
            assert_eq!(rx.try_recv()?["error"], "reserved scope");
        }
        assert_eq!(workspace.runtime.store().head().await?, first);
        let (tx, rx) = channel();
        workspace
            .apply(Command::EditorRead(
                key.clone(),
                workspace.prefs.editor_epoch,
                EditorQuery::Describe,
                tx,
            ))
            .await?;
        assert_eq!(rx.try_recv()?["result"]["documentId"], key.document_id);
        workspace.prefs.selected = None;
        let (tx, rx) = channel();
        workspace
            .apply(Command::EditorRead(
                key.clone(),
                workspace.prefs.editor_epoch,
                EditorQuery::Describe,
                tx,
            ))
            .await?;
        assert_eq!(rx.try_recv()?["error"], "Editor selection changed");
        let (tx, rx) = channel();
        assert!(
            workspace
                .apply(Command::Dispatch(
                    key,
                    workspace.prefs.editor_epoch,
                    vec![Action::new("SET_GOAL", json!({"goal":"late"}))],
                    tx
                ))
                .await
                .is_err()
        );
        assert_eq!(rx.try_recv()?["error"], "Editor selection changed");
        assert_eq!(workspace.runtime.store().head().await?, first);
        workspace.close().await
    }
}
