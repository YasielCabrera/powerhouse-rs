//! File operations for one selected editor. The active package must opt in.
//! Paths and storage handles remain native. Every read is checked against a
//! typed, stored reference on the selected document and its visible scopes.
use crate::{Workspace, editor_bridge};
use anyhow::{Context, Result, bail, ensure};
use ph_attachments::{Service, Streams, parse_ref};
use ph_sdk::{Document, DocumentKey};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Default)]
pub(crate) struct Transfers {
    streams: Streams,
    pending: BTreeMap<String, i64>,
}

pub(crate) fn file_name(name: &str) -> &str {
    if name.is_empty()
        || name.starts_with('.')
        || name.len() > 255
        || name.contains(['/', '\\', ':'])
        || name.chars().any(char::is_control)
    {
        "attachment"
    } else {
        name
    }
}
/// Whether the active editor of this model can use attachments.
pub(crate) fn allowed(
    packages: &ph_runtime::Packages,
    editors: &BTreeMap<String, String>,
    model: &str,
) -> bool {
    let editor = editor_bridge::active(packages, editors, model);
    editor.is_some_and(|editor| editor.options["attachments"] == true)
}
/// The hash and the header of an attachment that the document names.
pub(crate) async fn reference(
    service: &Service,
    doc: &Document,
    input: &Value,
) -> Result<(String, Value)> {
    let reference = input["ref"].as_str();
    let hash = parse_ref(reference.context("Missing attachment reference")?)?;
    let header = service.read_reference(doc, &hash, "stat", input).await?;
    Ok((hash, header))
}
impl Workspace {
    /// Whether the person still has this editor open.
    pub(crate) fn check_open(&self, key: &DocumentKey, epoch: u64) -> Result<()> {
        ensure!(
            self.prefs.selected.as_ref() == Some(key) && self.prefs.editor_epoch == epoch,
            "Editor selection changed"
        );
        Ok(())
    }
    /// Whether the editor of this document may use files now.
    pub(crate) fn check_editor(&self, key: &DocumentKey, epoch: u64, input: &Value) -> Result<()> {
        self.check_open(key, epoch)?;
        ensure!(
            input.is_object()
                && (input["documentId"].is_null() || input["documentId"] == key.document_id),
            "Attachment document mismatch"
        );
        Ok(())
    }
    /// Nothing of the last editor stays for the next one.
    pub(crate) async fn clear_transfers(&mut self) {
        self.history = Default::default();
        let Transfers { streams, pending } = std::mem::take(&mut self.transfers);
        drop(streams);
        let owner = self.runtime.reactor().subject();
        for id in pending.keys() {
            let _ = self.attachments.cancel(&owner, id).await;
        }
    }
    pub(crate) async fn editor_file(
        &mut self,
        doc: &Document,
        op: &str,
        mut input: Value,
    ) -> Result<Value> {
        let key = doc.key();
        self.check_editor(&key, self.prefs.editor_epoch, &input)?;
        ensure!(
            allowed(
                &self.runtime.packages,
                &self.prefs.editors,
                &doc.header.document_type
            ),
            "Attachment service unavailable"
        );
        let service = &self.attachments;
        if matches!(op, "stat" | "download") {
            let hash = parse_ref(
                input["ref"]
                    .as_str()
                    .context("Missing attachment reference")?,
            )?;
            return service.read_reference(doc, &hash, op, &input).await;
        }
        self.runtime.reactor().check_author()?;
        let owner = self.runtime.reactor().subject();
        let transfers = &mut self.transfers;
        if op == "reserve" {
            let now = i64::try_from(self.runtime.store().now_ms().await?)?;
            transfers.pending.retain(|_, end| *end > now);
            ensure!(
                transfers.pending.len() < 128,
                "Too many pending attachments"
            );
            input["documentId"] = json!(key.document_id);
            // A supplied digest alone must not disclose another file's existence.
            let visible = if let Some(hash) = input["clientHash"].as_str() {
                service
                    .read_reference(doc, &hash.to_ascii_lowercase(), "stat", &Value::Null)
                    .await
                    .is_ok_and(|v| v["status"] == "available")
            } else {
                false
            };
            let method = if visible { "reserve" } else { "reservePrivate" };
            let result = transfers
                .streams
                .write(service, &owner, method, input)
                .await?;
            if let Some(id) = result["reservationId"].as_str() {
                transfers.pending.insert(
                    id.to_owned(),
                    ph_wire::parse_millis(
                        result["expiresAtUtc"].as_str().context("missing expiry")?,
                    )?,
                );
            }
            return Ok(result);
        }
        if !matches!(op, "begin" | "chunk" | "finish" | "abort") {
            bail!("Unsupported attachment operation")
        }
        let id = input["id"]
            .as_str()
            .context("Missing reservation")?
            .to_string();
        ensure!(transfers.pending.contains_key(&id), "ReservationNotFound");
        let result = transfers.streams.write(service, &owner, op, input).await;
        if matches!(op, "finish" | "abort") {
            transfers.pending.remove(&id);
            if op == "abort" || result.is_err() {
                let _ = service.cancel(&owner, &id).await;
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, Config, runtime::Runtime};
    use ph_sdk::Action;

    async fn open(allow: bool) -> Result<(Workspace, DocumentKey)> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("powerhouse.json");
        std::fs::write(dir.path().join("editor.js"), "void 0")?;
        std::fs::write(
            &path,
            json!({
                "formatVersion":1,"hostApi":1,"name":"example/editor",
                "artifacts":[{"path":"editor.js","sha256":ph_packages::sha256(b"void 0")}],
                "extensions":[{"kind":"editor","path":"editor.js","export":"Test",
                    "options":{"documentTypes":["lab/files"],"attachments":allow}}]
            })
            .to_string(),
        )?;
        let mut cfg = Config::in_memory();
        cfg.packages.push(path);
        let mut ws = Workspace::open(Runtime::open(cfg).await?).await?;
        ws.apply(Command::New {
            model: "lab/files".into(),
            name: "Test".into(),
        })
        .await?;
        let key = ws.prefs.selected.clone().unwrap();
        assert_eq!(
            ws.snapshot().await?.editor_context.unwrap().whole()["attachments"] == true,
            allow
        );
        Ok((ws, key))
    }
    async fn call(ws: &mut Workspace, key: &DocumentKey, op: &str, input: Value) -> Result<Value> {
        let (tx, rx) = std::sync::mpsc::channel();
        let query = crate::EditorQuery::Attachment {
            operation: op.into(),
            input,
        };
        ws.apply(Command::EditorRead(
            key.clone(),
            ws.prefs.editor_epoch,
            query,
            tx,
        ))
        .await?;
        let mut reply = rx.try_recv()?;
        if let Some(msg) = reply["error"].as_str() {
            bail!("{msg}")
        }
        Ok(reply["result"].take())
    }
    fn request() -> Value {
        json!({"fileName":"file.bin","mimeType":"application/octet-stream","clientHash":ph_attachments::hash(b"abc"),"sizeBytes":3})
    }
    #[tokio::test]
    async fn opt_in_visibility_history_and_selected_document_are_independent_checks() -> Result<()>
    {
        let (mut ws, key) = open(false).await?;
        assert!(call(&mut ws, &key, "reserve", request()).await.is_err());
        ws.close().await?;
        let (mut ws, key) = open(true).await?;
        let res = call(&mut ws, &key, "reserve", request()).await?;
        let id = &res["reservationId"];
        call(&mut ws, &key, "begin", json!({"id":id})).await?;
        call(&mut ws, &key, "chunk", json!({"id":id,"data":"YWJj"})).await?;
        let file = call(&mut ws, &key, "finish", json!({"id":id})).await?;
        let input = json!({"ref":file["ref"],"offset":0});
        assert!(call(&mut ws, &key, "stat", input.clone()).await.is_err());
        let blind = call(&mut ws, &key, "reserve", request()).await?;
        assert!(blind["reservationId"].is_string());
        ws.runtime
            .client
            .apply(
                &key,
                Action::new(
                    "ADD_FILE",
                    json!({"name":"file.bin","attachment":file["ref"]}),
                ),
            )
            .await?;
        assert_eq!(
            call(&mut ws, &key, "download", input.clone()).await?,
            "YWJj"
        );
        assert_eq!(
            call(&mut ws, &key, "reserve", request()).await?["exists"],
            file["ref"]
        );
        assert!(
            call(
                &mut ws,
                &key,
                "stat",
                json!({"documentId":"another","ref":file["ref"]})
            )
            .await
            .is_err()
        );
        ws.runtime.client.undo(&key, "global").await?;
        // As in TypeScript, the stored operation gives the right.
        assert_eq!(call(&mut ws, &key, "download", input).await?, "YWJj");
        ws.close().await
    }
    #[tokio::test]
    async fn cancellation_or_switching_documents_cannot_publish_a_prefix() -> Result<()> {
        let (mut ws, key) = open(true).await?;
        for abort in [true, false] {
            let mut opts = request();
            opts.as_object_mut().unwrap().remove("clientHash");
            opts.as_object_mut().unwrap().remove("sizeBytes");
            let res = call(&mut ws, &key, "reserve", opts).await?;
            let id = res["reservationId"].as_str().unwrap();
            call(&mut ws, &key, "begin", json!({"id":id})).await?;
            call(&mut ws, &key, "chunk", json!({"id":id,"data":"YWJj"})).await?;
            if abort {
                call(&mut ws, &key, "abort", json!({"id":id})).await?;
            } else {
                ws.apply(Command::New {
                    model: "lab/files".into(),
                    name: "Other".into(),
                })
                .await?;
                ws.apply(Command::Select(key.clone())).await?;
            }
            assert!(
                call(&mut ws, &key, "finish", json!({"id":id}))
                    .await
                    .is_err()
            );
            assert!(
                ws.attachments
                    .reservation(&ws.runtime.reactor().subject(), id)
                    .await
                    .is_err()
            );
            assert!(
                ws.attachments
                    .stat(&ph_attachments::hash(b"abc"))
                    .await
                    .is_err()
            );
        }
        for invalid in ["", "..", "/Users/a.txt", "a\\b", "../a", "C:foo", "a\nb"] {
            assert_eq!(file_name(invalid), "attachment");
        }
        ws.close().await
    }
}
