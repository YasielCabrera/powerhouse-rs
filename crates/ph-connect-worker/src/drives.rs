use super::*;
use crate::jobs::group;
use ph_drive::DRIVE;
use ph_sdk::{Action, Page, Place};

impl Service {
    pub(crate) async fn drive_call(&self, call: &Call<'_>, name: &str) -> Result<Value> {
        let a = call.args;
        let c = &self.client;
        if name == "create" {
            ensure!(!call.method.starts_with("read."), "UnknownReadMethod");
            let mut options = a[0].clone();
            options["name"] = a[0]["global"]["name"].clone();
            let mut draft = self.draft(DRIVE, &options)?;
            for scope in ["global", "local"] {
                if let Some(patch) = a[0][scope].as_object() {
                    draft["state"][scope]
                        .as_object_mut()
                        .context("missing drive scope")?
                        .extend(patch.clone());
                }
            }
            return self.create(call, &draft, None, None).await;
        }
        if name == "setPreferredEditorOnNode" {
            ensure!(!call.method.starts_with("read."), "UnknownReadMethod");
            let target = DocumentKey::main(text(&a[0])?);
            let action = Action::new("SET_PREFERRED_EDITOR", json!({"preferredEditor":a[1]}));
            return self
                .presented(call, c.execute(&target, vec![action]).await?)
                .await;
        }
        let k = c
            .reactor()
            .resolve(&DocumentKey::main(text(&a[0])?))
            .await?;
        let drive = c.drive(&k);
        match name {
            "getNode" => return Ok(json!(drive.node(text(&a[1])?).await?)),
            "listNodes" => {
                let parent = if a[1].is_null() {
                    None
                } else {
                    Some(a[1].as_str())
                };
                let page = Page {
                    folder: parent,
                    kind: None,
                    after: Place::parse(a[2]["cursor"].as_str().unwrap_or_default())?,
                    limit: page_size(&a[2])?,
                };
                let view = c.read();
                let (nodes, next) = drive.pages(&view).await?.page(&page).await?;
                let next = next.map(|place| place.cursor());
                let nodes = nodes.iter().map(|node| json!(node)).collect();
                return self.result_page(call, 2, nodes, next);
            }
            _ => ensure!(!call.method.starts_with("read."), "UnknownReadMethod"),
        };

        let (set, node_id, value) = match name {
            "addFile" => {
                let target = DocumentKey::main(text(&a[1]["header"]["id"])?);
                if let Some(existing) = c.read().get(&target).await? {
                    let (_, set) = drive.add_with_receipt(&existing, a[2].as_str()).await?;
                    (set, None, Some(existing.as_ph_document()))
                } else {
                    let set = drive.add_draft(&a[1], a[2].as_str()).await?;
                    (set, None, None)
                }
            }
            "addFolder" => {
                let (node, set) = drive
                    .mkdir_with_receipt(text(&a[1])?, a[2].as_str())
                    .await?;
                (set, Some(node.id.clone()), Some(json!(node)))
            }
            "moveNode" => {
                let (_, set) = drive.move_with_receipt(text(&a[1])?, a[2].as_str()).await?;
                (set, None, None)
            }
            "copyNode" => {
                ensure!(
                    a[4]["protocolVersions"].is_null() && a[3]["protocolVersions"].is_null(),
                    "copyNode cannot override protocolVersions"
                );
                let (_, set) = drive
                    .copy_with_receipt(text(&a[1])?, a[2].as_str(), None)
                    .await?;
                (set, None, None)
            }
            "renameNode" => {
                let (node, set) = drive
                    .rename_with_receipt(text(&a[1])?, text(&a[2])?)
                    .await?;
                (set, Some(node.id.clone()), Some(json!(node)))
            }
            "removeNode" => {
                let (_, set) = drive.remove_with_receipt(text(&a[1])?, true).await?;
                (set, None, Some(Value::Null))
            }
            _ => anyhow::bail!("UnknownDriveMethod: {name}"),
        };
        if call.write {
            let mut result = group(&set);
            if let Some(id) = node_id {
                result["nodeId"] = json!(id);
            }
            return Ok(result);
        }
        if let Some(value) = value {
            Ok(value)
        } else {
            Ok(set.document().await?.as_ph_document())
        }
    }
}
