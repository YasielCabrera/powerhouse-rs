//! Code-first drives use document operations for folders and relationships
//! for files. Composite handles fence reads on both the child and the drive.
use super::*;
use ph_drive::{self as drive, CHILD, DRIVE, Kind, Listing};
use ph_sdk::{Creation, DriveLayout, Relationship};
use std::collections::BTreeMap;
use uuid::Uuid;

fn folder<'a>(list: &Listing, args: &'a Value) -> Result<Option<&'a str>> {
    if let Some(id) = args["parent"].as_str() {
        ensure!(
            list.get(id).is_some_and(|node| node.kind == Kind::Folder),
            "FolderNotFoundError"
        );
        Ok(Some(id))
    } else {
        ensure!(args["parent"].is_null(), "invalid folder");
        Ok(None)
    }
}

async fn create(ctx: &RequestContext, input: &Value) -> Result<Value> {
    check_versions(input)?;
    let name = required(&input["global"], "name")?;
    let mut doc = ctx.draft(
        DRIVE,
        None,
        Creation {
            name: name.into(),
            slug: input["slug"].as_str().unwrap_or_default().into(),
            ..Default::default()
        },
    )?;
    ensure!(
        input["id"].is_null() || input["id"] == doc["header"]["id"],
        "drive ids are derived from the signed creation header"
    );
    for scope in ["global", "local"] {
        if let Some(fields) = input[scope].as_object() {
            for (k, v) in fields {
                doc["state"][scope][k] = v.clone();
            }
        }
    }
    doc["initialState"] = doc["state"].clone();
    let h = ctx.create_draft(&doc).await?;
    let mut extra = vec![];
    if let Some(editor) = input["preferredEditor"].as_str() {
        extra.push(
            ctx.submit(
                &h.key,
                vec![Action::new(
                    "SET_PREFERRED_EDITOR",
                    json!({"preferredEditor":editor}),
                )],
            )
            .await?,
        );
    }
    composite(ctx, h, extra, None).await
}

async fn copy(
    ctx: &RequestContext,
    key: &DocumentKey,
    layout: &DriveLayout,
    list: &Listing,
    node: &str,
    parent: Option<&str>,
) -> Result<Value> {
    let items = list.descendants(node);
    ensure!(!items.is_empty(), "NodeNotFoundError");
    ensure!(
        !items.iter().any(|n| Some(n.id.as_str()) == parent),
        "FolderCycleError"
    );
    let mut ids = BTreeMap::new();
    let mut changes = vec![];
    let mut drafts = vec![];
    for entry in items {
        let folder = if entry.id == node {
            parent
        } else {
            let old = entry.parent_folder.as_ref().context("missing ancestor")?;
            Some(
                ids.get(old)
                    .map(String::as_str)
                    .context("missing folder mapping")?,
            )
        };
        let id = match entry.kind {
            Kind::Folder => {
                let id = Uuid::now_v7().to_string();
                changes.push(layout.mkdir(&id, &entry.name, folder));
                id
            }
            Kind::File => {
                let draft = ctx.duplicate_draft(&DocumentKey::main(&entry.id)).await?;
                let id = required(&draft["header"], "id")?.to_owned();
                let kind = required(&draft["header"], "documentType")?;
                changes.extend(layout.attach(&id, &entry.name, kind, folder)?);
                drafts.push(draft);
                id
            }
        };
        ids.insert(entry.id.clone(), id);
    }
    let (h, parts) = ctx.link_drafts(key, changes, &drafts).await?;
    composite(ctx, h, parts, ids.remove(node)).await
}

pub(super) async fn service(
    ctx: &RequestContext,
    method: &str,
    args: &Value,
    write: bool,
) -> Result<Value> {
    if method == "drive.create" && write {
        return create(ctx, &args["input"]).await;
    }
    let drive = ctx.require(&key(args)?).await?;
    let key = drive.key();
    let layout = DriveLayout::read(&drive)?;
    let list = ctx.drive_listing(&key).await?;
    let node = || -> Result<&drive::Node> {
        list.get(required(args, "node")?)
            .context("NodeNotFoundError")
    };
    match method {
        "drive.get" => return Ok(json!(node()?)),
        "drive.list" => {
            let parent = args.get("parent").map(Value::as_str);
            return page(
                list.list(parent, None)
                    .into_iter()
                    .map(|n| json!(n))
                    .collect(),
                &args["paging"],
            );
        }
        _ => ensure!(write, "FORBIDDEN"),
    }
    let parent = folder(&list, args)?;
    let mut node_id = None;
    let mut others = vec![];
    let primary = match method {
        "drive.addFolder" => {
            let id = Uuid::now_v7().to_string();
            let change = layout.mkdir(&id, required(args, "name")?, parent);
            node_id = Some(id);
            ctx.submit(&key, vec![change]).await?
        }
        "drive.addFile" => {
            let doc = &args["document"];
            ensure!(
                doc["header"]["branch"] == key.branch,
                "drive branch mismatch"
            );
            let model = required(&doc["header"], "documentType")?;
            let changes = layout.attach(
                required(&doc["header"], "id")?,
                required(&doc["header"], "name")?,
                model,
                parent,
            )?;
            let (parent, mut children) = ctx
                .link_drafts(&key, changes, std::slice::from_ref(doc))
                .await?;
            let h = children.pop().context("missing child receipt")?;
            others.push(parent);
            h
        }
        "drive.rename" => {
            let n = node()?;
            let name = required(args, "name")?;
            node_id = Some(n.id.clone());
            let change = layout.change(n, Some(name), None);
            match n.kind {
                Kind::Folder => {
                    ctx.submit(&key, vec![change.context("missing folder")?])
                        .await?
                }
                Kind::File => {
                    let target = DocumentKey::main(&n.id);
                    if let Some(action) = &change {
                        ctx.check_actions(&key, std::slice::from_ref(action))
                            .await?;
                    }
                    let child = ctx
                        .submit(&target, vec![Action::new("SET_NAME", json!({"name":name}))])
                        .await?;
                    if let Some(action) = change {
                        child.readable().await?.ensure_applied()?;
                        others.push(ctx.submit(&key, vec![action]).await?);
                    }
                    child
                }
            }
        }
        "drive.remove" => {
            let (h, parts) = ctx.delete_nodes(&key, &node()?.id).await?;
            others = parts;
            h
        }
        "drive.move" => {
            let n = node()?;
            let mut changes = vec![];
            if n.kind == Kind::File {
                let edge = drive
                    .relationships
                    .iter()
                    .find(|e| {
                        e.target_id == n.id
                            && matches!(e.relationship_type.as_str(), CHILD | "child")
                    })
                    .context("missing relationship")?;
                let metadata = drive::metadata(
                    n.document_type.as_deref().context("missing file type")?,
                    parent,
                );
                let link = Relationship::new(&key, &n.id, &edge.relationship_type);
                changes.push(link.action("REMOVE_RELATIONSHIP"));
                changes.push(link.metadata(metadata).action("ADD_RELATIONSHIP"));
            }
            changes.extend(layout.change(n, None, Some(parent)));
            ctx.submit(&key, changes).await?
        }
        "drive.copy" => {
            ensure!(
                args["options"]["protocolVersions"].is_null(),
                "copyNode cannot override protocolVersions"
            );
            check_versions(&args["options"])?;
            return copy(ctx, &key, &layout, &list, &node()?.id, parent).await;
        }
        _ => bail!("unknown drive service {method}"),
    };
    composite(ctx, primary, others, node_id).await
}
