//! Code-first drives use document operations for folders and relationships
//! for files. Composite handles fence reads on both the child and the drive.
use super::*;
use ph_drive::{DRIVE, Kind, Listing};
use ph_sdk::{Creation, DrivePages, Page, Place};
use ph_wire::Fault;
use std::collections::BTreeMap;
use uuid::Uuid;

async fn create(ctx: &RequestContext, args: &Value) -> Result<Value> {
    let input = &args["input"];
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
    composite(ctx, args, h, extra, None).await
}

async fn copy(
    ctx: &RequestContext,
    args: &Value,
    drive: &DrivePages<'_>,
    node: &str,
    parent: Option<&str>,
) -> Result<Value> {
    let layout = drive.layout(&[], parent).await?;
    let list: Listing = drive.descendants(node).await?.into_iter().collect();
    // A folder comes before its content.
    let items = list.descendants(node);
    ensure!(!items.is_empty(), "NodeNotFoundError");
    ensure!(
        !items.iter().any(|n| Some(n.id.as_str()) == parent),
        "FolderCycleError"
    );
    let mut ids = BTreeMap::new();
    let mut changes = vec![];
    let mut copies = vec![];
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
                let copy = ctx.plan_copy(&DocumentKey::main(&entry.id)).await?;
                let id = copy.id().to_owned();
                changes.extend(layout.attach(&id, &entry.name, &copy.document_type, folder)?);
                copies.push(copy);
                id
            }
        };
        ids.insert(entry.id.clone(), id);
    }
    let written = ctx.link_copies(&drive.key(), parent, changes, copies).await;
    // A piece learns it from the answer to each of its writes.
    let (h, parts) = match of_piece(args) {
        true => written?,
        false => written.map_err(Kept::unplaced)?,
    };
    composite(ctx, args, h, parts, ids.remove(node)).await
}

pub(super) async fn service(
    ctx: &RequestContext,
    method: &str,
    args: &Value,
    write: bool,
) -> Result<Value> {
    if method == "drive.create" && write {
        return create(ctx, args).await;
    }
    let asked = key(args)?;
    let drive = ctx.drive_pages(&asked).await?;
    let drive = drive.with_context(|| Fault::not_found(&asked.document_id))?;
    let key = drive.key();
    match method {
        "drive.get" => {
            let node = drive.node(required(args, "node")?).await?;
            return Ok(json!(node.context("NodeNotFoundError")?));
        }
        "drive.list" => {
            let paging = &args["paging"];
            let page = Page {
                folder: args.get("parent").map(Value::as_str),
                kind: None,
                after: Place::parse(paging["cursor"].as_str().unwrap_or_default())?,
                limit: page_size(paging)?,
            };
            let (nodes, next) = drive.page(&page).await?;
            let next = next.map(|place| place.cursor());
            return answer(nodes.iter().map(|node| json!(node)).collect(), paging, next);
        }
        _ => ensure!(write, Fault::FORBIDDEN),
    }
    let parent = args["parent"].as_str();
    ensure!(
        parent.is_some() || args["parent"].is_null(),
        "invalid folder"
    );
    if let Some(parent) = parent {
        let folder = drive.node(parent).await?;
        ensure!(
            folder.is_some_and(|node| node.kind == Kind::Folder),
            "FolderNotFoundError"
        );
    }
    // The nodes of this command, without the others of the drive.
    let ids = [&args["node"], &args["document"]["header"]["id"]];
    let ids: Vec<_> = ids.into_iter().filter_map(Value::as_str).collect();
    let layout = drive.layout(&ids, parent).await?;
    let found = match args["node"].as_str() {
        Some(id) => drive.node(id).await?,
        None => None,
    };
    let node = || found.as_ref().context("NodeNotFoundError");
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
            if args["accepted"] == true {
                let drafts = std::slice::from_ref(doc);
                let (_, children) = ctx.submit_drafts(&key, changes, drafts).await?;
                return accepted(children.first().context("missing child receipt")?).await;
            }
            return writes::create_in(ctx, args, &key, changes, doc).await;
        }
        "drive.rename" => {
            let n = node()?;
            let name = required(args, "name")?;
            node_id = Some(n.id.clone());
            let change = layout.rename(n, name);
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
            let (h, parts) = ctx.delete_nodes(&key, required(args, "node")?).await?;
            others = parts;
            h
        }
        "drive.move" => {
            let n = node()?;
            let edges = ctx.sources(&DocumentKey::new(&n.id, &key.branch)).await?;
            let edges = edges.iter().filter(|e| e.source_id == key.document_id);
            let edges = edges.map(|e| e.relationship_type.as_str());
            let changes = layout.relocate(n, parent, edges)?;
            ctx.submit(&key, changes).await?
        }
        "drive.copy" => {
            ensure!(
                args["options"]["protocolVersions"].is_null(),
                "copyNode cannot override protocolVersions"
            );
            check_versions(&args["options"])?;
            return copy(ctx, args, &drive, &node()?.id, parent).await;
        }
        _ => bail!("unknown drive service {method}"),
    };
    composite(ctx, args, primary, others, node_id).await
}
