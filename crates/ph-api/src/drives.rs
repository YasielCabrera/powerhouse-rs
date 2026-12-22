//! A drive as a tree of files and folders, one page of a folder at a time.
//! Not mounted by default. A hidden file is left out of its page, and no
//! cursor or count gives it away.
use crate::{FieldRequest, RequestContext, Result, Subgraph, Value, async_trait, json};
use anyhow::{Context, bail, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ph_drive::{Kind, Listing, Node};
use ph_sdk::DocumentKey;

pub struct DriveGraph;

const MAX_PAGE: i64 = 10_000;

fn encode(node: &Node) -> String {
    URL_SAFE_NO_PAD.encode(json!([node.name, node.id]).to_string())
}
fn decode(cursor: &str) -> Result<(String, String)> {
    let bytes = URL_SAFE_NO_PAD.decode(cursor).ok();
    bytes
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .context("BAD_USER_INPUT: invalid paging cursor")
}
fn adapt(node: &Node) -> Value {
    let mut value = json!(node);
    value["__typename"] = json!(match node.kind {
        Kind::File => "ReactorDriveFileNode",
        Kind::Folder => "ReactorDriveFolderNode",
    });
    value
}
fn visible(ctx: &RequestContext, node: &Node) -> bool {
    node.kind == Kind::Folder || ctx.can_read(&node.id)
}
/// None unless the caller may read the drive, for whatever reason.
async fn listing(ctx: &RequestContext, drive: &str) -> Result<Option<Listing>> {
    let key = DocumentKey::main(drive);
    if ctx.get(&key).await?.is_none() || !ctx.is_served(&key, None).await? {
        return Ok(None);
    }
    Ok(Some(ph_sdk::listing(&ctx.view, &key).await?))
}
async fn page(
    ctx: &RequestContext,
    drive: &str,
    folder: Option<&str>,
    args: &Value,
) -> Result<Value> {
    let paging = &args["paging"];
    let limit = paging["limit"].as_i64().unwrap_or(100);
    ensure!(
        (1..=MAX_PAGE).contains(&limit),
        "BAD_USER_INPUT: a page holds 1 to {MAX_PAGE} nodes"
    );
    let after = match paging["cursor"].as_str() {
        None | Some("") => None,
        Some(cursor) => Some(decode(cursor)?),
    };
    let kind = match args["kind"].as_str() {
        Some("FILE") => Some(Kind::File),
        Some("FOLDER") => Some(Kind::Folder),
        _ => None,
    };
    let listing = listing(ctx, drive).await?.unwrap_or_default();
    let mut nodes = listing
        .list(Some(folder), kind)
        .into_iter()
        .filter(|node| {
            after
                .as_ref()
                .is_none_or(|(name, id)| (&node.name, &node.id) > (name, id))
        })
        .filter(|node| visible(ctx, node));
    let results: Vec<_> = nodes.by_ref().take(limit as usize).collect();
    let more = nodes.next().is_some();
    let next = results.last().filter(|_| more).map(|node| encode(node));
    let results: Vec<_> = results.into_iter().map(adapt).collect();
    Ok(json!({"results":results,"nextCursor":next,"hasMore":more}))
}

#[async_trait]
impl Subgraph for DriveGraph {
    fn name(&self) -> &str {
        "reactor-drive-nodes"
    }
    fn sdl(&self) -> &str {
        include_str!("drives.graphql")
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        matches!(
            (parent, field),
            ("ReactorDriveInfo", "rootNodes") | ("ReactorDriveFolderNode", "children")
        )
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value> {
        let FieldRequest {
            field,
            arguments: args,
            parent,
            ..
        } = &request;
        let text = |value: &Value, name: &str| -> Result<String> {
            let text = value[name].as_str();
            Ok(text.with_context(|| format!("missing {name}"))?.to_owned())
        };
        match field.as_str() {
            "reactorDrive" => {
                let key = DocumentKey::main(text(args, "id")?);
                // Missing and hidden drives look the same.
                let Ok(drive) = ctx.read_document(&key, None).await else {
                    return Ok(Value::Null);
                };
                let global = &drive.state["global"];
                if drive.header.document_type != ph_sdk::system_models::DRIVE || !global.is_object()
                {
                    return Ok(Value::Null);
                }
                let local = &drive.state["local"];
                Ok(
                    json!({"id":drive.header.id,"name":global["name"],"icon":global["icon"],
                    "sharingType":local["sharingType"],"availableOffline":local["availableOffline"]}),
                )
            }
            "rootNodes" => page(ctx, &text(parent, "id")?, None, args).await,
            "children" => {
                let folder = text(parent, "id")?;
                page(ctx, &text(parent, "driveId")?, Some(&folder), args).await
            }
            "reactorDriveNode" => {
                let listing = listing(ctx, &text(args, "driveId")?).await?;
                let node = listing.as_ref().and_then(|l| l.get(args["id"].as_str()?));
                Ok(node
                    .filter(|node| visible(ctx, node))
                    .map(adapt)
                    .unwrap_or_default())
            }
            "reactorDriveDescendants" => {
                let listing = listing(ctx, &text(args, "driveId")?).await?;
                let root = text(args, "root")?;
                let nodes = listing.iter().flat_map(|l| l.descendants(&root));
                Ok(nodes.filter(|node| visible(ctx, node)).map(adapt).collect())
            }
            other => bail!("unknown field {other}"),
        }
    }
}
