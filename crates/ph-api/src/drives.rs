//! A drive as a tree of files and folders, one page of a folder at a time.
//! Not mounted by default. A hidden file is left out of its page, and no
//! cursor or count gives it away.
use crate::{FieldRequest, RequestContext, Result, Subgraph, Value, async_trait, json};
use anyhow::{Context, bail, ensure};
use ph_drive::{Kind, Node};
use ph_sdk::{DocumentKey, DrivePages, Page, Place};
use ph_wire::Fault;

/// The types of TypeScript drives, which a `drive-id` header can name.
pub fn is_drive(document_type: &str) -> bool {
    [ph_drive::DRIVE, ph_drive::document_drive::ID].contains(&document_type)
}

pub struct DriveGraph;

const MAX_PAGE: i64 = 10_000;

fn adapt(node: &Node) -> Value {
    let mut value = json!(node);
    value["__typename"] = json!(match node.kind {
        Kind::File => "ReactorDriveFileNode",
        Kind::Folder => "ReactorDriveFolderNode",
    });
    value
}
/// None unless the caller may read the drive, for whatever reason.
async fn pages<'a>(ctx: &'a RequestContext, drive: &str) -> Result<Option<DrivePages<'a>>> {
    let key = DocumentKey::main(drive);
    if ctx.get_outline(&key).await?.is_none() || !ctx.is_served(&key, None).await? {
        return Ok(None);
    }
    ctx.drive_pages(&key).await
}
/// One page of a drive, for the fields of both graphs. The cursor is the place
/// of the last node, so a change before it moves no node into another page.
pub(crate) async fn page(
    drive: Option<&DrivePages<'_>>,
    folder: Option<Option<&str>>,
    args: &Value,
    adapt: fn(&Node) -> Value,
) -> Result<Value> {
    let paging = &args["paging"];
    let limit = paging["limit"].as_i64().unwrap_or(100);
    ensure!(
        (1..=MAX_PAGE).contains(&limit),
        Fault::BAD_USER_INPUT.because(format!("a page holds 1 to {MAX_PAGE} nodes"))
    );
    let page = Page {
        folder,
        kind: match args["kind"].as_str() {
            Some("FILE") => Some(Kind::File),
            Some("FOLDER") => Some(Kind::Folder),
            _ => None,
        },
        after: Place::parse(paging["cursor"].as_str().unwrap_or_default())?,
        limit: limit as usize,
    };
    let (nodes, next) = match drive {
        Some(drive) => drive.page(&page).await?,
        None => Default::default(),
    };
    let next = next.map(|place| place.cursor());
    let results: Vec<_> = nodes.iter().map(adapt).collect();
    Ok(json!({"results":results,"hasMore":next.is_some(),"nextCursor":next}))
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
                let drive = match ctx.read_document(&key, None).await {
                    Ok(drive) => drive,
                    Err(error) if ph_sdk::reactor::damage(&error).is_some() => return Err(error),
                    Err(_) => return Ok(Value::Null),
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
            "rootNodes" => {
                let drive = pages(ctx, &text(parent, "id")?).await?;
                page(drive.as_ref(), Some(None), args, adapt).await
            }
            "children" => {
                let (drive, folder) = (text(parent, "driveId")?, text(parent, "id")?);
                let drive = pages(ctx, &drive).await?;
                page(drive.as_ref(), Some(Some(&folder)), args, adapt).await
            }
            "reactorDriveNode" => {
                let Some(drive) = pages(ctx, &text(args, "driveId")?).await? else {
                    return Ok(Value::Null);
                };
                let node = drive.node(&text(args, "id")?).await?;
                Ok(node.as_ref().map(adapt).unwrap_or_default())
            }
            "reactorDriveDescendants" => {
                let Some(drive) = pages(ctx, &text(args, "driveId")?).await? else {
                    return Ok(json!([]));
                };
                let nodes = drive.descendants(&text(args, "root")?).await?;
                Ok(nodes.iter().map(adapt).collect())
            }
            other => bail!("unknown field {other}"),
        }
    }
}
