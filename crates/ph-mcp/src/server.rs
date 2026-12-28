//! The list of the tools and their calls.
use crate::{Options, Remotes, ToolError, Workflows, actions, drives, schema, views, workflows};
use anyhow::{Context, Result, bail, ensure};
use ph_api::{Host, Identity};
use ph_sdk::{
    Document, DocumentKey, Fault, Filter,
    system_models::{DRIVE, document_drive},
};
use rmcp::{
    ErrorData,
    model::{Tool, ToolAnnotations},
};
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Clone)]
pub struct Tools {
    host: Host,
    options: Options,
    /// The only caller, if the client is a program on this computer.
    pub(crate) local: Option<Identity>,
    remotes: Option<Remotes>,
    workflows: Option<Arc<dyn Workflows>>,
    catalog: Arc<Vec<Tool>>,
}

/// The most rows of one list, as in TypeScript.
const MAX_LISTED: usize = 500;
/// The tools that change documents, and whether they delete.
pub(crate) const WRITES: [(&str, bool); 8] = [
    ("createDocument", false),
    ("addActions", false),
    ("addDrive", false),
    ("addRemoteDrive", false),
    ("checkConnection", false),
    ("fireWorkflow", false),
    ("deleteDocument", true),
    ("deleteDrive", true),
];

pub(crate) fn tool(
    name: &'static str,
    description: &'static str,
    properties: Value,
    required: &[&str],
    mutates: bool,
) -> Tool {
    let schema = json!({"type":"object","properties":properties,"required":required,"additionalProperties":false});
    Tool::new(name, description, schema.as_object().unwrap().clone()).with_annotations(
        ToolAnnotations::new()
            .read_only(!mutates)
            .destructive(matches!(
                name,
                "deleteDocument" | "deleteDrive" | "addActions" | "fireWorkflow"
            ))
            .open_world(name == "addRemoteDrive"),
    )
}

fn catalog(options: &Options, remotes: bool, workflows: bool) -> Vec<Tool> {
    let s = json!({"type":"string","minLength":1});
    let b = json!({"type":"boolean"});
    let mut list = vec![
        tool(
            "getDocumentModels",
            "List available code-first document models.",
            json!({}),
            &[],
            false,
        ),
        tool(
            "getDocumentModelSchema",
            "Inspect modules, an operation or a state scope. Use compact for action input SDL or definition for the complete code-first definition.",
            json!({"type":s,"operation":s,"state":{"enum":["local","global"]},"filter":s,"compact":b,"definition":b}),
            &["type"],
            false,
        ),
        tool(
            "getDocument",
            "Read a document by documentId or id. Optionally select state using JSONPath.",
            json!({"documentId":s,"id":s,"filter":s}),
            &[],
            false,
        ),
        tool(
            "getDocuments",
            "List documents under a parent by documentId, driveId or parentId.",
            json!({"documentId":s,"driveId":s,"parentId":s}),
            &[],
            false,
        ),
        tool("getDrives", "List readable drives.", json!({}), &[], false),
        tool(
            "getDrive",
            "Read a drive by documentId, driveId or id.",
            json!({"documentId":s,"driveId":s,"id":s,"filter":s}),
            &[],
            false,
        ),
    ];
    if workflows {
        list.extend(workflows::tools(options.writes()));
    }
    if options.writes() {
        list.push(tool(
            "createDocument",
            "Create a document and optionally add it to a drive folder.",
            json!({"documentType":s,"name":{"type":"string"},"driveId":s,"parentFolder":s}),
            &["documentType"],
            true,
        ));
        list.push(tool("addActions","Validate all actions first, then submit one batch. Inspect per-action results for reducer errors.",json!({"documentId":s,"id":s,"actions":{"type":"array","minItems":1,"maxItems":256,"items":{"type":"object","properties":{"type":s,"scope":s,"input":{}},"required":["type"],"additionalProperties":false}}}),&["actions"],true));
        let icon = json!({"type":["string","null"]});
        list.push(tool(
            "addDrive",
            "Create a drive. Pass its name and, optionally, an icon and the ID of its preferred editor. The older driveInput object is still accepted.",
            json!({"name":s,"icon":icon,"preferredEditor":s,"driveInput":{"type":"object","description":"Older form. Prefer the fields at the top level."}}),
            &[],
            true,
        ));
        if remotes {
            list.push(tool(
                "addRemoteDrive",
                "Connect a drive of another server by its link, such as https://example.org/d/team, and keep it synchronized. Needs an administrator.",
                json!({"url":s}),
                &["url"],
                true,
            ));
        }
        if options.deletes() {
            list.push(tool(
                "deleteDocument",
                "Delete a document and unlink its parents. Descendants are retained.",
                json!({"documentId":s,"id":s}),
                &[],
                true,
            ));
            list.push(tool(
                "deleteDrive",
                "Delete a drive, passed as documentId. Its documents are retained.",
                json!({"documentId":s,"driveId":s,"id":s}),
                &[],
                true,
            ));
        }
    }
    list
}

pub(crate) fn target(args: &Value) -> Result<DocumentKey> {
    let mut names = ["documentId", "driveId", "parentId", "id"]
        .into_iter()
        .filter_map(|k| args[k].as_str());
    let id = names
        .next()
        .ok_or_else(|| ToolError::invalid("pass the ID as documentId"))?;
    ensure!(
        names.all(|other| other == id),
        ToolError::invalid("got different IDs in documentId and its aliases; pass only documentId")
    );
    Ok(DocumentKey::main(id))
}
fn validate(tool: &Tool, args: &Value) -> Result<()> {
    let schema = &tool.input_schema;
    let props = &schema["properties"];
    for (key, value) in args.as_object().context("expected arguments")? {
        let expected = props
            .get(key)
            .ok_or_else(|| ToolError::invalid(format!("unexpected argument {key}")))?;
        let kind = &expected["type"];
        let text = |least: bool| {
            value
                .as_str()
                .is_some_and(|s| s.len() <= 4096 && !(least && s.is_empty()))
        };
        ensure!(
            match kind.as_str() {
                Some("string") => text(expected["minLength"] == 1),
                Some("boolean") => value.is_boolean(),
                Some("integer") => value.as_i64().is_some_and(|n| {
                    let bound = |name: &str| expected[name].as_i64();
                    bound("minimum").is_none_or(|least| n >= least)
                        && bound("maximum").is_none_or(|most| n <= most)
                }),
                Some("array") => value.is_array(),
                Some("object") => value.is_object(),
                _ if kind.is_array() => value.is_null() || text(false),
                _ => expected["enum"]
                    .as_array()
                    .is_some_and(|v| v.contains(value)),
            },
            ToolError::invalid(format!("invalid argument {key}"))
        );
    }
    for key in schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        ensure!(
            args.get(key).is_some(),
            ToolError::invalid(format!("missing argument {key}"))
        );
    }
    Ok(())
}

/// Like TypeScript, tell only an administrator that a document is missing.
/// Everybody else cannot tell it from one that they may not read.
pub(crate) async fn read(ctx: &ph_api::RequestContext, key: &DocumentKey) -> Result<Document> {
    let document = ctx.require(key).await;
    document.map_err(|error| refused(ctx, key, error))
}
pub(crate) fn refused(
    ctx: &ph_api::RequestContext,
    key: &DocumentKey,
    error: anyhow::Error,
) -> anyhow::Error {
    match ctx.is_admin() {
        Ok(false) if missing(&error) => {
            let message = format!("Forbidden: you may not read {}", key.document_id);
            ToolError::forbidden(message).into()
        }
        _ => error,
    }
}
pub(crate) fn missing(error: &anyhow::Error) -> bool {
    let missing = [Fault::DOCUMENT_NOT_FOUND, Fault::DOCUMENT_PURGED];
    missing.iter().any(|fault| fault.caused(error))
}
pub(crate) fn not_a_drive(doc: &Document) -> ToolError {
    let header = &doc.header;
    ToolError::invalid(format!(
        "{} is a {}, not a drive",
        header.id, header.document_type
    ))
}

impl Tools {
    /// A stdio service uses a single explicitly selected caller.
    pub fn local(host: Host, identity: Identity, options: Options) -> Self {
        Self::new(host, Some(identity), options, None, None)
    }
    pub(crate) fn new(
        host: Host,
        local: Option<Identity>,
        options: Options,
        remotes: Option<Remotes>,
        workflows: Option<Arc<dyn Workflows>>,
    ) -> Self {
        let catalog = catalog(&options, remotes.is_some(), workflows.is_some());
        Self {
            host,
            local,
            options,
            remotes,
            workflows,
            catalog: Arc::new(catalog),
        }
    }
    /// Why a tool is not in the list.
    fn missing(&self, name: &str) -> ToolError {
        let absent = self.workflows.is_none() && workflows::NAMES.contains(&name);
        let mut writes = WRITES.iter().filter(|_| !absent);
        let Some((_, deletes)) = writes.find(|(known, _)| *known == name) else {
            let known: Vec<_> = self.catalog.iter().map(|t| &*t.name).collect();
            return ToolError::not_found(format!(
                "Unknown tool \"{name}\". Known tools: {}",
                known.join(", ")
            ));
        };
        let hint = match (self.local.is_some(), self.options.writes(), deletes) {
            (_, true, false) => "this server cannot connect remote drives",
            (false, false, _) => {
                "set mcp.allowWrites or PH_MCP_ALLOW_WRITES of the server to offer the tools that write"
            }
            (false, true, true) => {
                "set mcp.allowDelete of the server to offer the tools that delete"
            }
            (true, false, _) => "start it with --allow-writes to offer the tools that write",
            (true, true, true) => "start it with --allow-delete to offer the tools that delete",
        };
        ToolError::forbidden(format!("{name} is turned off: {hint}"))
    }
    pub fn tools(&self) -> &[Tool] {
        &self.catalog
    }
    /// Refuse a caller whose access has ended.
    pub(crate) fn check(&self, identity: Identity) -> Result<(), ErrorData> {
        let valid = self.host.request(identity).valid();
        valid.map_err(|error| match ph_api::store_unavailable(&error) {
            Some(reason) => ErrorData::internal_error(reason, None),
            None => ErrorData::invalid_request("unauthenticated", None),
        })
    }
    pub async fn call(
        &self,
        identity: Identity,
        name: &str,
        args: Value,
    ) -> Result<Value, ToolError> {
        self.run(identity, name, args)
            .await
            .map_err(|error| ToolError::of(&error))
    }
    async fn run(&self, identity: Identity, name: &str, args: Value) -> Result<Value> {
        let tool = self
            .catalog
            .iter()
            .find(|t| t.name == name)
            .ok_or_else(|| self.missing(name))?;
        validate(tool, &args)?;
        let ctx = self.host.request(identity);
        ctx.valid()?;
        let result = match name {
            "getDocumentModels" => schema::list(ctx.models()),
            "getDocumentModelSchema" => schema::describe(ctx.models(), &args)?,
            "getDrives" | "getDocuments" => {
                let drives = name == "getDrives";
                let parent = if drives {
                    None
                } else {
                    let parent = target(&args)?;
                    let found = ctx.outline(&parent).await;
                    let found = found.map_err(|error| refused(&ctx, &parent, error))?;
                    Some(found.header.id)
                };
                let types = if drives {
                    vec![Some(DRIVE), Some(document_drive::ID)]
                } else {
                    vec![None]
                };
                let (mut items, mut cut) = (vec![], false);
                for document_type in types {
                    let filter = Filter {
                        document_type: document_type.map(str::to_owned),
                        branch: Some("main".into()),
                        parent_id: parent.clone(),
                        ..Default::default()
                    };
                    if ctx.searches_objects(&filter) {
                        let mut cursor = String::new();
                        cut |= loop {
                            let left = MAX_LISTED - items.len();
                            let (found, next) = ctx.find_in_objects(&filter, &cursor, left).await?;
                            items.extend(found.iter().map(views::summary));
                            match next {
                                Some(next) if items.len() < MAX_LISTED => cursor = next,
                                next => break next.is_some(),
                            }
                        };
                        continue;
                    }
                    // A page of large documents can end early.
                    let mut from = 0;
                    cut |= loop {
                        let left = MAX_LISTED - items.len();
                        let (found, next) = ctx.find_page(&filter, from..from + left).await?;
                        items.extend(found.iter().map(views::summary));
                        match next {
                            Some(next) if items.len() < MAX_LISTED => from = next,
                            next => break next.is_some(),
                        }
                    };
                }
                let what = if drives { "drives" } else { "documents" };
                let mut list = json!({what:items});
                if cut {
                    let note = format!("Only the first {MAX_LISTED} {what} are listed.");
                    list["note"] = json!(note);
                }
                list
            }
            "getDocument" | "getDrive" => {
                let doc = read(&ctx, &target(&args)?).await?;
                let value = views::document(&doc, &args)?;
                if name == "getDrive" {
                    json!({"drive":value})
                } else {
                    json!({"document":value})
                }
            }
            "createDocument" => actions::create(&ctx, &args).await?,
            "deleteDocument" => {
                let id = read(&ctx, &target(&args)?).await?.header.id;
                ctx.delete(vec![id.clone()], false).await?;
                json!({"documentId":id})
            }
            "addActions" => actions::add(&ctx, &target(&args)?, &args, &self.options).await?,
            "addDrive" => drives::add(&ctx, args).await?,
            "deleteDrive" => drives::delete(&ctx, &args).await?,
            "addRemoteDrive" => {
                let remotes = self.remotes.as_ref().context("no remote drives")?;
                drives::connect(&ctx, remotes, &args).await?
            }
            name if workflows::NAMES.contains(&name) => {
                let workflows = self.workflows.as_ref().context("no workflows")?;
                workflows.call(&ctx, name, &args).await?
            }
            _ => bail!("unknown tool"),
        };
        ctx.valid()?;
        Ok(result)
    }
}
