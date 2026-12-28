//! What a client learns about each tool. The titles, the forms of the answers
//! and most of the texts are those of TypeScript.
use crate::{Options, workflows};
use rmcp::model::{Tool, ToolAnnotations};
use serde_json::{Value, json};
use std::sync::Arc;

pub(crate) fn tool(
    name: &'static str,
    title: &'static str,
    description: impl Into<std::borrow::Cow<'static, str>>,
    properties: Value,
    required: &[&str],
    mutates: bool,
) -> Tool {
    let schema = object(properties, required);
    Tool::new(name, description, schema.as_object().unwrap().clone())
        .with_title(title)
        .with_annotations(
            ToolAnnotations::with_title(title)
                .read_only(!mutates)
                .destructive(matches!(
                    name,
                    "deleteDocument" | "deleteDrive" | "addActions" | "fireWorkflow"
                ))
                .open_world(name == "addRemoteDrive"),
        )
}
fn object(properties: Value, required: &[&str]) -> Value {
    json!({"type":"object","properties":properties,"required":required,"additionalProperties":false})
}
fn list(items: Value) -> Value {
    json!({"type":"array","items":items})
}
/// A value of this type with a description.
fn about(kind: &str, text: &str) -> Value {
    json!({"type":kind,"description":text})
}

/// A tool and the form of its answers.
trait Answers {
    fn answers(self, properties: Value, required: &[&str]) -> Self;
}
impl Answers for Tool {
    fn answers(self, properties: Value, required: &[&str]) -> Self {
        let schema = object(properties, required);
        self.with_raw_output_schema(Arc::new(schema.as_object().unwrap().clone()))
    }
}

pub(crate) fn catalog(options: &Options, remotes: bool, workflows: bool) -> Vec<Tool> {
    let mut list = reads();
    if workflows {
        list.extend(workflows::tools(options.writes()));
    }
    if options.writes() {
        list.extend(writes(options));
        if remotes {
            list.push(add_remote_drive());
        }
        if options.deletes() {
            list.extend(deletes());
        }
    }
    list
}

fn given(text: &str) -> Value {
    json!({"type":"string","minLength":1,"description":text})
}
fn alias() -> Value {
    given("Alias of `documentId`")
}
fn revision() -> Value {
    json!({"type":"object","propertyNames":{"type":"string"},"additionalProperties":{"type":"number"}})
}
fn new_revision() -> Value {
    let mut revision = revision();
    revision["description"] = json!("Revision per scope after the change");
    revision
}

fn reads() -> Vec<Tool> {
    let text = json!({"type":"string"});
    let filter = given(
        "JSONPath over the document state, e.g. $.global.items[?(@.status=='OPEN')] or $.global.items[-1]",
    );
    let summary = object(
        json!({"id":text,"documentType":text,"name":text}),
        &["id", "documentType", "name"],
    );
    // TypeScript cuts a long list too, but does not say so.
    let note = about("string", "Present when the list was cut");
    let document = object(
        json!({
            "id":text,"documentType":text,"name":text,"slug":text,"branch":text,
            "revision":revision(),
            "lastModifiedAtUtcIso":text,
            "state":{"description":"The model scopes, or the filter's match when one was given"},
            "truncated":about("boolean", "True when long arrays or strings were cut; a filter reads the part it selects in full"),
        }),
        &["id", "documentType", "name", "branch", "revision", "state"],
    );
    vec![
        tool(
            "getDocumentModels",
            "List document models",
            "List the document model types this reactor can create and edit.",
            json!({}),
            &[],
            false,
        )
        .answers(
            json!({"documentModels":list(object(
                json!({"type":text,"name":text,"description":text,"extension":text,"authorName":text,"authorWebsite":text}),
                &["type", "name", "description", "extension", "authorName", "authorWebsite"],
            ))}),
            &["documentModels"],
        ),
        model_schema(),
        tool(
            "getDocument",
            "Read a document",
            "Read a document by id or slug: header essentials and its global and local state. Long arrays and strings are cut; pass a filter to read a part in full (up to 100,000 characters).",
            json!({"documentId":given("ID or slug of the document to read. Required."),"id":alias(),"filter":filter}),
            &[],
            false,
        )
        .answers(json!({"document":document}), &["document"]),
        tool(
            "getDocuments",
            "List a drive's documents",
            "List the documents in a drive (its children): id, type and name.",
            json!({"documentId":given("ID or slug of the drive whose documents to list. Required."),"driveId":alias(),"parentId":alias()}),
            &[],
            false,
        )
        .answers(json!({"documents":list(summary.clone()),"note":note}), &["documents"]),
        tool(
            "getDrives",
            "List drives",
            "List the drives: id, type and name.",
            json!({}),
            &[],
            false,
        )
        .answers(json!({"drives":list(summary),"note":note}), &["drives"]),
        tool(
            "getDrive",
            "Read a drive",
            "Read a drive by id or slug, including its folder and file nodes. Pass a filter such as $.global.nodes[?(@.kind=='file')] to narrow it.",
            json!({"documentId":given("ID or slug of the drive to read. Required."),"driveId":alias(),"id":alias(),"filter":filter}),
            &[],
            false,
        )
        .answers(json!({"drive":document}), &["drive"]),
    ]
}

fn model_schema() -> Tool {
    let text = json!({"type":"string"});
    let model = object(
        json!({
            "type":text,"name":text,"description":text,
            "version":about("number", "Version of the latest specification"),
            "modules":list(object(json!({"name":text,"operations":list(text.clone())}), &["name", "operations"])),
        }),
        &["type", "name", "description", "version", "modules"],
    );
    let action = object(
        json!({
            "type":text,"scope":text,
            "input":{"type":["string","null"],"description":"The input's GraphQL definition; null without input"},
        }),
        &["type", "scope", "input"],
    );
    let mut actions = list(action);
    actions["description"] = json!("What addActions takes as type, scope and input");
    let compact = object(
        json!({
            "id":text,"name":text,"version":{"type":"number"},"actions":actions,
            "types":{
                "type":"object","propertyNames":text,"additionalProperties":text,
                "description":"Enums and types the inputs reference from the state schemas",
            },
        }),
        &["id", "name", "version", "actions"],
    );
    let error = object(
        json!({"name":text,"code":text,"description":text}),
        &["name"],
    );
    let operation = object(
        json!({
            "name":text,"module":text,"scope":text,"description":text,
            "schema":about("string", "GraphQL SDL of the action input"),
            "errors":list(error),
        }),
        &["name", "module", "scope"],
    );
    let state = object(
        json!({"scope":text,"schema":about("string", "GraphQL SDL of the scope's state"),"initialValue":text}),
        &["scope", "schema"],
    );
    tool(
        "getDocumentModelSchema",
        "Read a document model schema",
        "Read a document model's schema. Without options it returns the operation names per module.\nPass \"compact\" before addActions for every action's type, scope and input definition, and the types those inputs use.\nPass \"operation\" for one action's input schema (GraphQL SDL), \"state\" for a state schema, or \"filter\" for a JSONPath over the latest specification.\nPass \"definition\" to also return the structured definition of a model authored in code.",
        json!({
            "type":given("Document model type, e.g. powerhouse/document-model"),
            "compact":about("boolean", "Return every action's type, scope and input definition"),
            "definition":about("boolean", "Also return the structured definition of a model authored in code; ignored with compact, operation, state or filter"),
            "operation":given("Action type whose input schema to return, e.g. SET_MODEL_NAME"),
            "state":{"type":"string","enum":["global","local"],"description":"Scope whose state schema to return"},
            "filter":given("JSONPath over the latest specification, e.g. $.modules[*].name"),
        }),
        &["type"],
        false,
    )
    .answers(
        json!({
            "type":text,
            "model":model,
            "definition":{"description":"The structured definition of a model authored in code, alongside model; change it in the package's source, not through document actions"},
            "compact":compact,
            "operation":operation,
            "state":state,
            "value":{"description":"The filter's match"},
        }),
        &["type"],
    )
}

const CHANGE: &str = "Apply actions to a document as one batch. Send several actions in one call rather than one call each.\nBesides the model's operations it accepts the base actions SET_NAME, SET_PREFERRED_EDITOR, UNDO, REDO (input: { count }; on base-reducer 3 each step retracts one row, counting rows added earlier in the same call) and NOOP.\nEvery action is validated first; on a validation failure nothing is applied and each failed action is listed.\nReturns one result per action, in input order; \"success\" is false when any result has an \"error\". An action its reducer rejected is stored as an operation that changes nothing, and the rest of the batch still applies. When a policy denies an action, the whole batch is refused.\nOn base-reducer 3 the call fails and writes nothing when an UNDO or REDO has nothing to retract, or when the reactor refuses one of its RETRACTs because another write changed the target first.";

fn writes(options: &Options) -> Vec<Tool> {
    let text = json!({"type":"string"});
    let action = object(
        json!({
            "type":given("Exact action type from the model's operations, e.g. SET_MODEL_NAME; see getDocumentModelSchema"),
            "input":{"description":"Action input, shaped by the operation's input schema"},
            "scope":given("Defaults to the operation's scope; rarely needed"),
        }),
        &["type"],
    );
    let mut error = object(
        json!({
            "kind":{
                "type":"string","enum":["reducer-error","denied","not-applied"],
                "description":"reducer-error: the reducer threw; denied: an auth policy refused it; not-applied: it was not written, e.g. because another action of the batch was denied",
            },
            "message":about("string", "Why the action was not applied"),
            "name":about("string", "For a reducer-error: the error class the reducer threw"),
            "code":about("string", "For a reducer-error: the error's code in the document model"),
        }),
        &["kind", "message"],
    );
    error["description"] = json!("Present when the action was not applied");
    let mut results = list(object(
        json!({
            "index":about("number", "Position of the action in `actions`"),
            "type":text,"scope":text,
            "operationIndex":about("number", "Index of the operation the action was stored as; for a counted UNDO or REDO on base-reducer 3, the last of its RETRACT rows"),
            "error":error,
        }),
        &["index", "type", "scope"],
    ));
    results["description"] = json!("One result per action, in the order they were given");
    let mut change = CHANGE.to_owned();
    if let Some(allowed) = &options.allowed_action_types {
        let allowed: Vec<_> = allowed.iter().map(String::as_str).collect();
        change += &format!("\nAllowed action types: {}.", allowed.join(", "));
    }
    let icon = json!({"type":["string","null"],"description":"Optional icon"});
    let editor = given("App/editor module id recorded as the drive's preferred editor");
    vec![
        tool(
            "createDocument",
            "Create a document",
            "Create a document, optionally inside a drive.\nWith \"driveId\" the document is added to the drive as a file, so no separate ADD_FILE is needed.",
            json!({
                "documentType":given("Document model type"),
                "name":about("string", "Document name, also the drive file's name"),
                "driveId":given("Drive id or slug to create the document in"),
                "parentFolder":given("Folder id within the drive; only with driveId"),
            }),
            &["documentType"],
            true,
        )
        .answers(
            json!({"documentId":text,"documentType":text,"name":text,"driveId":text,"revision":new_revision()}),
            &["documentId", "documentType", "name", "revision"],
        ),
        tool(
            "addActions",
            "Change a document",
            change,
            json!({
                "documentId":given("ID or slug of the document or drive to change. Required."),
                "id":alias(),
                "actions":{"type":"array","minItems":1,"maxItems":256,"items":action,"description":"Actions to apply, in order"},
            }),
            &["actions"],
            true,
        )
        .answers(
            json!({
                "documentId":text,
                "revision":new_revision(),
                "success":about("boolean", "False when any action was not applied"),
                "results":results,
            }),
            &["documentId", "revision", "success", "results"],
        ),
        tool(
            "addDrive",
            "Create a drive",
            "Create a new drive. Pass `name` and, optionally, `icon` and `preferredEditor` at the top level. The older `driveInput` object is still accepted.",
            json!({
                "name":given("Name of the drive. Required."),
                "icon":icon,
                "preferredEditor":editor,
                "driveInput":{
                    "type":"object",
                    "description":"Older form of the drive configuration; prefer the top-level fields",
                    "additionalProperties":false,
                    "properties":{
                        "name":text,"icon":icon,
                        "global":object(json!({"name":about("string", "Name of the drive"),"icon":icon}), &[]),
                        "preferredEditor":editor,
                        "local":object(
                            json!({
                                "availableOffline":{"type":"boolean"},
                                "sharingType":{"type":["string","null"],"enum":["public","private","shared",null]},
                            }),
                            &[],
                        ),
                    },
                },
            }),
            &[],
            true,
        )
        .answers(json!({"driveId":text}), &["driveId"]),
    ]
}

fn add_remote_drive() -> Tool {
    tool(
        "addRemoteDrive",
        "Connect a remote drive",
        "Connect a drive of another server by its link, such as https://example.org/d/team, and keep it synchronized. Needs an administrator.",
        json!({"url":given("URL of the remote drive")}),
        &["url"],
        true,
    )
    .answers(json!({"driveId":{"type":"string"}}), &["driveId"])
}

fn deletes() -> [Tool; 2] {
    let text = json!({"type":"string"});
    [
        tool(
            "deleteDocument",
            "Delete a document",
            "Delete a document, removing it from its drive first. Its children are retained.",
            json!({"documentId":given("ID or slug of the document to delete. Required."),"id":alias()}),
            &[],
            true,
        )
        .answers(json!({"documentId":text}), &["documentId"]),
        tool(
            "deleteDrive",
            "Delete a drive",
            "Delete a drive, passed as `documentId`. Its documents are retained.",
            json!({"documentId":given("ID or slug of the drive to delete. Required."),"driveId":alias(),"id":alias()}),
            &[],
            true,
        )
        .answers(json!({"driveId":text}), &["driveId"]),
    ]
}
