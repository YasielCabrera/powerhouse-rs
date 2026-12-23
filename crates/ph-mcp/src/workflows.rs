//! The tools that help an assistant to build and run workflows. The server
//! answers them, if it runs workflows.
use crate::tool;
use anyhow::Result;
use ph_api::{RequestContext, async_trait};
use rmcp::model::Tool;
use serde_json::{Value, json};

/// The workflow runtime of a server.
#[async_trait]
pub trait Workflows: Send + Sync {
    /// Answer one of the tools with the access of the caller. The arguments
    /// have the form that the tool declares.
    async fn call(&self, ctx: &RequestContext, tool: &str, arguments: &Value) -> Result<Value>;
}

/// The tools of a server with workflows. Two of them change something: a check
/// writes its result to the connection.
pub(crate) const NAMES: [&str; 8] = [
    "getConnectors",
    "getConnections",
    "checkConnection",
    "getWorkflowPieceBlocks",
    "getWorkflowBlockConfig",
    "listWorkflowCoreBlocks",
    "listWorkflowRuns",
    "fireWorkflow",
];

pub(crate) fn tools(writes: bool) -> Vec<Tool> {
    let s = json!({"type":"string","minLength":1});
    let about = |text: &str| json!({"type":"string","minLength":1,"description":text});
    let mut list = vec![
        tool(
            NAMES[0],
            "Lists the connectors (pieces) available to the workflow runtime with their auth fields, actions, and triggers. Without a query it returns up to 20 connectors; pass `query` to search, best match first: words can name the piece or what it does (e.g. \"slack send message\"), in any order. Secret fields are listed by name only, never by value.",
            json!({"query":{"type":"string"}}),
            &[],
            false,
        ),
        tool(
            NAMES[1],
            "Lists the connections that you can read with their credential status: which required secrets and config values are still missing, and the last account label. Secret values are never included. A connection with authType REACTOR is bound through a step's or trigger's reactorConnectionId, never connectionId.",
            json!({}),
            &[],
            false,
        ),
        tool(
            NAMES[3],
            "Lists the actions and triggers of one piece, each with the pieceName, pieceVersion and actionName or triggerName to use in ADD_STEP or SET_TRIGGER. Takes the piece package name from getConnectors. Call getWorkflowBlockConfig next for a block's config props.",
            json!({"packageName":about("Piece package name, e.g. @activepieces/piece-http.")}),
            &["packageName"],
            false,
        ),
        tool(
            NAMES[4],
            "Describes the config of one block (a core block or a piece's action or trigger): prop names, types, whether required, allowed options, the output ports, whether a connection is needed, and requireReactor (read | write) when it needs a reactor connection. Use it before writing a step or trigger config.",
            json!({"pieceName":about("Piece package name, e.g. @powerhousedao/piece-core or @activepieces/piece-http."),
                "pieceVersion":about("Exact semver of the piece."),
                "name":about("Action or trigger name, e.g. branch or send_request."),
                "kind":{"enum":["action","trigger"],"description":"action or trigger."}}),
            &["pieceName", "pieceVersion", "name", "kind"],
            false,
        ),
        tool(
            NAMES[5],
            "Lists the built-in blocks of the @powerhousedao/piece-core piece (manual, schedule and webhook triggers, branch and assert) with their pinned fields and config props, plus the expression syntax and the rules for building a powerhouse/workflow document. Documents are read and written by the @powerhousedao/piece-reactor blocks; list those with getWorkflowPieceBlocks.",
            json!({}),
            &[],
            false,
        ),
        tool(
            NAMES[6],
            "Lists recent workflow runs, newest first, with status, error and each step's outcome. Filter by workflowId to inspect one workflow, or by driveId for every workflow in a drive.",
            json!({"workflowId":about("Workflow document id to filter by."),
                "driveId":about("Drive id to filter by (all workflows in that drive)."),
                "limit":{"type":"integer","minimum":1,"maximum":100,"description":"Maximum runs to return (default 10)."}}),
            &[],
            false,
        ),
    ];
    if writes {
        list.push(tool(
            NAMES[2],
            "Runs a connection's own check against its stored credentials to verify they work, and records the result on the connection. Takes a connection id (from getConnections) and reports success, the failure detail, and the account label when the provider returns one.",
            json!({"connectionId":s}),
            &["connectionId"],
            true,
        ));
        list.push(tool(
            NAMES[7],
            "Fires an ENABLED workflow whose trigger is the core manual trigger and runs its published snapshot. The payload becomes {{trigger.payload}}. Returns the run id and its status; a run that waits or takes long goes on, and listWorkflowRuns shows its end.",
            json!({"workflowId":about("Workflow document id."),
                "payload":{"type":"object","description":"Trigger payload object."}}),
            &["workflowId"],
            true,
        ));
    }
    list
}
