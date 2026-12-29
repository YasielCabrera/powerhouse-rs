//! What an assistant that builds workflows gets, with the access of a person.
use super::{drafts::says_why, *};

impl Server {
    async fn tool(&self, person: &Person, name: &str, arguments: Value) -> Result<Value> {
        self.graph.tool(&self.acts(person)?, name, &arguments).await
    }
}
fn names(rows: &Value, field: &str) -> Vec<String> {
    let rows = rows.as_array().into_iter().flatten();
    rows.map(|row| row[field].as_str().unwrap_or_default().to_owned())
        .collect()
}

#[tokio::test]
async fn an_assistant_finds_pieces_and_describes_their_blocks() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.reader;
    let all = s.tool(me, "getConnectors", json!({})).await?;
    assert_eq!(all["total"], all["matches"], "{all}");
    assert_eq!(all["truncated"], false);
    // The words are in the name of the piece and in one of its actions.
    let query = json!({"query":"LEAK piece-test"});
    let found = s.tool(me, "getConnectors", query).await?;
    assert_eq!(names(&found["connectors"], "pieceName"), ["piece-test"]);
    let piece = &found["connectors"][0];
    assert_eq!(piece["connectorId"], "piece-test#test");
    assert_eq!(piece["authType"], "CUSTOM_AUTH");
    let fields = piece["fields"].as_array().context("fields")?;
    let fields = fields.iter().map(|f| (&f["name"], &f["secret"]));
    let expected = [
        (&json!("user"), &json!(false)),
        (&json!("password"), &json!(true)),
    ];
    assert_eq!(fields.collect::<Vec<_>>(), expected);
    let actions = piece["actions"].as_array().context("actions")?;
    assert!(actions.contains(&json!("leak")), "{piece}");
    // The name of a package gives only this piece.
    let exact = s.tool(me, "getConnectors", json!({"query":PIECE})).await?;
    assert_eq!(names(&exact["connectors"], "pieceName"), [PIECE]);
    let none = s.tool(me, "getConnectors", json!({"query":"leak nowhere"}));
    assert_eq!(none.await?["matches"], 0);

    let package = json!({"packageName":"piece-test"});
    let blocks = s.tool(me, "getWorkflowPieceBlocks", package).await?;
    let blocks = blocks["actions"].as_array().context("actions")?;
    let leak = blocks.iter().find(|block| block["actionName"] == "leak");
    let leak = leak.context("no action")?;
    assert_eq!(leak["pieceName"], "piece-test");
    assert_eq!(leak["pieceVersion"], "1.0.0");
    let missing = s.tool(
        me,
        "getWorkflowPieceBlocks",
        json!({"packageName":"nothing"}),
    );
    says_why(missing.await, "This server has no piece \"nothing\"")?;

    let block = |piece: &str, name: &str, kind: &str| json!({"pieceName":piece,"pieceVersion":"1.0.0","name":name,"kind":kind});
    let config = |block: Value| s.tool(me, "getWorkflowBlockConfig", block);
    let leak = config(block("piece-test", "leak", "action")).await?;
    assert_eq!(leak["actionName"], "leak");
    assert_eq!(leak["kind"], "step");
    assert_eq!(leak["requiresConnection"], true);
    assert_eq!(leak["requireReactor"], Value::Null);
    assert_eq!(leak["ports"], json!(["next"]));
    assert_eq!(leak["props"][0]["dynamicOptions"], true, "{leak}");
    let props = config(block("piece-test", "props", "action")).await?;
    let mode = props["props"].as_array().context("props")?;
    let mode = mode.iter().find(|prop| prop["name"] == "mode");
    assert_eq!(mode.context("mode")?["default"], "fast");
    let polls = config(block("piece-test", "feed", "trigger")).await?;
    let polls = polls["props"].as_array().context("props")?;
    let often = polls.iter().find(|prop| prop["name"] == "pollEverySeconds");
    let often = often.context("no interval")?["description"].as_str();
    // The shortest interval that the server uses.
    assert!(
        often.context("text")?.contains("; 1 at the least."),
        "{often:?}"
    );
    let event = config(block(REACTOR, "document-event", "trigger")).await?;
    assert_eq!(event["title"], "Reactor · Document event", "{event}");
    assert_eq!(event["requireReactor"], "read");
    // The host feeds this trigger, so nobody sets how often it asks.
    assert_eq!(names(&event["props"], "name"), ["documentId"]);
    let unknown = config(block("piece-test", "nothing", "trigger")).await?;
    assert_eq!(unknown["triggerName"], "nothing");
    let error = unknown["error"].as_str().context("error")?;
    assert!(error.starts_with("Unknown block."), "{error}");

    let core = s.tool(me, "listWorkflowCoreBlocks", json!({})).await?;
    let blocks = core["blocks"].as_array().context("blocks")?;
    let branch = blocks.iter().find(|block| block["actionName"] == "branch");
    let branch = branch.context("no branch")?;
    assert_eq!(branch["ports"], json!(["true", "false"]));
    assert_eq!(branch["title"], "Branch");
    assert!(blocks.iter().any(|block| block["triggerName"] == "manual"));
    assert!(core["rules"].is_array() && core["expressions"].is_array());
    s.stop().await
}

#[tokio::test]
async fn an_assistant_sees_and_does_what_its_person_may() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (admin, me) = (s.acts(&w.admin)?, &w.editor);
    let full = s.account(me, "hunter2-secret").await?;
    let bare = s.create(me, CONNECTION, "Empty").await?;
    let input = json!({"connectorId":"piece-test#test","authType":"CUSTOM_AUTH"});
    let edits = vec![Edit::new("SET_CONNECTOR", input)];
    s.edit(me, &bare, edits).await?;
    let list = s.tool(me, "getConnections", json!({})).await?;
    assert!(!list.to_string().contains("hunter2"), "{list}");
    let row = |key: &DocumentKey| {
        let rows = list["connections"].as_array().into_iter().flatten();
        rows.clone().find(|row| row["id"] == *key.document_id)
    };
    let full_row = row(&full).context("no connection")?;
    assert_eq!(full_row["missingSecrets"], json!([]));
    assert_eq!(full_row["missingConfig"], json!([]));
    let bare_row = row(&bare).context("no connection")?;
    assert_eq!(bare_row["missingSecrets"], json!(["password"]));
    assert_eq!(bare_row["missingConfig"], json!(["user"]));
    let hidden = s.tool(&w.reader, "getConnections", json!({})).await?;
    assert_eq!(hidden, json!({"connections":[]}));
    let check = json!({"connectionId":full.document_id});
    says_why(
        s.tool(&w.reader, "checkConnection", check.clone()).await,
        "cannot read",
    )?;
    let checked = s.tool(me, "checkConnection", check).await?;
    assert_eq!(checked["ok"], true, "{checked}");

    let key = s.create(me, WORKFLOW, "Greeting").await?;
    let id = &key.document_id;
    s.edit(me, &key, draft()).await?;
    s.edit(me, &key, vec![says("{{trigger.payload.name}}")])
        .await?;
    let fire = json!({"workflowId":id,"payload":{"name":"Ada"}});
    let early = s.tool(me, "fireWorkflow", fire.clone()).await;
    says_why(early, "only ENABLED workflows can fire")?;
    s.edit(me, &key, vec![publish(), status("ENABLED")]).await?;
    let refused = s.tool(&w.reader, "fireWorkflow", fire.clone()).await;
    says_why(refused, "workflow not available")?;
    let mut fired = vec![];
    for _ in 0..2 {
        let run = s.tool(me, "fireWorkflow", fire.clone()).await?;
        assert_eq!(run["status"], "SUCCEEDED", "{run}");
        assert_eq!(run["error"], Value::Null);
        fired.push(run["runId"].as_str().context("run")?.to_owned());
    }
    let run = s.engine.get(&fired[0]).await?;
    assert_eq!(run.step("say").context("say")?.output["value"], "Ada");

    let runs = s
        .tool(me, "listWorkflowRuns", json!({"workflowId":id}))
        .await?;
    let mut listed = names(&runs["runs"], "id");
    listed.sort();
    fired.sort();
    assert_eq!(listed, fired);
    let steps = json!([{"key":"say","status":"SUCCEEDED","error":null}]);
    assert_eq!(runs["runs"][0]["steps"], steps, "{runs}");
    let one = s.tool(me, "listWorkflowRuns", json!({"limit":1})).await?;
    assert_eq!(names(&one["runs"], "id").len(), 1);
    let nothing = s.tool(&w.reader, "listWorkflowRuns", json!({})).await?;
    assert_eq!(nothing["runs"], json!([]));
    admin.grant(id, READER, PermissionLevel::Read).await?;
    let shared = s.tool(&w.reader, "listWorkflowRuns", json!({})).await?;
    assert_eq!(names(&shared["runs"], "id").len(), 2);
    s.stop().await
}
