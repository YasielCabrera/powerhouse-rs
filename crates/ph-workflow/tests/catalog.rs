//! What the editor learns about the installed pieces.
use anyhow::{Result, ensure};
use ph_workflow::*;
#[allow(dead_code)]
mod support;
use support::{api, memory};

struct Block(&'static str, &'static str);
#[async_trait]
impl Action for Block {
    async fn execute(&self, _: Call<'_>) -> Result<Outcome, Failure> {
        Err(Failure::new("Unused", "not called"))
    }
    fn descriptor(&self) -> Value {
        json!({"displayName":self.0,"description":self.1,
            "outputSchema":{"fields":[{"key":"a","value":"row.a"},{"key":"b","value":"row.b"}]}})
    }
}

#[tokio::test]
async fn the_newest_version_of_a_piece_comes_first() -> Result<()> {
    const SHEETS: &str = "@test/piece-sheets";
    const MAIL: &str = "@test/piece-mail";
    let store = memory();
    let mut builder = Builder::new(store.clone());
    // The title of the oldest version comes first in the alphabet.
    let versions = [
        ("0.9.0", "A Sheets"),
        ("0.13.0", "Sheets"),
        ("0.13.0-beta.2", "Sheets"),
        ("0.2.10", "Sheets"),
    ];
    for (version, title) in versions {
        let row = Block("Add Row", "Adds one row to a table");
        builder = builder
            .describe(SHEETS, version, json!({"displayName":title}))?
            .action(SHEETS, version, "add_row", row)?;
    }
    let sends = Block("Send", "Sends the row that you name to a person");
    let builder = builder
        .describe(MAIL, "1.0.0", json!({"displayName":"Mail"}))?
        .action(MAIL, "1.0.0", "send", sends)?;
    let engine = builder.build()?;
    let (api, admin) = api(&engine, &store).await?;
    let call = async |query: &str| -> Result<Value> {
        let query = format!("{{workflowRuntime{{answer:{query}}}}}");
        let reply = api.execute("workflow-runtime", admin.clone(), &query);
        let reply = reply.await?;
        ensure!(reply.errors.is_empty(), "{:?}", reply.errors);
        Ok(reply.data.into_json()?["workflowRuntime"]["answer"].take())
    };
    for field in ["pieceDetail", "pieceActions", "pieceTriggers"] {
        let newest = call(&format!(r#"{field}(packageName:"{SHEETS}")"#)).await?;
        assert_eq!(newest["version"], "0.13.0", "{field}");
        let older = format!(r#"{field}(packageName:"{SHEETS}",version:"0.9.0")"#);
        assert_eq!(call(&older).await?["version"], "0.9.0");
    }
    let catalog = call("pieceCatalog").await?;
    let own = catalog.as_array().into_iter().flatten();
    let own = own.filter(|piece| piece["name"] == SHEETS);
    let versions: Vec<_> = own.map(|piece| &piece["version"]).collect();
    assert_eq!(versions, ["0.13.0", "0.13.0-beta.2", "0.9.0", "0.2.10"]);

    let search = async |query: &str, kind: &str| -> Result<Vec<(Value, Value)>> {
        let found = call(&format!(
            r#"searchPieces(query:"{query}",kind:"{kind}"){{status error indexedPieces pieces{{pieceName pieceVersion}}}}"#
        ))
        .await?;
        assert_eq!(
            (&found["status"], &found["error"]),
            (&json!("ready"), &Value::Null)
        );
        assert_eq!(found["indexedPieces"], 2);
        let pieces = found["pieces"].as_array().into_iter().flatten();
        Ok(pieces
            .map(|piece| (piece["pieceName"].clone(), piece["pieceVersion"].clone()))
            .collect())
    };
    let sheets = (json!(SHEETS), json!("0.13.0"));
    let mail = (json!(MAIL), json!("1.0.0"));
    // A name counts more than a description.
    let both = [sheets.clone(), mail.clone()];
    assert_eq!(search("row", "action").await?, both);
    for query in ["shets", "SHEETS add", "row sheets"] {
        assert_eq!(search(query, "action").await?, both[..1], "{query}");
    }
    assert_eq!(search("mail row", "action").await?, [mail]);
    // Nothing to look for, a word that nothing has, no block of this kind, and
    // a core block, which the editor lists itself.
    for (query, kind) in [
        ("", "action"),
        ("row invoice", "action"),
        ("sheets", "trigger"),
        ("approval", "action"),
    ] {
        assert!(search(query, kind).await?.is_empty(), "{query}");
    }

    let block = format!(
        r#"blockOutputTree(block:{{pieceName:"{MAIL}",pieceVersion:"1.0.0",name:"send",kind:"action"}})"#
    );
    let leaf = |name: &str| json!({"name":name,"type":"value"});
    let row = json!({"name":"row","type":"object","children":[leaf("a"),leaf("b")]});
    assert_eq!(
        call(&block).await?,
        json!({"source":"schema","nodes":[row]})
    );
    let block = format!(
        r#"blockOutputTree(block:{{pieceName:"{CORE}",pieceVersion:"1",name:"loop",kind:"action"}})"#
    );
    let tree = call(&block).await?;
    let nodes = tree["nodes"].as_array().into_iter().flatten();
    let names: Vec<_> = nodes.map(|node| &node["name"]).collect();
    assert_eq!(names, ["item", "index", "count", "iterations"]);
    Ok(())
}
