//! Each tool says what its arguments mean and which form its answers have.
use crate::http::{call, send};
use anyhow::{Context, Result, bail, ensure};
use ph_api::{Host, async_trait};
use ph_mcp::{Options, RemoteDrives, Remotes, router};
use ph_sdk::{Reactor, system_models};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// Check a value against the parts of JSON Schema that the tools use. Another
/// keyword is an error, so that a new one cannot go unchecked.
fn check(schema: &Value, value: &Value, at: &str) -> Result<()> {
    for (keyword, rule) in schema.as_object().context("no schema")? {
        let fits = match keyword.as_str() {
            "description" => true,
            "type" => {
                let one = |name: &Value| match name.as_str() {
                    Some("string") => value.is_string(),
                    Some("number") => value.is_number(),
                    Some("boolean") => value.is_boolean(),
                    Some("object") => value.is_object(),
                    Some("array") => value.is_array(),
                    Some("null") => value.is_null(),
                    _ => false,
                };
                rule.as_array()
                    .map_or_else(|| one(rule), |all| all.iter().any(one))
            }
            "enum" => rule.as_array().is_some_and(|all| all.contains(value)),
            "required" => {
                let mut names = rule.as_array().into_iter().flatten();
                names.all(|name| value.get(name.as_str().unwrap_or_default()).is_some())
            }
            "items" => {
                for (n, item) in value.as_array().into_iter().flatten().enumerate() {
                    check(rule, item, &format!("{at}[{n}]"))?;
                }
                true
            }
            "properties" => {
                for (name, rule) in rule.as_object().context("no properties")? {
                    if let Some(value) = value.get(name) {
                        check(rule, value, &format!("{at}.{name}"))?;
                    }
                }
                true
            }
            "additionalProperties" => {
                let known = &schema["properties"];
                for (name, value) in value.as_object().into_iter().flatten() {
                    if known.get(name).is_none() {
                        ensure!(rule != &json!(false), "{at}.{name} is unknown");
                        check(rule, value, &format!("{at}.{name}"))?;
                    }
                }
                true
            }
            // The name of a property is always a string.
            "propertyNames" => rule == &json!({"type":"string"}),
            other => bail!("the test does not know {other}"),
        };
        ensure!(fits, "{at} is not {keyword} {rule}: {value}");
    }
    Ok(())
}
/// Check an answer against the output schema of its tool.
pub(crate) fn fits(tools: &Value, name: &str, answer: &Value) -> Result<()> {
    let mut tools = tools.as_array().into_iter().flatten();
    let tool = tools.find(|tool| tool["name"] == name).context("no tool")?;
    check(&tool["outputSchema"], answer, name)
}

struct Team;
#[async_trait]
impl RemoteDrives for Team {
    async fn connect(&self, _: &str) -> Result<String> {
        Ok("team".into())
    }
}

#[tokio::test]
async fn each_answer_has_the_form_that_its_tool_declares() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let mut operations = BTreeMap::new();
    for model in registry.iter() {
        let modules = model.specification()["modules"].as_array().cloned();
        let modules = modules.unwrap_or_default();
        let rows = modules.iter().filter_map(|m| m["operations"].as_array());
        let names = rows.flatten().map(|op| op["actionType"].clone());
        operations.insert(model.id().to_owned(), names.collect::<Vec<_>>());
    }
    let host = Host::open(Reactor::memory(registry)?);
    let options = Options {
        allow_writes: Some(true),
        ..Options::default()
    };
    let remotes = Remotes {
        drives: Arc::new(Team),
        local: true,
    };
    let router = router(host, options, Some(remotes), None);
    let (_, answer) = send(&router, &[], call("tools/list", json!({}))).await?;
    let tools = answer["result"]["tools"].clone();
    let result = async |name: &str, arguments: Value| {
        let params = json!({"name":name,"arguments":arguments});
        let (_, answer) = send(&router, &[], call("tools/call", params)).await?;
        anyhow::Ok(answer["result"].clone())
    };
    let ask = async |name: &str, arguments: Value| {
        let result = result(name, arguments).await?;
        ensure!(result["isError"] != true, "{name}: {result}");
        fits(&tools, name, &result["structuredContent"])?;
        anyhow::Ok(result["structuredContent"].clone())
    };

    ask("getDocumentModels", json!({})).await?;
    for (kind, names) in &operations {
        for more in [
            json!({}),
            json!({"definition":true}),
            json!({"compact":true}),
            json!({"state":"global"}),
            json!({"state":"local"}),
            json!({"filter":"$.none"}),
        ] {
            let mut args = more;
            args["type"] = json!(kind);
            ask("getDocumentModelSchema", args).await?;
        }
        for name in names.iter().chain(&[json!("NOOP"), json!("UNDO")]) {
            let args = json!({"type":kind,"operation":name});
            ask("getDocumentModelSchema", args).await?;
        }
    }
    let drive = ask("addDrive", json!({"name":"Hub","icon":null})).await?;
    let drive = &drive["driveId"];
    let sprint = json!({"documentType":ph_examples::SPRINT});
    let sprint = ask("createDocument", sprint).await?["documentId"].clone();
    let filed = json!({"documentType":ph_examples::SPRINT,"name":"Plan","driveId":drive});
    ask("createDocument", filed).await?;
    let goal = |text: String| json!({"type":"SET_GOAL","input":{"goal":text}});
    let unknown = json!({"type":"COMPLETE_TASK","input":{"id":"unknown"}});
    let undo = json!({"type":"UNDO"});
    let actions = json!([goal("a".into()), goal("b".repeat(3_000)), unknown]);
    let change = json!({"documentId":sprint,"actions":actions});
    let changed = ask("addActions", change).await?;
    assert_eq!(changed["results"][2]["error"]["kind"], "reducer-error");
    let read = ask("getDocument", json!({"documentId":sprint})).await?;
    assert_eq!(read["document"]["truncated"], true);
    let none = json!({"documentId":sprint,"filter":"$.none"});
    ask("getDocument", none).await?;
    let undone = json!({"documentId":sprint,"actions":[goal("c".into()), undo]});
    ask("addActions", undone).await?;
    ask("getDrives", json!({})).await?;
    ask("getDrive", json!({"documentId":drive})).await?;
    ask("getDocuments", json!({"documentId":drive})).await?;
    ask("addRemoteDrive", json!({"url":"https://a.example/d/b"})).await?;
    // The error is not an answer, so it has no place in the content.
    let refused = result("getDocument", json!({"documentId":"unknown"})).await?;
    assert_eq!(refused["isError"], true);
    assert_eq!(refused["_meta"]["error"]["code"], "NOT_FOUND");
    assert!(refused["structuredContent"].is_null(), "{refused}");
    ask("deleteDocument", json!({"documentId":sprint})).await?;
    ask("deleteDrive", json!({"documentId":drive})).await?;
    Ok(())
}

#[tokio::test]
async fn each_tool_has_a_title_and_describes_its_arguments() -> Result<()> {
    struct None;
    #[async_trait]
    impl ph_mcp::Workflows for None {
        async fn call(&self, _: &ph_api::RequestContext, _: &str, _: &Value) -> Result<Value> {
            bail!("not used")
        }
    }
    let host = Host::open(Reactor::memory(ph_examples::registry()?)?);
    let options = Options {
        allow_writes: Some(true),
        allowed_action_types: Some(["SET_GOAL".into(), "UNDO".into()].into()),
        ..Options::default()
    };
    let remotes = Remotes {
        drives: Arc::new(Team),
        local: true,
    };
    let router = router(host, options, Some(remotes), Some(Arc::new(None)));
    let list = send(&router, &[], call("tools/list", json!({})));
    let (_, answer) = list.await?;
    let tools = answer["result"]["tools"].as_array().context("no tools")?;
    assert_eq!(tools.len(), 20);
    let mut change = tools.iter().filter(|tool| tool["name"] == "addActions");
    let text = change.next().and_then(|tool| tool["description"].as_str());
    assert!(text.is_some_and(|text| text.ends_with("\nAllowed action types: SET_GOAL, UNDO.")));
    let mut titles = BTreeSet::new();
    for tool in tools {
        let title = tool["title"].as_str().context("no title")?;
        assert_eq!(tool["annotations"]["title"], title);
        assert!(titles.insert(title), "{title} is there twice");
        let arguments = tool["inputSchema"]["properties"].as_object();
        for (name, argument) in arguments.into_iter().flatten() {
            assert!(argument["description"].is_string(), "{title}: {name}");
        }
    }
    Ok(())
}
