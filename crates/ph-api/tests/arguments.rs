//! The arguments that a resolver receives, with the defaults of the schema.
use anyhow::{Context, Result, ensure};
use async_graphql::Variables;
use ph_api::{
    Api, ApiBuilder, FieldRequest, Host, Identity, ModelGraph, Request, RequestContext, Subgraph,
    Value, async_trait, json,
};
use ph_reactor::Reactor;
use std::sync::Arc;

fn api() -> Result<Api> {
    let mut registry = ph_examples::registry()?;
    let intake = ph_examples::intake()?;
    registry.register(intake.clone())?;
    ApiBuilder::new(Host::open(Reactor::memory(registry)?))
        .graph(ModelGraph::new(&intake)?)?
        .build()
}
async fn ask(api: &Api, query: &str, variables: Value) -> Result<Value> {
    let request = Request::new(query).variables(Variables::from_json(variables));
    let response = api.execute("", Identity::default(), request).await?;
    ensure!(response.errors.is_empty(), "{:?}", response.errors);
    Ok(response.data.into_json()?)
}

#[tokio::test]
async fn model_input_defaults_reach_the_stored_action_unless_the_value_is_null() -> Result<()> {
    let api = api()?;
    let create = r#"mutation { Intake { createDocument(name:"A",slug:"a") { id } } }"#;
    ask(&api, create, json!({})).await?;
    let none = json!({});
    let detail = json!({"priority":"LOW","limit":10});
    for (parameters, field, variables, stored) in [
        ("", "mark(X,input:{})", &none, json!({"n":5,"label":"dflt"})),
        (
            "",
            "mark(X,input:{n:null,label:\"x\"})",
            &none,
            json!({"n":null,"label":"x"}),
        ),
        (
            "($i:Intake_MarkInput!)",
            "mark(X,input:$i)",
            &json!({"i":{"label":null}}),
            json!({"n":5,"label":null}),
        ),
        (
            "($i:Intake_MarkInput!={n:7})",
            "mark(X,input:$i)",
            &none,
            json!({"n":7,"label":"dflt"}),
        ),
        // A variable without a value counts as absent.
        (
            "($n:Int,$label:String)",
            "mark(X,input:{n:$n,label:$label})",
            &json!({"label":null}),
            json!({"n":5,"label":null}),
        ),
        (
            "",
            "addTask(X,input:{id:\"1\",detail:{}})",
            &none,
            json!({"id":"1","detail":detail}),
        ),
        (
            "($i:Intake_AddTaskInput!)",
            "addTask(X,input:$i)",
            &json!({"i":{"id":"2","detail":null,"notes":[{},{"text":"b","detail":{"priority":null}}]}}),
            json!({"id":"2","detail":null,"notes":[
                {"text":"empty","detail":{"priority":"LOW","limit":2}},
                {"text":"b","detail":{"priority":null,"limit":10}},
            ]}),
        ),
        // One value stands for a list of one.
        (
            "",
            "addTaskAsync(X,input:{id:\"3\",notes:{detail:null}})",
            &none,
            json!({"id":"3","notes":[{"text":"empty","detail":null}]}),
        ),
    ] {
        let field = field.replace("(X,", "(documentIdOrSlug:\"a\",");
        let selection = if field.contains("Async") {
            ""
        } else {
            "{ id }"
        };
        let query = format!("mutation {parameters} {{ Intake {{ {field} {selection} }} }}");
        let answer = ask(&api, &query, variables.clone()).await.context(query)?;
        if let Some(job) = answer["Intake"]["addTaskAsync"].as_str() {
            api.host.reactor.handle(job).await?.readable().await?;
        }
        let actual = last_input(&api).await?;
        assert_eq!(actual, stored, "{field}");
    }
    // The generic mutation takes any JSON, so it knows no defaults.
    let execute =
        r#"mutation($a:[ActionInput!]!) { execute(documentIdOrSlug:"a",actions:$a) { id } }"#;
    let action = json!({"id":"m","type":"MARK","scope":"global","input":{},
        "timestampUtcMs":"2100-01-01T00:00:00.000Z"});
    ask(&api, execute, json!({"a":[action]})).await?;
    assert_eq!(last_input(&api).await?, json!({}));
    Ok(())
}

#[tokio::test]
async fn an_operation_without_fields_has_a_mutation_and_stores_no_placeholder() -> Result<()> {
    let api = api()?;
    let create = r#"mutation { Intake { createDocument(name:"A",slug:"a") { id } } }"#;
    ask(&api, create, json!({})).await?;
    for input in ["{}", "{_empty:true}", "{_empty:null}"] {
        let task = r#"addTask(documentIdOrSlug:"a",input:{id:"1"}) { id }"#;
        let clear = format!(
            r#"clear(documentIdOrSlug:"a",input:{input}) {{ state {{ global {{ tasks {{ id }} }} }} }}"#
        );
        let query = format!("mutation {{ Intake {{ {task} {clear} }} }}");
        let answer = ask(&api, &query, json!({})).await?;
        let state = &answer["Intake"]["clear"]["state"]["global"];
        assert_eq!(state, &json!({"tasks":[]}));
        assert_eq!(last_input(&api).await?, json!({}), "{input}");
    }
    let schema = r#"{ __type(name:"Intake_ClearInput") { inputFields { name type { name } } } }"#;
    let schema = ask(&api, schema, json!({})).await?;
    let field = json!([{"name":"_empty","type":{"name":"Boolean"}}]);
    assert_eq!(schema["__type"]["inputFields"], field);
    Ok(())
}
async fn last_input(api: &Api) -> Result<Value> {
    let history = r#"{ documentOperations(filter:{documentIdOrSlug:"a",scopes:["global"]})
        { items { index action { input } } } }"#;
    let found = ask(api, history, json!({})).await?;
    let items = found["documentOperations"]["items"].as_array();
    let last = items.and_then(|items| items.iter().max_by_key(|v| v["index"].as_i64()));
    Ok(last.context("no operation")?["action"]["input"].clone())
}

/// A package that answers with the arguments that it receives.
struct Echo(&'static str);
#[async_trait]
impl Subgraph for Echo {
    fn name(&self) -> &str {
        "echo"
    }
    fn sdl(&self) -> &str {
        self.0
    }
    fn custom_field(&self, _: &str, _: &str) -> bool {
        true
    }
    async fn resolve(&self, _: &RequestContext, request: FieldRequest) -> Result<Value> {
        Ok(match request.field.as_str() {
            "box" => json!({}),
            _ => request.arguments,
        })
    }
}

#[tokio::test]
async fn package_arguments_have_the_values_that_graphql_js_gives() -> Result<()> {
    let api = api()?;
    api.replace(Arc::new(Echo(
        r#"scalar JSON
        input Range { from: Int! = 1, to: Int }
        type Box { echo(range: Range = {to: 9}): JSON }
        type Query { box: Box, echo(range: Range, ids: [ID!], page: Int! = 3, any: JSON): JSON }"#,
    )))?;
    for (query, variables, expected) in [
        ("{ echo }", json!({}), json!({"page":3})),
        (
            "{ box { echo } }",
            json!({}),
            json!({"range":{"from":1,"to":9}}),
        ),
        (
            "query($p:Int,$to:Int,$any:JSON){ echo(page:$p,range:{to:$to},any:$any) }",
            json!({"any":{"from":null}}),
            json!({"range":{"from":1},"page":3,"any":{"from":null}}),
        ),
        ("{ echo(ids: 7) }", json!({}), json!({"ids":["7"],"page":3})),
    ] {
        let answer = ask(&api, query, variables).await.context(query)?;
        let answer = answer.get("echo").unwrap_or(&answer["box"]["echo"]);
        assert_eq!(answer, &expected, "{query}");
    }
    let query = "query($id:ID){ echo(ids:[$id]) }";
    let refused = api.execute("", Identity::default(), query).await?;
    let text = "Argument \"ids\" of non-null type \"ID!\" must not be null.";
    assert_eq!(refused.errors.len(), 1, "{:?}", refused.errors);
    assert_eq!(refused.errors[0].message, text);

    let endless = r#"input A { b: [B] = [{}] } input B { a: A = {} }
        type Query { echo(a: A): String }"#;
    let error = api.replace(Arc::new(Echo(endless))).unwrap_err();
    assert!(
        format!("{error:#}").contains("contains itself"),
        "{error:#}"
    );
    Ok(())
}
