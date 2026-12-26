use crate::support::{Place, on_each_host, root};
use anyhow::{Result, ensure};
use futures::StreamExt;
use ph_api::{ApiBuilder, Host, Identity, Value, json};
use ph_extensions::{NodeGraph, NodeOptions};
use ph_sdk::{Action, Client, Propagation, Reactor, Relationship};
use std::time::Duration;

on_each_host! {
    package_read_client_receives_scoped_live_changes_in_order,
}

async fn package_read_client_receives_scoped_live_changes_in_order(place: Place) -> Result<()> {
    let root = root();
    let tmp = tempfile::tempdir_in(root.join("target"))?;
    let path = tmp.path().join("watch.ts");
    std::fs::write(
        &path,
        r#"
    export const Watch = ({readClient}) => ({
      name: "watch",
      sdl: "type Query { outside: Boolean! } type Subscription { changes(id: String!): String! }",
      resolvers: {
        Query:{ outside(){readClient.subscribe({}, () => {});return true;} },
        Subscription: {
          changes: {
            async *subscribe(_, {id}, {clients,signal}) {
              const queue: string[] = [];
              let wake;
              const push = item => { queue.push(item); wake?.(); };
              const off = clients.read.subscribe({type:"lab/sprint",ids:[id]}, async event => {
                if (event.type === "updated") {
                  const doc = event.documents[0];
                  if (doc.state.local || doc.header.id !== id) throw Error("unfiltered change");
                  const current = await readClient.get(id);
                  push("edit:" + current.state.global.goal);
                } else if (event.type === "deleted") {
                  push("deleted:" + event.context.childId + ":" + event.documents.length);
                }
              },{scopes:["global"]});
              const other = readClient.subscribe({ids:[id]}, event => {
                if (!event.type.startsWith("child_")) return;
                push(event.type + ":" + event.context.childId + ":" + event.documents.length);
                other();
                other();
              });
              try {
                yield {changes:"ready"};
                while (!signal.aborted) {
                  if (!queue.length) await new Promise(resolve => {
                    wake = resolve;
                    signal.addEventListener("abort",resolve,{once:true});
                  });
                  if (signal.aborted) return;
                  const changes = queue.shift();
                  yield {changes};
                  if (changes?.startsWith("deleted:")) return;
                }
              } finally {
                off();
                other();
              }
            }
          }
        }
      }
    });"#,
    )?;
    let entry = place.entry(path.to_str().unwrap(), "Watch", "subgraph", json!({}))?;
    let graph = NodeGraph::open(
        entry,
        NodeOptions {
            project_root: root,
            output: ph_extensions::Output::Print,
            ..Default::default()
        },
    )
    .await?;
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let local = Client::new(reactor.clone());
    let parent = local
        .create_named(ph_examples::SPRINT, "First")
        .await?
        .key();
    let child = local
        .create_named(ph_examples::SPRINT, "Second")
        .await?
        .key();
    let id = &child.document_id;
    let api = ApiBuilder::new(Host::open(reactor))
        .graph(graph.clone())?
        .build()?;
    let result = api
        .execute("watch", Identity::default(), "{outside}")
        .await?;
    ensure!(
        result
            .errors
            .iter()
            .any(|e| e.message.contains("needs a subscription resolver")),
        "unexpected response: {result:?}"
    );
    let mut messages = api
        .subscribe(
            "watch",
            Identity::default(),
            format!(r#"subscription{{changes(id:"{id}")}}"#),
        )
        .await?;
    macro_rules! expect {
        ($want:expr) => {{
            let result = tokio::time::timeout(Duration::from_secs(10), messages.next())
                .await?
                .expect("missing event");
            ensure!(result.errors.is_empty(), "{:?}", result.errors);
            assert_eq!(result.data.into_json()?["changes"], Value::from($want));
        }};
    }
    expect!("ready");
    let goal = |goal: &str| Action::new("SET_GOAL", json!({"goal":goal}));
    local.apply(&parent, goal("unrelated")).await?;
    local.apply(&child, goal("first")).await?;
    expect!("edit:first");
    let edge = Relationship::new(&parent, id, "test");
    local.link(&edge).await?;
    expect!(format!("child_added:{id}:0"));
    local.unlink(&edge).await?;
    local.apply(&child, goal("second")).await?;
    expect!("edit:second");
    local.delete(&child, Propagation::Orphan).await?;
    expect!(format!("deleted:{id}:0"));
    assert!(
        tokio::time::timeout(Duration::from_secs(8), messages.next())
            .await?
            .is_none()
    );
    graph.node().close().await?;
    Ok(())
}
