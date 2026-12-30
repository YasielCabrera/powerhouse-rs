use crate::support::{Place, on_each_host, root};
use anyhow::{Result, ensure};
use futures::StreamExt;
use ph_api::{
    ApiBuilder, Host, Identity, PackageService, RequestContext, Value, async_trait, json,
};
use ph_extensions::{NodeGraph, NodeOptions};
use ph_sdk::{Action, Client, Propagation, Reactor, Relationship};
use std::{
    sync::atomic::{AtomicUsize, Ordering::SeqCst},
    time::Duration,
};
use tokio::sync::Semaphore;

on_each_host! {
    package_read_client_receives_scoped_live_changes_in_order,
    two_uploads_of_one_request_do_not_wait_for_each_other,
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

/// The first upload gets its memory when the second one has ended.
struct OneAtATime {
    reserved: AtomicUsize,
    ended: Semaphore,
}
#[async_trait]
impl PackageService for OneAtATime {
    async fn call(&self, _: &RequestContext, method: &str, input: Value, _: bool) -> Result<Value> {
        let is_first = input["id"] == "0";
        Ok(match method {
            "reserve" => {
                let id = self.reserved.fetch_add(1, SeqCst).to_string();
                json!({ "reservationId": id })
            }
            "chunk" if is_first => {
                self.ended.acquire().await?.forget();
                Value::Null
            }
            "finish" => {
                if !is_first {
                    self.ended.add_permits(1);
                }
                json!({"hash":"", "ref":input["id"]})
            }
            _ => Value::Null,
        })
    }
}
async fn two_uploads_of_one_request_do_not_wait_for_each_other(place: Place) -> Result<()> {
    let root = root();
    let folder = tempfile::tempdir_in(root.join("target"))?;
    let path = folder.path().join("files.ts");
    std::fs::write(
        &path,
        r#"
    export const Files = ({attachments}) => ({
      name: "files",
      sdl: "type Query { none: Int } type Mutation { attach: [String!]! }",
      resolvers: {
        Mutation: {
          async attach() {
            const file = new Blob([new Uint8Array(10)]);
            const uploads = ["a", "b"].map(async fileName =>
              (await attachments.forSubject().upload({file, fileName})).ref);
            return Promise.all(uploads);
          }
        }
      }
    });"#,
    )?;
    let entry = place.entry(path.to_str().unwrap(), "Files", "subgraph", json!({}))?;
    let options = NodeOptions {
        project_root: root,
        output: ph_extensions::Output::Print,
        ..Default::default()
    };
    let graph = NodeGraph::open(entry, options).await?;
    let mut host = Host::open(Reactor::memory(ph_examples::registry()?)?);
    let uploads = OneAtATime {
        reserved: AtomicUsize::new(0),
        ended: Semaphore::new(0),
    };
    host.provide("attachments", uploads)?;
    let api = ApiBuilder::new(host).graph(graph.clone())?.build()?;
    let answer = api.execute("files", Identity::default(), "mutation{attach}");
    let answer = tokio::time::timeout(Duration::from_secs(20), answer).await??;
    ensure!(answer.errors.is_empty(), "{:?}", answer.errors);
    assert_eq!(answer.data.into_json()?["attach"], json!(["0", "1"]));
    Ok(())
}
