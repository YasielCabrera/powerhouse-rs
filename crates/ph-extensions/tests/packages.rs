use anyhow::{Result, ensure};
use futures::StreamExt;
use ph_api::{ApiBuilder, Host, Identity, Request, Subgraph};
use ph_extensions::*;
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_sdk::{Client, Reactor};
use std::{path::PathBuf, sync::Arc, time::Duration};

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap()
}
fn opts() -> NodeOptions {
    NodeOptions {
        project_root: root(),
        output: ph_extensions::Output::Print,
        ..Default::default()
    }
}

#[tokio::test]
async fn typescript_subgraph_processor_and_subscription_use_public_package_entrypoints()
-> Result<()> {
    let mut pkg = PackageManifest::new("planning");
    let base = root().join("interop");
    for path in ["extensions.ts", "sprint.ts"] {
        pkg.artifacts.push(Artifact::capture(&base, path)?)
    }
    for (kind, export, settings) in [
        ("subgraph", "Planning", json!({})),
        ("processor", "countActions", json!({"scopes":["global"]})),
    ] {
        pkg.extensions.push(ExtensionEntry {
            kind: kind.into(),
            export: export.into(),
            path: "extensions.ts".into(),
            options: settings,
        });
    }
    let tmp = tempfile::tempdir_in(root().join("target"))?;
    for name in ["extensions.ts", "sprint.ts"] {
        std::fs::copy(base.join(name), tmp.path().join(name))?;
    }
    let file = tmp.path().join("package.json");
    std::fs::write(&file, serde_json::to_vec(&pkg)?)?;
    let approved = Arc::new(ph_packages::verify(&file)?);
    let entry = PackageEntry::approved(approved.clone(), 0)?;
    let graph = NodeGraph::open(entry, opts()).await?;
    assert_eq!(graph.name(), "planning");
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let local = Client::new(reactor.clone());
    let id = local
        .create_named(ph_examples::SPRINT, "Next")
        .await?
        .header
        .id;
    local.create_named(ph_examples::SPRINT, "Later").await?;
    let api = ApiBuilder::new(Host::open(reactor.clone()))
        .graph(graph.clone())?
        .build()?;
    let response = api
        .execute("", Identity::default(), "{planningCount planningReadOnly}")
        .await?;
    ensure!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(
        response.data.into_json()?,
        json!({"planningCount":2,"planningReadOnly":true})
    );
    let query = format!(r#"mutation{{planningSetGoal(id:"{id}",goal:"Shipped")}}"#);
    let result = api.execute("planning", Identity::default(), query).await?;
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.data.into_json()?["planningSetGoal"], "Shipped");
    let query =
        Request::new("subscription {planningSequence}").data(api.host.request(Identity::default()));
    let schema = api.schema("planning")?;
    let mut events = schema.execute_stream(query);
    for n in [10, 20] {
        let result = events.next().await.unwrap();
        ensure!(result.errors.is_empty(), "{:?}", result.errors);
        assert_eq!(result.data.into_json()?["planningSequence"], n);
    }
    assert!(events.next().await.is_none());
    let processor =
        NodeProcessor::open(PackageEntry::approved(approved.clone(), 1)?, opts()).await?;
    let node = processor.node();
    let snapshot = Runner::new(reactor, processor)?.catch_up().await?;
    assert_eq!(snapshot.state["count"], 1);
    node.close().await?;
    graph.close().await?;
    std::fs::write(
        tmp.path().join("sprint.ts"),
        "throw new Error('unapproved source');",
    )?;
    assert!(
        NodeGraph::open(PackageEntry::approved(approved, 0)?, opts())
            .await
            .is_err()
    );
    Ok(())
}
/// These end a line for `node:readline`, and JSON can contain them as they are.
#[tokio::test]
async fn a_text_with_the_line_separators_of_unicode_arrives() -> Result<()> {
    let text = "one\u{2028}two\u{2029}three\r";
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("package.mjs");
    std::fs::write(
        &path,
        "export const same = (value) => value;
        export const Echo = { name: 'echo', typeDefs: 'type Query { same(text: String!): String! }',
          resolvers: { Query: { same: (_, { text }) => text } } };",
    )?;
    let path = path.to_str().unwrap();
    let answer = execute_package(path, "same", vec![json!(text)], opts()).await?;
    assert_eq!(answer, text);
    let entry = PackageEntry::trusted(path, "Echo", "subgraph", Value::Null);
    let graph = NodeGraph::open(entry, opts()).await?;
    let api = ApiBuilder::new(Host::open(Reactor::memory(ph_examples::registry()?)?))
        .graph(graph.clone())?
        .build()?;
    let query = Request::new("query ($text: String!) { same(text: $text) }")
        .variables(async_graphql::Variables::from_json(json!({ "text": text })));
    let answer = api.execute("echo", Identity::default(), query).await?;
    ensure!(answer.errors.is_empty(), "{:?}", answer.errors);
    assert_eq!(answer.data.into_json()?, json!({ "same": text }));
    graph.close().await
}
#[tokio::test]
async fn arbitrary_typescript_and_installed_npm_exports_and_limits() -> Result<()> {
    assert_eq!(
        execute_package(
            "./interop/extensions.ts",
            "add",
            vec![json!(8), json!(9)],
            opts()
        )
        .await?,
        17
    );
    assert_eq!(
        execute_package("graphql", "isType", vec![Value::Null], opts()).await?,
        false
    );
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("example.ts");
    std::fs::write(
        &path,
        "await new Promise(r=>setTimeout(r,1000)); export const slow = (n: number) => new Promise(r=>setTimeout(()=>r(3),n));",
    )?;
    let mut fast = opts();
    fast.timeout = Duration::from_millis(500);
    let result = execute_package(path.to_str().unwrap(), "slow", vec![json!(5000)], fast).await;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("did not answer in 0.5 seconds")
    );
    Ok(())
}

#[tokio::test]
async fn a_slow_import_does_not_stop_a_restart() -> Result<()> {
    let directory = tempfile::tempdir_in(root().join("target"))?;
    let script = directory.path().join("slow.mjs");
    std::fs::write(
        &script,
        r#"
        await new Promise(resolve=>setTimeout(resolve,1800));
        export const Slow=()=>({
          name:"slow",
          sdl:"type Query { ping: Boolean! stop: Boolean! }",
          resolvers:{Query:{ping:()=>true,stop:()=>process.kill(process.pid,"SIGKILL")}}
        })
    "#,
    )?;
    let graph = NodeGraph::open(
        PackageEntry::trusted(script.to_str().unwrap(), "Slow", "subgraph", json!({})),
        NodeOptions {
            timeout: Duration::from_millis(1500),
            ..opts()
        },
    )
    .await?;
    let host = Host::open(Reactor::memory(ph_examples::registry()?)?);
    let api = ApiBuilder::new(host.clone())
        .graph(graph.clone())?
        .build()?;
    let schema = api.schema("")?;
    let run =
        |query: &str| schema.execute(Request::new(query).data(host.request(Identity::default())));
    ensure!(!run("{stop}").await.errors.is_empty());
    let result = run("{ping}").await;
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.data.into_json()?["ping"], true);
    graph.close().await
}

#[tokio::test]
async fn quiet_subscription_outlives_deadline_and_drains_on_cancellation() -> Result<()> {
    let directory = tempfile::tempdir_in(root().join("target"))?;
    let script = directory.path().join("quiet.mjs");
    let ready = directory.path().join("ready");
    let released = directory.path().join("released");
    std::fs::write(
        &script,
        r#"
        import {writeFileSync} from "node:fs";
        import {setTimeout as wait} from "node:timers/promises";
        export const Quiet=({options})=>({
          name:"quiet",
          sdl:"type Query { ping: Boolean! } type Subscription { delayed: Int! }",
          resolvers:{
            Query:{ping:()=>true},
            Subscription:{delayed:{subscribe:async function*(_,args,{signal,clients}){
              await wait(1800);
              const found=await clients.read.find({type:"lab/sprint"});
              yield {delayed:found.results.length};
              try {
                writeFileSync(options.ready,"waiting");
                await new Promise(resolve=>signal.addEventListener("abort",resolve,{once:true}));
              } finally {
                writeFileSync(options.released,"closed");
              }
            }}}
          }
        })
    "#,
    )?;
    let graph = NodeGraph::open(
        PackageEntry::trusted(
            script.to_str().unwrap(),
            "Quiet",
            "subgraph",
            json!({"ready":ready,"released":released}),
        ),
        NodeOptions {
            timeout: Duration::from_millis(1500),
            ..opts()
        },
    )
    .await?;
    let host = Host::open(Reactor::memory(ph_examples::registry()?)?);
    let api = ApiBuilder::new(host.clone())
        .graph(graph.clone())?
        .build()?;
    let query = Request::new("subscription{delayed}").data(host.request(Identity::default()));
    let schema = api.schema("")?;
    let mut items = schema.execute_stream(query);
    let result = tokio::time::timeout(Duration::from_secs(10), items.next())
        .await?
        .unwrap();
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.data.into_json()?["delayed"], 0);
    let until = |file: PathBuf| async move {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !file.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
    };
    // Drive the second next() until the generator is waiting, then simulate
    // server shutdown. Its finally block must release the provider resource.
    tokio::select! {
        value=items.next()=>anyhow::bail!("ended before cancellation: {value:?}"),
        active=until(ready)=>active?,
    }
    host.shutdown.cancel();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), items.next())
            .await?
            .is_none()
    );
    drop(items);
    until(released).await?;
    graph.close().await
}

#[tokio::test]
async fn typescript_package_receives_job_sets_and_unchanged_upgrade_receipts() -> Result<()> {
    let temp = tempfile::tempdir_in(root().join("target"))?;
    let file = temp.path().join("receipts.ts");
    std::fs::write(
        &file,
        r#"
    import { strict as assert } from "node:assert";
    export const Receipts = () => ({
      name:"receipts",
      sdl:"type Query { receiptVersion: Int! } type Mutation { tryReceipts: Boolean! }",
      resolvers:{
        Query:{receiptVersion:()=>1},
        Mutation:{async tryReceipts(_, args, {clients:{read, write}}) {
          const kind = "lab/sprint";
          const parent = await write.createEmpty(kind,{name:"Group"});
          const child = await write.createEmpty(kind,{name:"Member",parentIdentifier:parent.documentId});
          async function check(handle,ids:string[]) {
            const receipt=await handle.readable;
            assert.equal(receipt.job.id, handle.jobId);
            assert.equal(receipt.job.documentId,handle.documentId);
            assert.deepEqual([...new Set(receipt.token.coordinates.map(c=>c.documentId))].sort(),ids.slice().sort());
            for (const id of handle.jobIds) {
              assert.equal((await read.waitForJob(id)).id,id);
            }
          }
          await check(child,[parent.documentId,child.documentId]);
          const same = await write.upgradeDocument(child.documentId);
          assert.equal(same.jobId,"");
          assert.deepEqual(same.jobIds,[]);
          assert.equal((await same.document()).header.id,child.documentId);
          const [deletion] = await write.deleteDocuments([parent.documentId],"cascade");
          assert.equal(deletion.jobIds.length,3);
          assert.equal(deletion.documentId,parent.documentId);
          await check(deletion,[parent.documentId,child.documentId]);
          await assert.rejects(read.get(child.documentId),/not.?found/i);
          const drive = await write.drives.create({global:{name:"Drive"}});
          const folder = await write.drives.addFolder(drive.documentId,"Folder");
          const draft = await read.newDocument(kind,{name:"Attachment"});
          const created = await write.drives.addFile(drive.documentId,draft,folder.nodeId);
          await check(created,[drive.documentId,created.documentId]);
          await assert.rejects(write.drives.copyNode(drive.documentId,created.documentId,undefined,undefined,{protocolVersions:{}}),/protocolVersions/);
          const moved = await write.drives.moveNode(drive.documentId,created.documentId,undefined);
          await check(moved,[drive.documentId]);
          const removed = await write.drives.removeNode(drive.documentId,created.documentId);
          await check(removed,[drive.documentId,created.documentId]);
          return true;
        }}
      }
    });"#,
    )?;
    let graph = NodeGraph::open(
        PackageEntry::trusted(file.to_str().unwrap(), "Receipts", "subgraph", json!({})),
        opts(),
    )
    .await?;
    let mut registry = ph_examples::registry()?;
    ph_sdk::system_models::register(&mut registry)?;
    let api = ApiBuilder::new(Host::open(Reactor::memory(registry)?))
        .graph(graph.clone())?
        .build()?;
    let response = api
        .execute("receipts", Identity::default(), "mutation { tryReceipts }")
        .await?;
    graph.close().await?;
    ensure!(response.errors.is_empty(), "{:?}", response.errors);
    assert_eq!(response.data.into_json()?["tryReceipts"], true);
    Ok(())
}

#[tokio::test]
async fn a_subgraph_with_a_federation_entity_is_refused_before_its_setup() -> Result<()> {
    let files = tempfile::tempdir_in(root().join("target"))?;
    let base = root().join("crates/ph-extensions/tests/fixtures");
    std::fs::copy(base.join("entities.ts"), files.path().join("entities.ts"))?;
    let mut package = PackageManifest::new("builders");
    let source = Artifact::capture(files.path(), "entities.ts")?;
    package.artifacts.push(source);
    for export in ["Builders", "open", "Plain"] {
        package.extensions.push(ExtensionEntry {
            kind: "subgraph".into(),
            export: export.into(),
            path: "entities.ts".into(),
            options: json!({}),
        });
    }
    let file = files.path().join("powerhouse.json");
    std::fs::write(&file, serde_json::to_vec(&package)?)?;
    let approved = Arc::new(ph_packages::verify(&file)?);
    let limit = "schema.entity(...): Builder. This host does not support entities";
    for index in [0, 1] {
        let entry = PackageEntry::approved(approved.clone(), index)?;
        let refused = NodeGraph::open(entry, opts()).await.err();
        let refused = format!("{:#}", refused.expect("an entity is not supported"));
        ensure!(refused.contains(limit), "{refused}");
    }
    let plain = PackageEntry::approved(approved, 2)?;
    NodeGraph::open(plain, opts()).await?.close().await
}
