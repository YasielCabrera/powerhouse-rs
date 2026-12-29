# Write a Powerhouse application in Rust

A generated project is a normal Cargo workspace. You can build the model without the UI or server, embed it in your own application, or ship it as a Wasm guest. The model is the shared decision point. The editor proposes actions and a subgraph answers questions about the resulting documents.

## Start with a running example

[Install `ph-rs`](install.md). Or build it in a checkout of the SDK, and keep it on the path of the shell:

```sh
cargo build --locked -p ph-cli
export PATH="$PWD/target/debug:$PATH"
ph-rs init ../team-notes
cd ../team-notes
ph-rs run desktop
```

### Run the apps of a project

`ph-rs run NAME` builds an app of the project and starts it. It works in every folder of the project, and with `--project PATH` from elsewhere.

| Command | App |
| --- | --- |
| `ph-rs run desktop` | The native window |
| `ph-rs run switchboard` | The server of the project |
| `ph-rs run connect` | The browser app. It is built when a file of the project or the SDK changed, and served on this computer. The command prints its address |

- The words after the name go to the app, such as `ph-rs run switchboard --port 4010`. The app runs in the project folder, so a relative path starts there. `--release` makes an optimized build. `--project`, `--project-name`, `--user-data`, `--release` and `--watch` belong to `ph-rs`. After `--`, everything goes to the app.
- Ctrl+C stops the app, and `ph-rs run` returns its exit code. `ph-rs ps` lists the running apps and `ph-rs stop NAME` stops one. An app that does not stop in 30 seconds is ended. For a second copy, `--user-data PATH` keeps its record apart. The apps of a project also keep [their data](#run-a-second-copy) there.
- If `ph-rs run` itself is killed, the app stops as with Ctrl+C: it finishes its writes and closes. After 30 seconds it is ended. An app that a person installed and opened has no such link. The end of the terminal is another case: on macOS and Linux it ends the app at once, so stop the app first. On Windows the app stops as with Ctrl+C, but Windows ends it after five seconds.
- The verb `build` only builds: `ph-rs run switchboard build`. `ph-rs run desktop build` makes an installer, like `ph-rs bundle`.
- `ph-rs run connect` needs the [tools of a browser build](connect.md) and names the missing one. Set `PH_CONNECT_SHELL` or `PH_TS_SOURCE`.
- `ph-rs run` without a name lists the apps. The headless example is not one of them. Start it with `cargo run`.

`Cargo.toml` declares the apps. Add a table to give a name to another program of the project.

```toml
[package.metadata.powerhouse.switchboard]
binary = "switchboard"
features = ["server"]

[package.metadata.powerhouse.connect]
port = 3000
```

A project from an earlier version has only the table `desktop`. `ph-rs run switchboard` prints the lines to add. The server of an older notes project reads the port from `PORT` and not from `--port`. Copy the new [`switchboard.rs`](../crates/ph-cli/templates/switchboard.rs.in) to get the options.

When another process takes the store of a server, `ph-switchboard` and the servers of new projects end with the exit code 1 and the reason. A server from an earlier version only closes then. It ends with 1 if closing fails, and otherwise with 0, so a supervisor that waits for an error can leave it off. To change your project, update the SDK, copy the new `switchboard.rs`, or replace the last lines of `serve` in yours:

```rust
let result = tokio::select! {
    _ = server.lost().cancelled_owned() => Err(anyhow::anyhow!(ph_switchboard::runtime::LOST)),
    result = stop => result,
};
result.and(server.stop().await)
```

A name that ends in `.json`, or a folder in `hosts/` of a TypeScript project, starts a [host](operations.md#run-a-host). The app wins when both have the same name.

### Run a second copy

`--user-data PATH` gives a copy its own folder. The record, the lock, the documents, the keys, the sign-in, the logs, the port and the data of the web view are in it, so two copies with different folders do not see each other.

- `ph-rs` refuses the option when `PH_DATA_DIR` names another folder, in the environment or in the `.env` of the project, because the app would use that folder. Remove the variable, or give the app `--data-dir` after the name. `ph-rs run desktop` does not read this variable.
- The tracker follows the option from this version of the SDK. In a tracker project from an earlier version, also give `--data-dir`.

These parts are outside the folder:

- **A database or a store for attachments** in the settings or the environment, such as PostgreSQL, `attachments.directory` or `attachments.bucket`. Give each copy its own.
- **The browser of `ph-rs run connect`.** The documents are in the browser of the person, which keeps them for each address. Use another `--port` for each copy, or another profile of the browser.
- **The web view on macOS.** WebKit keeps its data in `~/Library/WebKit`. On macOS 14 and later, each folder has a store of its own there. Earlier systems have one store for the program, with the data of each address apart, and each copy has its own port.
- **An installed app** has no `--user-data`. Its data has the name of its identifier. With `--tauri`, the window, the settings, the sign-in, the logs, the lock for one copy and the updates also follow the identifier. For a second copy, build the app with another name and identifier.

### Follow the source

With `--watch`, an app follows the source of the project.

```sh
ph-rs run switchboard --watch
ph-rs run connect --watch
ph-rs run desktop --watch
```

- When you save a file, `ph-rs` builds the app with Cargo. A build error is printed, and the last good app keeps running.
- After a good build, a server or a desktop app stops and starts again with the same options, the same port and the same data. Documents that a server keeps with `--memory` are lost. For `--port 0` the system selects a port once.
- An open page of Connect loads again by itself. Its documents are in the browser and stay there. Text that you did not save is lost. Such a page does not work offline, also when `connect.app.offline` is on.
- A change that does not affect the app does not start it again. `powerhouse.config.json` and the file of `--config` count as source.
- `ph-rs` watches the folder of the project without `target`, `node_modules`, names that begin with a dot, and folders with the documents of a server or an app. After a change in `.env` or in the SDK checkout, start the command again.
- If a new version fails when it starts, `ph-rs` prints its exit code and waits for the next change. When you close the window of a desktop app, the command ends.

Pages get the reload script only from `ph-rs run connect --watch`, which listens only on this computer.

### Change the example

```sh
cargo test --all-features
cargo run -- "Design review"
```

Choose a new lowercase project name. A project of an [installed `ph-rs`](install.md#what-the-project-depends-on) builds everywhere. After a build in a checkout, or with `--sdk PATH`, the Cargo manifest has the paths of that checkout, so the project builds on this computer only. Select a [revision of the SDK](#change-the-version-of-the-sdk) before you move it to another one, push it or build an image.

The first command-line edit creates a note. Later runs edit the same note. The desktop opens the same SQLite profile in `.notes`, so quit the command-line app before launching it. Open the note, change the text, pin it, then undo and redo. The server has its own `.server` profile. To synchronize notes, create a drive and work inside it. An unlinked document stays outside the drive collection.

| In your project | What to change | Complete source |
| --- | --- | --- |
| `src/models/note.rs` | State, inputs, version, operations, domain errors | [Note model](../crates/ph-cli/templates/note.rs.in) |
| `cases/note.json` | Expected observations after each action | [Portable cases](../crates/ph-cli/templates/note.json.in) |
| `src/bin/example.rs` | Store setup, queries, writes and graceful close | [Headless app](../crates/ph-cli/templates/example.rs.in) |
| `src/editors/note.rs` | Native widgets, draft and conflict handling | [Editor](../crates/ph-cli/templates/editor.rs.in) |
| `src/subgraphs/notes.rs` | Caller-scoped queries and schema | [Note statistics](../crates/ph-cli/templates/notes.rs.in) |
| `src/bin/desktop.rs` | Window title, profile directory and embedded services | [Desktop entry point](../crates/ph-cli/templates/desktop.rs.in) |
| `src/bin/switchboard.rs` | Server settings and shutdown | [Server](../crates/ph-cli/templates/switchboard.rs.in) |
| `web/src/editors/note.rs` | Yew editor for the same model in Connect | [Rust web UI](../crates/ph-cli/templates/web.rs.in) |

### Add to an existing project

`ph-rs generate` adds one module to the project in the current directory. Pass `--project PATH` to work elsewhere.

```sh
ph-rs generate document-model task
ph-rs generate editor task --model task
ph-rs generate web-editor task --model task
ph-rs generate subgraph task-stats --model task
ph-rs generate processor task-index --model task
ph-rs generate app overview
ph-rs generate piece help-desk
ph-rs generate piece-action send --piece help-desk
ph-rs generate piece-trigger answered --piece help-desk
cargo test --all-features
```

| Kind | Starting point |
| --- | --- |
| `document-model` | A titled document with one operation, a domain error and portable cases in `cases/task.json`. Set the document type with `--type team/task`. The default is `PROJECT/task`. |
| `editor` | A native view of the document's state |
| `web-editor` | A Yew view of the document's state for Connect, in `web/src/editors` |
| `subgraph` | A count of the documents the caller can read, with a server test |
| `processor` | One stored row per document, with a test that runs it in a server |
| `app` | A Yew app for a drive in Connect, in `web/src/editors`. It lists the documents of the drive and opens them. Connect offers it in **Create New Drive**, and [uses it](connect.md#a-yew-editor) for each drive that prefers it |
| `piece` | A [piece for workflows](#add-a-piece-for-workflows) without blocks. `--id` sets its name in a workflow, and `--description` its text in the workflow editor |
| `piece-action` | A step of a workflow that trims a text, with a test that runs it in a workflow |
| `piece-trigger` | A trigger that asks for news on a schedule, or with `--strategy webhook` one that gets requests, with a test |

Every kind has its own directory in `src`, except `web-editor` and `app`, which write to the `web` crate. The `mod.rs` there is an index of the files beside it, and the binaries install the whole index. The command never overwrites a module. It also refuses to change an index without its first-line marker, so a hand-written index stays yours. Run `ph-rs generate index` after you delete or rename a module.

`--model` can be left out while the project has one model. The `editor` kind covers the native desktop app and `web-editor` covers Connect. A model needs one of each to open in both. The index in `web/src/editors` calls `export_editors!`. If your `web/src/lib.rs` already calls it, the command refuses to add a second call. A tracker project starts without these directories. The first `ph-rs generate` there creates one and prints the line to add to `src/lib.rs`.

### Add a piece for workflows

A piece holds the actions and triggers that the [workflows](operations.md#run-the-first-workflow) of a server use for one service. `ph-rs generate piece` writes a piece in Rust, and the server of the project runs it without Node. This replaces a TypeScript piece for your own blocks. For a published npm piece, see [Use a published workflow piece](packages.md#use-a-published-workflow-piece).

- **An action** gets the settings of the step in `call.input`, and the secret of the selected connection in `call.credential`. It returns the output of the step, or a `Failure`.
- **A polling trigger** runs each minute, or as `pollEverySeconds` in the workflow says. Each value that `run` returns starts one run. `call.services` stores a value for each workflow, such as the time of the last poll. The server calls `enable` when somebody switches the workflow on or changes its trigger. `call.republish` is `true` if only the connection, the version or `pollEverySeconds` changed. The stored values are then still there, so keep the time of the last poll. A trigger from an earlier version of `ph-rs generate` sets it to the current time in `enable` and so skips what came before the change. Add `if call.republish { return Ok(()); }` there.
- **A webhook trigger** gives `call.webhook_url` to the service in `enable`, and gets each request in `call.payload`. The server knows this address only when `server.publicUrl` or `PH_SWITCHBOARD_PUBLIC_URL` is set. Without it, the trigger does not start.

A workflow in the settings of the server, or in a [workflow document](operations.md#run-workflow-documents), names the piece, its version and the block, as in this definition.

```json
{
  "trigger": {
    "id": "start",
    "pieceName": "@team-notes/piece-help-desk",
    "pieceVersion": "0.1.0",
    "triggerName": "answered",
    "config": { "pollEverySeconds": 60 }
  },
  "steps": [
    {
      "id": "send",
      "key": "send",
      "pieceName": "@team-notes/piece-help-desk",
      "pieceVersion": "0.1.0",
      "actionName": "send",
      "config": { "text": "{{trigger.payload.until}}" }
    }
  ],
  "edges": [{ "id": "1", "from": "start", "to": "send", "port": "next" }]
}
```

A server with a piece needs an administrator and a policy other than `OPEN`. Without them it does not start, and it prints [the steps](operations.md#run-the-first-workflow) to set them. The desktop app does not install pieces, because it has no administrator.

Keep `NAME` and `VERSION` of a piece, and the names of its blocks, while a workflow uses them. A server has one set of workflow blocks, so a project that calls `workflows` on its builder itself installs each piece there: `help_desk::install(setup)`. A project from an earlier version adds `pub mod pieces;` to `src/lib.rs` and calls `pieces::install(builder)` in its server. The command prints both.

### List the modules of a project

```sh
ph-rs outline --project ../team-notes
```

The command prints one JSON object with the document models, native editors, web editors, drive apps, subgraphs, processors and pieces of a Rust project, and the file of each. An editor, a script or an assistant can use it to find its way in a project. It reads the source and does not build it, so it also works while the project has an error.

```json
{
  "project": "/work/team-notes",
  "name": "team-notes",
  "documentModels": [
    { "name": "note", "path": "src/models/note.rs", "type": "team-notes/note", "cases": "cases/note.json" }
  ],
  "editors": [{ "name": "note", "path": "src/editors/note.rs" }],
  "webEditors": [
    { "name": "note", "path": "web/src/editors/note.rs", "id": "team-notes-editor", "title": "Note" }
  ],
  "apps": [],
  "subgraphs": [{ "name": "notes", "path": "src/subgraphs/notes.rs" }],
  "processors": [],
  "pieces": []
}
```

- Paths start at `project` and use `/` on every system. The entry of a piece has its `actions` and `triggers`.
- `type`, `id`, `title` and `version` come from a constant with a plain text in the file. They are absent when the source has none.
- The files of the directories that `ph-rs generate` maintains all count. In other files of `src` and `web/src`, the command looks for the code that makes a module, such as `ModelBuilder::new` or `impl Subgraph for`. A piece in such a file has no `actions` and `triggers` in the report. The command does not find a module that a macro or another crate makes.

### Visual tools

The visual tools of Powerhouse read and write TypeScript projects. Rust has no copy of them. A Rust project is written with `ph-rs generate` and your own editor.

| Tool | With a TypeScript server | With a Rust server | Decision |
| --- | --- | --- | --- |
| Vetra, the drive app that designs models and modules as documents and writes their TypeScript code | Works | Does not work. Rust does not support the [design documents](interop.md#designs-of-document-models), and has no processor that writes code from them | Not ported. Use `ph-rs generate`, and change the source |
| Vetra Studio, the development mode of `ph vetra` with a studio sign-in | Works | Does not work. It loads TypeScript modules into a TypeScript Switchboard and Connect. `ph-rs connect build` refuses its plugin | Not ported. Use [`--watch`](#follow-the-source), and `ph-rs access-token` for a program |
| DevTools, the dock that shows the modules of a project on the page | Works | Not in the pages of a Rust server. In the development server of a TypeScript project it works, also when that project syncs with a Rust server, because it reads the TypeScript source and not the server. It cannot read a Rust project | Not ported. `ph-rs outline` prints the modules |

A model that is designed in Vetra can still run on a Rust server. Generate its TypeScript package and [add the package](packages.md#add-a-published-package-to-a-server).

## Model an edit

Derive `ModelType` and Serde traits on state and input records. `ModelBuilder` converts each declaration into a structured specification, validator and executable reducer. This operation is part of the generated note model.

```rust
.global::<SetText>("content", "setText", |state, input, _| {
    if input.text.chars().count() > 8192 {
        return Err(DomainError::new("TEXT_TOO_LONG", "TextTooLong"));
    }
    state.text = input.text;
    Ok(())
})
.error("setText", "TextTooLong", "TEXT_TOO_LONG")
```

The creator key is `setText` and the wire action is `SET_TEXT`. Keep calculations deterministic. An action already carries its identity and time. Put outside input into the action before signing it. Perform network, file and database effects in host services after commit.

- Use `.local_state(...)` and `.local::<Input>(...)` for per-device preferences. The scope has its own history. Choose explicit shared scopes on a replication channel when local preferences should stay on one device. An empty scope filter selects every eligible scope.
- Declare operation errors and handle them in the UI. `Client::dispatch` returns model rejections alongside the current document. `apply` and `WriteHandle::document` require the operations to have applied.
- Keep a published version available. A new version can add `upgrade_from` for the previous version, then use `family` and `export_models!`. Install the entire chain at each peer before upgrading a document. A version change is a signed operation. An old write handle cannot silently switch a generated binding to a new version.
- Publish a new version for every edit that can change the result of a stored operation: a removed or retyped field, a new required field without a default, another default, `equals` or initial value, a removed operation or enum value, or another scope. A change in the reducer code can do the same, and the host cannot detect it. These edits keep the version: descriptions, examples and error texts, a new optional field, and a new operation, type or enum value. Install such an addition on every peer before anyone uses it. A host that does not know it yet stores the operation as refused, and applies it only when it replays the document later. A host with [changed or missing models](operations.md#models-that-change-or-disappear) still starts.
- The [board family](../crates/ph-sprint-example/src/board.rs) demonstrates v1 to v2 migration, a tagged union, a custom scalar, enum defaults, nested inputs, a local selection and a child-document signal. See the [model API](../crates/ph-model/README.md) for more detail.

## Use an embedded or remote Reactor

For native code, build a `ph_runtime::Config` with a distinct data directory for each instance. Turn off example models in your own application. The runtime opens the store, verifies the local model catalog and resumes durable work. Adapt the generated example with this client flow.

```rust
let mut config = ph_runtime::Config::at(".notes");
config.examples = false;
let runtime = ph_runtime::Builder::new(config).model(model()?)?.open().await?;
let result = async {
    let client = &runtime.client;
    let drive = client.create_named("powerhouse/reactor-drive", "Reviews").await?;
    let note = client.drive(&drive.key()).create(TYPE, "Design review", None).await?;
    let action = ph_sdk::Action::new("SET_PINNED", ph_model::json!({"pinned": true}));
    let handle = client.execute(&note.key(), vec![action]).await?;
    let saved = handle.document().await?;
    anyhow::ensure!(saved.state["global"]["pinned"] == true);
    Ok::<_, anyhow::Error>(drive.header.id)
}.await;
runtime.close().await?;
let drive_id = result?;
```

This example creates a new drive on each run. Reuse its ID for subsequent edits. When you need to display a pending change, retain the handle. Wait for `written()` to observe the persisted job or `readable()` for the read boundary. Inspect rejected outcomes before treating a write as successful. A subscription can signal a removal or a gap. On a gap, refresh the authorized view and resume from durable state.

For dashboards without an offline store, see the [online Rust client](../crates/ph-remote/examples/online.rs). It exercises the GraphQL client against both server implementations. A remote client needs a reachable endpoint.

### Start without a disk or processes

`Builder::open` reads files, opens the database and takes the writer lease. A host that has none of these, such as a Cloudflare Worker, leaves out the default features of `ph-runtime` and gives the parts itself:

```rust
let key = ph_runtime::AppKey::from_key_pair(&secret)?;
let parts = ph_runtime::Parts::in_store(store, key, account, registry, settings).await?;
let runtime = ph_runtime::Runtime::assemble(parts).await?;
```

- `store` is any open `ph_store::Store`, such as the one of [ph-store-object](../crates/ph-store-object) in a Durable Object. **Nobody else may write to it.** There is no lease here, so the platform must guarantee this.
- `secret` and `account` are the values of [`PH_RENOWN_PRIVATE_KEY` and `PH_ACCOUNT_CREDENTIAL`](operations.md#keep-the-identity-in-the-store), the second one as parsed JSON. This start reads no environment variable. Without `account`, the account in the store counts. The accepted credentials and the owner are always in the store.
- `registry` has the models of the application. The settings add the bundled ones and the declared drives, as in a native program. Settings for a database, the lease or `recordCacheMb` have no effect, so each repeated read goes to the store. The files that the settings list, such as `packages`, must be readable.
- The runtime starts no timer, because a timer keeps a serverless host awake. The host [calls the background work](#call-the-background-work) itself. A native program does this without help.
- Without the feature `native`, no package can run in Node.

### Serve requests without a listener

`Services::build` of [ph-switchboard](../crates/ph-switchboard) makes the GraphQL server and all its services on such a runtime. The native server uses the same assembly, so both have the same routes and schemas. Leave out the default features of `ph-switchboard` for WebAssembly. [ph-worker](worker.md) is such a host for a Durable Object.

```rust
use ph_switchboard::{Parts, Services, Variables};

let mut parts = Parts::new(config, &runtime);
parts.variables = Variables::new(move |name| bindings.get(name).map(Into::into));
parts.attachments = Some(attachments);
let server = Services::build(parts).await?;

let answer = server.router().oneshot(request).await?; // For each request.
let work = runtime.duties().into_iter().chain(server.duties()); // See below.
server.close().await?;
```

| Part | Meaning |
| --- | --- |
| `config` | The parsed [settings](operations.md). Its section `node` has no effect, because the runtime has its own. |
| `variables` | The secrets, with the names of the environment variables of the native server. The assembly never reads the environment. |
| `attachments` | An open `ph_attachments::Service`. `Service::over` makes one for [another storage](#store-attachments-in-another-storage). Without it, the server has no attachment routes. |
| `site` | An open Connect bundle. Without it, the server has no browser application. |
| `packages` | Who runs the [code of packages](#run-the-code-of-packages). Without it, a package has only its models, and the log has a warning about that. |
| `Parts::setup` | Adds subgraphs, processors, tasks and routes of the application, like `Builder::services`. |

- **The server counts as one with a public address**, because it cannot know who can send a request. So it needs sign-in, or `allowPublicOpen` for the policy `OPEN`, and it gives no rights to callers from the same computer.
- [Call the work](#call-the-background-work) of `runtime.duties()` and of `server.duties()`. The assembly starts no task and no timer. It refuses settings that need them or a listener: `telemetry`, `errorReports`, `server.metricsAddress`, `server.connect`, `attachments.directory` and `attachments.bucket`.
- Give each request the address of its caller as the extension `ph_api::Peer`. [A host without a listener](implementation.md#where-to-make-a-change) tells how to answer a WebSocket.
- The [MCP tools](operations.md#mcp-tools) only read until `mcp.allowWrites` is `true`.
- **On Linux with glibc, the default feature `jemalloc` replaces the allocator of the whole program**, also for its code in C. This keeps [the memory of a server](operations.md#what-holds-memory) small. Take the features `native` and `s3` without it for an app with windows, or if your program has another replacement for `malloc`. A new project does so for its desktop app.

### Store attachments in another storage

Implement [`ph_attachments::Blobs`](../crates/ph-attachments/src/blobs.rs) and give it to `Service::over`. The service gives each upload a new name, keeps the names in the store of the Reactor, and never writes a name twice. So the storage needs no way to rename a file. `ph_attachments::Memory` is a complete example.

- Set `kept_days` if somebody can take the database back to an earlier time. The bytes of a removed file then stay for this many days.
- Call `Service::follow_erasures` before the first erasure to delete the files of an erased document. Without a server, call `Service::remove_unused` after each exchange.
- An app of a person also calls `SyncManager::follow_erasures`, so that it takes the erasures of the servers that it connects to. A server uses `with_purge_authorities` with the keys that it trusts.
- **A program in front of the server can move the bytes itself**, as the [Worker](worker.md#attachments) does. It adds `Report::Ask` to a request for a file as an extension. If the request is allowed, the answer has the extension `Order`, with the name and the size, and for an upload also the digest and the limits. After an upload, send the same request again with `Report::Done`, or with `Report::Failed`. **The server believes the size and the digest of a report.** So take a `Report` only from your own code, and never let a caller of the server write one.

### Run the code of packages

A native server starts Node processes for the subgraphs, processors, jobs and pieces of a package. Another host implements [`ph_extensions::PackageHost`](../crates/ph-extensions/src/host.rs). Its one method starts an export and gives back a `Code`, which answers the requests of the server. The method is asynchronous, so the host can load the export into an isolate or call another service. When the code calls the server, give the call to `CallScope::services`. It checks the rights of the caller, as for a Node process. [The test](../crates/ph-extensions/tests/host.rs) has a small host.

For a platform that loads isolates, use [`ph_extensions::isolate`](../crates/ph-extensions/src/isolate.rs). It is such a host already and has the messages of the Node processes. You only open an isolate and pass the messages on. [isolate-host.mjs](../crates/ph-extensions/isolate-host.mjs) does this for Cloudflare Workers.

**With such a host, one package never stops the start.** This is different on a native server, where only a [failed subgraph](operations.md#packages-that-fail-at-startup) is left out:

- If a processor or a job does not start, the server sets all code of its package aside. Its models still work.
- If the host cannot run code before the end of the start, it answers with the error `StartsLater`. The server then has a duty that starts the package. After an error, the duty fails, and your host calls it again after a pause.
- Set `Models::aside` for `ph_runtime::Parts::with_models`, and the server also runs without a package whose models it cannot use. The documents of these models are then read only. Begin the list with the packages that your host could not read.
- The log and `omittedSubgraphs` in `/operations` have the reasons. `/ready` names the packages and still answers 200.
- `strictExtensions` makes each of these errors of the code stop the start again. It has no effect on code that starts later.

### Call the background work

A server has work that nobody asks for with a request: it deletes old job receipts, asks its peers for changes, and starts a workflow at its time. A host that sleeps between two requests gets this work from `runtime.duties()`. The attachment service, a processor and the workflow engine have `duties()` too, and `Embedded::duties()` has all of a server except the ones of its runtime. Call both. Each [`Duty`](../crates/ph-rt/src/duty.rs) does one limited pass and tells when it is due again:

```rust
use ph_rt::duty::{Budget, Next};

let duties = runtime.duties();
for duty in &duties {
    // At most 100 documents, runs or files, and 2,000 rows of the store.
    match duty.pass(&Budget::new(100, 2_000)).await? {
        Next::Now => { /* The budget ended first. Come back soon. */ }
        Next::At(time) => { /* Set an alarm for this time. */ }
        Next::Change(time) => { /* After the next commit, or at this time. */ }
    }
}
```

- **Ask for the duties once in each process, and keep them.** They remember where they were, and some have work in progress.
- **Call each duty once after a start**, and then at its time. The time is a time of the day, so the host can store it under `duty.name()`. A pass can come too early or twice without harm.
- **A commit is news for each duty that answered `Change`.** The host owns the store, so it knows about each commit. `runtime.reactor().growth()` tells about them inside the process.
- `duty.woken()` ends when something else made work, such as a new erasure request. Then the duty is due at once.
- To stop, cancel the token of `Budget::stopped_by`, wait for the pass, and call `duty.close()`. Do not drop a pass that runs.
- `ph_rt::duty::run_all` is the loop of a native program. It sleeps until a duty is due, and wakes for changes and news.
- **The list of a server from `Services::build` can change.** An operator installs or removes a package, and `addRemoteDrive` connects a drive. `Embedded::news()` tells about it. Then ask for `Embedded::duties()` again. A duty that is in both lists keeps its place and its work in progress. A removed duty does nothing more. The removal waits for its last pass, at most for `server.drainSeconds`. Then the pass ends where it is.
- A server that a native program mounts does the work of installed packages and connected drives itself. Its `Embedded::duties()` does not have them.

A task of an application can also name its duties. Implement `Task::duties`, or make the task with `ph_extensions::Duties`.

### Follow changes without a gap

A server ends a subscription for a reason that it tells. `subscribe` of `ph_remote::Graphql` then gives an error that is a `ph_remote::Refused`, and its `code` has the reason:

| `code` | Meaning | What to do |
| --- | --- | --- |
| `credential-revoked` or `UNAUTHENTICATED` | The token ended, or somebody took back its access | Subscribe with a new token |
| `UNAUTHENTICATED` with the HTTP status 401 | The token had already ended when the subscription started | Subscribe with a new token |
| `TRUST_UNAVAILABLE` | The server cannot check the token now | Keep the token, and subscribe again later |
| `SUBSCRIPTION_LAGGED` | The client took its changes slower than they came, and more than 1,024 waited | Subscribe again |
| `connection-limit` | The connection was open for as long as `server.limits.connectionSeconds` allows | Subscribe again at once. If it was open for less than 30 seconds, wait first |
| `shutdown` or `SERVER_SHUTDOWN` | The server stops | Subscribe again after a pause |
| None, or another error | The connection was lost. A client that takes nothing for 10 seconds, or does not answer a ping for 12, also loses it | Subscribe again after a pause |

**The server ends each subscription when its token ends, and the token of a subscription cannot be replaced.** To miss nothing, an app does the following before that time:

1. It makes a new token and opens a second subscription.
2. It waits until the second subscription listens. With a native server, `subscribe` returns at that moment. Other servers do not tell it, so wait for a second there.
3. It reads the current state, and then closes the first subscription.

**`follow` of `ph_remote::Client` and `Graphql` subscribes again by itself.** It gives `Followed::Listens` for each connection, and `Followed::Change` for each change. Read the current state after each `Listens`. With a native server, the app then misses nothing. [A Worker](worker.md) and a TypeScript server do not tell when a subscription listens, so wait for a second there before you read:

```rust
use futures::StreamExt;
use ph_remote::Followed;

let mut news = peer.follow(Some("lab/sprint"), None)?;
while let Some(next) = news.next().await {
    match next? {
        Followed::Listens => { /* Read the documents that the app shows. */ }
        Followed::Change(change) => { /* Show this change. */ }
    }
}
```

The stream ends with an error if the server refuses the subscription, or after five attempts in a row that failed.

**A TypeScript client opens a lost connection again too, but it does not read the state.** `startDocumentChangesSubscription` of `@powerhousedao/reactor-browser` and the packages `graphql-ws` and `graphql-sse` do so. With `graphql-ws`, the first answer to a ping tells that the subscriptions of a new connection listen, because a native server answers a ping only after that:

```ts
let fresh = false;
const client = createClient({
  url: "wss://switchboard.example.org/graphql/subscriptions",
  keepAlive: 1_000,
  on: {
    connected: () => (fresh = true),
    pong: (received) => {
      if (received && fresh) readCurrentState();
      if (received) fresh = false;
    },
  },
});
```

A Worker, a TypeScript server and an event stream do not tell when a subscription listens. There, read the state a second after the connection opened.

After an end that it did not expect, an app also subscribes first and then reads the current state. After a restart of the server, all clients do this at the same moment, so read only the documents that the app shows. The [clients of the load test](../crates/ph-switchboard/examples/load_clients.rs) do both.

### Follow changes in a Rust application

`Client::changes` and `Client::watch` of `ph-sdk` follow the documents of a local Reactor. A `DocumentChange` of `changes` has the changed document after the change, without its `relationships`. They would cost a read of each linked document, for each subscriber and each change of a drive. Set `relationships` if you need them:

```rust
let mut changes = client.changes(ChangeSearch {
    relationships: true,
    ..ChangeSearch::default()
});
```

The list then has only the links to documents that the reader can see. The `folders` of a changed document are always empty, also with `relationships: true`. If you need the folders of a drive, read the document. A GraphQL subscription and a package never get the relationships in this place.

### Send a signed edit without a local database

`ph-remote` can talk to an existing Switchboard. Supply a `ph_remote::Client` configured for the server's `/graphql/r` endpoint and the application's `Identity`. This example uses the Sprint model on a peer where that signer can write.

```rust
async fn set_goal(
    peer: &ph_remote::Client,
    signer: ph_remote::Identity,
    document_id: &str,
    goal: &str,
) -> anyhow::Result<ph_remote::Document> {
    let writer = peer.writer()
        .signed_by(signer)
        .timeout(std::time::Duration::from_secs(10));
    let key = ph_remote::DocumentKey::main(document_id);
    let action = ph_remote::Action::new("SET_GOAL", serde_json::json!({"goal": goal}));
    let pending = writer.submit(&key, vec![action]).await?;
    pending.written().await?.ensure_applied()?;
    pending.document().await
}
```

A bearer credential authenticates the caller. The action signature proves the origin of the edit. Configure both when required. The [remote writer](../crates/ph-remote/src/commands.rs) resolves a slug to its canonical identity and signs against the current scope. For several signed actions in one submission, use `with_models(registry)` with the exact model versions. It computes intermediate states before sending. On a timeout after admission, use the job ID and read the result before submitting anything new.

Use `writer.new_document(&model, creation, parent)` to make a draft, then `writer.create(&draft, parent)` to persist it. A caller can also bring a draft from the TypeScript client. Use `writer.drive(id)` for folders, file placement, move and detach. The [live client example](../crates/ph-remote/examples/online.rs) includes subscriptions, signed batches, undo and redo, a version upgrade and drive edits. A remote client cannot write while disconnected. Use an embedded `Runtime` and a `Peer` for offline work.

## Register a subgraph

Run `ph-rs run switchboard` in the notes project. In [GraphiQL](http://127.0.0.1:4001/graphql), try this query.

```graphql
query Notes { noteStats { count pinned } }
```

The same operation works on `/graphql/notes`. The two counts start at zero in an empty server profile. A local note becomes visible after it has joined the synchronized drive. [The generated app test](../interop/starter.mjs) creates a note through the API and uses the generated `Note` mutations to pin and edit it.

For your own graph, implement `ph_api::Subgraph` and return its route name, schema and resolver. Register it with `ph_switchboard::Builder::graph`. Resolve through `RequestContext` so the active caller determines what can be read or changed. A server-side index alone cannot authorize a result. Restart after changing compiled native code. Dynamically mounted packages use the staged schema replacement path.

On Windows the main thread has 1 MiB of stack, which is too small for a debug build of a server. The other threads have 2 MiB on each system, which a debug build can also exceed. A generated project raises both in `.cargo/config.toml`, the second only for programs that `cargo` starts. The same file builds SQLite without its count of the used memory, so that many reads at the same time do not wait for each other. Code that calls `sqlite3_memory_used` or sets a heap limit of SQLite needs that line removed. Copy [that file](../.cargo/config.toml) into an existing project that starts Switchboard. `cargo install` reads it only with `--path`, so set `LIBSQLITE3_FLAGS` before other installs, as in [the guide](install.md#install).

## Build a complete desktop app

For a smaller application, implement `ph_desktop::Editor`, register a factory with `Desktop::editor` and provide a model through `Desktop::model`. Keep unsaved text in editor state. `ctx.dispatch_input` sends an action through the client command channel. Check for incoming edits while a draft is open. The generated note editor offers a deliberate choice before replacing a concurrent edit.

For a custom window, create a tracker project from the SDK checkout.

```sh
ph-rs init --template tracker ../team-planner
cd ../team-planner
cargo test --all-features
ph-rs run switchboard --starter
```

Run the printed join command in the project directory. Use `ph-rs run desktop` to reopen later. The example uses a native [window and session](../crates/ph-tracker/src/desktop/mod.rs), [board widgets](../crates/ph-tracker/src/desktop/board.rs) and [dialogs](../crates/ph-tracker/src/desktop/dialogs.rs). Test moving a card between columns while offline, closing the app, reopening it, and reconnecting. A second device should see the new stage. The [desktop integration test](../interop/tracker.mjs) repeats this with a TypeScript host.

The [Rust service](../crates/ph-tracker/src/service.rs) registers both a `Projection` processor and the [search graph](../crates/ph-tracker/src/search.graphql). It builds the search index from committed documents. Its resolver first finds documents visible to the caller and uses cached entries only when revisions match. A just-edited document still appears correctly while the index catches up.

For a custom [processor](../crates/ph-processors/src/processor.rs), stage local writes in the supplied commit so the rows and cursor advance together. For external effects, use the delivery's idempotency key. A crash can cause redelivery. Recompute derived data on `correction` and erase it when the event is absent. Bump the processor revision when a change requires a rebuild.

## Ship and test

Run the generated project's portable cases with `cargo test --all-features`. After you install the `wasm32-unknown-unknown` target, `ph-rs model check` checks a release, and `ph-rs build` writes an npm package to `dist/package`. Continue with [publishing and consuming models](packages.md), [hosting and backups](operations.md), and [compatibility qualification](qualification.md).

### Check the models before a release

`ph-rs model check` answers whether the models of a project can be published. It leaves no files in the project except the compiled code in `target`:

1. It compiles the models to WebAssembly and loads them.
2. It runs the cases in `cases/`.
3. It compares the models with each other. Two models of a package cannot have different scalars with the same name, and an upgrade must accept a new document of the version before.
4. It builds the npm package in a temporary folder and verifies it, as `ph-rs build` does.
5. It loads that package in a server with a store in memory, which has no address. The server makes the GraphQL API and creates a document with each version of each model.

The command prints one result for each version of a model, and reports all problems and not only the first one:

```json
{
  "models": [
    {
      "cases": [{ "file": "cases/note.json", "name": "team-notes", "status": "ok", "steps": 4 }],
      "name": "Note",
      "problems": [],
      "status": "ok",
      "type": "team-notes/note",
      "version": 1
    }
  ],
  "package": { "digest": "4a88…", "name": "team-notes", "version": "0.1.0" },
  "problems": [],
  "status": "ok"
}
```

`problems` at the top has what belongs to no model, for example a case file for a model that does not exist, or a file in `src/models` that the index does not name. If the project does not compile or a model does not load, `models` is empty. If something is wrong, `status` is `failed` there and at the model, stderr lists the problems, and the exit code is 1.

### Change the version of the SDK

All `ph-*` crates of a project come from one place. A new project takes them from [the source of `ph-rs`](install.md#what-the-project-depends-on). Two commands change that in every `Cargo.toml` of the project:

```sh
ph-rs use 09d9aec755afb5825afdec0236df35b031b63c87
ph-rs use-local ../powerhouse-rs
```

- **`ph-rs use REVISION`** selects a tag or a commit of the [public Git repository](https://github.com/YasielCabrera/powerhouse-rs). 7 to 40 hexadecimal digits are a commit, and every other name is a tag. `--repository URL` selects a fork.
- **`ph-rs use-local PATH`** selects a checkout on this computer.

The command then lets Cargo load the crates and update `Cargo.lock`. The versions of the other dependencies stay. If that fails or you press Ctrl+C, all files are as before. `--skip-install` only changes the manifests. The command also changes the compiler in `rust-toolchain.toml` to the one of the SDK. It finds the crates by the place of `ph-model`, so another crate can have a name that starts with `ph-`.

Use the `ph-rs` of the same revision, because it builds the browser app with [its own files](install.md#commands-that-need-files-of-the-sdk). Then run the tests of the project, and read the [changelog](../CHANGELOG.md).

### Check each change on GitHub

A new project has `.github/workflows/ci.yml`. It checks the format, runs Clippy and all tests, and builds the models and the web editors for WebAssembly, with the compiler in `rust-toolchain.toml`. Before you push:

1. If `Cargo.toml` has a path for the SDK, select a revision with `ph-rs use REVISION`. A path does not exist on another computer.
2. Run `cargo test --all-features`, which also writes `Cargo.lock`, and commit that file.

`[lints.clippy]` in `Cargo.toml` and `web/Cargo.toml` has the lint settings. `AGENTS.md` tells a coding agent how to check a change and which rules the models have.

### Build an image of the server

The `Dockerfile` of a new project builds its server with the revision of the SDK in `Cargo.toml`, which cannot be a path. Commit or create `Cargo.lock` first.

```sh
docker build -t team-notes .
docker run --init -p 127.0.0.1:4001:4001 -e PH_ALLOW_PUBLIC_OPEN=true -v team-notes:/data team-notes
```

- The volume at `/data` keeps the documents and the signing key of the server. Without it, both are lost with the container.
- `PH_ALLOW_PUBLIC_OPEN` lets everybody who reaches the port read and write. The command above opens the port on this computer only. For other users, configure [authentication](operations.md#choose-the-trust-boundary) instead. The server takes the same variables as the [image of the SDK](deployment.md).
- `GET /health` answers while the server runs. Docker reads it too, and shows the container as healthy.
- `.dockerignore` lets only the listed folders into the image. Add a folder there if the server needs it to build. To run approved TypeScript packages, also enable the line for `ph-packages` in the `Dockerfile`.

A project from an earlier version has none of these files. Create a new project with the same name in another folder, and copy the ones that you want.
