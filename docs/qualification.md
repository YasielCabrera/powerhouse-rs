# Compatibility and verification

**This is a code-first development build.** Its reference is the Powerhouse TypeScript API at `6.3.0-dev.30` and the [source checkout](https://github.com/powerhouse-inc/powerhouse/tree/9d50bea2271f1350df2ad9ae87afeef76e9be629) used for authoring, host and Connect fixtures. A second, [isolated installation](../interop/versions/previous/package.json) exercises mixed peers on `6.3.0-dev.29`. The suite checks behavior on named surfaces. A package with new runtime assumptions needs its own acceptance cases.

Use the [implementation map](implementation.md) to find a component, [the package guide](packages.md) to install code, and [the independent contract kit](../contracts/KIT.md) to evaluate a port. All source and generated work for these tests lives in the Rust repository or in private temporary directories. The reference checkout is a read-only input.

## What is compared?

| Area | Evidence and limits |
| --- | --- |
| Model authoring | [Unmodified declaration fixtures](../crates/ph-model-js/tests/checkout.rs), [reading list upgrade](../interop/reading-list.mjs), [Rust-to-npm package](../interop/npm.mjs) and [portable model cases](../contracts/models). Includes version migration, nested inputs, typed failures, defaults, signals and omissions. The [reducer cases](../interop/reducer-cases.mjs) compare thrown values, results outside JSON and broken state schemas with TypeScript in the Node, QuickJS and browser hosts. A definition by itself supplies no executable behavior. |
| Local Reactor | [Job and view tests](../crates/ph-reactor/tests), [commit interruption and failover](../crates/ph-store-pg/tests/crash.rs), [PGlite journal tests](../crates/ph-store-browser/tests) and [the store in a Durable Object](../crates/ph-store-object/tests/workerd.mjs). Check guarded commits, cold replay, queue recovery, projections, stale owners, independent scopes and concurrent jobs. |
| Peer protocol | [Live pairings](../contracts/live.mjs), [relay](../interop/mesh.mjs), [replaced servers](../interop/replaced.ts) and [mixed releases](../interop/versions/matrix.mjs). Real Rust and TypeScript processes, [on a native server and in a Worker](interop.md#typescript-peers-and-the-hosts-of-a-server), dropped replies, abrupt restarts, late joins, rewind, channel acknowledgements, deletion and signed purge. |
| Authorization | [2,364 policy comparisons](../interop/policy-contract.mjs), [identity](../interop/identity-contract.mjs), [protected drives](../interop/protected.mjs) and [Renown enrollment](../interop/renown-directory.mjs). Covers group evidence, denial, revocation and later backfill. Tests use controlled authorities. |
| Reactor GraphQL | [Live HTTP comparison](../interop/reactor-api.mjs) checks 85 operations or error scenarios and 122 schema declarations. [Model graphs](../interop/model-schema.mjs) compare 232 declarations across Sprint, Board, Intake, Reactor Drive and Reactor Group. These are counts at the pinned reference. [Typed mutations](../interop/graphql-answers.mjs) store the same actions on both servers, with the input defaults of the model, for empty inputs and for the folders of a drive. |
| Clients and streams | [42 client observations](../interop/client-cases.mjs), [draft interchange](../interop/drafts.mjs), [signed online client](../interop/online.mjs), [SSE and WebSocket delivery](../interop/streams.mjs) and [change ordering](../interop/document-changes.mjs). A store-free client requires connectivity. |
| Drives and files | [Platform models](../interop/platform.mjs), [placement ordering](../interop/placement-contract.mjs), [typed file access](../interop/attachments.ts), [offline browser files](../crates/ph-connect/tests/files.mjs) and [backup/restore](../interop/deployment.mjs). Attachment availability is separate from document visibility. |
| Moving from TypeScript | [Server import](../interop/server-import.mjs) and [desktop import](../interop/desktop-import.mjs). The original packages write the PGlite and PostgreSQL stores. Covers drives, groups, undo, upgrades, protected and erased documents, attachments, grants, a stopped import and a second one. |
| Switchboard and extensions | [Server integration tests](../crates/ph-switchboard/tests), [host plugins](../interop/plugins.mjs), [the Portle plugin](../interop/portle.mjs), [registry](../interop/registry.mjs), [package import](../interop/import.mjs) and [GraphiQL](../interop/graphiql.mjs). Local fixtures stand in for commercial gates, provider accounts and public registries. |
| Optional services | [Analytics comparisons](../interop/analytics-contract.mjs), [every action of the Reactor piece, and the AI piece with a local provider](../crates/ph-switchboard/tests/workflow_pieces.rs), [each operation of the TypeScript workflow client](../interop/workflow-client.mjs), [five published Activepieces packages](../crates/ph-workflow/tests/activepieces.rs), [the piece input contract](../interop/piece-props-contract.mjs), [the forms of workflow blocks](../interop/block-forms.mjs), [the workflow and connection documents](../interop/workflow-documents.mjs), [the rules of conditions, dates, schedules, inputs, loops and documents in the history](../interop/workflow-rules.mjs), [MCP](../interop/mcp.mjs), [AI gateway](../crates/ph-switchboard/tests/ai.rs), [privacy](../crates/ph-privacy) and [routing](../crates/ph-router). Verify the specific adapters, provider behavior and operational policy needed by a deployment. |
| Connect | [Original UI](../crates/ph-connect-worker/tests/product/journey.mjs), [worker switching](../crates/ph-connect-worker/tests/connect/journey.mjs), [wallet sessions](../crates/ph-connect-worker/tests/protected.mjs), [offline site](../crates/ph-connect/tests/site.mjs), [recovery of a worker](../crates/ph-connect-worker/tests/recovery.mjs) and [of a packaged site](../crates/ph-connect/tests/recovery.mjs), [the move from a TypeScript site and to the next release](../crates/ph-connect/tests/upgrade.mjs), [5,000 edits of one document](../crates/ph-connect-worker/tests/growth.mjs), [several tabs](../crates/ph-connect-worker/tests/tabs.mjs) and [Rust editors](../crates/ph-connect/tests/rust.mjs). Includes the TypeScript worker control, Rust worker, router and online paths in Chromium, Firefox and WebKit, each with a native server and with a Worker that sleeps in the middle. |
| Native applications | [Tracker](../interop/tracker.mjs), [embedded graphs](../crates/ph-desktop/tests/embedded.rs), [desktop Connect](../interop/window.mjs), [the native command and the downloads of its window](../interop/window-bridge.mjs), [installer checks](../scripts/verify-bundles.mjs), [the Powerhouse shell around Rust services](../scripts/verify-tauri.mjs) and [generated applications](../interop/tracker-starter.mjs). The native tracker, native workspace, OS webview and Powerhouse shell exercise distinct paths. The shell's sign-in runs its real page, helper and Rust service. A Playwright browser stands in for the shell's window and command bridge. |

The [differences from TypeScript](differences.md) are on a page of their own, with their effect and what to do. The next sections have the details for workflows and MCP.

### Workflows that differ

- Rust never repeats the call of a workflow step that may have worked, unless the step, the piece or a person allows it. After a timeout or a lost worker, such a step is `INDETERMINATE`. Its retry and `error` branch do not apply, and a rerun needs a confirmation. TypeScript uses this state only for unconfirmed writes to the reactor or the store of a piece, follows the retry and the `error` branch after any other timeout, and reruns without a confirmation. The `effect` of a step, `settleWorkflowStep` and `repeatIndeterminate` do not exist in TypeScript. See [unknown outcomes](operations.md#settle-a-step-whose-outcome-is-unknown).
- Rust refuses to run workflows with the `OPEN` policy or without an administrator. A local TypeScript server runs them without a sign-in. See [run the first workflow](operations.md#run-the-first-workflow).
- [Workflow documents](operations.md#run-workflow-documents) run in Rust only after a setting turns it on, because a server from before this feature could already store them. Other differences from TypeScript:
  - The [sign-in of a connection document](operations.md#sign-in-with-oauth2) needs the access of the person again when it ends, and a click on a page that names the connection and this person. The page after a failed sign-in shows no text of the provider, and `oauthAttempt` has the reason. The server refreshes only tokens that its own sign-in stored. The secret of an app in the settings goes only to the `tokenHosts` of this app. TypeScript does not check the person again, shows no such page, shows the text, refreshes every token set and sends the secret to the address that the piece and the document give.
  - `checkConnection` does not change a connection that somebody revoked while the check ran. TypeScript writes the result over it. Both ask for `READ` and `WRITE` of the connection.
  - A test of a draft needs `WRITE` for the workflow, because the test changes the document. In TypeScript `READ` is enough. In both, the caller must be able to read each connection of the block, and the test has the access of the caller. If a step reads a value that the last test of another block has only redacted, its test is a failed run in Rust. TypeScript refuses it without a run.
  - This server never downloads a piece. An operator [approves each one](packages.md#use-a-published-workflow-piece), and this difference is permanent. A block runs on the closest installed version with the rules of TypeScript, and `blockResolutions` compares only installed versions. TypeScript downloads the version that the block names.
  - `searchPieces` finds only installed pieces, with the words, the scores and the order of TypeScript, and shows the newest version of each. TypeScript also downloads the public catalog of Activepieces and searches in it. `pieceCatalog` lists every installed version of a piece, with the newest first, and also the core piece. TypeScript lists one version, and leaves the core piece to the editor.
  - A workflow with a piece that cannot run here, for example because it signs in with OAuth2 client credentials, is refused when the server loads it. In TypeScript its steps fail.
  - A draft never starts. TypeScript can start the draft of a workflow without a published version.
  - The publisher needs access to every connection of the workflow, and the server checks it again before each run. TypeScript does so only for connections to the Reactor.
  - A workflow with an unknown piece or a connection that the publisher cannot use does not start. In TypeScript it starts and fails at the step.
  - A run that waits for an approval, a time or an answer goes on with the access of the person who published its own version. TypeScript takes the person who published last.
  - A workflow does not start if the value of a variable does not fit its type, or if a `SECRET` variable has no reference. In TypeScript only the run fails.
  - A request [waits for a document that did not synchronize yet](operations.md#a-workflow-that-is-not-here-yet) as in TypeScript, but never longer than the server may take for an answer.
  - The Reactor piece of a workflow document cannot query an index, change the permissions of a document or pass on an action that it signed itself.
- A workflow of the Rust settings is no document. Only a grant for its own ID gives access, not a drive, an owner or missing protection. In TypeScript the workflow is a document with the usual rules. These parts of the `workflow-runtime` graph also differ (see [who may use a workflow](operations.md#who-may-use-a-workflow)):
  - Each field except `health` and `authEnforcement` needs a signed-in caller, or is `null`. TypeScript serves the catalog of pieces to everyone.
  - `fire`, `rerun`, `testStep`, `testTrigger`, `cancelTriggerTest`, `pollNow`, `webhookEndpoint`, `connections`, `checkConnection` and the options of a piece need `WRITE`. In TypeScript `READ` is enough for most of them.
  - A secret or an OAuth connection of the settings is only for the [workflows on its list](operations.md#share-a-secret-or-a-connection). TypeScript has only connection documents, where the permissions of the document decide.
  - A piece does not get the refresh token of an [OAuth connection of the settings](operations.md#oauth-connections-of-the-settings), and the provider must grant every scope that such a connection asks for. For a connection document both are as in TypeScript.
  - The OAuth fields for the connections of the settings, and options that a piece reads from the Reactor, are only for administrators. TypeScript reads such options with the access of the caller.
  - Administrators see every run, also one with data of a document whose signed policy hides it from them. Everyone else needs the same access to the documents of a run as in TypeScript. A run that did not record its documents is only for administrators. The result of an action hides the data of documents that the caller cannot read.
  - The token in the address of a webhook or a waiting run is replaced in every other field.
- A repeated webhook delivery can start a run again when `retentionDays` has removed the first run, even if `dedupeTtlSeconds` is longer. TypeScript keeps the ID for the full time. See [deliveries](operations.md#deliveries-that-start-a-workflow).
- A core webhook of a parked workflow goes on to accept deliveries in Rust. Each one leaves a `CANCELLED` run. TypeScript removes the webhook when it parks the workflow and then answers 404. Only a delivery that arrives at that moment gets the answer that Rust gives. See [deliveries](operations.md#deliveries-that-start-a-workflow).
- Deliveries to the webhook of a piece wait in Rust while the workflow is parked, and start their runs when it goes on. In TypeScript the sender gets 404. An item of such a trigger, or a document event, that is larger than `inputBytes` leaves a `FAILED` run in Rust. See [deliveries](operations.md#deliveries-that-start-a-workflow).
- One poll of a trigger can find more items for a `SINGLETON` workflow. In Rust they start their runs one after the other. TypeScript starts the first one, and the others leave a `CANCELLED` run. See [polling triggers](operations.md#deliveries-that-start-a-workflow).
- A webhook trigger of a piece registers again at its service when its connection, its version or `pollEverySeconds` changes. TypeScript keeps the old registration, which can belong to the earlier connection.
- A position that no poll can go on from, for example one that an earlier version stored, is repaired at the next poll in Rust. TypeScript needs a restart.
- `runTimeoutSeconds` ends a call at once in Rust if the step is safe to repeat. TypeScript lets each call end. Both let a call with an unknown result end. See [time limits](operations.md#workflow-time-limits).
- A text keeps every digit of a whole number, for example of an ID above 2^53. TypeScript rounds it.
- In an expression, a name can have the letters of every language in Rust, and a space can stand before `?`. TypeScript fails the step for both. A quoted text has the same rules in both. See [the rules](operations.md#conditions-dates-and-loops).
- An `approvers` setting that has a value but gives no address fails the step in Rust. TypeScript then lets everyone decide who may change the workflow. See [approvals](operations.md#decide-who-approves).
- A step whose output is larger than `outputBytes` fails with `OutputLimit` in Rust, and its retry does not apply, because the action did its work. TypeScript gives the output to the next steps and leaves only its history out. See [the limits](operations.md#workflow-limits-and-addresses).
- A run of a workflow has [limits for its step records](operations.md#conditions-dates-and-loops) in Rust. At a limit, its loops fail. TypeScript has no such limit.
- A workflow run that goes on after a pause or a restart gets the real values of its secrets and the documents that its steps read. Rust stores them encrypted until the run ends. TypeScript has only the history then, without these values, and fails the step. See [secrets in workflows](operations.md#secrets-in-workflows).
- A run of a core webhook can be rerun in Rust when its only secrets were credential headers, because the steps got `[redacted]` for them the first time too. TypeScript refuses this rerun.
- An approval, a delay or a wait for a webhook works in the body of a loop in Rust. TypeScript refuses it.
- Rust finds the edges that a run can never take when somebody reads the run, and TypeScript when the run ends. Rust uses the version of the workflow that ran, but the pieces that are installed now. So after a change of these pieces, a finished run can have other warnings than before, or none.
- The expression picker shows at most 2,000 fields of a document type or an action in Rust. The fields at one level share them, so a type that contains itself does not hide the others. When some are missing, `blockOutputTree` and `stepOutputTree` have `truncated: true`. TypeScript has only the limit of the depth, which is the same in both.
- Rust sorts the fields of an object by name. So a text that contains an object, such as the error of a condition or `{{trigger.payload}}` in a sentence, can have the fields in another order than in TypeScript.
- Rust keeps the unfinished runs of a workflow that was removed until somebody with a grant or an administrator cancels them. TypeScript cancels such a run when it resumes. See [workflow changes](operations.md#change-a-workflow-that-has-unfinished-runs).

### MCP tools that differ

[The MCP check](../interop/mcp.mjs) sends the same calls to a TypeScript endpoint and to this port. It compares the names of the tools, their titles, arguments and output schemas, and the error codes. It fails for a new difference and for one of these that is gone:

- Rust has no `getCodegenStatus`. It reports the state of the TypeScript code generator, and Rust has no such generator.
- Rust gives a code when a tool is unknown (`NOT_FOUND`) and when an argument is missing or has a wrong type (`INVALID_ACTION`). TypeScript answers with the text of its MCP library.
- `getDrives` and `getDocuments` stop at 500 rows in both. Rust then adds a `note` that says so, and its output schema has this field.
- `addActions` of Rust has no `codegen` in its output schema, because Rust generates no TypeScript code.

These differences are on purpose too:

- The [tools for workflows](operations.md#mcp-tools-for-workflows) belong to `/mcp` here, and to the assistant of Connect in TypeScript. They have no `switchboard` argument or field, because the client already chose the server. `getConnectors` finds words in any order and does not forgive typos. `checkConnection` counts as a tool that writes. A connection of the settings has a status, but no list of missing values.
- `addDrive` creates a `powerhouse/reactor-drive`, and TypeScript a `powerhouse/document-drive`. `getDrives` of Rust lists both types.
- Rust offers `addRemoteDrive` with the [address rules of peers](operations.md#mcp-tools). A TypeScript server leaves it out unless its host lists the allowed addresses.
- `addDrive` takes only the fields and the values of `sharingType` that its input schema lists. TypeScript ignores other fields and stores every text.
- `addRemoteDrive` refuses a link to a drive that the server already has. TypeScript connects it, and then sends its own operations to that address too.
- The instructions of the server describe the tools that Rust has. So do the descriptions of `addRemoteDrive` and the tools that delete. The other descriptions have the text of TypeScript.
- `/mcp` takes one message in each request. A list of messages, which TypeScript answers, gets status 400. So does an answer of the client, because the server never asks it something.
- A filter follows the JSONPath standard (RFC 9535), so it can have functions, `&&` and `||`, which TypeScript refuses. Three forms have another meaning there. `[?(@.done)]` finds a value that is there, and TypeScript leaves out `false`, `0`, `null` and an empty text. `[?(@.done != true)]` also finds an item without the field. `$.items.length` finds a field with this name, and in TypeScript the number of items. Rust stops a filter after [a number of steps](operations.md#request-limits). The pattern in `match` and `search` must be a text in the filter.
- The [tools that write](operations.md#mcp-tools) are off by default on a network address, and a refusal has a hint.

### Platforms and limits of the tests

- Node is required for Node-based packages, the optional Hypercore bridge and the reference tools. A React editor or browser app needs a web engine. Code relying on undocumented host objects, custom native modules or another runtime's build hooks needs an adapter. Use [approved exports](packages.md#mount-a-package-with-several-roles), lock dependencies and test the actual package. The Node host executes trusted code.
- The main rehearsal platform is macOS on Apple Silicon. Every pull request also builds the workspace on Linux x64 and Windows x64, and every change of `main` on macOS arm64. It runs the `core` profile on Linux x64 and the Rust tests on Windows x64. The [installers workflow](#installers) installs and uses the apps on Windows x64, Linux x64 and an Intel Mac each night. Debian 12 arm64 under X11 was exercised for the native workspace, React editor and staged Debian installs. Public signing, notarization, live cloud credentials, operating-system auto-update and long-duration production load remain separate release checks. WebKit in Playwright and the macOS OS webview are distinct targets.
- All shipped examples use development data. The security cases exercise expected authorization decisions. They do not constitute an independent security assessment, compliance certification or proof of erasure from downstream backups.

## Reproduce the checks

Use a clean SDK checkout, Node 24 with npm, rustup and the [desktop prerequisites](desktop.md#platform-requirements). `rust-toolchain.toml` selects the compiler and the Wasm target. Run commands from the SDK root. The full Cargo build includes native UI dependencies even if the display tests are not selected.

```sh
npm ci --ignore-scripts
npm run check
npm test
npm run test:contracts
```

`npm run check` runs TypeScript checking, formatting checks and workspace Clippy with all features and targets. It also runs Clippy on the crates that exist only for WebAssembly, because a change in a shared crate can break only that build. `npm test` builds the binaries, examples and Wasm guests, runs Rust tests and JavaScript host tests, exercises the original proof and runs portable model and history checks. `npm run test:contracts` includes the live client/server matrix and independently audits the reports. The [test runner](../scripts/verify.mjs) records exit status and elapsed time for every selected step in `target/verification/verify-*.json`. For a step that runs only ignored tests, the output and this file name each test that ran, and the step fails if there was none. Require `complete: true` and every selected status to be `PASS`. A partial run cannot qualify an omitted profile.

| Profile | Extra setup |
| --- | --- |
| `build` | Compile the workspace, model guests, Rust web editor, QuickJS bundle and definitions. |
| `core` | Includes model hosts, store contracts, local Reactor, portable cases and intentional failure controls. |
| `rust`, `hosts` | The two halves of `core`: the Rust workspace tests with a check that the portable crates compile for WebAssembly (not on Windows), and everything else. They let two machines share the work. `servers`, `desktop-crates`, `apps` and `crates` are the parts of `rust`: `ph-cli` with `ph-switchboard` (each is also a part of its own), the desktop crates that use the library of `ph-switchboard`, the crates for packages and workflows, and all others. One machine with `servers` and `desktop-crates` compiles this large library only once, and takes about as long as one with the other two. `hosts` also runs the workflow tests that a plain `cargo test` ignores, because they need the npm packages and the `ph-rs` program, and the [list of the behavior of a Switchboard](worker.md#test-it) with a native server. |
| `interop` | Launches loopback peers with isolated stores. Builds the [Worker](worker.md) with the example models too, so it needs the tools of the `worker` profile. Standalone npm imports use the cache populated by `npm ci`. |
| `peers`, `programs` | The parts of `interop`. `peers` compares operations, signatures, permissions and answers with TypeScript, and needs no Worker. `programs` has everything else: packages, sign-in, imports, deployments and the peers of a Worker. |
| `source` | Set `PH_TS_SOURCE` to a prepared TypeScript checkout. Include installed dependencies, `packages/host-core/dist` and the built `clis/ph-run/dist` runners. |
| `postgres` | Put PostgreSQL server tools including `initdb`, `pg_ctl` and `pg_basebackup` on `PATH`. The tests create temporary clusters, on Unix with a socket and on Windows on a free port of `127.0.0.1` with a random password. Run as an unprivileged user. PostgreSQL 18 was used in the rehearsal. The profile also runs the [list of the behavior of a Switchboard](worker.md#test-it) with [several servers](#several-servers). |
| `stores`, `databases`, `fleet` | The parts of `postgres`: the store with its failover, several servers and the databases of packages, and the import of a TypeScript server with the list for several servers. The first two alone build only their tests and one model. |
| `instances` | The part of `databases` with several servers that share a store. |
| `versions` | npm obtains a second dependency set under `target/peers/previous`. The workspace installation remains unchanged. |
| `worker` | The matching wasm-bindgen CLI with its test runner, and a `clang` that can [write WebAssembly](worker.md#start-it). The store and a runtime on it run inside a Durable Object of `workerd`, the open source runtime of Cloudflare Workers, which `npm ci` installs. The outgoing requests of a Worker keep the same rules there as in Node. The routes of `ph-api` run as WebAssembly in Node. The [Worker](worker.md) with a complete Switchboard is built, and its tests run edits, the models of packages, crashes, files and two objects at once. The same [list of tests](worker.md#test-it) as for a native server runs against it. The last test installs `wrangler` from the npm registry in a temporary folder, for the commands of `ph-rs cloud`. The profile needs no account, and nothing else in it needs the network. This profile alone builds only `ph-switchboard` and `ph-rs` of the workspace. |
| `bundle`, `adapters`, `cell` | The parts of `worker`: the program for the platform with its size limit, what connects it to the platform (the store, requests to other servers and routes), and the tests, which use a program with the example models. |
| `cell-alone`, `cell-native` | The parts of `cell`, with about the same time. The second one has the tests that need the native programs, such as the move of a server, and some others. |
| `browser` | Include the prerequisites of the `source` and `worker` profiles, generated Connect routes and styles, original offline resources, the matching wasm-bindgen CLI with its test runner, and Playwright browser engines. |
| `desktop` | A graphical login session or an X11 display with a window manager. Combining with `browser` adds the real Connect window. `node interop/window.mjs --build` runs that check alone, with the prerequisites of `source` and the matching wasm-bindgen CLI. Build `ph-cli`, `ph-desktop` and `ph-window` before. |
| `projects` | Cargo, Git and enough build space for independent temporary workspaces. It runs the commands of the workflow that a generated project has. Combining with `desktop` opens generated native apps as well. |

Use `npm run verify -- core interop projects` for a subset. Add `--keep-going` for a complete failure inventory. Use `--no-build` only with matching existing artifacts. After the builds, independent steps run side by side and write to `target/verification/steps`. Steps that open native windows run alone at the end. The default uses one lane per three cores, up to five. Set `--jobs 1` for one step at a time, for example to rule out load as the cause of a timeout. For the full run prepare external inputs once.

```sh
export PH_TS_SOURCE=/absolute/path/to/prepared/powerhouse-cf
export PLAYWRIGHT_BROWSERS_PATH="$PWD/target/browsers"
cargo install --locked wasm-bindgen-cli --version 0.2.130
node node_modules/playwright-core/cli.js install chromium firefox webkit
npm run verify -- all --keep-going
```

`WASM_BINDGEN` can point to a matching binary. `CHROME_PATH` selects an installed Chromium executable, and `FIREFOX_PATH` a released Firefox. `PH_BROWSER=firefox` selects one engine in the browser-only profile. The full run selects all three. Check [the pinned CLI lookup](../crates/ph-connect-worker/js/bindgen.mjs) after a dependency update.

### Several servers

[Several servers with one store](operations.md#several-servers-with-one-store) can fail in ways that one server cannot: with permissions, packages or events of another moment, and with a connection to the database that a pooler shares. So the [list of the behavior of a Switchboard](worker.md#test-it) also runs with three servers for requests and one for the background work. They share a temporary PostgreSQL and a bucket in memory, and the address in front of them chooses a server by chance for each request.

```sh
cargo build --locked -p ph-switchboard -p ph-cli -p ph-extensions
node interop/switchboards.mjs --kind fleet
node interop/switchboards.mjs --kind fleet --pooler pgbouncer
node interop/switchboards.mjs --kind fleet --image powerhouse-switchboard
node interop/fleet-random.mjs --runs 20
node interop/fleet-random.mjs --seed 7 --work 600 --pooler stand-in
```

- **They need** `initdb` and `postgres`, and `pgbouncer` on `PATH` for the pooler. `--pooler stand-in` needs no program. It shares connections as PgBouncer does in transaction mode, and takes everything of a session away after each transaction.
- **`--image`** runs the containers of a new project of [`ph-rs cloud init --platform vercel`](deployment.md#deploy-to-vercel-cloud-run-or-flyio), with this [image](deployment.md#use-the-image) and Docker on Linux. The settings, the image and the commands are the ones of the project, and only `/tmp` can be written. The address in front of them, the database and the bucket are the ones of the test, so it shows nothing about Vercel itself. No test here has an account of a platform.
- **The random test** edits, grants, revokes, installs a package and subscribes, while it kills or stops one server after the other. A model says what the answers allow. At the end, each server must show the same operations, documents, permissions and packages as the model, and each subscription must have had an event for each edit, or one for edits of the same moment. An edit without an answer can be there once or not at all.
- **It prints its seed.** The same seed gives similar work, but the order of the answers and the moment of a kill depend on the computer. So a failure can need some runs with its seed.

The profile `postgres` has the list without a pooler. The nightly workflow also runs the list and the random test with PgBouncer, and the list with the containers. A maintainer can start only these with `gh workflow run nightly.yml --ref <branch> -f only=fleet`.

### Growth with the size of a server

These costs must stay about the same when a server gets larger. Tests in the suite count the records that each path reads and writes. This benchmark measures the time in a release build, on SQLite and over the calls that a client uses:

```sh
cargo run --release -p ph-switchboard --example scale
cargo run --release -p ph-switchboard --example scale -- children 5000
```

Without arguments, every case runs with the sizes of this table. The times are from one Apple Silicon Mac, except those of `parallel`, `analytics`, `processors` and `live`, which are from a Linux x64 machine, and those of `children`, `import`, `names` and `pages`, which are from a Windows x64 machine. Compare the two sizes, not the times with those of another machine.

| Case | Smaller | Larger |
| --- | --- | --- |
| `children`: create a document in a `powerhouse/reactor-drive` | 43 ms, the first 100 | 58 ms, the last 100 of 5,000 |
| `children`: create a document in a `powerhouse/document-drive` | 49 ms, the first 100 | 65 ms, the last 100 of 5,000 |
| `import`: one file of an imported `powerhouse/reactor-drive` | 0.9 ms, 500 files | 1.4 ms, 5,000 files |
| `import`: one file of an imported `powerhouse/document-drive` | 1.7 ms, 500 files | 2.6 ms, 5,000 files |
| `import`: one file in the first sync of a `powerhouse/reactor-drive` | 1.7 ms, 500 files | 1.7 ms, 5,000 files |
| `import`: one file in the first sync of a `powerhouse/document-drive` | 2.1 ms, 500 files | 3.4 ms, 5,000 files |
| `parallel`: create a document in a `powerhouse/reactor-drive`, eight at once | 31 ms, the first 100 | 37 ms, the last 100 of 10,000 |
| `list`: 50 children of one drive | 2.8 ms, 1,000 documents on the server | 3.3 ms, 10,000 documents |
| `pages`: one node of a drive | 1.6 ms, 500 files | 1.5 ms, 2,000 files |
| `pages`: 50 nodes of a drive | 11 ms, 500 files | 10 ms, 2,000 files |
| `names`: 50 files of a drive where every file has another name | 8.6 ms, 100 files | 9.7 ms, 500 files |
| `names`: 50 files of a drive where all files have the same name | 7.1 ms, 100 files | 12 ms, 500 files |
| `pages`: all nodes, 100 in a page | 0.09 s, 500 files | 0.38 s, 2,000 files |
| `pages`: 10 documents of a type | 4.5 ms, 500 files | 5.6 ms, 2,000 files |
| `pages`: 10 relationships with their documents | 7.1 ms, 500 files | 8.9 ms, 2,000 files |
| `operations`: a page of 100 | 1.5 ms, history of 1,000 | 2.0 ms, history of 20,000 |
| `processors`: one edit, for all processors | 2.2 ms, 20 drives with a processor each | 5.0 ms, 200 drives with a processor each |
| `live`: the processor of a `reactor-drive`, behind the last write | 13 ms, 100 new documents | 0.3 ms, 1,000 new documents |
| `live`: the same for a `document-drive` | 80 ms, 100 new documents | 0.7 s, 1,000 new documents |
| `poll`: nothing new | 9.8 ms, 100 documents in the drive | 8.2 ms, 1,000 documents |
| `accounts`: list 200 documents with 2,000 accounts | 8.8 ms, anonymous | 9.2 ms, signed in |
| `analytics`: add one row to a source | 0.7 ms, 100 rows in the source | 0.4 ms, 100,000 rows |
| `analytics`: a query for the last day | 0.8 ms, 100 rows | 47 ms, 100,000 rows in 4,167 days |

In `live`, a processor without a filter reads the state after each operation while 1,000 documents are created in one drive, 20 in each job. The state of a `document-drive` has an entry for each file, so it grows, and that of a `reactor-drive` does not. Before the states were kept in memory, the same processor was 18 s behind in the `reactor-drive`.

The query for one day also needs the balance of everything before that day. It reads one sum for each earlier day and set of paths, 12,500 here, and not the 100,000 rows.

A creation writes 18 KB in a `powerhouse/reactor-drive` and 21 KB in a `powerhouse/document-drive`, for the first file and for the 5,000th. `parallel` also runs for a `powerhouse/document-drive`, which needs about as long. One part of the time still grows in a `powerhouse/document-drive`: its hash covers the complete state, as in TypeScript, so each edit hashes the list of all files once. The list of 5,000 files has about 0.7 MB. The time of the hash is in the 10 ms between the two types of drive at 5,000 files.

### Long histories in a browser

One document in one browser profile got edits of 2 MB until the browser refused a write or the time was over. The profile was closed and opened again after every 60 edits. The browsers are the ones that the [browser tests](#reproduce-the-checks) use, on one Apple Silicon Mac.

| Browser | Small edits | Edits of 2 MB, first | Edits of 2 MB, last | Opening at 1.1 GiB | Result |
| --- | --- | --- | --- | --- | --- |
| Chrome 159 | 38 to 57 ms each | 0.44 s each | 0.48 to 0.90 s each | 4 to 5 s | 360 edits, 1.6 GiB. Then the test profile had no more space (`QuotaExceededError`). |
| Firefox 162 | 65 to 110 ms each | 0.72 s each | 0.90 s each | 9 to 14 s | 420 edits, 1.8 GiB, no failure |
| WebKit 27.2 | 128 to 161 ms each | 0.51 s each | 0.59 s each | 6 to 10 s | 600 edits, 2.6 GiB, no failure |

Before the files had parts, Chrome accepted no more edits when the history reached about 120 MiB, and an edit took longer as the file grew: from 124 ms at 26 MiB to 239 ms at 70 MiB. 4,000 small edits open in 0.7 to 1.3 seconds. [The test](../crates/ph-connect-worker/tests/history.mjs) covers the change of an existing profile and a page that closes in the middle of it, for both formats of the earlier releases.

A profile with many small edits of one document, in Chrome 159 on a Windows computer with 8 threads and 16 GB of memory:

| Small edits | Text of the history | Memory of the Reactor | Memory of the database | Opening |
| --- | --- | --- | --- | --- |
| 100,000 | 107 MiB | 151 MiB | 357 MiB | 8 to 11 s |
| 300,000 | 323 MiB | 441 MiB | 639 MiB | 25 to 32 s |

The Reactor needed 537 MiB for 100,000 edits when it read the complete text before it decoded the first edit. An empty profile had 2 MiB in the Reactor and about 206 MiB in the database, most of it for PGlite itself. PGlite had a buffer of 128 MB at that time. Now it has 16 MB, because the worker has the files in its memory anyway. In Node, the memory of an empty database went from 174 MiB to 50 MiB with it. The table was not measured again. To repeat this, run the test with `--small`.

One small edit writes 175 to 221 KB on average and 459 KB at once, with the largest table at 1, 4, 8, 15 and 32 MiB. With parts of 1 MiB it was up to 2.6 MiB on average, and with parts of 128 KiB 323 to 368 KB. Most of this is the write-ahead log. A file below 256 KiB is written whole at each change. A profile with 10,000 documents opens in 3.4 seconds with the parts of an earlier release, and in 3.4 to 3.6 seconds with small ones. An edit in it takes 4 to 8 ms and not 10 to 15 ms. PostgreSQL uses the space of replaced records again only in part, so that table grows with the edits until its next cleanup. The time of an edit does not grow with the table either. [This test](../crates/ph-connect-worker/tests/growth.mjs) counts the bytes.

A worker with 500 documents that wait for a missing model is ready after 0.33 seconds, and after 0.26 seconds without them. When their model is there, it applies them in 8 seconds beside the work of the pages. A read of the page then takes 10 to 25 ms, in rare cases 125 ms.

408 MiB of attached files add 1 MiB to the memory of the database and nothing to that of the Reactor. The profile opens in 1.5 to 1.7 seconds with and without them. [The test of the files](../crates/ph-connect-worker/tests/stored-files.mjs) also covers a full browser, a page that closes between the two writes, and the files of an earlier release.

### An edit in a browser

The time until an edit is confirmed and the page shows it, in Chrome 159 on the same Windows computer. The page of Connect uses the TypeScript worker or the Rust worker, without a server.

| Documents in the profile | TypeScript worker, half and 90 % of the edits | Rust worker, half and 90 % of the edits |
| --- | --- | --- |
| 20 | 46 and 57 ms | 27 and 34 ms |
| 1,000 | 53 and 72 ms | 24 and 33 ms |

The Rust worker needed 92 and 103 ms with 20 documents when each write listed all files of the database in the browser first. It now lists them when it opens the profile, and again only after a write that failed. An edit needs two writes: one keeps its job, and one keeps its result. To repeat this, run [the measurement](../crates/ph-connect-worker/tests/connect/edits.mjs) with `owner` or `reference` and the number of documents, after the build of the browser profile.

### Load test

```sh
npm run load                       # SQLite, two minutes with the build of the server
npm run load -- --profile soak     # 20 clients, 15 minutes, with tokens of one minute
npm run load -- --profile long     # 10,000 documents, 200 drives, 100 clients, 45 minutes
npm run load -- --profile day      # the same for 24 hours, with less memory
npm run load -- --store postgres   # needs initdb and pg_ctl on PATH
npm run load -- --help             # sizes, rates and limits
```

[The script](../scripts/load.mjs) starts the release build of `ph-switchboard` with document permissions, fills it, and then runs clients with their own accounts and connections. They edit, read, list, create, upload, start workflow runs and follow a subscription. Some of them also have a replica with a SQLite store of its own, and edit there. The rates are fixed, so the test shows the answer times at this load and not the most that a server can do.

**The clients renew their tokens.** A token lasts 3,600 seconds, or `--token-seconds`. Most subscribers subscribe with a new token before the old one ends and [read the state after that](applications.md#follow-changes-without-a-gap). One of ten lets its token end, so that the server ends the subscription. With `--slow 1`, one more subscriber takes its events at half their rate until the server ends it with `SUBSCRIPTION_LAGGED`. A subscriber that slow can also lose its connection, which counts as `connection lost`. With `--restart-at 90`, the server starts again after 90 minutes. Then all subscribers need the state at once, and they share one read of it, because a read of 10,000 documents for each of 100 clients would keep the server busy for more than a minute. The result counts these announced ends in `ends` by their code, apart from the errors.

The run fails when one of these is true:

- A request has an error, or a subscription ends without a reason. The run prints the first error of each kind with its code at once, and then stops, because it cannot pass any more. `--keep-going` lets it continue and count all of them.
- An accepted edit is missing on the server, also after a restart.
- A replica differs from the server, or a subscriber did not hear of the last edit of a document.
- The server logs an error.
- The memory still grows in the second half of the run. For the server, the test looks at the memory [in use](operations.md#what-holds-memory), which may add about 6 MB in the soak, or 350 bytes for each edit. Its process may add about 40 MB, because the allocator keeps free blocks.
- After the load and a rest of one minute, or five minutes for the profiles `long` and `day`, the server or the clients keep more than twice the memory that they have in use, plus 24 MB for the program itself, 2 MB for each connection to SQLite that is still open, and a tenth of the most memory that they had. That last part is for small blocks in use that lie between free ones after a busy moment. Only Linux judges this, and only the server that the script built.
- The process of the server or the clients have more memory than `--max-memory-mb` or `--max-client-memory-mb`.
- No token was renewed, no subscriber fell behind or the server did not start again, although the options ask for it.

It also stops at `--max-store-gb` or `--min-free-gb`, and with Ctrl+C. The result is `target/load/result.json`, and `result.samples.jsonl` has a line for each minute of a long run. [Tested load](operations.md#tested-load) has the published numbers, and [results.json](../scripts/load/results.json) their data.

**Which profile for which question.** The short one finds a broken request. The soak has 40 edits per second, as many in 15 minutes as the day profile has in one hour, and finds a leak that follows the edits or the sessions. Only a day finds one that follows the time. The day profile stops when the server or the clients need more than 750 MB each, so a computer needs 1.5 GB of free memory for it and 20 GB on the disk.

A disk can take 30 times longer for a commit in one minute than in the next. Compare `diskFlushMs` before you compare the times of two versions, and repeat each run.

The test is not part of the checks of a pull request. The nightly workflow runs the short profile and the soak.

### Hosted checks

The [CI workflow](../.github/workflows/ci.yml) runs `npm run check`, `npm run docs`, the [license and source check of the dependencies](../CONTRIBUTING.md#check-the-dependencies), the `rust` and `hosts` profiles and the platform builds for each pull request. It adds `peers`, or `stores`, `databases` or `instances`, for a pull request that [changes what they cover](../CONTRIBUTING.md#checks-on-a-pull-request). The [nightly workflow](../.github/workflows/nightly.yml) runs `interop`, `source`, `postgres`, `versions`, `browser`, `projects`, `desktop`, `worker` with 200 kills, the tests of [several servers](#several-servers) and the [load test](#load-test) on Linux x64, and `core` on macOS arm64. Another job there does [the steps of a person in released Safari](#checks-with-released-browsers). A job on Linux x64 with a virtual display uses [Connect in a desktop window](../interop/window.mjs). A maintainer can start only this one with `gh workflow run nightly.yml --ref <branch> -f only=window`. A job on Linux arm64 fails when the native app [needs more memory or a larger program](desktop.md#what-the-native-app-needs) than its limits. After `projects` it builds and starts the [image of a generated project](../scripts/project-image.mjs). Another job checks the dependencies for known advisories. A job without a checkout of the SDK follows the [install guide](install.md) in a new container: [the script](../scripts/install.mjs) installs the programs from Git, creates a project and runs its tests. It also builds the [container image](deployment.md) and the [image of the companion](operations.md#run-code-that-needs-node-beside-a-worker) for amd64 and arm64 and runs [its check](../scripts/container.mjs) and [two servers behind the TypeScript balancer](../interop/balancer.mjs). A [separate workflow](../.github/workflows/container.yml) does the same for amd64 on a pull request that changes one of the images. The nightly workflow builds the reference at the commit in [catalog.json](../contracts/catalog.json) and keeps `target/verification` from each job as an artifact. Combinations of profiles, such as `projects desktop`, add steps that the nightly jobs do not run. The [contribution guide](../CONTRIBUTING.md#checks-on-a-pull-request) lists the local command for each check.

### Installers

The [installers workflow](../.github/workflows/installers.yml) builds real installers and runs [verify-bundles.mjs](../scripts/verify-bundles.mjs) and [verify-tauri.mjs](../scripts/verify-tauri.mjs) with them on new runners each night. A maintainer can also start it with `gh workflow run installers.yml --ref <branch>`. For each installer a script does the following:

1. It builds the installer and installs it without questions.
2. It starts the installed app with no Node on `PATH`, and creates a document. The operations have a signature.
3. It restarts the app. The document has the same state, history and signing key.
4. It removes the app with its own uninstaller. An AppImage and a Mac app have none, so the script deletes them. The program, its shortcuts and its [file associations](desktop.md#open-documents-from-the-file-manager) are gone. The documents of the user are still there.

[verify-window-apps.mjs](../scripts/verify-window-apps.mjs) installs two apps of `ph-rs run HOST build` without `--tauri` at the same time, for `nsis`, `wix`, `deb` and `appimage`. It uses both, removes one and uses the other one again. For `nsis` it also makes the app look like one of an earlier version with the program `ph-window` and installs over it. While that program runs, the installer must stop with an exit code that is not 0 and change nothing. After the update the earlier program is gone, the file associations and the shortcuts start the new one, and the documents are there.

The apps are debug builds without a certificate. A run of the scripts on your own computer installs apps, also for all users, so they need `--install`. Use a disposable computer:

```sh
node scripts/verify-bundles.mjs --install --format nsis
node scripts/verify-tauri.mjs --install --format nsis
node scripts/verify-window-apps.mjs --install --format nsis
```

The last two need [`PH_CONNECT_SHELL`](connect.md) and `PH_TS_SOURCE`.

On 2026-12-23 [the first two scripts passed](https://github.com/YasielCabrera/powerhouse-rs/actions/runs/51486674490), each as an app without the Powerhouse shell and as one with `--tauri`:

| System | Installers | Version of the runner |
| --- | --- | --- |
| Windows Server 2025 x64 | `nsis`, `wix` | `windows-2025-vs2026` 20261213.340.1 |
| Ubuntu 26.04.1 x64, X11 with Xvfb | `deb`, `appimage` | `ubuntu-26.04` 20261214.36.1 |
| macOS 26.7.3 on Intel | `app` | `macos-26` 20261215.0952.1 |

The tools were cargo-packager 0.11.8, `@tauri-apps/cli` 2.13.1 and version 0.1.2 of the shell. Windows had the OpenGL of Mesa 26.3.2, because the runner has no graphics card. The Intel Mac also ran the update check.

On 2026-12-24 [the script for two apps passed](https://github.com/YasielCabrera/powerhouse-rs/actions/runs/51585300768) with `nsis` and `wix` on Windows Server 2025 x64, and with `deb` and `appimage` on Ubuntu 26.04 x64.

These parts were not run:

- Clicks in the own window of an app from `--tauri`. The installed app starts with its service, and a test browser uses its pages.
- An update that an installed app gets by itself on Windows or Linux. The script checks the signature of the archive and the feed there.
- Linux with Wayland, a `pacman` package, and a `dmg`.
- Installed apps on ARM with Windows or Linux.
- An installer with a certificate from Apple or for Windows, and the warnings that a person sees without one.
- Windows 10 or 11 on the computer of a person. There, another program can protect folders or the registry.

### Release build

```sh
node scripts/release-build.mjs                  # the server, ph-rs and the native app
node scripts/release-build.mjs ph-switchboard   # only the server
```

The script builds the programs with the profile `dist` in [Cargo.toml](../Cargo.toml), one after the other. This profile is `release` with fat link-time optimization and one code generation unit for each crate, so the compiler finds more code that it can share or remove. The server on Linux x64 has 40.9 MB with it, and 64.2 MB with `release`. The last step of its build needs 3.8 GB of memory and most of the 6 minutes, so all tests, the load test and the container image use `release`.

The script prints the size of each program and the most memory that the computer used during its build. It fails when the server on Linux x64 has more than 45 MB. The [release workflow](../.github/workflows/release.yml) runs it on Linux, macOS and Windows each Monday, and a maintainer can start it with `gh workflow run release.yml --ref <branch>`. It only builds. It publishes nothing and keeps no file.

### Release rehearsals

Run these separately from the workspace suite. The installer checks build dedicated Cargo profiles. Install cargo-packager first. The S3 check requires `uv` and uses [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html) on loopback. It verifies actual multipart transfers, direct staged upload, canonical object keys, download and backup restoration in separate buckets. It never contacts AWS.

```sh
cargo install cargo-packager --version 0.11.8 --locked
npm run test:bundles
npm run test:s3
npm run test:window:bundle
npm run test:tauri
```

The last two need `PH_TS_SOURCE`, and these commands are for macOS. [Installers](#installers) has the ones for Windows and Linux. The window check opens a real window for a few seconds and installs nothing. It uses an app bundle and the TypeScript desktop export fixture. It compiles the browser worker for the bundle, and it runs the `ph-rs` in `target/debug`, which `npm run test:bundles` builds. It starts the installed binary without access to Node on the shell path, reopens a document and verifies changed settings fail startup. The Tauri check uses the compiled browser assets of a full build from the same sources. It builds [four installers](desktop.md#keep-the-powerhouse-shell), signs an update with a disposable key and serves it from an HTTPS feed on loopback. On 2026-12-23 the update check passed on macOS arm64 with debug and with release builds: version 0.1.2 of the shell, an interrupted download, and a document from before the update. No update from a hosted feed was tested, and none on Windows. [The checklist](desktop.md#release-an-update) has the steps. Use a new output directory for each manual package. Preserve `release.json` alongside the installation.

For repeatable local measurements, the [write/replay example](../crates/ph-switchboard/examples/measure.rs) checks the state and hash after reopening SQLite and catching up a second GraphQL peer. The [burst example](../crates/ph-reactor/examples/burst.rs) checks queued writes to one document and a set of independent documents, including reducer calls and replay.

```sh
cargo run --release --locked -p ph-switchboard --example measure -- --edits 512
cargo run --release --locked -p ph-switchboard --example measure -- --edits 512 --growing
cargo run --release --locked -p ph-reactor --example burst -- 64
cargo run --release --locked -p ph-sync --example collection -- 512
cargo run --release --locked -p ph-sync --example collection -- 128 62
cargo run --release --locked -p ph-sync --example outage -- 24 16 7
```

The [collection example](../crates/ph-sync/examples/collection.rs) replicates a drive from SQLite into an independent memory peer. It checks initial delivery, an idle round and an incremental edit. The first argument adds documents outside the drive for a second measurement. The optional second argument adds siblings inside the drive to both measurements. Each result counts server-side pool acquisitions, including durable channel updates. The count differs from the number of SQL statements.

The [outage example](../crates/ph-sync/examples/outage.rs) lets many peers edit one document offline and then reconnects them all to one SQLite host. The arguments are peers, edits per peer and how often a reply is lost after the host handled the request. It fails if an edit is missing, repeated or in a different order on any peer. On an Apple Silicon Mac, with every peer sharing the same processor:

| Peers × edits | Reply lost every | Reconnect round | Rows received in it |
| --- | --- | --- | --- |
| 12 × 16 | never | 1.5 s | 1,280 |
| 24 × 8 | never | 2.5 s | 2,448 |
| 24 × 16 | 7 requests | 5.0 s | 2,944 |
| 48 × 8 | never | 9.9 s | 9,584 |
| 48 × 16 | 7 requests | 30 s | 7,632 |

A late edit sorts before edits the host already holds, so the host appends that whole tail to its log again. The server sends each peer only the late edit, because peers order operations themselves. The host still does the reordering work, so the cost of one push grows with the edits made since the late one.

A follower that is far behind does not wait until it has caught up: it sends its own edits between two received pages. In a debug build with stores in memory, the server had 5,000 newer operations in 5 documents, and the follower had 200 edits of its own in each. The server got the first of them after 0.9 seconds and the last after 8.2 seconds, and both had the same state after 14 seconds.

Compare the same machine, build profile, persistence settings, payload distribution and peer count. Set operational limits against the target workload. The examples are small regression checks and do not predict production throughput.

### Measure a backup

[This script](../scripts/measure-backup.mjs) fills a SQLite store with signed operations, creates a backup and restores it. It prints the time and the most memory of both commands. It works only on Linux. With 500,000 operations it needs about five minutes and 3 GB of free space in the temporary folder:

```sh
node scripts/measure-backup.mjs 500000
```

[A test](../crates/ph-store-sqlite/tests/memory.rs) moves two small stores in the same way, one of them eight times as large, and checks that both need about the same memory.

### Checks with real services

The suites above use local stand-ins for hosted services. The scripts in [interop/live](../interop/live) check the same functions with a real service. Run them by hand from the repository root, after `npm ci --ignore-scripts` and `cargo build -p ph-cli -p ph-switchboard`. Each script reads its access from the environment. Without it, the script names the missing variables and ends without a failure. It hides the secrets in its output, removes what it created and prints a row for this table. Two approvals stay until you remove them in your account: the app key at Renown and the client at the OAuth provider.

| Service and script | Date | Version | Result |
| --- | --- | --- | --- |
| [OpenTelemetry Collector](../interop/live/otel.mjs) | 2026-12-23 | Official image 0.167.0, on loopback | Passed: metrics and traces |
| [Public npm registry](../interop/live/registry.mjs) | 2026-12-23 | Four packages, see below | Passed: the download with its integrity, `registry info`, and a clear answer for each package. **No public package with code-first models was found**, so no installation up to a running server was checked here. |
| [S3](../interop/live/s3.mjs) | Never | | **Not run with a hosted service.** Passed on 2026-12-23 with MinIO in a local container: 100 MB up and down, changed files, expired links |
| [Renown](../interop/live/renown.mjs) | Never | | **Not run with the real service or wallet.** Passed on 2026-12-23 with a local stand-in: sign-in and a protected document |
| [OAuth provider](../interop/live/oauth.mjs) | Never | | **Not run with a real provider.** Passed on 2026-12-23 with a local stand-in: sign-in, and a refresh after the token ended |
| [AI provider, OpenRouter](../interop/live/ai.mjs) | Never | | **Not run with the real service.** Passed on 2026-12-23 with a local stand-in: wrong and correct key, model, answer and stream |

All ran with `ph-rs` 0.1.0 on macOS arm64. `@powerhousedao/renown-package` 1.14.0, `@powerhousedao/todo-demo` 2.0.4, `@powerhousedao/project-management` 1.0.6 and `@powerhousedao/vetra` 6.3.0-dev.30 have only models of the earlier format. `ph-rs install` refuses them and lists these models. It reaches that check in spite of an import of the own name, an import that is not declared, and peer dependencies that conflict. [Small packages of the same shapes](../crates/ph-cli/tests/package_shapes.rs) with code-first models install in the normal tests.

| Script | Variables |
| --- | --- |
| `s3.mjs` | `PH_LIVE_S3_BUCKET`, `PH_LIVE_S3_REGION`, `PH_LIVE_S3_ACCESS_KEY_ID`, `PH_LIVE_S3_SECRET_ACCESS_KEY`. For a service other than AWS also `PH_LIVE_S3_ENDPOINT` and `PH_LIVE_S3_PATH_STYLE=true`. Use a test bucket. The script works below a random prefix. |
| `renown.mjs` | `PH_LIVE_RENOWN_URL`. You approve the sign-in with a wallet in your browser. |
| `oauth.mjs` | `PH_LIVE_OAUTH_AUTH_URL`, `PH_LIVE_OAUTH_TOKEN_URL`, `PH_LIVE_OAUTH_CLIENT_ID`, `PH_LIVE_OAUTH_CLIENT_SECRET`, `PH_LIVE_OAUTH_SCOPES`. Ask for a token that ends and can be refreshed. The script waits for the end, which takes an hour with many providers. Register `http://127.0.0.1:8765/api/@powerhousedao/switchboard/oauth/callback` as the redirect address, or select another port with `PH_LIVE_OAUTH_PORT`. |
| `ai.mjs` | `PH_LIVE_OPENROUTER_API_KEY`, `PH_LIVE_OPENROUTER_MODEL`. It sends two short questions. |
| `otel.mjs` | None. It needs Docker, and `PH_LIVE_OTEL_IMAGE` selects another image. |
| `registry.mjs` | None. It uses the internet. |

[The stand-ins](../interop/live/stand-ins.mjs) check these scripts in the `interop` profile. The one for S3 needs Docker: `node interop/live/stand-ins.mjs --s3`.

### Checks with released browsers

The browser tests use the engines that Playwright brings, and on a computer with Chrome that one. These runs used the browsers that people install. Firefox and Chrome ran without a window and with an empty profile:

| Browser | Date | Create and edit | Edit offline, reload and restart | Attach a file | Sign in | Long history, 480 MiB of files |
| --- | --- | --- | --- | --- | --- | --- |
| Firefox 162.0.2, macOS arm64 | 2026-12-23 | Passed | Passed | Passed | Passed | Passed |
| Chrome for Testing 159.0.8154.112, macOS arm64 | 2026-12-23 | Passed | Passed | Passed | Passed | Passed |
| Safari 27.2, macOS 26.7.3 arm64 | 2026-12-24 | Passed | Passed | Passed | Passed | **Not run** |
| Safari 26.5, iPhone 17 Pro simulator with iOS 26.5 | 2026-12-24 | Passed | Passed | Passed | Passed | **Not run** |
| Safari on a real iPhone | Never | **Not run** | **Not run** | **Not run** | **Not run** | **Not run** |
| Edge, browsers on Android, Windows and Linux | Never | **Not run** | **Not run** | **Not run** | **Not run** | **Not run** |

Chrome for Testing is the build of the stable Chrome without its updates. The sign-in used a test key instead of a wallet, and the accounts of the local server instead of the Renown service. The last column was measured before attached files had a database of their own. To repeat the runs, unpack a browser into a temporary folder:

```sh
export PH_BROWSER=firefox FIREFOX_PATH=/path/to/Firefox.app/Contents/MacOS/firefox
node crates/ph-connect/tests/site.mjs
node crates/ph-connect/tests/site.mjs --local
node crates/ph-connect-worker/tests/history.mjs
```

For Chrome set `PH_BROWSER=chromium` and `CHROME_PATH`.

The runs of Safari are a job of the [nightly workflow](../.github/workflows/nightly.yml), on a new Mac each time. It does not run for a pull request, because these computers are few and slow. A maintainer can start only this job by hand:

```sh
gh workflow run nightly.yml --ref <branch> -f only=safari
```

[The script](../crates/ph-connect/tests/safari.mjs) uses the packaged site of `examples/field-notes`. The driver of Safari starts each session with an empty profile. So the script does the steps two times: once with the driver, which clicks and types, and once in a normal window with the profile that stays. In that window the page asks the script for each action. These parts differ from what a person does:

- The server stops, and the computer keeps its network.
- A signal ends Safari between two steps.
- The page puts the file into the field, because Safari does not let a page read a file that its driver selected. The script compares the bytes that the site gives to Safari as a download. It does not look at the saved file.
- A test key signs in instead of a wallet.
- The script for the long history needs Playwright, so it did not run in Safari. [Its results in WebKit](#long-histories-in-a-browser) are the nearest ones.
- Only the Safari of the system is tested. Safari Technology Preview is not, because few people install it.

The iPhone runs in the simulator of Xcode, with the newest iOS that the runner has. The script creates a new one and removes it at the end. It does the steps only in a normal window, because the driver does not work there: the simulator is so slow that a tap of the driver becomes a long press, which selects text. These points are different from a Mac:

- The first page of a new simulator takes minutes, and its first service worker took 57 seconds. While the site did its own first start, that worker did not start in five minutes. So the script first opens an empty page with a service worker.
- The script waits until the site stored its files before it leaves the page. [A page that is left too early](connect.md#name-icons-and-installed-app) can lose them until Safari quits.
- When the site does not start in time, the script presses **Retry**, at most three times, and prints that.
- A simulator has the memory and the processor of the Mac. It has no flight mode, no camera and no limits of a real phone.

A person must still check the rest. Prepare a test site [with HTTPS](deployment.md#serve-https), because an iPhone cannot open a loopback address. Build it from `examples/field-notes`, with [the settings for an account](connect.md#bind-an-account-and-trusted-peers). Use a real iPhone, and a Mac for the steps 3, 4 and 5. Do not use a private window.

1. Write down the version: **Settings > General > About**, or **Safari > About Safari** on a Mac.
2. Open the site. Create the drive `Safari test`, and in it a **Sprint** with the task `One`. Leave the page open for a minute, because it stores its files for offline use. Turn on flight mode. Add the task `Two`. Close Safari with a swipe in the app switcher, and open the site again. Both tasks are there. Turn off flight mode.
3. Create a **Files** document. Add a photo from the photo library, and on the Mac a file from the Finder. Reload the page, download the file and open it.
4. Sign in with a real wallet. The page returns with your account.
5. Do not open the site for more than a week, but use Safari. Then open it again. Safari can delete the data of a site that nobody opened for seven days of use.
6. Add the site to the Home Screen of the iPhone. Open it there and repeat step 2. A site on the Home Screen keeps its data.

Write the version, the date and the result of each step into the table above.

## Add another port

`npm run contracts:pack -- --output target/bundles` writes the archive of the [kit](../contracts/KIT.md) and its digest to a folder. Two builds of the same commit give the same bytes. No release of the kit exists yet, so give the digest to the team of the other port in a separate message.

A new implementation supplies programs that speak the JSON Lines protocol of the kit. It does not link the TypeScript or Rust runtimes. Record the revision of the implementation and the versions of its protocol, store and models with each report. `npm run test:contracts` runs the complete kit for Rust and TypeScript. It expects eight reports of model cases, six of stored operations, four of drives, six of histories, and all four live pairings. New capabilities need [new cases](../contracts/README.md#add-a-case). Never rewrite expected values simply to make a port pass.
