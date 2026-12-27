# Code-first interop findings

This page has the findings of the [original proof](proof.md), which syncs one document, and a few later results. One of them is [which TypeScript peers work with which Rust server](#typescript-peers-and-the-hosts-of-a-server). Its sections about the proof do not describe the Reactor, the server and the clients in `crates/`. For those, read [compatibility and verification](qualification.md) and the [differences from TypeScript](differences.md).

## Decision

**Proceed with Rust projects. Keep the TypeScript reactor as the reference implementation and collection host for now.** For a new shared model, write the transition once in Rust and compile it for native and Wasm targets. For an existing code-first TypeScript model, start with the Node host. Ship a QuickJS bundle when that model and its dependencies work with the smaller runtime.

The hardest compatibility work is the history surrounding a transition. The model can answer “what does `ADD_ENTRY` do?” without knowing anything about peers. The reactor must also decide which actions apply, in which order, who signed them, and when a peer can acknowledge their delivery. The proof separates those responsibilities.

## What ran

The [harness](../interop/server.ts) builds a real `ChannelScheme.SWITCHBOARD` reactor and serves the standard `ReactorSubgraph` at `/graphql/r` over Express and Apollo. The three-way case adds an independent `ChannelScheme.CONNECT` reactor with a separate store, signer and sync manager. Both TypeScript reactors run in Node in the test process. Each Rust command runs in a fresh OS process.

The only HTTP interface used by Rust is the existing sync API. There is no custom translation endpoint. The test host supplies open authorization, a disposable database and throwaway Renown keys. Model subgraphs and the unrelated analytics and relational services are unused. The custom [lab drive](../interop/drive.ts) is a code-first parent registered through `withDriveContainerTypes`. Its type is `lab/drive`. GraphQLManager requires the display name `DocumentDrive`.

| Path exercised | What ran where | Result |
| --- | --- | --- |
| Native Rust → TypeScript | Rust compiled to Wasm, loaded as a materialized code-first module in a TypeScript reactor | TypeScript created the document and reduced ledger actions using the Rust implementation. Native Rust replayed the same operations. |
| TypeScript → Rust with Node | Rust sent one state and action at a time to a long-lived worker | The worker ran the original code-first reducer. Rust verified the returned state checksum. |
| TypeScript → Rust with QuickJS | esbuild produced a browser-targeted IIFE. Rust evaluated it in process. | The same checkpoint switched hosts, a nested task changed, and the updated state reached Connect. The demo empties `PATH` for embedded and native peer commands. |
| Rust ↔ TypeScript ↔ Rust | Two Rust checkpoints used independent channels, ordinals and offline queues | Both writers added entries without first seeing each other's work. The two Rust peers and hub converged to 13 points. |
| Rust ↔ TypeScript ↔ Connect | A Rust peer and two independent TypeScript stores exchanged sprint actions | A Rust completion and a Connect goal update reached all three stores. The final global hash was `sXub9Fyaa7dGFct+cCBF2m4AwIo=`. |

The [source runner](../interop/from-checkout.mjs) resolves the hub, Connect, model runtime and signing imports from the specified pnpm checkout. It also mounts the checkout's [code-first ledger fixture](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor-mcp/test/fixtures/declared-model-package/document-models/ledger.ts). The Rust-launched Node worker and the esbuild bundle use this repository's pinned host dependencies. The source run therefore checks a source-built peer against the separately installed release. It does not rewrite the monorepo.

## The model boundary

### Author in Rust

1. [`Ledger` and `Action`](../crates/ledger/src/lib.rs) specify state, inputs and a fallible transition. Rust checks duplicate entries, unknown removals and signed 32-bit overflow before mutation.
2. `schemars` derives the schema from those types. The [Wasm entry](../crates/ledger/src/wasm.rs) exposes `describe` and `reduce` requests over UTF-8 JSON. The module owns the byte buffer. The caller refreshes its memory view after allocation and copies the result before another call.
3. The [TypeScript adapter](../interop/wasm-model.ts) maps the schema to `ph` descriptors, declares operations and calls `materialize`. The registered reducer calls back into Wasm. The host contains no ledger calculation.
4. [The exporter](../interop/definitions.ts) saves the resulting `powerhouse.document-model` definition. [A Rust app](../examples/replica.rs) can load that metadata and attach the native reducer. Native model code can also run directly with Cargo alone.

The adapter handles this example's required strings, booleans, signed 32-bit integers, lists and referenced records. Each action is an adjacently tagged Rust enum variant with an object input. Production authoring would need a specified mapping for optional fields, unions, custom scalars, domain errors, versions and stable naming. The generated Powerhouse definition is the contract to compare when that mapping evolves. JSON metadata alone cannot reconstruct arbitrary reducer behavior.

### Mount a TypeScript project

The [common host](../interop/host.ts) requires `inspectDocumentModelDefinition` to report a structured definition with derived identities. It selects global operations by `actionType`, gets the v3 state reducer and applies one row via `reduceOne`. A materialized module supplies its validators and domain errors. The [Rust host](../src/model.rs) reads model type, version and defaults directly from the definition. It retains the definition for the application.

- **Node** supports trusted, Node-loadable exports from files or installed packages. The worker ships in the checkout and reserves stdout for JSON. One worker stays alive for the lifetime of one mounted model. The CLI starts a new one for each command.
- **QuickJS** avoids a runtime Node dependency. The [bundler](../interop/bundle.ts) accepts an export from a project file or an installed package. The bundle must be synchronous and self-contained. The [supplied globals](../interop/quickjs.js) cover the operations this runtime uses, including plain-data snapshots for definition inspection. Other Web APIs, native Node addons and general filesystem access are outside this proof.
- **Native Rust** has the fewest runtime dependencies. Porting an existing TypeScript reducer by hand introduces a second implementation to keep in agreement. Use the same signed histories against both before choosing that path.

The bridge assumes a deterministic state transition. It creates a per-model template for the document context. Models that inspect a live document header, read external data, dispatch extra work or depend on clock and random values need a larger execution contract. Both JavaScript hosts execute trusted code only. The embedded memory limit provides no security sandbox.

### Unusual reducer results

The Reactor's JavaScript hosts store what a TypeScript Reactor stores when a reducer throws, returns `undefined` or `NaN`, or leaves its state schema. Neither runtime checks the resulting state of a JavaScript model against its schema, for new writes or for replay. Models written in Rust keep that check. The [reducer cases](../interop/reducer-cases.json) hold the rows of a real TypeScript Reactor, and the [comparison](../interop/reducer-cases.mjs) imports its archive and repeats the writes on a Rust server. The Node, QuickJS and browser hosts run the same cases. [Differences from TypeScript](differences.md#documents) lists what stays different.

## TypeScript peers and the hosts of a server

A Rust Switchboard runs as a native program, or as a [Worker in a Durable Object](worker.md). The same scripts run TypeScript peers against both. The relay, the served peer and the journey start the two hosts beside each other. The shared list takes the host as an argument.

| TypeScript peer | Native | Worker | Script |
| --- | --- | --- | --- |
| A Switchboard that the Rust server follows, and a Connect Reactor that follows the Rust server. The server ends three times during their exchange | Yes | Yes | [Shared list](../interop/switchboards/peers.test.mjs) |
| A Switchboard that the Rust server follows, with a second Connect Reactor and a second Rust server behind it. Late edits, undo, deletion and purge. The object of a Worker sleeps between two exchanges | Yes | Yes | [Relay](../interop/mesh.mjs) |
| One Connect Reactor that has only the API of the server | Yes | Yes | [Served peer](../interop/serve-peer.ts) |
| The online client without a store of its own, with a signed identity | Yes | Yes | [Shared list](../interop/switchboards/peers.test.mjs) |
| The Connect UI in a browser: with the worker of TypeScript, with the one of Rust, online and with the router. The object of the Worker sleeps in the middle | Yes | Yes | [Journey](../crates/ph-connect-worker/tests/product/journey.mjs) |

At the end, [one comparison](../interop/histories.ts) checks that all peers have the same operations in effect, in the same order and with the same hashes, errors, refusals, signers and signatures. It also verifies each signature. The online client has no store, so its test verifies the signatures on the server.

The other scripts with a TypeScript peer run only the native server, because the Reactor and the GraphQL answers are the same code on both hosts. The [shared list](worker.md#test-it) covers these answers for both. Those that test an exchange between two servers end with the same comparison, with these exceptions:

- [A start time](../interop/start-time.mjs) and an older copy of a server in [replaced servers](../interop/replaced.ts) leave the peers with different histories on purpose.
- Scripts that exchange a document only to test something else check its state, and some also its hash. Examples are [links of a drive](../interop/drive-links.mjs), [Renown](../interop/renown.mjs), [designs](../interop/design-documents.mjs), [Hypercore](../interop/hypercore.mjs) and [npm packages](../interop/npm.mjs). The [request side](../interop/request-peer.ts) belongs to the original proof.
- The scripts that send the same requests to two servers, such as [the GraphQL answers](../interop/graphql-answers.mjs), have no common document.

### What TypeScript does

These are properties of the pinned TypeScript packages. The Rust server cannot change them.

- **A Reactor that follows a drive asks the server every 2 seconds** ([`pollIntervalMs`](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/sync/channels/gql-request-channel-factory.ts)), also if nothing changes. So one open Connect with a synchronized drive [keeps a Durable Object awake](worker.md#typescript-clients). An online Connect only holds a socket, and the object sleeps.
- **The online client gives up its live events after one failed attempt to connect again** ([subscriptions](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor-browser/src/graphql-client/subscriptions.ts)). It tries again when a socket closes, but not when a new socket cannot open. If the server is away for longer than the first pause, which is 1 to 4 seconds, the page still reads and writes later, but it shows no edits of others until somebody loads it again. A native server that was killed can wait for [`node.leaseMs`](settings.md#node), 30 seconds by default, before its next start. One that stopped cleanly starts at once.
- **In Node 24 this client also gives up when a connection breaks**, because the built-in `WebSocket` reports an error before the close. In Chromium it connects again.

## Designs of document models

Vetra stores the design of a document model in a document of the type `powerhouse/document-model`. Rust does not support this type, because it describes models in the older stored format and only [code-first models](differences.md#documents) are in scope. Edit these documents in TypeScript.

- **Sync:** the other documents of the drive synchronize in both directions. The design waits as a `MODEL_UNAVAILABLE` dead letter of the channel, which names the document and its type. [A test](../interop/design-documents.mjs) covers this with a TypeScript server.
- **Import:** `import-server` and `import-desktop` skip the design and name it in `skipped`. The other documents of the drive move.

The file of the design stays in the drive. A Rust server does not list a file whose document it does not have.

## An assistant host beside a Rust server

Clint is the assistant host of TypeScript, with the runners `@powerhousedao/clint/mastra-runner` and `clint-runner`. Rust does not start it, also not as a member of a compound host, and `ph-rs run` refuses such a host. Run the assistant with the TypeScript CLI, and give it the address of the Rust server. For a `clint-runner`, which starts other hosts, set the address in its `mastra-runner` child, and do not make the Rust server a child.

1. Start the server: `ph-rs run switchboard --port 4001`, or another [host](operations.md#run-a-host).
2. Write the address of a drive in the host file of the assistant, such as `hosts/assistant/host.js`. A server of a Rust project publishes no outputs, so a reference such as `switchboard.drives.reviews.url` does not find it.

   ```js
   reactor: {
     backends: {
       switchboard: {
         kind: "remote",
         remote: { url: "http://127.0.0.1:4001/d/reviews" },
       },
     },
   },
   ```

3. Start the assistant: `ph run assistant`.

The `mastra-runner` of the pinned version sends no token, so its assistant reads what a guest can read. Its tools list drives and documents and read one, and change nothing. The client inside it also takes a token and can write. A program that makes this client itself can use `ph-rs access-token` for a [server with sign-in](operations.md#which-tokens-a-server-accepts).

[A test](../interop/assistant.mjs) attaches that client to a Rust server with a token, and reads and edits one document. It needs no language model and no network.

## What has to match on the wire

| Concern | Implementation in this proof | TypeScript reference |
| --- | --- | --- |
| Model identity | One structured definition, derived identity and canonical serialization, one version | [Inspection](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/document-model/src/definition/runtime/inspection.ts) and [materialization](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/document-model/src/definition/runtime/materialize.ts) |
| Channel | [Rust GraphQL operations](../src/graphql) register `drive.main.<driveId>`, `main` and one document, with `document` and `global` scopes. The manifest advertises base-reducer 3 and signature 2. | [Request channel](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/sync/channels/gql-req-channel.ts) and [server resolvers](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor-api/src/graphql/reactor/resolvers.ts) |
| Bootstrap | [Replica](../src/replica.rs) validates a derived document ID, `CREATE_DOCUMENT` and the first `UPGRADE_DOCUMENT` from version zero. Replay starts from the signed initial state. | [Documents](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/documents.ts) |
| Action integrity | [Signing](../crates/ph-signing/src/lib.rs) uses the v2 canonical preimage and verifies the last P-256 `did:key` signature of an action. The TypeScript executor enforces verification. Each Rust command that authors edits creates a fresh lab key. | [Action signatures](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/action-signature.ts) |
| Stable identifiers and checksums | [Wire code](../crates/ph-wire/src/lib.rs) derives operation IDs from document, scope, branch and action ID. It uses the protocol's SHA-1/base64 checksum for the canonical global JSON. Signatures are verified independently. | [IDs](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/utils.ts) and [state hashing](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/crypto.ts) |
| Replay | One signed action per operation ID. Order by UTC millisecond timestamp and ASCII action ID within the global scope. Live backward `RETRACT` actions suppress their targets. Retracting a retraction restores its target. | [Order](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/action-order.ts) and [retractions](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/retraction.ts) |
| Delivery | [Peer](../src/sync.rs) stages each page on a copy, checks signatures and replays, then [saves](../src/store.rs) before advertising the cursor. A successful push only queues work. | [Sync manager](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/sync/sync-manager.ts) |

### How late an edit may be

A reactor puts a late edit at its place in time and applies the later operations again. TypeScript refuses an edit that moves more than 1,000 operations (`maxSkipThreshold`). Rust uses the same default (`node.maxRewind`) and counts in the same way. The reason is that peers must agree. If Rust accepted more, it could commit an order that a TypeScript peer refuses, and the two histories would stay different. A deployment with only Rust peers can [raise the limit](operations.md#execution-and-service-settings).

The limit is for operations that the author of the edit did not have. Rust does not count the ones that arrived from the same peer earlier, up to 50,000, because that peer committed its edit after it sent them. So a new replica and an import get the full history of a deployment with a higher limit. TypeScript has no such exception. [A live test](../interop/late-edit.mjs) makes edits that are 900 and 1,500 operations late between the two implementations.

When a TypeScript server refuses an edit, it reports the document, holds back everything that arrives for it later, and does not confirm that. The Rust client then shows an error for this document, stops sending it and continues with the others, as a TypeScript client does. It sends the document again when the server does not report it any more. One gap remains: if the refused document had edits in two scopes in the same request, the server also holds back the second one. It then confirms nothing on this channel until somebody repairs the document there.

### Three observations that changed the design

**Drive membership is a separate write.** The server accepted a new signed Rust document. TypeScript then explicitly linked the child on the parent. During development, Connect could read an isolated child but could not route a reply without the parent relationship. The working Connect client follows the collection. Rust addresses a specific channel and follows a single child.

**There are two unrelated ordinal spaces.** `received` is the maximum durable server ordinal and supplies both `outboxAck` and `outboxLatest`. Gaps are normal with a document filter. `acknowledged` is the server's `ackOrdinal` in this Rust writer's numbering. On restart the peer polls before pushing. The lost-ack test restores the file from immediately before local acknowledgement and proves the server confirms the original write without a second push.

**A peer's physical log can change.** An earlier Rust title arrived after a later TypeScript title. The TypeScript history contained a real nonzero `skip`. The same action may be appended again with different physical metadata. For the tested successful histories, replaying one copy of each signed action in canonical order gave matching state. Conflicting payloads for one ID are rejected. A sender's intermediate hash can refer to a different prefix during concurrent edits. The demo compares the final global state, recomputed checksum, stored TypeScript head hash and exact logical operation IDs.

## Verification and limits

- [Live cases](../interop/demo.ts) run through the real API. They include both creation directions, a lost acknowledgement, a late join, concurrent writes, undo, redo, idle sync, independent Rust peers, a changed signed input and the Connect round trip.
- [Signed wire data](../tests/fixtures/typescript.json) came from a disposable TypeScript reactor running the code-first Wasm ledger. [Offline tests](../src/sync/tests.rs) split the bootstrap across pages and exercise retries, conflicting IDs, invalid signatures and coordinates, unsupported document semantics and dead letters.
- [Storage tests](../tests/offline.rs) check atomic replacement, lock exclusion, restart, rejected edits and corrupted journals. [Bridge tests](../interop/bridge.test.ts) switch runtimes on a real code-first checkpoint and detect an incorrect hash.

The scope is a **request-side replica**. There is no Rust GraphQL server, background subscriber, PostgreSQL store or general drive index. The journal is a trusted local file and replay scans its history. The lab has no compaction, server-reset recovery, production retry policy or scale guarantees. Browser execution of the Wasm adapter still needs a separate test.

Only successful histories in the supported scopes are covered. The peer stops on unsupported upgrades, additional document-scope mutations, denied or failed rows, missing retraction targets and unsupported protocols. It has no general branch merging, forward or cyclic retraction semantics, grouped undo planner, attachment transport, grants or user-account binding. The default auth state is empty. An action signature proves possession of a key within the protocol. It does not authorize a production user.

## Before building a full reactor

1. **Make the TypeScript behavior a repeatable compatibility suite.** Keep signed input histories and expected state, errors, effective actions, hashes and cursors for every tested version. Add generated permutations, real pagination, reconnects, upgrades and failed rows. Run both implementations on each case.
2. **Give Rust durable drive and channel state.** Transactionally store immutable actions, physical rows, membership, dependency edges, inbox and outbox positions. Test process crashes between commit, delivery and acknowledgement. Require late joins and retries to converge across a whole drive.
3. **Add the serving side and authorization.** Point an unmodified Connect client at a Rust endpoint. Test negotiated manifests, permissions, account-bound signing, revocation and protected documents before exposing it beyond loopback.
4. **Validate one real application.** Package its code-first model for native and browser execution, stream an existing drive, compare state and history after concurrent offline edits, and measure cold replay, memory and sync latency.

The first useful milestone for the next repository phase is a TypeScript Connect client and a Rust peer that can each start empty, write offline, restart and reconstruct the same drive, with matching authorization decisions.
