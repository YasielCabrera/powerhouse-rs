# Powerhouse in Rust

**Architecture review · Draft 0.1 · 20 December 2026**

[Read the illustrated PDF](powerhouse-rust.pdf) · [Review decisions](#s19) · [Contract pilot](contract-pilot.md) · [Port boundaries](port-boundaries.md) · [Review notes](review-notes.md)

*A shared contract for independent Reactor implementations, a Rust Switchboard, and a choice about where Rust fits in Connect.*

**Recommendation.** Publish one behavior contract for the network. Let each implementation own its code and storage. Embed the same Rust Reactor in Switchboard and native applications. Use today’s Connect browser app as the first independent client.

> **The first product test**
>
> Two people edit a protected drive offline, one in Connect and one in a Rust app. Both restart, reconnect to Rust Switchboard, and agree on the files, permissions and history. A fresh TypeScript peer can reconstruct the same drive.

### Reading guide

| Area | Sections |
| --- | --- |
| **Architecture** | [Independent peers, one network](#s02) |
| **The specification** | [What every port must agree on](#s03) · [How two ports prove agreement](#s04) |
| **Runtime behavior** | [One model, several runtimes](#s05) · [A write has three milestones](#s06) · [Replaying the same history](#s07) · [Recovery after a lost reply](#s08) · [A protected drive is the real test](#s09) |
| **Products** | [Switchboard hosts the Reactor](#s10) · [How much of Connect needs Rust?](#s11) |
| **Rust workspace** | [One engine, several deployments](#s12) · [Crates for models and persistence](#s13) · [Crates for peers and products](#s14) · [What a Rust project would ship](#s15) |
| **Qualification** | [What a compatibility claim means](#s16) · [Build order and exit tests](#s17) · [Keeping the contract stable](#s18) |
| **Review decisions** | [Decisions for our review](#s19) |
| **Evidence** | [Where the rules come from](#s20) |

Start with the [six decisions](#s19) and the [proposed first milestone](#s17). Implementation starts after agreement.

<a id="s02"></a>

## 02   Independent peers, one network

Each full client and server runs its own Reactor. Signed actions cross the network. Databases, queues and editor state stay with their owners.

![A TypeScript browser and a native Rust application connect to Rust Switchboard. Either server language can serve either client. Each participant has its own event store.](diagrams/topology.svg)

### What the proof established

The Rust lab mounted a code-first TypeScript project through Node and embedded QuickJS. The Rust ledger also ran in a TypeScript Reactor through Wasm. Two Rust writers converged to 13 points through a TypeScript hub. All 13 scenarios in the source-checkout run passed.

### What this design adds

The lab followed one document on `main`, used a small custom drive and temporary keys, and ran Connect’s channel mode in Node. We still need a serving peer, real browser sessions, durable multi-document storage, production identities, drive behavior and deployment recovery.

> **Keep two boundaries distinct**
>
> SDK calls and worker RPC are local application interfaces. GraphQL sync is the peer interface. A remote query client can read Switchboard without keeping a replica. It gains offline editing only by adding a local Reactor and durable sync.

*Reference baseline · TypeScript 6.3.0-dev.30 at 9d50bea227 · Rust proof at 57446f7*

<a id="s03"></a>

## 03   What every port must agree on

Publish a separate, versioned specification. TypeScript supplies the initial observations. Reviewed rules and their executable examples govern a released profile.

### Proposed repository · powerhouse-spec

| Release artifact | What an implementer receives |
| --- | --- |
| `rules/` | Stable requirement IDs, preconditions, state transitions, error and retry classes, visibility and durability. Each rule names the cases that verify it. |
| `schemas/` | JSON Schemas for structured models, operations, capabilities, trace commands and reports. GraphQL SDL, documents, HTTP and subscription examples. |
| `vectors/` | Exact UTF-8 bytes, expected identifiers, signatures, checksums and failure outputs. Include small models with transition tables and hand-checkable examples. |
| `scenarios/` | Signed histories, network schedules, crashes, upgrades and mixed-peer scripts. Golden observations record each step and the final state. |
| `profiles/` | Required rule IDs, combinations of features, permitted exclusions and compatibility windows. Registry of reference revisions and artifact digests. |
| `harness/` | A documented process interface, portable case reader and report schema. Anyone can write another runner. The runtime never depends on the test harness. |

### Version axes that move independently

**Specification release** pins the rules and fixtures. **Definition format** identifies how metadata is read. **Model type + version** selects behavior and migrations. **Document protocol versions** select replay and signature rules. **Peer manifests** describe supported protocols and features for this connection. **Product release** identifies the actual build, store and flags.

> **First profile**
>
> Require code-first definitions with format 1, derived-v1 identity, canonical-v1 serialization and declared scalar coercion. Start with base-reducer 3 and signature 2. Consider other document protocols only for supported code-first histories. Exclude all legacy model loaders, conversions and tests.

*Profiles and test commands live outside the peer protocol. Reuse existing network fields. Any new handshake field requires an independently negotiated extension.*

<a id="s04"></a>

## 04   How two ports prove agreement

A port implements a small test adapter in its own language. Every adapter receives the same ordered stimuli and returns observations at the same named boundaries.

![One signed scenario passes through TypeScript, Rust and a future language adapter. Each output is compared with a reviewed expectation. A separate run connects real peers.](diagrams/harness.svg)

### Proposed driver · UTF-8 JSON Lines

One JSON object per line on stdin and stdout. Below are three requests and the last reply. Correlate by `step`. Send diagnostics to stderr. A test controller injects time, IDs, public test identities, deliveries and restart points. Start a new process for recovery. Live peer tests use the public endpoints.

```text
{"step":1,"op":"reset","case":"ledger-01","seed":7}
{"step":2,"op":"deliver","fixture":"ledger/bootstrap-3-4-6"}
{"step":3,"op":"observe","scope":"global"}
{"step":3,"total":2,"rows":3,"received":6,"acked":0,"hash":"0PmBwcnnumzfx6NTM2y1Qvnd3Us="}
```

The lab fixture creates, upgrades and adds two points at server positions 3, 4 and 6. Redelivery must preserve state, logical row count and acknowledged local position. A changed amount with the original signature must fail validation. Check the expected state independently because the original TS host ran the Rust reducer through Wasm.

> **What to compare**
>
> Match canonical bytes, action outcomes and public error codes exactly. Compare physical indexes under identical delivery schedules. Across schedules compare effective history and final state. Normalize only listed nondeterministic fields. Save the first divergent step and replay seed.

See the [contract pilot](contract-pilot.md) for the proposed rule, failure cases and first review checklist.

<a id="s05"></a>

## 05   One model, several runtimes

A definition describes a model. An executable gives that definition behavior. A port can reuse an executable or supply its own implementation after passing the same cases.

![TypeScript declarations and Rust types both produce a structured Powerhouse definition. A registry binds each version to approved code that can run natively, in Wasm or through a JavaScript host.](diagrams/models.svg)

### One package for each versioned model family

**Author.** TypeScript uses `defineDocumentModel` and `materialize`. Rust uses typed state and action declarations with explicit wire names. Both should export `powerhouse.document-model` format 1, preserving defaults, null versus missing values, scalar coercion, unions, operation names, errors and migration boundaries.

**Resolve.** Bind each type and version to one approved definition, executable, host API and upgrade chain. If a package is absent or ambiguous, hold the document and surface the reason. Pin artifact digests locally. Equivalent native and Wasm binaries have different bytes. Never load executable paths from a remote document.

**Execute.** Supply scoped state, validated input, signed action and deterministic context. Return state, ordered dispatches and typed outcomes. No implicit clock, randomness, network or filesystem. Run effects after commit. A crash or exhausted budget is a host failure. Keep it distinct from an expected domain error.

> **How to choose a host**
>
> Use native Rust and a Wasm build of the same reducer for new shared models. Start existing packages in a trusted Node worker. Approve QuickJS bundles one by one. A portable Wasm ABI needs separate versioning and failure tests. Every port may implement a native reducer instead.

<a id="s06"></a>

## 06   A write has three milestones

Use one execution path for application writes and incoming history. They have different validation at entry and share decisions, persistence and projections.

![A command creates a job. The executor commits a conditional append. A projection coordinator advances the read frontier. Sync and processors follow the durable feed independently.](diagrams/write.svg)

| Observable stage | Guarantee and failure behavior |
| --- | --- |
| Accepted | The caller receives job, document and branch IDs after validation, signing and enqueue. This is a handle for tracking. A successful enqueue alone cannot promise a committed change. |
| Written | `WRITE_READY` means the log commit succeeded. Its receipt carries a token with every document, branch, scope and operation index touched. A reducer error may appear in an otherwise completed job. |
| Readable | `READ_READY` means required read models reached the commit. Read with the token and caller’s current permissions. A wait can time out independently of the job. Slow optional processors cannot redefine this milestone. |

### One atomic boundary per job

Schedule conflicting work by document and branch. Rust should persist accepted jobs before returning handles. The reference queue defaults to memory, so this stronger guarantee is separate. At commit, check stream revisions and authorization dependencies. Atomically append rows, update identity and membership, save the job result and advance the feed. Reload and retry bounded conflicts.

> **Batches establish ordering**
>
> A batch can partially succeed. A failed job still releases its dependents. Return per-job outcomes, preserve committed jobs and make repair explicit. If child creation succeeds and its link fails, retry the link with its original identity. Do not create a second child.

<a id="s07"></a>

## 07   Replaying the same history

The proof’s unique-action journal is useful for small, successful histories. The production store must retain enough physical history to reproduce rewinds, decisions and failures.

| Rule family | Required behavior for the first profile |
| --- | --- |
| `WIRE-01`  Values | Specify sorted UTF-8 JSON with UTF-16 code-unit key order, numeric formatting, timestamps, null versus absence and rejected values. Separate canonicalization rules by artifact. Cover Unicode and negative zero. |
| `DOC-01`  Creation | Bind the document ID to the declared creation inputs and versions. Check CREATE_DOCUMENT, version-zero seed upgrade, defaults and scope coordinates. Membership is a separate relationship write. |
| `SIG-02`  Identity | Fix the v2 preimage, target document, branch, scope, type, action ID, timestamp, input and signer tuple. Verify before admission. Compare verifier outcomes for randomized signatures and exact bytes for fixed vectors. |
| `LOG-03`  Order | Preserve signed actions separately from local rows. Generate increasing UUIDv7 action IDs per process. Order v3 conflicts by time, then action and operation IDs by code unit. A physical skip rewinds only this replica. |
| `UNDO-03`  Retraction | Resolve skips first. Exempt document and auth scopes from the v3 rule. Ignore cyclic and denied retractions. Test forward targets, duplicates and grouped undo or redo. Retracting a retraction can restore its target. |
| `AUTH-01`  Decisions | Treat document and auth streams separately. Require strictly increasing auth stamps. In the merged decision walk a tied auth row precedes a domain row. Use the historical grants, conditions and group evidence at that position. |
| `MODEL-02`  Apply | Select the reducer for each row’s version. Advance upgrades at defined boundaries. Preserve denial reasons and error classes. A thrown domain action has no state effect. Recompute v3 checksums on the receiver. |

### Comparing histories after delivery

Indexes, skip distances, delivery order and intermediate hashes may differ across peers. Compare those fields under a fixed local schedule. After equivalent input sets settle, require matching effective action IDs, decisions, visible state and checksums for the same subject, branch and scope.

*Illustrative rule IDs. The specification must also fix the exact ID derivations, envelope bytes and rejection codes in executable vectors.*

<a id="s08"></a>

## 08   Recovery after a lost reply

A successful push confirms queuing. A touch or poll can confirm a client write. Recovery must track the server’s delivery position independently from the client’s own writes.

![A client sends local ordinal four. The push reply is lost. After restart it learns that four was processed and receives separate work at position thirty-seven. It saves before acknowledging thirty-seven.](diagrams/exchange.svg)

### Rules for both channel roles

**Negotiate.** Touch a channel for a collection, branch and fixed filter. Validate manifest sequence and revision. Distinguish local capabilities from collection agreement and the document’s selected protocols. With undoV3 enabled, a creator can choose v3 and hold delivery to incompatible peers.

**Deliver.** Check support on send and receipt. Push carries `peerManifestRevision` and poll carries `manifestRevision` and refusals. Honor dependencies and paging. `outboxLatest` tracks server work seen, `outboxAck` confirms work processed and `ackOrdinal` acknowledges the client’s writes.

**Recover.** Save work and progress durably. Gaps from filters are valid. A high ordinal cannot prove every earlier row was sent. After a reset or filter change, reconcile or bootstrap a fresh channel. Retain original IDs, channel ownership and signed pending work.

> **Release blocker  /  refusal during a capability change**
>
> The Quint model flags a possible lost row on `PEER_PROTOCOL_UNSUPPORTED`. Replay the schedule against real clients. Verify re-touch, re-evaluation and release. Require recovery for legitimate edits. This is a model finding pending runtime evidence.

<a id="s09"></a>

## 09   A protected drive is the real test

Creating a document, putting it in a drive, granting access and transferring its files are independent actions. A compatible port must preserve all four distinctions.

### Drive behavior

A parent relationship determines membership. Model folders, file links, parent metadata, moves, copying, deletion and multiple parents explicitly. For `powerhouse/reactor-drive`, `drive/child` links carry file placement. Rebuild node listings and collection routing from history. The proof’s `lab/drive` parent covers only membership.

When a filtered peer subscribes to more documents, backfill through fresh channels or a proven rescan. A forward-only cursor cannot safely widen its filter in place. Test unlinked files, a failed link and a folder move while another client is offline.

| Decision point | Boundary to test |
| --- | --- |
| Who signed? | Verify the signed action. Bind app keys, user identity, delegation and expiry independently. Authenticate the network request and channel owner. An app key in a manifest is informational. |
| Who may write? | Check host permissions and historical grants separately. Enable documentDecisions, then authEnforcement, authGroups and authConditions in prerequisite order. Pin flags and recheck dependencies at commit. |
| Who may see it? | Gate snapshots, lists, relationships, events, subscriptions, sync and attachment fetches. Preserve document and auth metadata required by an admitted replica. Apply scope filters and grants to domain data, including local state. |
| What changes? | On revocation, refresh authorization, invalidate cached decisions and stop future unauthorized delivery. Previously downloaded content requires an explicit retention policy. Test re-grant and catch-up. |

> **Attachments and purge**
>
> Synchronize content references. Transfer bytes separately with authorization, integrity checks and pending, absent and ready states. Separate deletion from purge. Require a durable purge fence, negotiated marker behavior and a stale-peer test that cannot resurrect a document.

<a id="s10"></a>

## 10   Switchboard hosts the Reactor

Make the Rust server a composition of the same libraries a native app uses. A small serving peer comes first. Full Switchboard compatibility also requires the product APIs, extensions and operational behavior.

![HTTP and WebSocket clients enter through the same identity and authorization boundary. The Reactor subgraph handles commands, reads and sync. Package subgraphs use the same client. Attachments have a separate byte store.](diagrams/switchboard.svg)

| Public surface | First behavior to match |
| --- | --- |
| Sync on `/graphql/r` | Serve `touchChannel`, `pushSyncEnvelopes` and `pollSyncEnvelopes`. Expose `peerAgreement` and `syncHolds`. Bind remote ownership to the caller. Test old and missing revisions, paging and refusal responses. |
| Client API on `/graphql/r` | Compare `createDefaults`, document queries, operations, relationships, `executeAsync`, `executeBatch` and job status. Preserve nullability, cursor semantics, error extensions, partial results and consistency tokens. |
| `/graphql` | Compose the registered subgraphs. Protect reserved names and host scalars. Test installation, replacement, removal, schema conflicts and recovery of the last working schema. |
| `/graphql/subscriptions` | Check the WebSocket protocol, authentication, `documentChanges` and `jobChanges`. Recheck permissions and recover any gaps by reading durable state after a reconnect. |
| `/health` and `/attachments/*` | Match health behavior and authorized byte transfers. Distinguish a live process from one ready for traffic. Refuse service when required migrations or models are missing. |

### Startup and shutdown

Validate configuration, secrets and feature dependencies. Migrate and lease the store, register approved code, rebuild required views, resume workers, then serve. Drain requests and active writes on shutdown. Persist consumer positions and release ownership last.

*Keep transport, GraphQL execution, identity and document decisions separate. Compare the published SDL and real client requests in CI. A matching schema alone cannot qualify a server.*

<a id="s11"></a>

## 11   How much of Connect needs Rust?

First prove that a real Connect browser can use Rust Switchboard. Then choose where a Rust runtime brings enough value to justify a second browser integration.

![The existing Connect UI can use its TypeScript worker, or an optional Rust Wasm worker through the same RPC. Native applications embed the Rust SDK and Reactor. The three paths reach the same peer endpoint.](diagrams/connect.svg)

| Path | What ships and how to decide |
| --- | --- |
| A   Existing Connect | Keep React, editors, identity and the TypeScript worker. Change the remote endpoint by configuration. Create a drive, edit offline, restart two tabs and converge with a Rust native peer. Make this a server release test. |
| B   Optional Rust worker | Retain the UI and a thin browser bridge. Target RPC v4 at this revision, including read and write halves, handles, aborts, live queries, paging, errors and version mismatches. Test signer prompts and package updates. |
| C   Native application | Embed the Rust SDK and SQLite. Start with a headless application using typed models. A desktop shell can reuse web editors behind a local bridge. Keep the native UI decision separate from Reactor parity. |
| D   Remote application | Use GraphQL without a local store for dashboards and online tools. This option bypasses the worker and sync paths shown above. It does not provide offline conflict resolution. |

> **Decision gate for B**
>
> Prototype a single-writer worker with a PGlite bridge in a separate namespace. Test tab leadership, blocked upgrades, quota loss, logout and recovery with unsent edits. Compare startup, memory, download size and offline recovery against A. Keep A available until the switch is reversible.

<a id="s12"></a>

## 12   One engine, several deployments

Organize the workspace around responsibilities. Keep the code that decides history free of I/O. The host chooses its database, key provider, model runtimes and network adapters.

![Application binaries compose SDK and API adapters. Sync calls Reactor ingestion and follows committed changes. The Reactor depends on pure history, model and policy code plus storage interfaces. Database and model adapters implement those interfaces.](diagrams/layers.svg)

### The interfaces that should survive a refactor

```text
Model.reduce(context, state, action)    → transition | model error
History.decide(prefix, incoming, facts) → rows + effects + guards
Store.commit(guards, changes)           → receipt | conflict
Reactor.submit(command)                 → write handle
Reactor.ingest(rows, peer context)      → per-action results
Reactor.read(view, subject, token?)     → authorized projection
Feed.after(checkpoint)                  → committed changes
```

These are design sketches. The history planner receives immutable facts and returns a plan. Store adapters atomically validate the read set and persist the plan. A projection, sync remote or processor can resume independently from its checkpoint.

> **Keep dependencies one-way**
>
> Sync calls Reactor services. The Reactor publishes committed changes without importing sync. API resolvers call the same services as the SDK. Storage implements interfaces owned below the engine. Only composition code knows which implementations are installed.

*Arrows show how applications use each layer. The next two pages list direct package dependencies and the milestone that introduces each one.*

<a id="s13"></a>

## 13   Crates for models and persistence

M gives the first milestone that needs a capability. Internal dependencies omit the `ph-` prefix. Start small and split modules into Cargo packages as their platforms or release needs diverge.

| Package | M | Depends on | Responsibility |
| --- | --- | --- | --- |
| `ph-wire` | 0 | — | Protocol values, IDs, encodings, manifests and checksums. No transport dependencies. |
| `ph-model` | 1 | wire | Structured definitions, typed actions, validators, reducers, migrations and registry interfaces. |
| `ph-model-derive` | 1 | — | Optional declaration macros that emit model APIs, stable wire names and diagnostics. |
| `ph-signing` | 1 | wire | Signature preimages, verification and signer interface. Key storage belongs to the host. |
| `ph-model-wasm` | 1 | model | Bounded Wasm calls, versioned ABI, memory ownership, deterministic imports and traps. |
| `ph-model-js` | 1 | model | Trusted Node worker and optional QuickJS host. Isolate failures and bound execution. |
| `ph-packages` | 1 | model, wire | Check allowed artifacts, digests and dependencies. Bind model versions to runtime factories. |
| `ph-policy` | 2 | wire, signing | Grant timelines, groups, conditions, read filters and outbound visibility decisions. |
| `ph-history` | 2 | wire, model, signing, policy | Creation, upgrades, canonical order, rewinds, retractions, scope derivation and replay. |
| `ph-drive` | 2 | wire, model | Plan file placement, folders, relationships and changes to collection membership. |
| `ph-store` | 2 | wire | Transactional interfaces for streams, jobs, feeds, projections, snapshots and channels. |
| `ph-store-sqlite` | 2 | store, wire | Local store for applications and tests. Own leases, migrations and crash recovery. |
| `ph-store-pg` | 4 | store, wire | Server store with concurrent writes, fenced leases, backup and migration checks. |

> **Data a store must preserve**
>
> Key streams by document, branch and scope. Retain signed payloads, physical occurrences and their effects separately. Persist dependencies, receipts, membership, pending deliveries, holds, purge fences and consumer positions. Snapshots are disposable caches pinned to replay rules and a validated prefix.

<a id="s14"></a>

## 14   Crates for peers and products

These packages turn model and storage contracts into an application. A binary assembles only the features it needs. The final two browser packages are optional.

| Package | M | Depends on | Responsibility |
| --- | --- | --- | --- |
| `ph-conformance` | 0 | wire | Test-only Rust driver for the lab and later products. Observe public behavior over JSON Lines. |
| `ph-reactor` | 2 | history, drive, policy, model, signing, store, wire | Job scheduling, atomic commits, projections, consistent reads, authorized queries and change feed. |
| `ph-sdk` | 2 | reactor, model, wire | Typed read and write clients, handles, streams and cancellation. Accept host-provided services. |
| `ph-cli` | 2 | sdk, packages, model | Inspect and check models, scaffold projects and run diagnostics under explicit profiles. |
| `ph-sync` | 3 | reactor, store, policy, wire | Requester and responder state machines, agreement, routing, holds, dependencies and retry. |
| `ph-identity` | 3 | signing, wire | Bind accounts to app keys. Verify requests, rotate credentials and integrate host key storage. |
| `ph-sync-graphql` | 3 | sync, identity, wire | GraphQL requesting channel, paging, deadlines, reconnect and authenticated transport. |
| `ph-api` | 4 | sdk, sync, identity, wire | Serve sync and Reactor APIs. Compose approved subgraphs and expose job and document events. |
| `ph-system-models` | 5 | model, wire | Qualified code-first drive, group and platform model families for the registry. |
| `ph-attachments` | 5 | sdk, identity, wire | Authorized transfer, integrity, pending references, local cache and retention. |
| `ph-extensions` | 5 | sdk, store, wire | Checkpointed processors, package lifecycle, supervised jobs and subscription adapters. |
| `ph-switchboard` | 4 | api, store-pg, packages, reactor, sync | Server binary. Compose adapters, configure features, manage lifecycle and emit telemetry. |
| `ph-store-browser` | 6 | store, wire | Browser persistence and tab ownership. Begin with a JavaScript bridge to PGlite. |
| `ph-connect-worker` | 6 | sdk, sync, store-browser, packages | Wasm entry and worker RPC. Bridge browser identity, lifecycle, package loading and network services. |

*Hosts add feature-specific adapters at assembly time. The TypeScript driver stays with its implementation. Both drivers consume the same published cases.*

See [what moves into Rust and what stays shared](port-boundaries.md) for the TypeScript package mapping, model adapters and subgraph hosting decisions.

<a id="s15"></a>

## 15   What a Rust project would ship

A project author should be able to create a model, edit a document offline, run an authorized service and plug into existing tools without understanding the database or sync internals.

### Example · a collaborative project tracker

```text
tracker/
  models/task/       Rust state, actions, versions and reducers
  cases/             expected outcomes for each implementation
  package/           definition, manifest, integrity lock, Wasm
  app/               native client using the Rust SDK and SQLite
  service/           queries, processor, Switchboard configuration
  editors/           optional Connect editor and TS model adapter
```

The CLI checks declarations, exports a deterministic definition, packages each target and runs model cases. A package declares the API version, model versions, host capabilities, subgraphs and assets. A deployment pins approved builds. A browser editor never needs access to the service’s database.

A task edit returns a handle. The app can show pending work and wait for a consistent read. A processor builds a search index from committed changes. It deduplicates by event and consumer, checkpoints after the effect, and can repair entries after a rewind or retraction.

| Additional scope | When to separate it |
| --- | --- |
| `ph-analytics` and `ph-workflow` | Add when a product requires relational projections, time series or external runs. Test rebuilds, retries, journaled effects, managed secrets and correction of derived results. |
| `ph-router` and `ph-mcp` | Add for multi-backend routing or agent tools. Preserve caller identity, routing errors and partial-page behavior. Call the same public client services. |
| `ph-privacy` and operations UI | Qualify erasure, audit and retention against a deployment’s requirements. Surface lag, unresolved holds and package status to operators. Keep these capabilities independently testable. |

> **Code-first dependency**
>
> The pinned host registers document-drive, the document-model meta model, reactor-drive and reactor-group. Require genuine structured declarations and runnable behavior for each needed family. Resolve document scope, named roots and no-input operations with the TypeScript owners. Keep the affected product claim blocked until then.

<a id="s16"></a>

## 16   What a compatibility claim means

Publish a report for a named profile, revision, model set, storage backend and configuration. A port can qualify a subset and say exactly which roles it can play.

| Profile | Requires | Proof to publish |
| --- | --- | --- |
| `model/1` | A model family | Equivalent definitions, defaults, diagnostics, migration results, dispatches and state for the declared versions. |
| `local/1` | model | Signed histories, conflicts, branches, decisions, clock ties, failed jobs, read visibility and restart on each backend. |
| `sync-client/1` | local | Touch, push, poll, holds, retries, filters, offline restart, duplicate delivery, rejoin and late bootstrap. |
| `sync-server/1` | local | Serve a real requesting peer. Verify ownership, agreement, outbox recovery, refusal and filtered backfill. |
| `protected-drive/1` | local + declared peer role | Drive membership, nested files, protected scopes, grant changes, groups, attachments and purge across peers. |
| `switchboard/1` | both peer roles + protected drive | API inventory, composed schema, auth, subscriptions, plugins, lifecycle, backup restore and live Connect acceptance. |
| `connect-worker/1` | client + protected drive | Worker RPC, browser persistence, multi-tab handover, signer flow and rollback. Only if a Rust worker ships. |

### Run the four real peer pairings

Run TypeScript → TypeScript as a control, Rust → TypeScript, TypeScript → Rust and Rust → Rust. Arrows point from client to server. Add a three-peer relay, reversed arrival, a stale peer and a late join. Repeat with the previous supported release and current candidate in both roles.

Compare step traces first. After queues settle, ask each peer for the same authorized view. Check effective history, scope checksums, memberships, job results and outstanding work. Denied content must stay absent from all delivery paths. A deadline without convergence fails the run.

> **Keep the harness honest**
>
> Run known-bad controls that swap cursors, accept a changed input, drop an error or advance progress before commit. Require each to fail at its named step. Required tests cannot be skipped. Archive the smallest failing trace with versions, flags, seed, first difference and reproduction command.

<a id="s17"></a>

## 17   Build order and exit tests

Sequence work by the next behavior we can demonstrate. Stop at a failed gate. Milestones describe dependencies and acceptance evidence, without committing to dates.

| Step | Deliverable | Exit demonstration |
| --- | --- | --- |
| M0 | Contract pilot | Publish a candidate rule set plus two thin lab drivers. Feed the same signed ledger to TypeScript and Rust. Match every named observation and detect deliberate drift. Inventory unsupported behaviors. |
| M1 | Model toolkit | Author one typed Rust model and load a real code-first TypeScript package. Replay both natively or through their selected hosts. Demonstrate a version upgrade, domain failure and deterministic dispatch. |
| M2 | Local Reactor | Run create, batch, conflicting edits, authorization, retraction and consistent reads on SQLite. Kill the process at every commit boundary. Rebuild views and verify results from the log. |
| M3 | Rust requester | Synchronize a multi-document code-first collection with a TypeScript server. Test independent stores, withheld pages, reconnects, refusal recovery, out-of-order edits and filter expansion. |
| M4 | Rust responder | Serve a TypeScript client and a Rust client over the existing GraphQL channel. Re-run M2 on PostgreSQL with concurrent writers and failover. Pass all four pairings for the declared model set. |
| M5 | Product release | Qualify platform models and protected drives. Pass the real Connect and native offline journey, attachment access, subscriptions, extensions, restoration and a controlled server cutover. |
| M6 | Optional worker | Replace one browser worker under a flag. Repeat the journey in real browsers, measure costs, then recover the previous worker with pending edits intact. Decide separately on a Rust UI. |

### First review after approval

M0 should deliver a reviewable rule and test case, two independent reports and a negative control that fails as intended. Freeze the proof as evidence. In parallel, identify the code-first platform definitions required for M5.

> **Stop condition**
>
> An unexplained history divergence, unauthorized disclosure, silent downgrade, lost committed work or skipped required case blocks the release. Test accepted-job recovery where advertised. A failing TypeScript control requires contract review.

<a id="s18"></a>

## 18   Keeping the contract stable

A released case is immutable. A change in TypeScript opens a compatibility question. It cannot silently rewrite the reference outputs for every other implementation.

### Who decides when two versions disagree?

| Owner | Required action |
| --- | --- |
| Proposing team | Open a change with the affected rule IDs, minimal failing example, old and proposed traces, compatibility window and upgrade or rollback strategy. Cite the exact originating revision. |
| Spec maintainers | Classify the difference. An implementation defect gets a regression case. Ambiguity gets a written ruling and both drivers rerun. Intentional incompatibility gets a new version or negotiated capability. |
| Port maintainers | Review rules and proposed expectations independently. Require a TypeScript and a Rust reviewer for behavior changes. Run the previous published profile and the candidate on every affected port. |
| Release owner | Publish an immutable bundle, digests and matrix of passing profiles. Keep unknown required features disabled or explicitly held. Introduce readers before writers. Retain vectors for supported historical documents. |

### Qualify operation under load

For every change, run deterministic fixtures and schema diffs. On scheduled builds, permute event order, delays, dropped replies, leases, storage failures and restarts. Before release, run real browsers and mixed versions. Measure cold replay, p95 write-to-read time, sync catch-up, memory and storage growth on identical datasets. Agree limits from the baseline before a pilot.

### Move a deployment without losing edits

Replay a consistent export and its ordered tail into an isolated Rust store. Preserve original signed history, branches, relationships, grant evidence, attachment inventory, fences and pending work. Compare authorized views with external effects off. Quiesce the old writer and drain or reconcile the tail at a recorded checkpoint.

> **Rollback is an acceptance test**
>
> Move one collection first. Keep the old endpoint recoverable. Before new writes, verify the reverse path for every enabled feature. To roll back, stop Rust writes, replay the Rust-only tail into TypeScript, reconcile channels and verify parity before reopening. If reverse replay fails, keep the pilot read-only.

<a id="s19"></a>

## 19   Decisions for our review

These choices determine the shape of the first implementation. The recommendation is to agree on the contract pilot first and keep the browser runtime decision open.

| ID | Recommended choice | Tradeoff or alternative |
| --- | --- | --- |
| D1 | **Give the spec its own repository.** Publish versioned rules, cases and profiles. Keep independent adapters in the TypeScript and Rust repositories. | Co-locating it in the TypeScript monorepo speeds initial edits. A separate release makes it easier for ports to pin expectations without following a moving branch. |
| D2 | **Sequence the code-first models.** Start with the proof’s ledger, then a real application package and the required platform definitions. | Waiting for every built-in delays the first useful milestone. Qualifying a small named set lets us proceed while keeping drive support an explicit dependency. |
| D3 | **Support multiple model runtimes.** Start with trusted Node for existing TypeScript models and native Rust plus Wasm for new shared models. | A mandatory single runtime reduces combinations but excludes valid packages. Every additional host needs an independent compatibility and resource budget. |
| D4 | **Use SQLite for native apps and PostgreSQL for servers.** Share storage semantics and export formats. Keep physical schemas independent. | One database lowers initial test cost. Two engines expose portability problems sooner and let native applications run without a service. |
| D5 | **Make protected drive sync the first product gate.** Qualify Reactors in both directions. Ship a Rust Switchboard target behind the same APIs. | A remote-only Rust SDK would ship sooner. It leaves offline editing, peer recovery and serving behavior unanswered. |
| D6 | **Keep the current Connect UI.** Test the real browser against Rust. Revisit a Rust worker after M5 using measurements and a reversible trial. | A parallel browser port adds UI, packaging, storage and worker risks before we know the core is compatible. A native Rust application remains a separate early consumer. |

> **Scope for the next review**
>
> Review D1–D6 together. Start only the M0 contract pilot once we agree. Review both reports, one intentional failure and any unresolved contract questions before starting the production Reactor.

*The plan excludes other language ports, alternate document-model formats and replacement of the Connect editor ecosystem.*

<a id="s20"></a>

## 20   Where the rules come from

TypeScript references are pinned to 9d50bea227. The lab references use 57446f7 in powerhouse-rs. Follow a topic to inspect the behavior behind the proposed tests.

| Topic | Source links |
| --- | --- |
| Model contract | [Definition types](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/definition-types.ts) · [Inspection](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/document-model/src/definition/runtime/inspection.ts) · [Materialization](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/document-model/src/definition/runtime/materialize.ts) · [Creation](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/client/create-protocol.ts) |
| Replay and identity | [Signing](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/action-signature.ts) · [Ordering](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/action-order.ts) · [Protocol versions](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/base-reducer-protocol.ts) · [Retraction](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/retraction.ts) · [State hash](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/crypto.ts) |
| Execution | [Client halves](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/docs/adr/0006-reactor-client-halves.md) · [Job outcomes](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/shared/types.ts) · [Storage](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/storage/interfaces.ts) · [Derivation](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/derivation/scope-derivation.ts) · [Views](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/read-models/coordinator.ts) · [Default queue](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/core/reactor-builder.ts) |
| Decisions | [Feature flags](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/core/feature-flags.ts) · [Merged order](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/decision/merged-order.ts) · [Read gate](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/decision/read-gate.ts) · [Sync visibility](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/decision/sync-scope-gate.ts) · [Clock rules](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/docs/adr/0007-action-ids-and-auth-clock.md) |
| Peer exchange | [Manifests](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/shared/document-model/peer-agreement.ts) · [Protocol gate](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/protocol/gate.ts) · [Request channel](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/sync/channels/gql-req-channel.ts) · [Sync manager](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/sync/sync-manager.ts) · [Refusal test](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/test/sync/peer-agreement/stale-refusal.test.ts) |
| Failure models | [Quint results](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/spec/README.md) · [Peer agreement model](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/spec/PeerAgreement.qnt) · [TLA+ scope](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/specs/tla/README.md) · [Purge tests](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/test/sync/peer-agreement/purge.test.ts) |
| Drive and packages | [Drive writes](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor-drive/src/client/reactor-drive-write-strategy.ts) · [Attachments](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/docs/attachments-hash-first.md) · [Built-ins](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor-api/src/packages/base-document-models.ts) · [Authoring ADR](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/docs/adr/0009-one-authoring-form-in-6-3.md) · [Group module](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor-group/document-models/reactor-group/v1/module.ts) |
| Switchboard | [Server](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/apps/switchboard/src/server.mts) · [Transport](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor-api/ARCHITECTURE.md) · [Schema](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor-api/src/graphql/reactor/schema.graphql) · [Subgraph](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor-api/src/graphql/reactor/subgraph.ts) · [Resolvers](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor-api/src/graphql/reactor/resolvers.ts) |
| Connect | [Browser worker](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/apps/connect/src/reactor.worker.ts) · [Client](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/apps/connect/src/reactor-worker-client.ts) · [RPC](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/packages/reactor/src/rpc/protocol.ts) · [Runtime configuration](https://github.com/powerhouse-inc/powerhouse/blob/9d50bea2271f1350df2ad9ae87afeef76e9be629/apps/connect/RUNTIME-CONFIG.md) |
| Rust lab | [Findings](../interop.md) · [Live scenarios](../../interop/demo.ts) · [Peer](../../src/sync.rs) · [Signed input](../../tests/fixtures/typescript.json) · [Wasm adapter](../../interop/wasm-model.ts) · [JS host](../../interop/host.ts) |

### How to interpret the evidence

Code and captured traces describe one observed implementation. Design records describe intent. Bounded models suggest schedules to test. Only reviewed rules for a named profile should settle future compatibility claims. The Markdown edition also links to each file in the Rust proof.

> **Scope of this review**
>
> The Rust crate names, repository boundaries, release profiles, example driver and milestones are proposed. This document adds no runtime behavior. The code-first proof remains the working baseline.

- TypeScript `9d50bea2271f1350df2ad9ae87afeef76e9be629`
- Rust proof `57446f762848c6d65ee7332f7ae0685fe84ab72b`

[Back to the decisions](#s19) · [Review notes](review-notes.md) · [Back to the top](#powerhouse-in-rust)
