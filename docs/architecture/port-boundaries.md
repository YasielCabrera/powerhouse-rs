# What moves into Rust and what stays shared

**Implementation boundaries for review** · [Architecture](README.md#s02) · [Rust packages](README.md#s13) · [Qualification](README.md#s16)

A project can use the network at three depths. An online application can call Switchboard. An offline application must host a local Reactor and a requesting channel. A node serving other replicas must also implement the serving role. Each choice brings a different compatibility obligation.

## Ownership across repositories

| Owner | Publish or maintain | Keep private to the implementation |
| --- | --- | --- |
| Proposed `powerhouse-spec` | Numbered rules, stable examples, model cases, byte vectors, protocol schemas, fault schedules, report format and release profiles | No database, production reducer, package loader or network service |
| Existing TypeScript stack | Current peer and product implementations, TypeScript driver, fixture recorder, code-first platform packages, optional Wasm model adapter | TypeScript declarations, runtime class layout, queue implementation, dependency injection and development tooling |
| `powerhouse-rs` | Rust runtimes, SDK, server, adapters, CLI, conformance driver, example project and profile reports | Cargo organization, database layouts, scheduling, cache and process boundaries |
| Application package | Definition, versioned behavior, migration fixtures, supported targets and executable artifacts for selected hosts | Domain implementation, UI, internal services and deployment policy |

A profile states the required observable results. A port can use a different package manager, executor, database and programming model. A future port should be able to qualify from an immutable release bundle and a public peer without linking the TypeScript or Rust runtime.

## Responsibility map

Names in the first column identify the existing repository surfaces. The last column gives an example of a difference that a test must catch before the corresponding capability ships.

| TypeScript surface | Proposed Rust owner | Observable behavior |
| --- | --- | --- |
| `shared/document-model`, `document-model` | `ph-wire`, `ph-model`, `ph-model-derive`, `ph-signing` | Same exported definition, input coercion, defaults, identity, signature verdict and state checksum. A field omitted from input can behave differently from a null field. |
| Model inspection and package hosts | `ph-packages`, `ph-model-js`, `ph-model-wasm` | The correct version resolves on cold restart. Unavailable code produces a recoverable refusal. A host trap cannot silently change a document. |
| Reactor derivation, decisions and protocol gate | `ph-history`, `ph-policy` | A late edit can reorder a scope and change a grant decision. Replaying on a blank store yields the same effective actions and errors. |
| Reactor client, queue, executor and read models | `ph-reactor`, `ph-sdk` | A write can be accepted, committed, then visible. A rejected action and a failed job have different outcomes. A delayed projection cannot serve a stale token-bounded read. |
| Operation, membership and cursor stores | `ph-store` and each selected backend | A successful commit survives restart. Ownership changes fence stale writers. A view rebuilt from the log must agree with the continuously maintained view. |
| Reactor sync and GraphQL channel | `ph-sync`, `ph-sync-graphql`, serving handlers in `ph-api` | Independent positions, dependencies and held messages survive reconnect. Neither side echoes a peer’s own action indefinitely. |
| Reactor Drive, Reactor Group and platform packages | `ph-drive`, `ph-system-models`, `ph-policy` | File placement, group evidence and collection routing remain consistent after offline moves and membership changes. Use qualifying code-first packages exclusively. |
| Renown, host authorization and attachment services | `ph-identity`, `ph-attachments`, `ph-policy` | An authenticated request, a valid action signature and permission to read bytes are independent checks. Test revocation in all three paths. |
| `reactor-api` and `apps/switchboard` | `ph-api`, `ph-switchboard` | Preserve operation behavior, error and retry classes, subscriptions, lifecycle, route ownership, configuration precedence and replacement of approved package subgraphs. |
| Reactor processors and package extensions | `ph-extensions` | A processor crash after an external effect can cause redelivery. Require an idempotency key, a durable checkpoint and a documented correction strategy. |
| `reactor-browser`, `connect-core` and `apps/connect` | Existing TypeScript app first. Optionally `ph-connect-worker` and `ph-store-browser` | The UI can reconnect through its existing worker protocol, rebuild write handles, resume subscriptions and preserve pending work across upgrades. |
| Project tooling and tests | `ph-cli`, `ph-conformance` and the TypeScript test driver | Build and check code-first packages. Report rule coverage, versions, unsupported cases and first divergence without rewriting the expected result. |

## How model packages cross languages

| Author and consumer | Selected execution path | Evidence required |
| --- | --- | --- |
| TypeScript → Rust | Inspect the code-first export. Load approved dependencies in a trusted Node worker. Permit a self-contained QuickJS bundle when its runtime requirements fit. | Run normal inputs, typed failures, migration, nested dispatch and host-crash cases against the original code-first module. |
| Rust → TypeScript | Export the structured definition from Rust. A thin TypeScript package maps the declaration to the host's registration and validation API and calls a Wasm build of the reducer. | Compare native and Wasm state, outcomes and definition bytes. Run a real TypeScript Reactor and a real browser. Keep domain calculations out of the adapter. |
| Rust → Rust | Compile the reducer into the host or load the approved Wasm build. | A server and client with independent stores reproduce the same behavior and can replay the full qualified version chain. |
| Any author → another port | Reuse an approved executable through a supported host or implement the declared behavior natively. | Match published model cases and protocol traces. A definition alone cannot establish behavioral equivalence. |

Model installation is local policy. A network manifest describes protocol capabilities. It does not establish trust in an executable or prove that both sites have the same model code. Verify the model family, version, definition and behavioral case release during deployment. If two known builds disagree, stop the affected rollout, preserve evidence and resolve the discrepancy. Any new runtime negotiation of model digests needs a versioned extension that old peers can safely ignore or refuse.

## What Switchboard must do for a TypeScript package

A model reducer and a GraphQL resolver have different privileges. A reducer must replay deterministically. A resolver can read data or trigger an authorized command. The model host exposes no ambient service credentials.

1. Start with native Rust resolvers for the standard Reactor API and the approved model-derived schema. Bind queries to read services and mutations to authorized writes. Explicitly handle sync queries that observe or update channel state.
2. For a custom code-first subgraph, first use a native implementation or a separately approved TypeScript host. Forward the caller’s verified identity, allowed operations, cancellation and deadline through a narrow service boundary. The host must use the authorized public services. Do not share the Reactor database.
3. Compare scalar coercion, names, pagination, auth errors, subscriptions and schema composition. Replace a package only after the candidate schema validates. Preserve the previous registration on failure.
4. A plugin that depends on private TypeScript objects needs an explicit adapter or rewrite. Keep the deployment profile narrow until all required plugins pass. A sync-compatible peer cannot claim full product compatibility on that basis alone.

## What happens when peers disagree

| Difference | Expected handling in the proposed profile |
| --- | --- |
| Different database or queue | Continue when the observable guarantees match. Include the backend and optional durability guarantees in the report. |
| Different local indexes after valid rewinds | Compare effective identities, decisions and state. Check physical rows against the local schedule separately. |
| Missing required protocol or model | Retain pending work and record the affected document and reason. Retry only after a relevant change. Never reduce under a silently substituted version. |
| Different subject or filtered scope | Compare the same authorized view for each subject. A user who lacks a grant must not receive restricted content. |
| Conflicting payloads for the same identity | Reject the conflict, preserve the accepted history and retain diagnostic evidence. Distinguish it from an exact duplicate. |
| Same named behavior, different outcome | Minimize the trace, block that release claim and use the [contract change process](README.md#s18). |

The first deliverable remains the [contract pilot](contract-pilot.md). The map describes the eventual division of work and introduces no production packages.
