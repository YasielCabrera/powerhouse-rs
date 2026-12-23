# Powerhouse cross-language contracts

Start with the [portable driver guide](KIT.md) and [case catalog](catalog.json). A complete run covers model execution, stored operations, drives, three delivery schedules and every live client-to-server pairing. The live controller isolates processes and stores, injects a network failure, kills an offline client, drops a successful push response and waits for matching durable acknowledgements. Use Node 24, a Rust toolchain with the Wasm target and a working directory at the project root.

```sh
npm ci --ignore-scripts
npm run test:contracts
npm run contracts:pack
```

The first command installs the reference packages. The next builds the independent adapters and runs both ports against the release candidate. The last command writes a ZIP and its digests to `target/bundles`. [The kit guide](KIT.md#get-the-kit) describes them. The ZIP contains no drivers or dependencies. Check the accompanying [port descriptors](ports/) for the commands to run from this checkout.

Individual commands below target smaller parts of the suite.

## Signed history pilot

This directory can travel independently of the Rust workspace. The runner uses only the Node standard library. A driver can run in any language. It never reads the expected results. This pilot exercises one code-first model, one branch, base-reducer 3 and signature 2. It makes no claim about arbitrary models, live network transport or other products.

Run from the repository root with Node 24 and the Rust toolchain.

```sh
npm ci
cargo build -p ph-conformance --locked
node contracts/run.mjs --selftest
node contracts/run.mjs --crash
node contracts/run.mjs --driver 'another=["path/to/driver","--jsonl"]'
```

The default drivers are [native Rust on SQLite](../crates/ph-conformance/src/main.rs) and [TypeScript on PGlite](../interop/conformance.mjs). Each opens a new store inside the directory in `PH_CASE_STORE`. The controller deletes it after the test and retains JSON reports under `target/conformance`. A failing report contains the first differing JSON path, expected and actual fields, scenario, seed, selected backend and schedule. Exit status is nonzero for both disagreement (`FAIL`) and unavailable observations, crashes or timeouts (`ERROR`). The committed [Rust](evidence/rust.json) and [TypeScript](evidence/typescript.json) reports used `--crash`. The six deliberate errors in `controls` must be detected even on a passing run.

## Protocol

Each request is a single UTF-8 JSON line on stdin. Reply on stdout with one object carrying the same integer `step`. Flush before waiting for further input and use stderr for diagnostics. Unknown or unavailable observations return `driverError`. The controller reserves 30 seconds per call. EOF requests clean shutdown. In crash mode it forcibly terminates the process at the two recovery boundaries.

| Operation | Input in addition to step and op | Required observations |
| --- | --- | --- |
| `reset` | case, seed, definition, store label and documentId | Require an empty store. Report implementation, revision, runtime, backend, signaturePolicy and store. |
| `resume` | Same fields on a new process | Reopen the existing store, recover and report the same fields. |
| `deliver` | page containing the captured GraphQL response | Verify each signature independently and submit the page to the real sync channel. Report signatureChecks and validation. On refusal report class, event route, code, path and actionId. |
| `observe` | scope | Read state, hash and effective history from the client. Capture received from the *next outgoing poll*, acked from the durable outbound confirmation, pending from the outbox, pushed from the transport and refused from the dead-letter queue. Report invalidEffect for the altered entry. |

The [manifest](v1/manifest.json) pins the [poll](v1/ledger.json), [model](v1/definition.json) and [expectations](v1/expected.json). The captured page comes from a TypeScript Reactor running a Wasm reducer. The reference driver independently implements the [same model](../interop/reference-ledger.ts) in TypeScript and checks the full definition before opening a replica. Rust runs a native reducer. Both transport fixtures use the original channel `p1` and the original signed envelopes. Each fixture renegotiates the current pair's manifest revisions. Original revisions are retained in the reports. This case cannot test a rolling upgrade or authentication of a live remote.

## Candidate rules

**SYNC-ACK-01** requires the received position to survive a restart after processing. The three logical operations at positions 3, 4 and 6 produce total 2, inbound 6 and outbound acknowledgement 0. Repeating delivery has one effect per action and emits no writes. Compare the entire declared history, state and hash. Only observations outside the fields named in the expectation are diagnostic.

**SIG-02** changes the last signed amount to 3 without resigning. On a load in enforce mode both ports should report `SIGNATURE_REFUSED` with `HASH_MISMATCH`, retain only the create and upgrade, and advance the incoming cursor to 6 after making that result durable. The refusal is an event, separate from a dead letter. The global total must remain zero even after a second process opens the same store. A direct command with an invalid signature fails the whole submission.

**SYNC-PAGE-01** delivers the page in two parts with `--paged`. The second part depends on an envelope of the first one.

Treat a disputed rule as a review item. Add a new immutable version and rerun old versions during a compatibility window. Never update the expectations from a driver result. Live mixed-peer checks are separate commands described in the repository documentation.

## Model behavior without a Reactor

The independent [model runner](models.mjs) checks code-first reducers before peers exchange operations. It reads [Ledger](models/ledger.json), [Sprint](models/sprint.json), [Quota](models/quota.json) and [input defaults](models/defaults.json). Each case has a new driver process. Its first request opens a declared model. The runner sends only the requests and compares each answer with stored observations. A report records the case file SHA-256, driver name, step count, deliberate failure checks and first difference. Reports go to `target/conformance/models/<driver>`. Refuse a changed digest for any case release you have pinned.

```sh
cargo build --locked -p ph-conformance --example model_driver
node contracts/models.mjs --selftest
node contracts/models.mjs
cargo run --locked -p ph-cli -- cases contracts/models/sprint.json
node contracts/models.mjs --suite contracts/models/sprint.json \
  --driver 'other=["path/to/driver","--stdio"]'
```

Supply repeated `--driver` flags to compare ports in the same run. The default [Rust driver](../crates/ph-conformance/examples/model_driver.rs) and [TypeScript driver](../interop/model-driver.mjs) have independent implementations. In Rust, `lab/form` reads two fields from the action itself, because [the typed input already has the simple defaults](../docs/differences.md#documents). The TypeScript driver also accepts paths to code-first modules or self-describing Rust `.wasm` guests as arguments. For example, after `npm run build:workspace`, try this round trip.

```sh
node contracts/models.mjs --suite contracts/models/sprint.json \
  --driver 'rust=["target/debug/ph-rs","cases","--stdio"]' \
  --driver 'wasm=["node","interop/model-driver.mjs","target/wasm32-unknown-unknown/release/ph_sprint_example.wasm"]'
```

A file contains `format` set to `powerhouse.model-cases/1`, a unique `name` and a nonempty list of `steps`. Each step has `send` and `expect`. The runner adds the one-based `step` to the request. Reply with `{"step":1,"value":{"version":1,"global":{},"local":{},"dispatches":[],"error":null}}` using actual values, or `{"step":1,"driverError":"reason"}` for an unsupported case or host failure. Do not emit diagnostics on stdout.

| Request | Rules |
| --- | --- |
| `open`, `documentType`, `version` | Reset to the model's declared initial state. Copy both scopes for the initial snapshot. Use document ID `case` and branch `main`. |
| `apply`, `action`, `input` | Use the action's declared scope and validator. Count attempts from zero since open, including rejections. Attempt `i` uses action ID `case-i`, operation index `i` and decimal timestamp string `1700000000000 + i`. Capture ordered dispatches before executing child effects. |
| `upgrade`, `version` | Migrate current and initial state in order to the requested later version. Preserve local state as specified by the model. |

Every answer includes both scope states, the current model version, the ordered array of dispatches and an error. Use `null` for success, `{"kind":"invalid"}` for rejected input, or `{"kind":"domain","code":"..." }` for a model rejection. A rejected action leaves state unchanged and discards effects. A missing model, unavailable migration, crash, or unchecked step fails the run. These tests exercise the named models. The signed history suite above separately checks admission, persistence and recovery.

## Stored operations

The [operations runner](operations.mjs) sends actions to a real Reactor and compares what it stores. It reads the files under [operations](operations) and [drives](drives). They cover reducers that throw or return unusual values, refused signatures, late edits, and the two drive models. [The kit guide](KIT.md#operations-and-drives-profiles) has the requests and the rules.

```sh
cargo build --locked -p ph-conformance --example operations_driver
node contracts/operations.mjs --selftest
node contracts/operations.mjs
```

The default drivers are [Rust](../crates/ph-conformance/examples/operations_driver.rs) and [TypeScript](../interop/operations-driver.mjs). The Rust driver runs `lab/reducers` in its Node host, because a reducer in Rust cannot throw a value, and because [the result of a Rust model must fit its schema](../docs/differences.md#documents).

## Add a case

`node interop/contract-cases.mjs --record` sends the requests of new cases to the TypeScript driver and writes its answers as the expected results. It only creates files. It never changes one that exists, and never asks Rust. Without `--record`, it checks that TypeScript still gives every stored result.

1. Add the requests to [the script](../interop/contract-cases.mjs) and run it with `--record`.
2. Add the file with its digest and a new version to the [catalog](catalog.json).
3. Describe the rule in [KIT.md](KIT.md), and change the version in its commands.
4. Run `npm run test:contracts`. When Rust fails, fix Rust or report the difference. Do not change the expected result.

## Publish the kit

The kit has no release. Only the owner of the repository publishes one. The [workflow](../.github/workflows/contract-kit.yml) starts only by hand. It builds the archive on Linux, macOS and Windows and compares the bytes. With `attach`, it also adds the archive and its digests to a draft release with the tag `contracts-v` and the version. It creates the draft if there is none, and stops if the release is already published. A draft is not public, and its tag does not exist until somebody publishes it.

A new version of the kit also changes the start of [Get the kit](KIT.md#get-the-kit) if a release exists by then. The text in a published archive stays true, because it says when it was written.
