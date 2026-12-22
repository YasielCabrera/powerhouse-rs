# Powerhouse compatibility kit

**Candidate 1.0.0-rc.1** · Code-first definitions, signed histories and live GraphQL peers

This kit lets an independent implementation check its behavior against fixed examples and another implementation. It contains the rules, inputs, expected observations and controllers. Supply the executable drivers from the projects being tested. The kit does not load a model implementation or install packages.

## Run a port

Use Node 24.2 or later for these controllers. A driver can use any language. Run commands from the directory where the driver's executable paths resolve. Use an absolute path for `KIT` if your project lives elsewhere. Each run creates a fresh output directory.

```sh
KIT=/path/to/powerhouse-contracts-1.0.0-rc.1
node "$KIT/audit.mjs" --kit "$KIT" --expected "$INVENTORY_SHA256"
node "$KIT/qualify.mjs" --profile model --port ./my-port.json --out ./model-results
node "$KIT/audit.mjs" --report ./model-results/result.json
```

Compare the archive SHA-256 and inventory SHA-256 against a trusted release record **before executing the downloaded code**. Obtain the inventory digest separately. The inventory detects content changes and is not a publisher signature.

A port description names the commands accepted by a trusted developer or CI runner. Each command is an argument array. Paths resolve from the caller's working directory. Avoid secrets in these files. A driver has the local privileges of the person running it.

```json
{
  "format": "powerhouse.port/1",
  "name": "my-port",
  "model": ["./lab", "model"],
  "history": ["./lab", "history"],
  "client": ["./lab", "peer"],
  "server": ["./lab", "peer"]
}
```

Omit unused roles for a targeted run. Each selected profile requires all its roles on every selected port. Use `live.mjs` directly for a client-only or server-only port. With two complete descriptors the default run requires six model reports, four history reports and four live pairings.

```sh
node "$KIT/qualify.mjs" --port ./reference.json --port ./my-port.json --out ./matrix
node "$KIT/live.mjs" --client 'mine=["./lab","peer"]' \
  --server 'reference=["./reference","peer"]' --out ./client-test
```

## What a passing result means

This is a candidate contract for the cases listed in `catalog.json`. Its version, model definition format, model versions, protocol versions and implementation revisions are independent. Keep each released set of inputs immutable. Test both versions during a planned compatibility window. Report disagreement with the rule ID, original source revision, minimal input and first different observation. Changes require a reviewed new catalog or a negotiated protocol change. Do not generate expected values from the port being qualified.

These checks cover code-first models only. Application features such as accounts, protected drives, large file transfers, subscriptions and editor APIs require additional product tests. A result for one port does not imply a result for other builds, storage engines or model packages.

Each check writes a report. `result.json` lists the required rules, drivers, profiles, file names and SHA-256 digests. The offline checker verifies the inventory and selected invariants. A successful driver may still be dishonest. Publish the original source and build identity with your result so another team can rerun it. A timeout, unsupported observation or missing check fails the run.

## Process interface

Use UTF-8. Read one JSON object per line from stdin. Write one JSON object per line to stdout and flush. Keep diagnostics on stderr. Echo the integer `step`, which is a correlation token and may start above 1 or skip values. When an operation is unavailable return `{"step":7,"driverError":"unsupported operation"}`. EOF requests clean shutdown. Each call and shutdown must complete within 30 seconds. An abrupt restart kills the process without a shutdown request. Use the private directory in `PH_CASE_STORE` for persistent test data. Never read user credentials or open an existing user installation.

### Model profile

One process handles one file under `models/`. Each input is the contents of `send` plus `step`. Reply with `step` and `value`, where `value` contains `version`, `global`, `local`, `dispatches` and `error`. The driver receives no expected outputs. Field order in JSON objects is irrelevant. Array order, missing fields and explicit nulls are significant.

```json
{"step":1,"op":"open","documentType":"lab/sprint","version":1}
{"step":1,"value":{"version":1,"global":{"name":"","goal":"","tasks":[]},"local":{},"dispatches":[],"error":null}}
```

| Rule | Required observation |
| --- | --- |
| MODEL-OPEN-01 | `open` selects a code-first model and version. Reset current and initial state to independent copies of the declared defaults. Use ID `case` on branch `main`. |
| MODEL-REDUCE-01 | `apply` accepts `action` and `input`. Use its declared scope. The attempt number `n` starts at zero after open and advances even on rejection. The ID is `case-n`, the operation index is `n` and the timestamp is the decimal string for `1700000000000 + n`. |
| MODEL-FAIL-01 | A schema failure returns `{"kind":"invalid"}`. A model rejection returns `{"kind":"domain","code":"…"}`. Both preserve prior state and emit no effects. Success returns null for `error`. |
| MODEL-UPGRADE-01 | `upgrade` selects the requested higher `version` by applying the migrations to both current and initial state. Retain local fields according to the model. |
| MODEL-DISPATCH-01 | Report child requests from each action in the order produced before executing their effects. Reset the list before the next request. |

The case files supply transition examples. Definitions are in `definitions/` and `v1/definition.json`. Executable behavior is local to each port.

* `lab/sprint` sets a goal, renames the sprint, appends an unfinished task by ID and marks it done by ID. Duplicate tasks and completion of a missing task are domain failures.
* `lab/points-ledger` adds and removes entries identified by a nonblank ID. Require a nonblank label and whole points with a signed 32-bit total. Unknown IDs, duplicate IDs and invalid amounts return `LEDGER_ERROR`.
* `example/quota` subtracts minutes if sufficient time remains and emits `COPY_CHILD_DOCUMENT` with the attempt ID and `newId` of `entry-unsigned`. Toggling visibility changes only the local scope. Upgrading from v1 to v2 retains both counters and sets the global label to the document name or, in this case, `example/quota`. Opening v2 fresh uses its declared label.

### Signed history profile

The isolated fixture in `v1/ledger.json` contains a real GraphQL page. Keep its operation bytes, identifiers and signatures unchanged. Negotiate agreement for each real session. Each schedule uses two separate stores. The first reopens after receiving a valid page, then replays the duplicate. The second receives a modified page and reopens after the refusal.

| Request | Input | Return alongside `step` |
| --- | --- | --- |
| `reset` | `case`, `seed`, `store`, `documentId`, `definition` | Open an empty store. Return `implementation`, `revision`, `runtime`, `backend`, `signaturePolicy` set to `enforce` and the supplied `store` label. |
| `resume` | Same fields, new process | Reopen the same store and return the same metadata. |
| `deliver` | `page` | Verify each signature independently. Apply the page through the sync path. Return `signatureChecks` and `validation`. On failure include `errorClass`, `route`, `code`, `path` and `actionId`. |
| `observe` | `scope` | Return `state`, `hash`, `history`, `received`, `seen`, `acked`, `pending`, `pushed`, `refused` and `invalidEffect`. See `v1/expected.json` for exact shapes. |

**SYNC-ACK-01** requires the position of processed incoming work to survive a restart. Read `received` and `seen` from the next poll's `outboxAck` and `outboxLatest`. Read `acked` from the locally persisted outgoing confirmation. Capture `pending` from the outbox, `pushed` at the transport and `refused` from dead letters. The valid page uses ordinals 3, 4 and 6. The total is 2, received is 6 and acknowledged is 0. Duplicate delivery must not apply an edit twice or echo it to its source.

**SIG-02** changes the last signed points value to 3 without changing the signature. Keep the valid create and upgrade. Record the refusal event, classify the changed input as `HASH_MISMATCH` and advance the received cursor to 6 after that decision is durable. The refusal is separate from a dead letter. The global total remains zero after restart. `invalidEffect` is true if an altered entry was applied.

### Live profile

A server and each client run as separate processes. Start an HTTP GraphQL endpoint on an ephemeral IPv4 loopback port. The supplied `schemas/reactor.graphql` is the interface from Powerhouse commit `9d50bea2271f1350df2ad9ae87afeef76e9be629`. The original license accompanies it. `schemas/channel.graphql` contains the three operations used by this scenario. The controller does not add fields to the peer protocol.

| Request | Behavior and returned fields |
| --- | --- |
| `start` | Read `role`, `case`, `seed`, `driveType`, `model`, `version` and `branch`. Both roles return `implementation`, `revision`, `runtime`, `backend`, `signaturePolicy` of `enforce` and the signing DID in `key`. The server creates a drive and returns its ID in `drive` and URL in `endpoint`. A client receives those fields as inputs. Join the entire drive on main. |
| `resume` | Reopen the client in `PH_CASE_STORE`. Retain the signing identity, remote, delivery progress and offline edits. Return the same metadata as `start`. Use a distinct durable channel for each new store. |
| `create` | Create the given `model` and link it to `drive`. Return its `id`. |
| `write` | Submit `type` and `input` on `id` through a normal signed write. Wait for readability and return `actionId`. |
| `exchange` | Advance a client with a bounded sync attempt. A background poller can continue independently. Return `retry` and an optional diagnostic `reason`. A retry never counts as progress on its own. |
| `observe` | Return `document` for `id` or null if absent, and `channels`. Reverify signed content. No extra keys on a document or history entry. |

A document contains `id`, `branch`, `model`, `version`, global `state`, global `hash` and ordered global `history`. Each history entry contains `operationId`, `actionId`, `signer` (the app key), `type`, `input`, `error` and `denied`. Use explicit nulls for success. Resolve positional skips from the end of each stream, excluding superseded positions. Never compare unordered ID sets. Each channel reports the persisted incoming `received` and outgoing `acked` positions plus counts for `pending`, `held` and `failed`.

For these vectors the state checksum is standard Base64 over the protocol's SHA-1 digest of canonical UTF-8 JSON. The operation ID is the first 32 lowercase hex characters of the digest of `documentId:global:main:actionId`. The existing signature protocol separately verifies authorship and integrity.

| Rule | Required behavior |
| --- | --- |
| live.bootstrap | The client receives the drive's initial signed sprint edit. Verify state, checksum, signed order, drained queues and matching acknowledgements. |
| live.disconnected | With HTTP unavailable the client appends a task and reads it locally. At least one network request fails during the partition. |
| live.isolation | Stop the client. The server changes the goal without seeing the task. |
| live.reopen | Restore the original client's identity and pending work. |
| live.lost-reply | The proxy cuts the first successful response to a push carrying the offline action. The run fails if no such response is observed. |
| live.recovery | Reconcile the earlier task and later goal. Each appears once in its effective position. |
| live.progress | Complete the task on the client. Both peers must see it done and drain pending work. |
| live.late-join | A fresh client bootstraps without inheriting prior channel positions. Check all three histories and both cursor pairs. |

The checked barriers are recorded in `steps`. The restart and reply-loss checks appear in `participants`, `crash` and `wire`. At each settled barrier the caller's inbound position must match its peer's outbound confirmation and vice versa. Convergence must complete within the controller deadline. Actual network requests and signed identifiers vary between runs.

