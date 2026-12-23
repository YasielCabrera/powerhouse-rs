# Powerhouse compatibility kit

**Candidate 1.0.0-rc.2** · Code-first definitions, stored operations, signed histories and live GraphQL peers

This kit lets an independent implementation check its behavior against fixed examples and another implementation. It contains the rules, inputs, expected observations and controllers. Supply the executable drivers from the projects being tested. The kit does not load a model implementation or install packages.

## Get the kit

**No release of the kit existed yet when this version was made.** The [list of releases](https://github.com/YasielCabrera/powerhouse-rs/releases) shows if there is one now. Without a release, build the archive from a checkout of [powerhouse-rs](https://github.com/YasielCabrera/powerhouse-rs). This needs Node 24 and no Rust:

```sh
npm ci --ignore-scripts
npm run contracts:pack
```

The command writes `powerhouse-contracts-1.0.0-rc.2.zip` and `powerhouse-contracts-1.0.0-rc.2.sha256` to `target/bundles`, and prints both digests. `-- --output FOLDER` selects another folder. The same commit gives the same bytes on Linux, macOS and Windows. The command keeps a file that has the right content and never replaces another one.

When this version has a release, these commands download the archive and check it. They need `curl`, `unzip` and `sha256sum`. On Windows, run them in Git Bash. On a version of macOS without `sha256sum`, use `shasum -a 256` in its place.

<!-- download -->

```sh
VERSION=1.0.0-rc.2
RELEASE=https://github.com/YasielCabrera/powerhouse-rs/releases/download/contracts-v1.0.0-rc.2
NAME=powerhouse-contracts-$VERSION
KIT="$PWD/$NAME"
curl -fsSLO "$RELEASE/$NAME.zip" &&
  curl -fsSLO "$RELEASE/$NAME.sha256" &&
  sha256sum --check --ignore-missing "$NAME.sha256" &&
  unzip -q "$NAME.zip" &&
  INVENTORY_SHA256=$(grep /inventory.json "$NAME.sha256" | cut -d " " -f 1) &&
  node "$KIT/audit.mjs" --kit "$KIT" --expected "$INVENTORY_SHA256"
```

A command that fails stops the ones after it, so a changed archive is neither unpacked nor run. The last line must be `Verified kit` with a digest. The digests are on the same page as the archive, so they show a damaged or changed file, but not who published it. To check that too, build the archive from the commit that the release names, and compare your `.sha256` file with the downloaded one.

## Run a port

Use Node 24.2 or later for these controllers. A driver can use any language. Run commands from the directory where the driver's executable paths resolve. Use an absolute path for `KIT` if your project lives elsewhere. Each run creates a fresh output directory.

```sh
KIT=/path/to/powerhouse-contracts-1.0.0-rc.2
node "$KIT/qualify.mjs" --profile model --port ./my-port.json --out ./model-results
node "$KIT/audit.mjs" --report ./model-results/result.json
```

[Check the digests](#get-the-kit) **before you run downloaded code**. The inventory in the archive detects changed files. It is no signature of the publisher.

A port description names the commands accepted by a trusted developer or CI runner. Each command is an argument array. Paths resolve from the caller's working directory. Avoid secrets in these files. A driver has the local privileges of the person running it.

```json
{
  "format": "powerhouse.port/1",
  "name": "my-port",
  "model": ["./lab", "model"],
  "operations": ["./lab", "operations"],
  "history": ["./lab", "history"],
  "client": ["./lab", "peer"],
  "server": ["./lab", "peer"]
}
```

Omit unused roles for a targeted run. Each selected profile requires all its roles on every selected port. Use `live.mjs` directly for a client-only or server-only port.

| Profile | Role | Reports for each port |
| --- | --- | --- |
| `model` | `model` | 4 |
| `operations` | `operations` | 3 |
| `drives` | `operations` | 2 |
| `history` | `history` | 3 |
| `live` | `client` and `server` | One for each pair of a client and a server, so 4 for two ports |

A port without the drive models of Powerhouse can leave out `drives`.

```sh
node "$KIT/qualify.mjs" --port ./reference.json --port ./my-port.json --out ./matrix
node "$KIT/live.mjs" --client 'mine=["./lab","peer"]' \
  --server 'reference=["./reference","peer"]' --out ./client-test
```

## What a passing result means

This is a candidate contract for the cases listed in `catalog.json`. Its version, model definition format, model versions, protocol versions and implementation revisions are independent. Keep each released set of inputs immutable. A new case gets a new file and a new version of the catalog. The files of 1.0.0-rc.1 are in this version without a change. Test both versions during a planned compatibility window. Report disagreement with the rule ID, original source revision, minimal input and first different observation. Changes require a reviewed new catalog or a negotiated protocol change. Do not generate expected values from the port being qualified. The expected results come from TypeScript `6.3.0-dev.30`.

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
| MODEL-DEFAULT-01 | The default of an input field is a part of the definition, and the model does not add it. An action without a required field is invalid, also if the field has a default. The client that builds the action adds the defaults. |

The case files supply transition examples. Definitions are in `definitions/` and `v1/definition.json`. Executable behavior is local to each port.

* `lab/sprint` sets a goal, renames the sprint, appends an unfinished task by ID and marks it done by ID. Duplicate tasks and completion of a missing task are domain failures.
* `lab/points-ledger` adds and removes entries identified by a nonblank ID. Require a nonblank label and whole points with a signed 32-bit total. Unknown IDs, duplicate IDs and invalid amounts return `LEDGER_ERROR`.
* `lab/form` copies the input of `FILL` to the state: `tags`, `priorities` and `note`, and `window.days` as `days`. A value that the action does not have becomes null.
* `example/quota` subtracts minutes if sufficient time remains and emits `COPY_CHILD_DOCUMENT` with the attempt ID and `newId` of `entry-unsigned`. Toggling visibility changes only the local scope. Upgrading from v1 to v2 retains both counters and sets the global label to the document name or, in this case, `example/quota`. Opening v2 fresh uses its declared label.

### Operations and drives profiles

These profiles check what a Reactor stores for an operation. Other peers read the same row, so a difference stays visible. One process handles one file under `operations/` or `drives/`. Use a real store, sign every operation and enforce signatures. Memory is enough for the store. Trust each key, because no account service is available. Reply with `step` and `value`.

| Request | Meaning and value |
| --- | --- |
| `open`, `documentType`, `version` | Create an empty document. The later requests are for this one. Return the state as `global` and `local`. |
| `execute`, `actions` | Sign the actions and write them as one job of the local user. Each action has `scope`, `type` and `input`. Without an `offset`, its time is later than all earlier ones. An `offset` is the number of milliseconds after `open`. Return the result of the last action. |
| `receive`, `actions` | The same, but deliver the signed operations as a peer does. |
| `submit`, `documentId`, `documentType`, `operation` | Write the signed action of `operation` as it is, as a client request. Do not sign it again. Return its result. |
| `load`, `documentId`, `documentType`, `operation` | Deliver the signed operation as a peer does. A `CREATE_DOCUMENT` is for the document that its input names. |
| `state` | Return `global` and `local`. |
| `history` | Return the operations that count, in their order, as `document`, `global` and `local`. Each has `type`, `error` and `hash`. |
| `listing` | Return the nodes of the drive in their order, each with `id`, `name`, `kind` and `parentFolder`. |
| `replicate` | Deliver all stored operations to a second, empty Reactor as a peer does. Return its `state` and `history`. |

The result of an action has three fields. `refused` is null, or the reason why nothing was stored. `error` is the text that is stored on the operation, or null. `hash` is the state hash after the operation. It is null for a refused action and in the `document` scope. In an expected result, `{ "anyText": true }` stands for any text that is not empty.

| Rule | Required observation |
| --- | --- |
| ROW-VALUE-01 | The stored state is what `JSON.stringify` writes. A field with the value `undefined` is absent. `NaN`, an infinite number, and `undefined` in a list are null. A date is its ISO text. The state hash is for this state. |
| ROW-ERROR-01 | A reducer that throws gives an operation with an error, and the state does not change. The error is the message of an error object, or the text itself for a thrown string. Any other value gives `Action failed`. An error object without a message gives null. An invalid input gives the message of the validator. |
| ROW-SCHEMA-01 | A result that breaks the state schema is stored without an error, and later actions continue with it. |
| ROW-REFUSED-01 | A state that has no JSON form, such as a `BigInt`, is refused with `NOT_JSON`. Nothing is stored, and the next action works. |
| ROW-COPY-01 | A second Reactor that receives all operations has the same state, errors and hashes. This includes the operations with an error. |
| SIG-03 | A Reactor verifies the last signature of an action. The code of a refusal is in `refused`. An action that arrives again changes nothing. A client that uses the ID of another action gets `DUPLICATE_ACTION`. |
| ORDER-01 | A late operation takes its place in time. If more than 1,000 stored operations would move, it is refused with `EXCESSIVE_RESHUFFLE`. |
| DRIVE-ROWS-01 | `powerhouse/document-drive` stores the same errors, states and hashes. Its nodes are sorted by ID in the order of `localeCompare` for English. |
| DRIVE-NAMES-01 | `powerhouse/reactor-drive` lists equal names in one folder as `Docs`, `Docs (2)` and `Docs (3)`, by the time of their creation, if the entries arrive in this order. The kit has no rule for entries that arrive late. It stores folder changes without an error, also for a missing or a repeated folder. |

`lab/reducers` has these actions. Its definition has three more, `SPIN`, `HOARD` and `EXIT`, that no case uses. A port whose language has no `undefined` or `NaN` makes the stored result instead.

| Action | Effect |
| --- | --- |
| `BUMP` | Adds 1 to `count`. |
| `SET_TITLE` | Copies `title` from the input. Without it, the state has no `title`. |
| `ADD_ITEM` | Adds an item with `id` and `note`. Without a `note`, the item has none. |
| `REMOVE_NOTE` | Sets the `note` of the item to null. A missing item is an error of the language, with any text. |
| `DIVIDE` | Divides `count` by the input `by`. A division by zero is stored as null. |
| `CLEAR_SITE` | Sets `site` to an empty text, which is no valid URL. |
| `SCATTER` | Adds `extra` with a date, a map, a function, a symbol, `undefined`, `NaN`, an infinite number and a negative zero. |
| `OVERFLOW` | Sets `count` to a `BigInt`. |
| `FAIL` | Changes `title`, and then throws what `kind` says: an error of a type (`type`, `range`, `custom`, `plain`), an error without a message (`empty`), a declared error (`declared`), a text (`string`), or `null`, `undefined` and an `object`. |

`operations/signatures.json` uses `lab/points-ledger`, and `operations/late-edit.json` uses `lab/sprint`. A step with `repeat` stands for `count` actions whose offsets grow by `every`. The controller sends them all. `lab/reducers` keeps no live values between two actions: TypeScript can still see a `NaN` that it wrote before it reads the stored null, so no case depends on that.

### Signed history profile

The isolated fixture in `v1/ledger.json` contains a real GraphQL page. Keep its operation bytes, identifiers and signatures unchanged. Negotiate agreement for each real session. The `graceful` and `crash` schedules use two separate stores. The first reopens after receiving a valid page, then replays the duplicate. The second receives a modified page and reopens after the refusal.

| Request | Input | Return alongside `step` |
| --- | --- | --- |
| `reset` | `case`, `seed`, `store`, `documentId`, `definition` | Open an empty store. Return `implementation`, `revision`, `runtime`, `backend`, `signaturePolicy` set to `enforce` and the supplied `store` label. |
| `resume` | Same fields, new process | Reopen the same store and return the same metadata. |
| `deliver` | `page` | Verify each signature independently. Apply the page through the sync path. Return `signatureChecks` and `validation`. On failure include `errorClass`, `route`, `code`, `path` and `actionId`. |
| `observe` | `scope` | Return `state`, `hash`, `history`, `received`, `seen`, `acked`, `pending`, `pushed`, `refused` and `invalidEffect`. See `v1/expected.json` for exact shapes. |

**SYNC-ACK-01** requires the position of processed incoming work to survive a restart. Read `received` and `seen` from the next poll's `outboxAck` and `outboxLatest`. Read `acked` from the locally persisted outgoing confirmation. Capture `pending` from the outbox, `pushed` at the transport and `refused` from dead letters. The valid page uses ordinals 3, 4 and 6. The total is 2, received is 6 and acknowledged is 0. Duplicate delivery must not apply an edit twice or echo it to its source.

**SYNC-PAGE-01** delivers the same signed operations in two pages, with a restart between them. The second page names an envelope of the first page in `dependsOn`. A receiver applies it, because an earlier page had that envelope. After the first page, the total is 0 and received is 4. After the second one, the state and the history are those of a single page.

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

