# Compatibility and verification

**This is a code-first development build.** Its reference is the Powerhouse TypeScript API at `6.3.0-dev.30` and the [source checkout](https://github.com/powerhouse-inc/powerhouse/tree/9d50bea2271f1350df2ad9ae87afeef76e9be629) used for authoring, host and Connect fixtures. A second, [isolated installation](../interop/versions/previous/package.json) exercises mixed peers on `6.3.0-dev.29`. The suite checks behavior on named surfaces. A package with new runtime assumptions needs its own acceptance cases.

Use the [implementation map](implementation.md) to find a component, [the package guide](packages.md) to install code, and [the independent contract kit](../contracts/KIT.md) to evaluate a port. All source and generated work for these tests lives in the Rust repository or in private temporary directories. The reference checkout is a read-only input.

## What is compared?

| Area | Evidence and limits |
| --- | --- |
| Model authoring | [Unmodified declaration fixtures](../crates/ph-model-js/tests/checkout.rs), [reading list upgrade](../interop/reading-list.mjs), [Rust-to-npm package](../interop/npm.mjs) and [portable model cases](../contracts/models). Includes version migration, nested inputs, typed failures, defaults, signals and omissions. The [reducer cases](../interop/reducer-cases.mjs) compare thrown values, results outside JSON and broken state schemas with TypeScript in the Node, QuickJS and browser hosts. A definition by itself supplies no executable behavior. |
| Local Reactor | [Job and view tests](../crates/ph-reactor/tests), [commit interruption and failover](../crates/ph-store-pg/tests/crash.rs) and [PGlite journal tests](../crates/ph-store-browser/tests). Check guarded commits, cold replay, queue recovery, projections, stale owners, independent scopes and concurrent jobs. |
| Peer protocol | [Live pairings](../contracts/live.mjs), [relay](../interop/mesh.mjs), [replaced servers](../interop/replaced.ts) and [mixed releases](../interop/versions/matrix.mjs). Real Rust and TypeScript processes, dropped replies, abrupt restarts, late joins, rewind, channel acknowledgements, deletion and signed purge. |
| Authorization | [2,364 policy comparisons](../interop/policy-contract.mjs), [identity](../interop/identity-contract.mjs), [protected drives](../interop/protected.mjs) and [Renown enrollment](../interop/renown-directory.mjs). Covers group evidence, denial, revocation and later backfill. Tests use controlled authorities. |
| Reactor GraphQL | [Live HTTP comparison](../interop/reactor-api.mjs) checks 85 operations or error scenarios and 122 schema declarations. [Model graphs](../interop/model-schema.mjs) compare 232 declarations across Sprint, Board, Intake, Reactor Drive and Reactor Group. These are counts at the pinned reference. [Typed mutations](../interop/graphql-answers.mjs) store the same actions on both servers, with the input defaults of the model, for empty inputs and for the folders of a drive. |
| Clients and streams | [42 client observations](../interop/client-cases.mjs), [draft interchange](../interop/drafts.mjs), [signed online client](../interop/online.mjs), [SSE and WebSocket delivery](../interop/streams.mjs) and [change ordering](../interop/document-changes.mjs). A store-free client requires connectivity. |
| Drives and files | [Platform models](../interop/platform.mjs), [placement ordering](../interop/placement-contract.mjs), [typed file access](../interop/attachments.ts), [offline browser files](../crates/ph-connect/tests/files.mjs) and [backup/restore](../interop/deployment.mjs). Attachment availability is separate from document visibility. |
| Moving from TypeScript | [Server import](../interop/server-import.mjs) and [desktop import](../interop/desktop-import.mjs). The original packages write the PGlite and PostgreSQL stores. Covers drives, groups, undo, upgrades, protected and erased documents, attachments, grants, a stopped import and a second one. |
| Switchboard and extensions | [Server integration tests](../crates/ph-switchboard/tests), [host plugins](../interop/plugins.mjs), [the Portle plugin](../interop/portle.mjs), [registry](../interop/registry.mjs), [package import](../interop/import.mjs) and [GraphiQL](../interop/graphiql.mjs). Local fixtures stand in for commercial gates, provider accounts and public registries. |
| Optional services | [Analytics comparisons](../interop/analytics-contract.mjs), [every action of the Reactor piece, and the AI piece with a local provider](../crates/ph-switchboard/tests/workflow_pieces.rs), [each operation of the TypeScript workflow client](../interop/workflow-client.mjs), [five published Activepieces packages](../crates/ph-workflow/tests/activepieces.rs), [the piece input contract](../interop/piece-props-contract.mjs), [the forms of workflow blocks](../interop/block-forms.mjs), [the workflow and connection documents](../interop/workflow-documents.mjs), [the rules of conditions, dates, inputs and loops](../interop/workflow-rules.mjs), [MCP](../interop/mcp.mjs), [AI gateway](../crates/ph-switchboard/tests/ai.rs), [privacy](../crates/ph-privacy) and [routing](../crates/ph-router). Verify the specific adapters, provider behavior and operational policy needed by a deployment. |
| Connect | [Original UI](../crates/ph-connect-worker/tests/product/journey.mjs), [worker switching](../crates/ph-connect-worker/tests/connect/journey.mjs), [wallet sessions](../crates/ph-connect-worker/tests/protected.mjs), [offline site](../crates/ph-connect/tests/site.mjs), [recovery of a worker](../crates/ph-connect-worker/tests/recovery.mjs) and [of a packaged site](../crates/ph-connect/tests/recovery.mjs), [the move from a TypeScript site](../crates/ph-connect/tests/upgrade.mjs), [5,000 edits of one document](../crates/ph-connect-worker/tests/growth.mjs) and [Rust editors](../crates/ph-connect/tests/rust.mjs). Includes the TypeScript worker control, in-process control, Rust worker, router and online paths in Chromium, Firefox and WebKit. |
| Native applications | [Tracker](../interop/tracker.mjs), [embedded graphs](../crates/ph-desktop/tests/embedded.rs), [desktop Connect](../interop/window.mjs), [the native command and the downloads of its window](../interop/window-bridge.mjs), [installer checks](../scripts/verify-bundles.mjs), [the Powerhouse shell around Rust services](../scripts/verify-tauri.mjs) and [generated applications](../interop/tracker-starter.mjs). The native tracker, native workspace, OS webview and Powerhouse shell exercise distinct paths. The shell's sign-in runs its real page, helper and Rust service. A Playwright browser stands in for the shell's window and command bridge. |

### Boundaries to preserve

- Only structured code-first models are in scope. The default system registry includes Reactor Drive and Reactor Group. The model-authoring meta document, `powerhouse/document-model`, has no code-first port here. The other documents of its drive still synchronize. See [designs of document models](interop.md#designs-of-document-models).
- TypeScript ships its two drive models in the older stored format, which Rust does not load. Rust has its own implementation of both: the Reactor Drive, and the document-drive behind `node.documentDrive`. [Shared cases](../interop/drive-cases.json) record the rows, errors, hashes and listings of a real TypeScript Reactor. [The drive test](../interop/drive-cases.mjs) also imports a TypeScript file, synchronizes both types and merges concurrent edits. A document-drive sorts its nodes by id with `localeCompare`, which depends on the locale of the TypeScript host. Rust has the English order for ASCII ids. Other characters sort after ASCII, so an id such as `é` can give another hash.
- TypeScript also ships `powerhouse/workflow` and `powerhouse/connection` in the older stored format. Rust has its own implementation of both, and every server can store and synchronize these documents. [Recorded rows](../interop/workflow-documents.json) of the TypeScript reducers check the states and the errors. Two cases differ, because Rust does not keep the order of keys in JSON. A new configuration of a step or trigger that only changes this order does not set `updatedAt`. If the configuration of a Reactor connection has several unknown keys, the error names the first one in alphabetical order.
- A drive listing uses the names of TypeScript, `Docs`, `Docs (2)` and `Docs (3)`, and its order, by creation and then by id. Three differences remain:
  - TypeScript numbers equal names in the order in which rows arrive. After concurrent edits, two TypeScript peers can show different numbers and another order. Rust uses the time in each row, so all Rust peers show the same names. The ids, the folders and the names without a number are equal on every peer.
  - Rust leaves a file out when its document is missing, when the reader may not see it, or when the drive has no relationship to it. It also ignores that file when it numbers other names, because the number would show that the file exists. A reader with fewer permissions can see `Docs` where another reader sees `Docs (2)`.
  - The Rust client refuses an empty folder name and a move of a folder below itself. Rust accepts such a row from a peer, as TypeScript does. Folders in a cycle and nodes in a missing folder are in the full listing and not under the root.
- Rust reports a drive whose state differs at a peer, and TypeScript does not. Rust stores the rows and adds a `HASH_MISMATCH` dead letter to the channel. It can compare only the rows that it receives. After concurrent edits, it compares again only once both peers had an equal state, so it can miss a difference that starts there. See [drives from TypeScript](operations.md#drives-from-typescript).
- Rust keeps the operations of a document that it cannot apply, for each channel, and tries them again after a restart. TypeScript keeps them in a dead letter until someone retries it, and stops the document for all channels. Rust reports the dead letter with the types of TypeScript and adds `MODEL_UNAVAILABLE`, `FORBIDDEN` and `OUTSIDE_FILTER`. See [repair one document](operations.md#repair-one-document-of-a-channel).
- Rust stores the receipt of a finished job for 7 days, also across a restart. TypeScript keeps it in memory until the process ends. After that, both answer as for an unknown job. See [storage growth and cleanup](operations.md#storage-growth-and-cleanup).
- When a server refuses a push, a Rust client sends each document of it alone, so that only the refused one stops. A TypeScript client stops every document in the push. A Rust server refuses the whole push for one forbidden document, as TypeScript does.
- Rust lists a received operation with a bad signature as a `SIGNATURE_INVALID` dead letter for the operator of the receiving peer. TypeScript drops it and only emits an event. Neither tells the sender, because a TypeScript client would stop the document.
- Rust supports one document protocol: base-reducer 3 with signature 2. TypeScript also replays documents with base-reducer 1 and 2 and with legacy signatures. Rust has no replay rules for them, on purpose. It refuses such a document by name in a sync and an import, and a script [copies a drive in TypeScript](operations.md#copy-documents-of-an-earlier-protocol) to the supported protocol. [A test](../interop/earlier-protocol.mjs) covers both.
- TypeScript migrates its own older stores in place. Rust never changes a TypeScript store. It [copies the documents of a browser](connect.md#replace-a-typescript-site) when the user agrees, and a desktop app [refuses to start until an import](desktop.md#replace-a-typescript-desktop-app). Neither copies the application key, attached files or processor data.
- `ph-rs` has the command names of the TypeScript CLI, but not all of its commands and options. The [command map](commands.md) lists each one. A command that Rust lacks fails and names the closest one.
- Rust offers the MCP tools that write only on a loopback address, unless `mcp.allowWrites` or `PH_MCP_ALLOW_WRITES` says otherwise. TypeScript always offers them. See [MCP tools](operations.md#mcp-tools).
- Rust connects to a peer over plain HTTP only on the same computer or with `allowInsecureHttp`. TypeScript accepts every address. See [connections between servers](operations.md#enroll-a-client-and-synchronize-a-private-drive).
- A sync channel belongs to an address, as in TypeScript, and the first signed-in user takes a channel that was opened anonymously. Three details differ. Rust ignores the letter case of the address. A push also takes such a channel, because Rust checks the access to the drive for a push too. Rust checks the owner on every server, and TypeScript only on one that checks permissions.
- An administrator can repair a channel over GraphQL. TypeScript offers these calls only inside its own process.
- Rust accepts at most 100,000 operations in one push by default. TypeScript has only the body limit. See [request limits](operations.md#request-limits).
- Rust reports the signature codes of TypeScript, and [shared cases](../interop/signature-cases.mjs) record the decisions of a real TypeScript Reactor. These differences are known. See [refused signatures](operations.md#refused-signatures).
  - Rust refuses an action with more than 16 signatures, or with an entry in the list that does not have the five fields of a signature. TypeScript reads only the last entry and has no maximum.
  - Rust accepts only documents that require v2 signatures, so `UNSIGNED_IDENTITY` never occurs. It has no mode that logs a bad signature and accepts the action.
  - Rust refuses a delegation whose carrier names another issuer than its statement or fills the unused fields, and one for another document or workflow.
  - A client action that repeats an id and also has a bad signature gets the code of the bad signature. TypeScript can report `DUPLICATE_ACTION`.
  - When the signer of an operation from a peer is not trusted, that document waits on the channel. TypeScript skips only that operation.
- Rust and TypeScript refuse a new edit that moves more than 1,000 operations. Rust does not count the operations that the same peer sent earlier, so that a new replica can get the history of a deployment with a higher limit. TypeScript counts them. See [how late an edit may be](interop.md#how-late-an-edit-may-be).
- An erasure isolates each failure as TypeScript does. Two details differ. Rust tries a document that `failed` again by itself, and TypeScript does so only when its purge succeeded after all. In Rust a drive waits for a failed member, and in TypeScript it does not. See [an erasure that does not finish](operations.md#an-erasure-that-does-not-finish).
- The inspector describes a connection with the fields of TypeScript and adds `lastError`. Rust exchanges in one step, so `receivingPages` is always false and `reconnecting` does not occur. TypeScript keeps an unreachable peer in `reconnecting` or `error`. See [why a peer does not sync](operations.md#find-out-why-a-peer-does-not-sync).
- The router for several servers is a supported public API. It refuses a document that no backend has, where TypeScript selects a backend, and a watch reports a failed backend and follows it again. A few operations of the TypeScript router are missing. See [ph-router](../crates/ph-router/README.md#differences-from-typescript).
- Of the Reactor Monitor, only viewing a remote Rust server is in scope. The host builder, the routing panel and managed servers are for TypeScript. The inspector lists both types of drives, and an unknown remote is `NOT_FOUND`. See [Reactor Monitor](operations.md#view-a-server-in-reactor-monitor).
- An external GraphQL federation gateway is not supported. Rust refuses a package that declares `schema.entity(...)`, which TypeScript serves. See [GraphQL federation](packages.md#graphql-federation).
- Rust and TypeScript share wire behavior through GraphQL. They do not generally share database files, internal class instances, package loaders, React components or a process scheduler. Transfer a collection via sync and [rehearse rollback](operations.md#move-one-collection-between-servers). Only use a logical backup with a compatible Rust store and deployment.
- Rust refuses the store of a TypeScript server, because it cannot read the format. See [move the documents](operations.md#move-the-documents-of-a-typescript-server).
- Rust stops when its port is in use. TypeScript tries the next 20 ports. See [a port that is in use](operations.md#a-port-that-is-in-use).
- A host file without an address listens on `127.0.0.1` in Rust and on every interface in TypeScript. A Rust host on a network address needs a sign-in. Rust refuses secrets in a host file, and settings of a server that it cannot follow without a loss. See [settings of a host file](operations.md#settings-of-a-host-file).
- One Rust server at a time writes to a store, and a second one waits for it. TypeScript has no lease on a PostgreSQL store. See [one writer for each store](operations.md#one-writer-for-each-store).
- While the database is away, a Rust server answers GraphQL with status 503 and `STORE_UNAVAILABLE`, where TypeScript answers with 200 and an error. It stops when another process had its lease in the meantime.
- Rust and TypeScript both run a job again after a failure, up to 3 times by default. TypeScript does so for every error that it does not know as final. Rust does so only when the model process ended or ran out of time, and it keeps the count after a restart. See [temporary failures](operations.md#temporary-failures).
- Rust refuses some GraphQL requests that TypeScript accepts. It limits the size and estimated cost of a query, the subscriptions on one WebSocket, the subscriptions of packages and the connections of the server. TypeScript has only the 50 MB body limit and the timeouts of Node. The defaults leave room for the TypeScript clients. See [request limits](operations.md#request-limits).
- Rust refuses web pages of another origin until `server.origins` lists them, and a loopback or `OPEN` server refuses host names that it does not know. TypeScript accepts both, and it always trusts forwarded headers, which Rust does only with `server.trustForwardedHeaders`. See [addresses, browsers and proxies](operations.md#addresses-browsers-and-proxies).
- Rust refuses a token without an end time, a token with more than 7 days left, and a token for the address of another server. TypeScript accepts the first two, and refuses every token that names an audience. See [which tokens a server accepts](operations.md#which-tokens-a-server-accepts).
- Rust always checks the credential behind a token. It refuses `SKIP_CREDENTIAL_VERIFICATION=true` and a `RENOWN_SOURCE` that TypeScript does not know, where TypeScript falls back to `remote`. `RENOWN_SOURCE=self` also needs the list of accounts in `node.renownDirectory`. See [the credential checks of a TypeScript server](operations.md#move-the-credential-checks-of-a-typescript-server).
- With `offlineCredentials`, Rust accepts a kept credential only until the end that its wallet signed. TypeScript also accepts it after that date while the Renown service is away. See [a private server](operations.md#run-a-private-server-on-your-own-computer).
- `ph-rs login` replaces an earlier sign-in, and it stops when the service reports a status other than `pending` or `ready`. `ph login` asks for a logout first, and it waits until the timeout. `ph-rs` uses the key file of the TypeScript tools only after an import. See [sign in with a Renown service](operations.md#sign-in-with-a-renown-service).
- The answers of GraphQL differ in a few cases. See [GraphQL answers that differ](#graphql-answers-that-differ).
- Some queries for analytics have another result. See [analytics that differ](#analytics-that-differ).
- Rust protects a document without permissions of its own by default. TypeScript opens it to every caller. A server that takes its policy from the TypeScript variables warns until `DEFAULT_PROTECTION` is set. Rust also refuses to start when `.env` or `powerhouse.config.json` cannot be read, where TypeScript continues without the file. See [server settings](operations.md#where-a-server-reads-its-settings).
- Rust passes a JavaScript reducer the stored JSON state for every row. TypeScript keeps the live state until it reads a stored copy, so a later reducer can still see a value that JSON changes: `NaN`, an `undefined` list item, a `Date` or a `Map`. Such a reducer, for example one that adds to a `NaN` count or calls a method of a stored `Date`, can compute another state or fail in Rust. A state with an unpaired surrogate fails the job in Rust. JavaScript engines word their own errors differently, so a QuickJS or non-Chromium browser host can store another text than Node for the same engine error, as TypeScript does in those browsers.
- Rust never repeats the call of a workflow step that may have worked, unless the step, the piece or a person allows it. After a timeout or a lost worker, such a step is `INDETERMINATE`. Its retry and `error` branch do not apply, and a rerun needs a confirmation. TypeScript uses this state only for unconfirmed writes to the reactor or the store of a piece, follows the retry and the `error` branch after any other timeout, and reruns without a confirmation. The `effect` of a step, `settleWorkflowStep` and `repeatIndeterminate` do not exist in TypeScript. See [unknown outcomes](operations.md#settle-a-step-whose-outcome-is-unknown).
- Rust refuses to run workflows with the `OPEN` policy or without an administrator. A local TypeScript server runs them without a sign-in. See [run the first workflow](operations.md#run-the-first-workflow).
- [Workflow documents](operations.md#run-workflow-documents) run in Rust only after a setting turns it on, because a server from before this feature could already store them. Other differences from TypeScript:
  - The [sign-in of a connection document](operations.md#sign-in-with-oauth2) needs the access of the person again when the browser comes back. The page after a failed sign-in shows no text of the provider, and `oauthAttempt` has the reason. The server refreshes only tokens that its own sign-in stored. The secret of an app in the settings goes only to the `tokenHosts` of this app. TypeScript does not check the person again, shows the text, refreshes every token set and sends the secret to the address that the piece and the document give.
  - `checkConnection` does not change a connection that somebody revoked while the check ran. TypeScript writes the result over it. Both ask for `READ` and `WRITE` of the connection.
  - A test of a draft needs `WRITE` for the workflow, because the test changes the document. In TypeScript `READ` is enough. In both, the caller must be able to read each connection of the block, and the test has the access of the caller. If a step reads a value that the last test of another block has only redacted, its test is a failed run in Rust. TypeScript refuses it without a run.
  - `blockResolutions` compares a block with the installed pieces only, because this server never downloads one.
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
  - The OAuth fields for the connections of the settings, and options that a piece reads from the Reactor, are only for administrators. TypeScript reads such options with the access of the caller.
  - Administrators see every run, also one with data of a document whose signed policy hides it from them. Everyone else needs the same access to the documents of a run as in TypeScript. A run that did not record its documents is only for administrators. The result of an action hides the data of documents that the caller cannot read.
  - The token in the address of a webhook or a waiting run is replaced in every other field.
- A repeated webhook delivery can start a run again when `retentionDays` has removed the first run, even if `dedupeTtlSeconds` is longer. TypeScript keeps the ID for the full time. See [deliveries](operations.md#deliveries-that-start-a-workflow).
- A core webhook of a parked workflow goes on to accept deliveries in Rust. Each one leaves a `CANCELLED` run. TypeScript removes the webhook when it parks the workflow and then answers 404. Only a delivery that arrives at that moment gets the answer that Rust gives. See [deliveries](operations.md#deliveries-that-start-a-workflow).
- An `approvers` setting that has a value but gives no address fails the step in Rust. TypeScript then lets everyone decide who may change the workflow. See [approvals](operations.md#decide-who-approves).
- A run of a workflow has [limits for its step records](operations.md#conditions-dates-and-loops) in Rust. At a limit, its loops fail. TypeScript has no such limit.
- A workflow run that goes on after a pause or a restart gets the real values of its secrets, which Rust stores encrypted until the run ends. TypeScript has only the redacted history then, and fails the step. See [secrets in workflows](operations.md#secrets-in-workflows).
- A run of a core webhook can be rerun in Rust when its only secrets were credential headers, because the steps got `[redacted]` for them the first time too. TypeScript refuses this rerun.
- An approval, a delay or a wait for a webhook works in the body of a loop in Rust. TypeScript refuses it.
- Rust sorts the fields of an object by name. So a text that contains an object, such as the error of a condition or `{{trigger.payload}}` in a sentence, can have the fields in another order than in TypeScript.
- Rust keeps the unfinished runs of a workflow that was removed until somebody with a grant or an administrator cancels them. TypeScript cancels such a run when it resumes. See [workflow changes](operations.md#change-a-workflow-that-has-unfinished-runs).
- Rust asks for a confirmation before new settings open documents that were protected. TypeScript applies the settings of each start without a check. See [access settings](operations.md#change-the-access-settings).
- Rust refuses every write to a document whose model is not installed, also the ones that need no reducer, such as a rename or a deletion. See [missing models](operations.md#models-that-change-or-disappear).
- A Rust host gives a processor only the operations of documents in its drive, of the drive itself and of purges. TypeScript gives it each operation that matches the filter. Rust also lists the processors of a drive whose factory threw, delivers an operation without `resultingState` if the model is missing, and does not supply the `document-indexer` read model. A write through `dispatch` is checked as an anonymous write, where TypeScript does not check it. See [processors](packages.md#write-a-processor).
- Package code gets a part of the TypeScript host, and an error names a member that is missing. TypeScript gives it every object of the server. The authorization services answer only for the caller of the current request, where TypeScript answers for any address and at any time. `documentPermissionService` also applies the rules of the `auth` subgraph, which TypeScript leaves to the caller. Rust computes readable documents for each query, and TypeScript maintains a table. A package schema has only the shared types that it names, and a package cannot resolve their fields. See [what package code can use](packages.md#what-package-code-can-use).
- Each package runs in processes of its own, with limits for time and memory, and TypeScript runs it inside the server. So it has only the [environment variables that the operator lists](operations.md#give-variables-to-a-package) and [tables that other packages do not share](packages.md#store-tables). Its resolvers and routes read [the headers of a request](packages.md#read-the-headers-of-a-request) without the credentials of the caller. For a WebSocket they get the headers of the connection, where TypeScript gives the `connectionParams`. An error of a resolver keeps its message and `extensions`, but [not every code and size](packages.md#throw-an-error-from-a-resolver). TypeScript changes nothing in them.
- A running Rust server never downloads a package. The operator approves each one with [`ph-rs package add`](packages.md#add-a-published-package-to-a-server), and `installPackage` answers `BAD_USER_INPUT` for another name. TypeScript downloads any name from its registry, also at the start with `PH_PACKAGES`. Rust adds the mutation `reloadPackages`, and `installPackage` replaces an installed package after the operator approved another version. TypeScript refuses it as already installed. A package with a workflow piece or a lifecycle plugin needs a restart. In TypeScript `installPackage` loads only the document models of a package, and Rust also starts its subgraphs, processors and jobs.
- `ph-rs dev --watch` [replaces one package under development](packages.md#reload-a-package-while-you-edit-it) in a running server, like `ph reactor --watch` in TypeScript. It works only on a loopback address, and a workflow piece or a lifecycle plugin restarts the server.
- When the schemas of two packages conflict, Rust serves only the subgraph that comes first in the settings and names both packages. In TypeScript each package keeps its own endpoint, and the combined schema can fail as a whole. See [packages that fail at startup](operations.md#packages-that-fail-at-startup).
- Connect with the Rust worker shows a reason where Connect with the TypeScript worker reloads or stays silent: an account that the site does not verify, a store that does not open, and a refused inspector control. Only the users' own Clear Storage and Restart Worker work without `allowAdmin`, where TypeScript permits every control. Clear Storage also works on a worker that stopped after a storage error, where TypeScript asks for a reload first. The database explorer lists no tables. SQL of a page can only [read the processor tables, within limits](connect.md#read-processor-tables-in-an-editor), where TypeScript runs any statement. In Chromium, a browser profile can hold about 127 MiB of operations and the same amount of attachments. See [the local store](connect.md#restart-clear-and-inspect-the-local-store).
- A build of a Rust Connect site stops at a setting that it cannot apply, such as Vetra Studio or an image that does not exist. TypeScript supports the first one and skips such an image. The base path is fixed at build time, where TypeScript can also set it when a container starts. See [refused settings](connect.md#settings-that-a-build-refuses).
- [The workflow screens](connect.md#edit-and-run-workflows) are part of a Rust Connect site only if they are on when it is built. TypeScript always has their code and turns them on with the public settings. The Rust models check each edit, where TypeScript uses the older models of the npm package.
- A deployment of a Rust Connect site can change [the settings that nothing else depends on](connect.md#change-the-settings-of-one-deployment). The server does not start with another key or a wrong type. The TypeScript container accepts every key.
- [The policy of the Connect pages](connect.md#limit-what-the-pages-can-load) is a header, permits inline scripts by digest and stops other sites from framing Connect. The TypeScript build has a tag with `'unsafe-inline'` and no rule for frames. Add a site that embeds a Rust site to `frame-ancestors`.
- [The native command of a desktop window](desktop.md#open-a-page-in-the-system-browser) opens one page for each click, also accepts the other loopback addresses, and refuses an address with a user name or a password. The command of the Powerhouse shell has no limit for a click and accepts such an address. The window has none of the other commands of that shell.
- An app from `ph-rs run HOST build --tauri` keeps its address, database, site, replay rules and administrators, whatever its environment contains, and names each setting that it ignores. See [the settings of the person](desktop.md#settings-of-the-person-who-uses-the-app). In TypeScript, such a variable of the computer also reaches the service of the app.
- A desktop app without the Powerhouse shell [shows a start error in a dialog, and its log leaves out details that can quote a document](desktop.md#start-log-and-error-message). The published shell shows the error on its sign-in page or only in its log, and its log also has the console of the page.
- A desktop app without the Powerhouse shell [opens only `.phd` and `.phdm` files](desktop.md#open-documents-from-the-file-manager) of up to 64 MiB, and has no updates and no tray. The published shell passes each file with these extensions to Connect without a limit.
- A desktop window saves [each download through the dialog of the system](desktop.md#save-a-download). In a browser, TypeScript uses `showSaveFilePicker` where it exists, and the window hides that function.
- The packages of a Rust Connect site are fixed when it is built. TypeScript also installs packages from a registry in the running site. See [the packages of a site](connect.md#the-packages-of-a-site-are-fixed).
- The list of a drive in the Rust browser worker leaves out a file until its document arrives. The worker then reports the drive as updated, so that a page reads the list again. TypeScript lists the file before its document.
- The Rust browser worker keeps the [sync status of a document](connect.md#sync-status-of-a-document) over a restart and gives it to a new tab. The TypeScript worker starts without one, also when an edit waits. Rust does not send the events 20001 to 20004, which follow the sync of a single job. No part of Connect listens to them.
- The worker of a Rust Connect site syncs only with [the servers that the site permits](connect.md#permit-other-servers), and shows the origin that it refuses. TypeScript syncs with every address.
- A Rust Connect site needs [a browser with module shared workers](connect.md#supported-browsers) for local documents, and otherwise offers its online mode. TypeScript can also run the Reactor inside the page.
- The Rust browser worker supports [the interval, the retry delays, the request timeout, manual polling and the start time of a remote](connect.md#when-a-remote-syncs). Another option that is not the default is an error. TypeScript also has queue limits, session remotes and a binding at creation. The default interval is 3 seconds, or 2 in TypeScript, and the default request timeout is 15 seconds, or 60 in TypeScript, where 0 also turns it off.
- A start time filters only what a client sends, on both sides. A TypeScript server also uses the time in a `touchChannel` request for what it sends. A Rust server ignores that time and sends everything, and the client drops what it has.
- When a server does not answer, the Rust browser worker still adds a drive, and the drive syncs later. `sync.add` of TypeScript fails, and the drive must be added again.
- The Rust browser worker forgets a new drive that a server refuses. TypeScript keeps its record and tries it again at the next start.
- Node is required for Node-based packages, the optional Hypercore bridge and the reference tools. A React editor or browser app needs a web engine. Code relying on undocumented host objects, custom native modules or another runtime's build hooks needs an adapter. Use [approved exports](packages.md#mount-a-package-with-several-roles), lock dependencies and test the actual package. The Node host executes trusted code.
- The main rehearsal platform is macOS on Apple Silicon. Every pull request also builds the workspace on Linux x64, macOS arm64 and Windows x64. It runs the `core` profile on Linux x64 and the Rust tests on Windows x64. Debian 12 arm64 under X11 was exercised for the native workspace, React editor and staged Debian installs. Windows installer execution, public signing, notarization, live cloud credentials, operating-system auto-update and long-duration production load remain separate release checks. WebKit in Playwright and the macOS OS webview are distinct targets.
- All shipped examples use development data. The security cases exercise expected authorization decisions. They do not constitute an independent security assessment, compliance certification or proof of erasure from downstream backups.

### GraphQL answers that differ

For invalid requests, reads of missing documents and errors that a model declares, a Rust server gives the same codes and HTTP status as TypeScript. The text of a declared error is the same too, and the text for a missing document is always `Document not found: <id>`. [The comparison](../interop/graphql-answers.mjs) sends the same requests to both servers. This table has the answers that are known to differ, and why. `INTERNAL` stands for `INTERNAL_SERVER_ERROR`.

| Request | TypeScript | Rust | Reason |
| --- | --- | --- | --- |
| Read a deleted document, also with a typed query or with `get` in package code | `NOT_FOUND` by default. The state at the deletion with `REACTOR_DOCUMENT_DECISIONS=true` | Always `NOT_FOUND` | A client must not show a deleted document. Both keep the history in `documentOperations`, and `documentServed` is true, so that a peer can fetch the deletion. |
| Write to a deleted document with `execute` or `executeAsync` | Stores the action | `INTERNAL`, `Failed to execute actions: Document not found: <id>` | The client cannot read the document, so it would not see the result. |
| `evaluateActions` on a deleted document | `allAllowed` is false | `NOT_FOUND` | It answers like the other queries of a client. |
| Rename, delete or edit a missing document, or create one below a missing parent. `evaluateActions` or a list of relationships for a missing document | `INTERNAL` | `NOT_FOUND` | The client can tell a missing document from a failure of the server. |
| `execute` on a missing document | `INTERNAL`, `Failed to execute actions: Document <id> not found` | `INTERNAL`, `Failed to execute actions: Document not found: <id>` | One text for all missing documents. The TypeScript browser client looks for this one. |
| `executeAsync` or `executeBatch` on a missing document | A failed job | An error, `INTERNAL` for `executeAsync` and `NOT_FOUND` for `executeBatch` | Permissions are checked before a job starts, and a missing document has none. |
| `findDocuments` below a missing parent | An empty list | `NOT_FOUND` | An empty list would say that the parent exists. |
| A page limit below 0 in `findDocuments`, `documentModels` or `documentOperations`. A limit of 0, a cursor of another form or a negative `sinceRevision` in `documentOperations` | A list: empty, complete or without its last items | `BAD_USER_INPUT` | The request has a mistake, and the list would hide it. |
| An empty ID, or one that is too long | `NOT_FOUND` | `BAD_USER_INPUT` | No document can have such an ID. |
| `addRelationship` or `removeRelationship` with a missing target | Succeeds | `NOT_FOUND` | A relationship to nothing gives a parent a child that nobody can open. |
| `removeRelationship` from a document to itself | Succeeds | `OPERATION_REJECTED` | No such relationship can exist. |
| `addRelationship` from a document to itself | `INTERNAL` | `OPERATION_REJECTED` | The document refuses it, not the server. |
| An action with an unknown scope | Stored | `INTERNAL`, `Failed to execute actions: unknown scope` | No reducer and no permission rule covers such a scope. |
| An action with an unknown type | Stored without an error | Stored with the error `undeclared operation <type>` | The history shows that the action did nothing. |
| An action with an invalid signature | `INTERNAL`, `Failed to execute actions: Invalid signature …` | `InvalidSignatureError` with the same reason | Peers and clients can tell it from a failure of the server. |
| `createDocument` with an unsigned document whose state has no default `auth` part | Creates the document | `SIGNED_ACTION_REQUIRED` | Only a signed action may choose the permissions of a document. |
| `createDocument` with an operation that is not valid | Ignores it | `BAD_USER_INPUT` | A part of the import would be lost without a message. |
| A sync call for the channel of another user | `FORBIDDEN` | `ChannelOwnerMismatchError` | A Rust peer keeps its operations and tries again. After `FORBIDDEN` it gives them up. |
| The same action again | `INTERNAL`, with `[DUPLICATE_ACTION]` in the text | Succeeds and stores nothing | A client can repeat a request after it lost the answer. |
| The `_empty` field of an input without fields | Stored in the action | Not stored | The schema needs the field, and the model does not have it. |
| A database or file error in a resolver | The text of the error | `Internal server error`, and the text in the log | The text can contain paths, addresses and table names. |
| A store that does not answer | Status 200 and an error | Status 503 and `STORE_UNAVAILABLE` | A proxy and a client can see that a later try can succeed. |
| A write whose signer cannot be checked, because the service for it does not answer | A failed job after 4 attempts | Status 503 and `TRUST_UNAVAILABLE` after 2 seconds, or after 5 when the service holds the connection | The operations are not lost. A sync client sends them again. |
| A query that is too large or costs too much | Runs | `QUERY_TOO_COMPLEX` | One caller cannot block the server. See [request limits](operations.md#request-limits). |
| A request with the hash of a persisted query instead of its text | `PERSISTED_QUERY_NOT_FOUND`, and the client sends the text once | `BAD_REQUEST` with status 400 | Rust does not store queries. Turn persisted queries off in the client. |

The text of a syntax or validation error comes from the GraphQL library, so its words differ. Other texts can differ in their words too, and a Rust text has no prefix such as `Failed to fetch document:`, except in `execute`, `executeAsync` and `findDocuments`.

### Analytics that differ

For the same rows, Rust and TypeScript return the same periods, values and labels, except in the cases below. The [analytics comparison](../interop/analytics-contract.mjs) uses the browser store of TypeScript. The store of its server is another class with the same rules. The comparison stores the same rows in both, runs the same queries, and checks the result of each side for the cases of this table.

| Query | TypeScript | Rust | Reason |
| --- | --- | --- | --- |
| No `start`, and the first row that was stored is not the earliest | Begins at the first stored row. The sum still includes the earlier rows | Begins at the earliest row | The order of the writes must not decide which periods the answer has. |
| No `start`, and a value that is spread over a time, which ends after the `end` of the query | Goes on until the value ends | Stops at `end` | The caller asked for this end. |
| `*` or a list such as `web,mobile` in the `select` of a dimension | Finds no rows | Finds the rows of each path that matches | The path syntax of TypeScript has both forms, but its store compares them as plain text. |
| Two dimensions whose paths have labels | Both have the label of the last one | Each path has its own label | One label would be wrong. |
| One path in two dimensions, such as `team` and `area` | Counts a row once for each of these dimensions, so the values are too large | Counts each row once | A value must not depend on the dimensions of other rows. |
| A `start` or `end` that is not a date | Ignores it | `BAD_USER_INPUT` | The answer would have other periods than the caller asked for. |
| A currency conversion without a `start` and without a price for a period | `value` is `null`, with a GraphQL error for each such value | `value` is `null` | The other periods are complete, and many clients drop an answer with errors. |

The `analyticsStore` of a package differs too:

- In a resolver, Rust gives it the rights of the caller, and it can write only in a mutation. TypeScript checks neither. `onSetup` of a subgraph cannot write either.
- `getMatchingSeries` sorts the rows by their start and has no row numbers in `id`. TypeScript sorts them in the order of the writes. In both, the answer has every row before the `end` of the query. In Rust, it must also fit in one message to the package, 16 MiB by default.
- A listener for a source in another process runs after the write has returned, and its error does not reach the writer. See [watch an analytics source](packages.md#watch-an-analytics-source).
- With the setting `analytics: true`, a Rust server also has [rows for its documents](operations.md#analytics).

### MCP tools that differ

[The MCP check](../interop/mcp.mjs) sends the same calls to a TypeScript endpoint and to this port. It compares the names of the tools and the error codes. It fails for a new difference and for one of these that is gone:

- Rust has no `getCodegenStatus`. It reports the state of the TypeScript code generator, and Rust has no such generator.
- Rust gives a code when a tool is unknown (`NOT_FOUND`) and when an argument is missing or has a wrong type (`INVALID_ACTION`). TypeScript answers with the text of its MCP library.

These differences are on purpose too:

- The [tools for workflows](operations.md#mcp-tools-for-workflows) belong to `/mcp` here, and to the assistant of Connect in TypeScript. They have no `switchboard` argument or field, because the client already chose the server. `getConnectors` finds words in any order and does not forgive typos. `checkConnection` counts as a tool that writes. A connection of the settings has a status, but no list of missing values.
- Only an administrator can use `addDrive` and `deleteDrive`. TypeScript asks for the permission to create a document or to write to the drive.
- `addDrive` creates a `powerhouse/reactor-drive`, and TypeScript a `powerhouse/document-drive`. `getDrives` of Rust lists both types.
- Rust offers `addRemoteDrive` with the [address rules of peers](operations.md#mcp-tools). A TypeScript server leaves it out unless its host lists the allowed addresses.
- `addRemoteDrive` refuses a link to a drive that the server already has. TypeScript connects it, and then sends its own operations to that address too.
- When a drive cannot file a new document, `createDocument` of TypeScript deletes the document again. Rust keeps it and names it in the error.
- The instructions of the server describe the tools that Rust has.
- The [tools that write](operations.md#mcp-tools) are off by default on a network address, and a refusal has a hint.

## Reproduce the checks

Use a clean SDK checkout, Node 24 with npm, rustup and the [desktop prerequisites](desktop.md#platform-requirements). `rust-toolchain.toml` selects the compiler and the Wasm target. Run commands from the SDK root. The full Cargo build includes native UI dependencies even if the display tests are not selected.

```sh
npm ci --ignore-scripts
npm run check
npm test
npm run test:contracts
```

`npm run check` runs TypeScript checking, formatting checks and workspace Clippy with all features and targets. `npm test` builds the binaries, examples and Wasm guests, runs Rust tests and JavaScript host tests, exercises the original proof and runs portable model and history checks. `npm run test:contracts` includes the live client/server matrix and independently audits the reports. The [test runner](../scripts/verify.mjs) records exit status and elapsed time for every selected step in `target/verification/verify-*.json`. For a step that runs only ignored tests, the output and this file name each test that ran, and the step fails if there was none. Require `complete: true` and every selected status to be `PASS`. A partial run cannot qualify an omitted profile.

| Profile | Extra setup |
| --- | --- |
| `build` | Compile the workspace, model guests, Rust web editor, QuickJS bundle and definitions. |
| `core` | Includes model hosts, store contracts, local Reactor, portable cases and intentional failure controls. |
| `rust`, `hosts` | The two halves of `core`: the Rust workspace tests, and everything else. They let two machines share the work. `hosts` also runs the workflow tests that a plain `cargo test` ignores, because they need the npm packages and the `ph-rs` program. |
| `interop` | Launches loopback peers with isolated stores. Standalone npm imports use the cache populated by `npm ci`. |
| `source` | Set `PH_TS_SOURCE` to a prepared TypeScript checkout. Include installed dependencies, `packages/host-core/dist` and the built `clis/ph-run/dist` runners. |
| `postgres` | Put PostgreSQL server tools including `initdb`, `pg_ctl` and `pg_basebackup` on `PATH`. The Unix crash tests create temporary clusters. Run as an unprivileged user. PostgreSQL 18 was used in the rehearsal. |
| `versions` | npm obtains a second dependency set under `target/peers/previous`. The workspace installation remains unchanged. |
| `browser` | Include the source profile prerequisites, generated Connect routes and styles, original offline resources, the matching wasm-bindgen CLI and Playwright browser engines. |
| `desktop` | A graphical login session or an X11 display with a window manager. Combining with `browser` adds the real Connect window. |
| `projects` | Cargo, Git and enough build space for independent temporary workspaces. It runs the commands of the workflow that a generated project has. Combining with `desktop` opens generated native apps as well. |

Use `npm run verify -- core interop projects` for a subset. Add `--keep-going` for a complete failure inventory. Use `--no-build` only with matching existing artifacts. After the builds, independent steps run side by side and write to `target/verification/steps`. Steps that open native windows run alone at the end. The default uses one lane per three cores, up to five. Set `--jobs 1` for one step at a time, for example to rule out load as the cause of a timeout. For the full run prepare external inputs once.

```sh
export PH_TS_SOURCE=/absolute/path/to/prepared/powerhouse-cf
export PLAYWRIGHT_BROWSERS_PATH="$PWD/target/browsers"
cargo install --locked wasm-bindgen-cli --version 0.2.130
node node_modules/playwright-core/cli.js install chromium firefox webkit
npm run verify -- all --keep-going
```

`WASM_BINDGEN` can point to a matching binary. `CHROME_PATH` selects an installed Chromium executable. `PH_BROWSER=firefox` selects one engine in the browser-only profile. The full run selects all three. Check [the pinned CLI lookup](../crates/ph-connect-worker/js/bindgen.mjs) after a dependency update.

### Growth with the size of a server

These costs must stay about the same when a server gets larger. Tests in the suite count the records that each path reads and writes. This benchmark measures the time in a release build, on SQLite and over the calls that a client uses:

```sh
cargo run --release -p ph-switchboard --example scale
cargo run --release -p ph-switchboard --example scale -- children 5000
```

Without arguments, every case runs with the sizes of this table. The times are from one Apple Silicon Mac, except those of `analytics`, which are from a Linux x64 machine. Compare the two sizes, not the times with those of another machine.

| Case | Smaller | Larger |
| --- | --- | --- |
| `children`: create a document in a drive | 53 ms, the first 100 | 57 ms, the last 100 of 5,000 |
| `list`: 50 children of one drive | 2.8 ms, 1,000 documents on the server | 3.3 ms, 10,000 documents |
| `operations`: a page of 100 | 1.5 ms, history of 1,000 | 2.0 ms, history of 20,000 |
| `processors`: one event | 14 ms, 1,000 documents in 20 drives | 16 ms, 10,000 documents in 200 drives |
| `poll`: nothing new | 9.8 ms, 100 documents in the drive | 8.2 ms, 1,000 documents |
| `accounts`: list 200 documents with 2,000 accounts | 8.8 ms, anonymous | 9.2 ms, signed in |
| `analytics`: add one row to a source | 0.7 ms, 100 rows in the source | 0.4 ms, 100,000 rows |
| `analytics`: a query for the last day | 0.8 ms, 100 rows | 47 ms, 100,000 rows in 4,167 days |

The query for one day also needs the balance of everything before that day. It reads one sum for each earlier day and set of paths, 12,500 here, and not the 100,000 rows.

### Hosted checks

The [CI workflow](../.github/workflows/ci.yml) runs `npm run check`, `npm run docs`, the [license and source check of the dependencies](../CONTRIBUTING.md#check-the-dependencies), the `rust` and `hosts` profiles and the platform builds for each pull request. The [nightly workflow](../.github/workflows/nightly.yml) runs `interop`, `source`, `postgres`, `versions`, `browser`, `projects` and `desktop` on Linux x64, and `core` on macOS arm64. After `projects` it builds and starts the [image of a generated project](../scripts/project-image.mjs). Another job checks the dependencies for known advisories. A job without a checkout of the SDK follows the [install guide](install.md) in a new container: [the script](../scripts/install.mjs) installs the programs from Git, creates a project and runs its tests. It also builds the [container image](deployment.md) for amd64 and arm64 and runs [its check](../scripts/container.mjs) and [two servers behind the TypeScript balancer](../interop/balancer.mjs). A [separate workflow](../.github/workflows/container.yml) does the same for amd64 on a pull request that changes the image. The nightly workflow builds the reference at the commit in [catalog.json](../contracts/catalog.json) and keeps `target/verification` from each job as an artifact. Combinations of profiles, such as `browser desktop`, add steps that the nightly jobs do not run. The [contribution guide](../CONTRIBUTING.md#checks-on-a-pull-request) lists the local command for each check.

### Release rehearsals

Run these separately from the workspace suite. The installer checks build dedicated Cargo profiles. Install cargo-packager first. The S3 check requires `uv` and uses [Moto](https://docs.getmoto.org/en/latest/docs/server_mode.html) on loopback. It verifies actual multipart transfers, direct staged upload, canonical object keys, download and backup restoration in separate buckets. It never contacts AWS.

```sh
cargo install cargo-packager --version 0.11.8 --locked
npm run test:bundles
npm run test:s3
npm run test:window:bundle
npm run test:tauri
```

The last two need macOS and `PH_TS_SOURCE`. The window check uses an app bundle, the TypeScript desktop export fixture and compiled browser assets from the full build. It starts the installed binary without access to Node on the shell path, reopens a document and verifies changed settings fail startup. The Tauri check builds [four installers](desktop.md#keep-the-powerhouse-shell), signs an update with a disposable key and serves it from an HTTPS feed on loopback. On 2026-12-23 the update check passed on macOS arm64 with debug and with release builds: version 0.1.2 of the shell, an interrupted download, and a document from before the update. No update from a hosted feed was tested, and none on Windows. [The checklist](desktop.md#release-an-update) has the steps. Use a new output directory for each manual package. Preserve `release.json` alongside the installation.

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

Compare the same machine, build profile, persistence settings, payload distribution and peer count. Set operational limits against the target workload. The examples are small regression checks and do not predict production throughput.

### Checks with real services

The suites above use local stand-ins for hosted services. The scripts in [interop/live](../interop/live) check the same functions with a real service. Run them by hand from the repository root, after `npm ci --ignore-scripts` and `cargo build -p ph-cli -p ph-switchboard`. Each script reads its access from the environment. Without it, the script names the missing variables and ends without a failure. It hides the secrets in its output, removes what it created and prints a row for this table. Two approvals stay until you remove them in your account: the app key at Renown and the client at the OAuth provider.

| Service and script | Date | Version | Result |
| --- | --- | --- | --- |
| [OpenTelemetry Collector](../interop/live/otel.mjs) | 2026-12-23 | Official image 0.167.0, on loopback | Passed: metrics and traces |
| [Public npm registry](../interop/live/registry.mjs) | 2026-12-23 | `@powerhousedao/renown-package` 1.14.0 | **Failed.** The download with its integrity works. `ph-rs install` stops, because an editor imports `@powerhousedao/document-engineering`, which the package does not declare. |
| [S3](../interop/live/s3.mjs) | Never | | **Not run with a hosted service.** Passed on 2026-12-23 with MinIO in a local container: 100 MB up and down, changed files, expired links |
| [Renown](../interop/live/renown.mjs) | Never | | **Not run with the real service or wallet.** Passed on 2026-12-23 with a local stand-in: sign-in and a protected document |
| [OAuth provider](../interop/live/oauth.mjs) | Never | | **Not run with a real provider.** Passed on 2026-12-23 with a local stand-in: sign-in, and a refresh after the token ended |
| [AI provider, OpenRouter](../interop/live/ai.mjs) | Never | | **Not run with the real service.** Passed on 2026-12-23 with a local stand-in: wrong and correct key, model, answer and stream |

All ran with `ph-rs` 0.1.0 on macOS arm64. Three other published packages do not install either. `@powerhousedao/todo-demo` 2.0.4 and `@powerhousedao/project-management` 1.0.6 import themselves by name, which the offline copy does not support. The dependencies of `@powerhousedao/vetra` 6.3.0-dev.30 conflict in npm.

| Script | Variables |
| --- | --- |
| `s3.mjs` | `PH_LIVE_S3_BUCKET`, `PH_LIVE_S3_REGION`, `PH_LIVE_S3_ACCESS_KEY_ID`, `PH_LIVE_S3_SECRET_ACCESS_KEY`. For a service other than AWS also `PH_LIVE_S3_ENDPOINT` and `PH_LIVE_S3_PATH_STYLE=true`. Use a test bucket. The script works below a random prefix. |
| `renown.mjs` | `PH_LIVE_RENOWN_URL`. You approve the sign-in with a wallet in your browser. |
| `oauth.mjs` | `PH_LIVE_OAUTH_AUTH_URL`, `PH_LIVE_OAUTH_TOKEN_URL`, `PH_LIVE_OAUTH_CLIENT_ID`, `PH_LIVE_OAUTH_CLIENT_SECRET`, `PH_LIVE_OAUTH_SCOPES`. Ask for a token that ends and can be refreshed. The script waits for the end, which takes an hour with many providers. Register `http://127.0.0.1:8765/api/@powerhousedao/switchboard/oauth/callback` as the redirect address, or select another port with `PH_LIVE_OAUTH_PORT`. |
| `ai.mjs` | `PH_LIVE_OPENROUTER_API_KEY`, `PH_LIVE_OPENROUTER_MODEL`. It sends two short questions. |
| `otel.mjs` | None. It needs Docker, and `PH_LIVE_OTEL_IMAGE` selects another image. |
| `registry.mjs` | None. It uses the internet. |

[The stand-ins](../interop/live/stand-ins.mjs) check these scripts in the `interop` profile. The one for S3 needs Docker: `node interop/live/stand-ins.mjs --s3`.

## Add another port

Distribute a reviewed [kit](../contracts/KIT.md) with `npm run contracts:pack -- --output target/bundles/my-kit.zip`. Retain the independent archive and inventory digests. A new implementation supplies executable commands speaking the specified JSON Lines protocol. It does not link the TypeScript or Rust runtimes. Record the implementation revision, protocol, store and model versions with each report. A complete two-port candidate run currently expects six model reports, four history reports and all four live peer pairings. New capabilities need new cases. Never rewrite expected values simply to make a port pass.
