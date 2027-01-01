# Differences from TypeScript

This page lists the known differences between this port and Powerhouse `6.3.0-dev.30` in TypeScript, with their effects and what to do. Four topics have more details in a list of their own, [which this page links](#about-this-page). Read it before you [move a project](moving.md). Documents, operations, hashes, signatures, the GraphQL API and the sync protocol are the same, unless a row says otherwise.

| Area | Most important |
| --- | --- |
| [Documents](#documents) | Only code-first models, and one document protocol |
| [Sync](#sync) | HTTPS between servers, and one refused document does not stop the others |
| [Connect](#connect) | Its own browser store, fixed packages, and a list of permitted servers |
| [Desktop](#desktop) | An import before the first start, and updates only with the Powerhouse shell |
| [Workflows](#workflows) | An administrator is necessary, and an unknown result of a step is not repeated |
| [Packages](#packages) | An operator approves each package, and it runs in its own process |
| [Commands and tools](#commands-and-tools) | The names of `ph`, without Vetra and Studio |
| [Server](#server) | Its own store, `127.0.0.1` for a host file, and limits for requests |
| [Access](#access) | Documents are protected by default, and credentials are always checked |
| [Not decided or not tested](#not-decided-or-not-tested) | Signed releases, a security review, live providers and long load |

## Documents

| Difference | Effect | What to do |
| --- | --- | --- |
| Only code-first models load. TypeScript also loads models in the earlier format | A package with only earlier models stops the import with `Package has no code-first document-model exports` | [Convert the models](packages.md#convert-models-of-the-earlier-format) with the TypeScript CLI |
| A document needs base-reducer 3 and signature 2. TypeScript also opens earlier protocols | A sync, an import and a check refuse the document and name its protocol | [Copy it in TypeScript](operations.md#copy-documents-of-an-earlier-protocol) first |
| `powerhouse/document-model`, the design of a model in Vetra, is not supported | The design does not open. The other documents of its drive synchronize | [Edit designs in TypeScript](interop.md#designs-of-document-models) |
| [An upgrade of a document runs once on each peer](#upgrades-of-a-document). In TypeScript it can run again when a late operation moves it | Two TypeScript peers can have different states after two upgrades at the same time. The state here is the one of a TypeScript peer that got the upgrades in their order | Write migrations that [accept their own result](../crates/ph-model/README.md#execution-and-evolution) and do not change it |
| [Some more cases of upgrades](#upgrades-of-a-document) with permissions or with two scopes are decided in another way | A local edit can be refused in only one of both | See the list |
| A document whose model is not installed is read-only. TypeScript can still rename or delete it | Each write fails with `ModelUnavailable` | [Install the model](operations.md#models-that-change-or-disappear) |
| A JavaScript reducer gets the state as stored JSON for every operation. TypeScript keeps the live value until it reads a stored copy | A reducer that puts `NaN`, `undefined` in a list, a `Date` or a `Map` into the state can compute another state, or fail | Keep only JSON values in the state |
| [A new write is refused at once](operations.md#writes-that-the-store-refuses) if its input or context has more than 115 lists and objects in each other. A stored record can have 120. TypeScript has no such limit | An edit from a TypeScript peer with more levels waits as a [dead letter](operations.md#repair-one-document-of-a-channel), and the other documents go on. If a TypeScript client pushes an input with more than 119 levels, the server refuses the request with status 400, and the client keeps the operations of that request as its own dead letters. A state can have up to 117 levels, and the edit that adds more fails | Use lists of entries with the id of their parent instead of deep trees |
| A new write with the character U+0000 in a text or a key is refused at once, with the path of the field. In TypeScript its job fails, because PostgreSQL and PGlite do not store the character | Both store nothing. History that already has it stays readable, but does not reach a TypeScript peer | Remove the character |
| A new write with a day that its month does not have, such as `2026-02-30T00:00:00Z`, is refused. TypeScript stores the text. Its calendar reads it as a time of the next month | A write with such a time fails with `InvalidOperationTimestampError` | Send a real date |
| An operation of a peer or an archive can have a time with an offset, such as `+02:00`. TypeScript refuses each document with one. Neither accepts such a time in a new write, and Rust also refuses it as the creation time in the `signing` of a new document | Documents of earlier versions still sync between Rust peers, and do not reach a TypeScript peer. [`doctor`](operations.md#check-a-store) names them | Copy the content to a new document |
| The group of a new grant must be a possible document ID: at most 512 bytes and no control characters. TypeScript accepts each text that PostgreSQL can store | A grant for another text is refused | Use the ID of the group document |
| The type of a new relationship must be a text. TypeScript also stores a number. Both refuse a relationship without a source, a target or a type | A write with the type `5` is refused | Use a text |
| A state with an unpaired surrogate fails the job | The edit is not stored | Do not cut a text in the middle of a character |
| The result of a model in Rust must fit its schema. TypeScript and [the JavaScript hosts of this port](interop.md#unusual-reducer-results) do not check it | The same wrong reducer is refused in Rust and stored in TypeScript | Return a declared error for a change that the model cannot do |
| The typed input of a reducer in Rust has the simple defaults of the schema. A reducer in TypeScript gets the action as it is | An action without the field can give another state, if the two reducers treat it differently | Send the field, as the GraphQL API does, or [use the default in both reducers](../crates/ph-model/README.md#shapes-and-metadata) |
| The clock of a model [in QuickJS](packages.md#run-a-typescript-model-without-node) stands at the time of the action. In TypeScript and in Node it is the present time | A reducer that reads the clock gives another state than in TypeScript, where each peer also has its own | Use the `timestampUtcMs` of the action |
| A model in QuickJS has no data about languages, so `localeCompare` and `toLocaleString` give other results than in Node. In a Worker its time zone is UTC | A reducer that sorts with them can give another state | Compare texts with `<`, and use the UTC functions of `Date` |
| `JSON.stringify` of a model in QuickJS [writes at most 500 lists and objects in each other](packages.md#the-time-limit-in-quickjs), on each computer. Node writes thousands | An edit whose reducer writes a deeper value as text fails. A state cannot be so deep | Use lists of entries with the id of their parent instead of deep trees |
| A function of a model in QuickJS [can call itself about 1,000 times](packages.md#the-time-limit-in-quickjs). Node has room for about 10,000 calls | An edit whose reducer goes deeper fails with an error about the call stack | Use a loop with a list instead of deeper calls |
| JavaScript engines word their own errors differently | A model in QuickJS or in a browser that is not Chromium can store another error text than Node. TypeScript has this in those browsers too | Throw errors with a text of your own |
| An action can have at most 16 signatures, and each needs all five fields. TypeScript reads only the last one | An action with more is refused | Sign an action again only when it is necessary |
| [Some signatures get another code](#signatures-that-differ) | A client that reads the code can see another one | See the list |
| The drive `powerhouse/document-drive` sorts ids as English does, and characters outside ASCII come last. TypeScript uses the locale of its host | An id such as `é` can give another hash | Use ids with ASCII characters |
| Equal names in a drive get their number by the time of each entry. In TypeScript the order of arrival decides | After edits at the same time, peers can show `Docs (2)` and `Docs (3)` for different files, and another order of the list. The ids are equal | Use the id and not the shown name |
| Among documents of several peers with one slug, the one that took it last by its time gets it. In TypeScript the last one that arrives gets it | Two TypeScript peers can open different documents with the slug. Rust peers open the same one. After that one is deleted or gets another slug, nobody has the slug until a document takes it, or the server rebuilds one that has it in its header. The other documents keep the slug in their header | Open the others by their ID, or give them another slug |
| No client of Rust can take the slug or the ID of another document as a slug. In TypeScript only `createDocument` of the GraphQL API refuses it | The write fails with `DocumentSlugAlreadyExistsError`. In TypeScript it takes the slug from the other document | Choose another slug |
| A drive list leaves out a file whose document is missing or hidden from the reader, and does not count its name | Two readers can see different numbers in names | Use the id |
| The Rust client refuses an empty folder name, and a move of a folder into itself | The call fails. Such an entry from a peer is accepted, as in TypeScript | Correct the call |
| Workflow and connection documents do not keep the order of keys in JSON | A change of only this order does not set `updatedAt`. An error can name another unknown key first | Nothing |
| [A job runs again](operations.md#temporary-failures) only when its model process ended or ran out of time. TypeScript repeats each error that it does not know as final | Some errors arrive at once, and not after four attempts | Repeat the request if the cause is temporary |
| The receipt of a finished job stays for [7 days](operations.md#storage-growth-and-cleanup), also after a restart. TypeScript keeps it until the process ends | `jobStatus` answers `Job not found` after that time | Set `node.jobRetentionDays` |
| The `equals` of a field in a Rust model is one plain text. TypeScript accepts any regular expression | `ModelBuilder::build` refuses any other pattern. A TypeScript model with one works on a Rust server | Check the text in the reducer |
| Jobs, models and imported files have [limits](operations.md#job-and-model-limits) for size, time and memory | A very large document or a slow reducer can fail | Raise `node.limits` or `node.modelLimits` |
| An operation that a reducer refuses has the code and the name of its declared error, as `errorCode` and `errorName`. TypeScript has only the message for a document of base-reducer 3 | `ItemNotFound.is(error)` is true with an error from a Rust server | Nothing |
| A group operation that is refused has a code such as `INVALID_GROUP_NAME` in the result of its job. TypeScript has the name there too, `InvalidGroupName`. The name of the error is the same in both | A check of the code needs both forms | Check the name of the error, or its message |
| `Client::undo` of the Rust SDK and `ph-rs document undo` take back all edits that `Client::group` marked together. `client.undo` in TypeScript, in Connect and in a package takes back one | One call for one step of the user | Apply `RETRACT` with the ID of an edit as `target` to take back only one |

[Drive cases](../interop/drive-cases.json), [workflow documents](../interop/workflow-documents.json), [reducer results](../interop/reducer-cases.json) and [signatures](../interop/signature-cases.mjs) are recorded from TypeScript and compared in the tests.

### Upgrades of a document

Both decide about permissions in the order of time. The revisions that an upgrade records only choose the model version for each operation, and only if the upgrade was accepted.

These results are the same in both, and they can surprise you:

- Two people can upgrade the same document from the same version before their peers sync. Both upgrades count, so the migration runs twice, and the second run gets the result of the first one. A new local upgrade from a version that is not the present one is refused.
- If these upgrades name different versions, the later one in time decides about the version of the document. This can be the lower version. The later edits then run with the lower version, and before the migration to the higher one.
- A late edit gets a new place among the operations. It can then run with the new version although it is from before the upgrade.
- A condition such as `doc.global.status` in a permission reads the state without the migrations. For this decision, the first version of the model reduces every operation.

These results differ:

- An upgrade counts once. In TypeScript a second copy of it also counts, for example after an earlier upgrade arrived late, or after the permissions refused it later. So the migration can run three times for two upgrades, or once for a refused one.
- A Rust model checks the state after each migration, and a JavaScript model does not. If a Rust migration cannot run on its own result, for example because it renames a field, a second upgrade stops the sync of the document. [Write it so that it accepts its result](../crates/ph-model/README.md#execution-and-evolution).
- The removal of a right can arrive late and refuse an edit from before an upgrade. The other edits keep their place then. TypeScript writes the ones after it again with new numbers, so they run after the migration, with the new version. If the removal arrives in its order, TypeScript has the state of Rust.
- In a document with permissions, an edit with a later time than an upgrade always runs after the migration. In TypeScript it runs before it if the author of the upgrade had it already, for example from a computer whose clock is ahead. The recorded number of edits can also count the ones that a new decision appended again, which another peer does not have. So Rust also compares the times.
- An edit that got a new place counts only there. In TypeScript the replaced copy can still start a migration, so the migration to a higher version can run before edits that use a lower one.
- An upgrade without recorded revisions gives the same state in every order of arrival. In TypeScript an edit that arrives after it, but is from before it, can run after the migration. A new TypeScript peer that loads the whole history has the state of Rust.
- A condition decides about a local edit as about an edit of a peer. TypeScript uses the migrated state for a local edit, and the state without the migrations when a peer sends the same edit.
- The permissions that an upgrade brings in its state count for all later operations. TypeScript stores them, but ignores them for the operations of a peer.
- A migration sees the present state of the other scope. In TypeScript it sees the first state of the other scope. Do not read the `local` state in a migration of `global`, or the other way round.
- A second first upgrade, from version 0, stops the sync of the document. TypeScript replaces the first state with it. No client creates such an operation.

[A live test](../interop/upgrade-order.mjs) compares both.

### Signatures that differ

Rust reports [the codes of TypeScript](operations.md#refused-signatures), with these exceptions:

- `UNSIGNED_IDENTITY` does not occur, because every document needs v2 signatures.
- There is no `signatureVerification: "log"`, which accepts a bad signature and only reports it.
- A delegation is refused if its carrier names another issuer than its statement, fills the unused fields, or is for another document or workflow.
- A client action that repeats an id and also has a bad signature gets the code of the bad signature. TypeScript can report `DUPLICATE_ACTION`.

## Sync

| Difference | Effect | What to do |
| --- | --- | --- |
| A server connects to a peer over HTTPS only, except on the same computer. TypeScript accepts every address | A peer with plain HTTP in a private network is refused | [Set `allowInsecureHttp`](operations.md#enroll-a-client-and-synchronize-a-private-drive) for that peer |
| Without `node.protocol`, a Rust server turns on document decisions, authorization, groups and conditions. In TypeScript they are off by default | Peers with different values can decide differently about the same edit | [Set the same values](operations.md#match-peer-behavior) on all peers |
| A change of a group or of the permissions that decides again about an edit appends it and the later edits of its scope to the history again, but at most 10,000 operations or 4 MiB of one document. TypeScript has no such limit | The document is right, but processors and workflows do not learn the new decision | The log of the server and `ph-rs doctor` name the document. [Change a group](operations.md#change-a-group) tells what to do |
| A server opens a `powerhouse/document-drive` only with a setting | A drive of Connect or of `client.drives.create` is refused with `ModelUnavailable` | [Set `node.documentDrive`](operations.md#drives-from-typescript) |
| When a server refuses a push, the client sends each document alone. A TypeScript client stops all documents of the push | Only the refused document stops | [Repair that document](operations.md#repair-one-document-of-a-channel) |
| Operations that cannot be applied wait for each channel, and are tried again after a restart. After an [outage of the sign-in service](operations.md#an-outage-of-the-sign-in-service), they are tried again without one. TypeScript waits for a person, and stops the document for all channels | The document can continue by itself. Four more types of dead letters exist: `MODEL_UNAVAILABLE`, `FORBIDDEN`, `OUTSIDE_FILTER` and `UNCONFIRMED`. The other types are the ones of TypeScript | [Remove the cause](operations.md#repair-one-document-of-a-channel) |
| With 10,000 waiting documents, a client channel has no room for more. TypeScript has no limit | The channel refuses each push with status 503 until there is room. A client of both implementations keeps its operations and sends them again | [Remove the cause](operations.md#repair-one-document-of-a-channel) |
| When a server does not confirm the operations of one document, the client goes on without this document and lists it as `UNCONFIRMED`. A TypeScript client waits | The other documents stay in sync | [Repair the document on the server](operations.md#a-typescript-server-that-stopped-a-document) |
| A client takes at most 100 dead letters of a server at a time, and cuts long texts. The erasures that the server refused do not count here: the client notes all of them, and lists 100. TypeScript takes all | A Rust server reports each erasure that it refused, and a TypeScript server reports more than 100 letters with a higher `withMaxDeadLettersPerRemote`. The client writes a warning when it leaves out others | Repair the first documents on the server. The next ones follow |
| An operation with a bad signature is a dead letter on the receiving peer. TypeScript only emits an event | The operator sees it. In both, the sender is not told | Look at `SIGNATURE_INVALID` |
| If the signer of a received operation is not trusted, its document waits. TypeScript skips only that operation | The later edits of this document wait too | Give the server [the credential](operations.md#choose-the-trust-boundary) |
| A drive whose state differs at a peer is reported as `HASH_MISMATCH` | The edits stay. A difference that starts after edits at the same time can be missed | [Compare the models](operations.md#drives-from-typescript) of both peers |
| Both refuse an edit that moves more than 1,000 operations, but Rust does not count operations that came from the same peer | Rust can accept an edit that TypeScript refuses | [Keep the default limit](interop.md#how-late-an-edit-may-be) in a mixed fleet |
| One push has at most 100,000 operations | A longer time offline than that ends in a dead letter | [Raise `maxPushOperations`](operations.md#request-limits) |
| In a Durable Object, one operation of a push has at most 4 MiB, an envelope 64 KiB besides them, and only three large pushes run at the same time. TypeScript has no such host | A push with a larger operation ends in a dead letter. A push that finds no place gets status 503, and the client sends it again | [Read the limits](worker.md#large-pushes) |
| In a Durable Object, a job has at most 4 MiB and 2,048 actions, the state of a document 4 MiB, and all running requests 5 MiB together. One answer has at most 20 MiB, and a page of documents or operations 4 MiB. Each value counts for more than its text. TypeScript has no such host | A larger edit fails with an error that names the limit. An operation from a peer that makes a document larger ends in a dead letter. A request that finds no room gets status 503 with `SERVER_BUSY`, and a field that makes an answer too large the error `ANSWER_TOO_LARGE`. A page can have fewer items than its limit | [Read the limits, or raise those of jobs and documents](worker.md#memory) |
| In a Durable Object, the server takes no new documents from 9.5 GB on, because the platform allows 10 GB. TypeScript has no such host | A new document fails with `StoreFullError`. One from a peer waits as a dead letter, and the other documents go on | [Make room](worker.md#a-database-that-is-nearly-full) |
| A server ignores the start time in a `touchChannel` request | It sends the whole history. The client drops what it has | Nothing |
| A server deletes the channel of a client after 90 days without an exchange. TypeScript keeps it | A client that returns registers again and gets the history of its drive once more | [Keep channels longer](operations.md#storage-growth-and-cleanup) |
| A new channel also sends the operations that came from its client through an earlier channel. TypeScript never sends an operation to a remote with the name that it came from | A client that lost its data and kept its channel ID gets its own operations back. Another client skips what it has | Nothing |
| When a server went back to an older copy of its data, both sides report `OlderCopyError`. For this, a client tells the server its positions in the manifest of a `touchChannel` request, as `positions`, and the server answers with `olderCopy`. TypeScript has neither, and ignores both fields | The operator sees that confirmed edits can be missing. With a TypeScript client, only the server can notice it, and with a TypeScript server nobody | [Bring the edits back](operations.md#a-server-with-an-older-copy-of-its-data) |
| A client that gets a long history asks for the next page while it stores the last one. It announces this with `readsAhead` in the manifest of a `touchChannel` request, and the server answers with the same field. TypeScript has no such field, and ignores it | A long download between two Rust peers is faster, for example the first exchange or the one after a long absence. A TypeScript peer gets the same requests and answers as before, except for this field in the touch | Nothing |
| A client that gets an empty page from a server without `readsAhead` asks again for a moment before the exchange ends. A TypeScript server adds the operations to a new channel only after its answer to `touchChannel`. A TypeScript client does not need this, because it polls all the time | Each exchange with a TypeScript server that begins with a touch takes about half a second longer, for example the first one after a start or an error. If the channel never had an operation, it takes up to 5 seconds, for example because the server does not have the drive. The report then has a `notice`. With a Rust server nothing changes | Synchronize again after such a notice |
| A TypeScript server holds at most 10,000 waiting operations for a channel. It adds the next ones only after a later change in the drive. A Rust server sends the whole history | The first download of a larger drive from a TypeScript server can stop after 10,000 operations, for each client | Edit something in the drive and synchronize again, once for each further 10,000 operations |
| A server announces the manifest of its last start again if nothing changed. A TypeScript server announces a new one at each start | Clients do not negotiate again after a restart | Nothing |
| The owner of a channel is checked on every server, also for a push, and the letter case of the address has no effect. TypeScript checks it only with permissions | `ChannelOwnerMismatchError` where TypeScript permits the request | [Use a channel for each device and user](operations.md#replace-the-server-behind-an-address) |
| An erasure whose request the server refuses, for example without access to the document, counts as refused and gets a dead letter `MARKER_REFUSED` at the client. A TypeScript client stops all documents of the push | Later edits do not confirm the erasure | [Give the access, and reset the channel](operations.md#erase-documents) |
| An administrator can repair a channel and disconnect a remote drive over GraphQL. TypeScript has these calls only inside its process | More control for the operator | [Repair](operations.md#repair-one-document-of-a-channel) or [disconnect](operations.md#disconnect-a-remote-drive) |
| An administrator can check, compact and rebuild the store of a running server and change its keys over GraphQL, with `startMaintenance`, `cancelMaintenance` and `maintenance` in `inspection-admin`. TypeScript has these calls only inside its process, or in a script on the database | More control for the operator | [Maintain a running server](operations.md#maintain-a-running-server) |
| The inspector adds `lastError`. `receivingPages` is always false, and `reconnecting` does not occur | A monitor sees `error` instead | [Read the states](operations.md#find-out-why-a-peer-does-not-sync) |
| The inspector adds `missingModel` to a job that waits for a model that the server lacks. TypeScript has no such field | The operator sees why the job waits | [Start a server with the model](operations.md#a-write-waits-for-a-model-that-no-server-has) |
| The inspector has `failedTransfers`, the attached files that could not be sent or received. TypeScript has no such list | The operator sees the file and the reason | [Read the list](operations.md#failed-file-transfers) |
| In a Durable Object, a job that ends the whole server again and again fails with `EXECUTOR_CRASHED`, and the inspector lists it in `crashes`. TypeScript has no such host | The other documents take edits again | [Find the job](worker.md#work-that-ends-the-server) |
| A server in a Worker waits longer for a quiet peer: up to one minute without changes. TypeScript asks every 2 seconds, and so does a native server | An edit on the other server can arrive a minute later. The object can sleep in between | [Set a smaller `idleMs`](worker.md#other-switchboards) |
| A client takes the erasure of a document only from a server that shares this document with it. A TypeScript client takes it from every server | The client keeps the document, and lists the erasure as `MARKER_REFUSED`. It lists at most 100, and only counts further refusals | Erase the document at a server that has it. See [the rules](connect.md#when-a-server-erases-a-document) |
| An erasure that `failed` is tried again without a request, and a drive waits for a document that failed | A drive can stay until its last document is erased | [Remove the cause](operations.md#an-erasure-that-does-not-finish) |

## Connect

These rows are about a site with the Rust worker. The Connect of TypeScript also works with a Rust server.

| Difference | Effect | What to do |
| --- | --- | --- |
| The worker has a browser store of its own | The site offers to copy the earlier documents. It does not copy the application key, the sign-in, attached files and processor data | [Replace a TypeScript site](connect.md#replace-a-typescript-site) |
| Documents of the `legacy` signature policy are not supported | The build stops at that setting | [Change the policy in TypeScript](connect.md#a-site-with-the-legacy-signature-policy) first |
| The Reactor needs a shared worker that is a module. TypeScript can also run it inside the page | An older browser gets a message, and the online mode if the site has a server | [Supported browsers](connect.md#supported-browsers) |
| A site verifies an account only with a `rustRenown` entry | Without it, a person who signed in edits local documents as the guest. The signatures do not name the account | [Add the entry](connect.md#bind-an-account-and-trusted-peers) |
| The worker asks the Renown service only about signers in documents with permissions. TypeScript asks about every foreign signer | A document without permissions also syncs when the service is away | [Learn who signed an edit](connect.md#learn-who-signed-an-edit) |
| The worker keeps an edit whose signer has no proof yet, and decides again when the proof comes. TypeScript refuses the edit as a failed change | The edit appears by itself later. The history can still show the refusal | [Learn who signed an edit](connect.md#learn-who-signed-an-edit) |
| A link cannot change where the Reactor runs. TypeScript reads `?reactorClient=` and `?reactorWorker=` and keeps the choice | The parameter has no effect. Only the choice to work online is kept | [Supported browsers](connect.md#supported-browsers) |
| A site sends no events about operations to OpenPanel. TypeScript does it unless `connect.openPanel.trackOperations` is `false` | These events are missing in the reports | [See what OpenPanel gets](connect.md#change-the-settings-of-one-deployment) |
| The browser keeps attached files and sends them later. TypeScript stores them on a Switchboard | Files work offline, up to 32 MiB each by default. The space that the browser gives to the site is the limit for all of them | [Set `maxAttachmentBytes`](connect.md#a-typescript-editor-and-a-rust-model) |
| The worker keeps the complete history of a profile in its memory, next to the database. TypeScript has only the database in memory | A profile with many edits needs more memory | [See how much](qualification.md#long-histories-in-a-browser) |
| A drive lists its documents in a window of any width. TypeScript shows none below 420 pixels, as on most phones | A drive looks empty on a phone in TypeScript, although it has documents | None |
| A drive draws only the documents that its window shows. TypeScript draws all of them | A folder with thousands of documents opens at once. In TypeScript the page needs seconds, or does not answer. The search of the browser finds only the documents that are visible | None |
| A page is as high as the visible part of the window. In TypeScript the toolbar of Safari on a phone covers half of the bar with the drives | The bar at the bottom is easier to use | None |
| `find` of the Rust client lists the oldest document first. TypeScript lists the one with the last change first, or follows the order of the IDs. GraphQL and the browser client give [the order of TypeScript](#the-order-of-a-search) | A script that takes the first result gets another document | Search the result by ID or by name |
| `find` in the code of a package without a search criterion lists all documents, in no special order. The cursor of a page is not a number then. TypeScript refuses it with `No search criteria provided`, and so does the browser client | A package that only ran here fails in TypeScript | Search by type |
| A page of `find` in the code of a package with `ids` or `slugs` has only documents that the caller can read, and is full if more follow. It has at most 1,000 documents, also without a `limit`. TypeScript counts the missing ones too, and without a `limit` it has all of them | A page of TypeScript can be shorter, or longer than 1,000 | Go on with `next` for a list of more than 1,000 |
| A site stores its files for offline use, and looks for a new release, when its page is quiet, at the latest after ten seconds. TypeScript does it at once. If the browser gives up the first installation, the page tries again up to five times, and TypeScript waits for the next visit | A person who leaves before that has no offline copy yet. WebKit can lose a worker that starts too early | [Read the reason](connect.md#name-icons-and-installed-app) |
| The packages are fixed when the site is built. TypeScript also installs them from a registry | A user cannot add a package | [Build the site again](connect.md#the-packages-of-a-site-are-fixed) |
| A build stops at a setting that it cannot apply, such as Vetra Studio or an image that does not exist. TypeScript skips the image | The message names the key | [Settings that a build refuses](connect.md#settings-that-a-build-refuses) |
| The base path is fixed at build time | `PH_CONNECT_BASE_PATH` has no effect | [Set it in the project](connect.md#serve-a-site-below-a-base-path) |
| A deployment can change only some settings. The container of TypeScript accepts every key | The server does not start with another key or a wrong type | [See which ones](connect.md#change-the-settings-of-one-deployment) |
| The worker syncs only with the servers that the site permits. TypeScript syncs with every address | A drive of another server is refused, and the message names its origin | [Permit the server](connect.md#permit-other-servers) |
| Only Clear Storage and Restart Worker are open to everyone. TypeScript permits every control of the inspector | Other controls give a reason and do nothing. The database explorer lists no tables | [Set `allowAdmin`](connect.md#restart-clear-and-inspect-the-local-store) |
| SQL of a page can only read the processor tables, within limits | Other statements fail with `QueryNotApprovedError` | [List the statement](connect.md#read-processor-tables-in-an-editor) |
| Pages have a stricter policy for scripts and frames, as a header | Another site cannot show Connect in a frame | [Add it to `frame-ancestors`](connect.md#limit-what-the-pages-can-load) |
| A remote is asked every 3 seconds. In TypeScript it is every 2 seconds | A change can arrive a little later | [Set the values](connect.md#when-a-remote-syncs) |
| `sync.add` refuses options that this port does not have, such as `persistence: "session"` | The error names the option | [Use the supported ones](connect.md#when-a-remote-syncs) |
| A drive is added when its server does not answer. In TypeScript `sync.add` fails | The documents arrive later | Nothing |
| A new drive that needs an account stays in the list of remotes, and the worker tries it again. TypeScript hides it until a later start succeeds | The user can remove it. A second try in the dialog does not ask for the sign-in again | [See when a server refuses a drive](connect.md#when-a-server-refuses-a-drive) |
| A drive list shows a file when its document has arrived. TypeScript shows it before | A file appears a moment later, and opens at once | Nothing |
| The sync status stays after a restart and is there for a new tab. The events 20001 to 20004 for a single job are not sent | Code that listens to these events gets nothing. Connect does not use them | [Use the status of the document](connect.md#sync-status-of-a-document) |
| A refused account, a store that does not open and a worker that stops give a message. TypeScript reloads or shows nothing | The user can act | [Read the messages](connect.md#when-the-workspace-does-not-open) |

## Desktop

| Difference | Effect | What to do |
| --- | --- | --- |
| There are three ways to build an app. TypeScript has one, the Powerhouse shell | Only `--tauri` has a sign-in page, a tray and updates | [Choose a way](desktop.md#build-and-distribute-a-desktop-app) |
| The app has another database and does not open the TypeScript one | An update of an installed app stops with a message until its documents are imported | [Import them](desktop.md#replace-a-typescript-desktop-app) before you publish the update |
| The import does not take attached files, the application key and processor data | Only the earlier app has these files | Keep a backup of its data folder |
| The address, data, site, replay rules and administrators of an app are fixed. In TypeScript, variables of the computer can change them | The log names each variable without an effect | [Set them before the build](desktop.md#settings-of-the-person-who-uses-the-app) |
| Some entries of `settings.json` tune only the TypeScript service, such as `concurrency.workflowRuns` | The log names them | [See the entries](desktop.md#settings-of-the-person-who-uses-the-app) |

The other rows are about an app without `--tauri`:

| Difference | Effect | What to do |
| --- | --- | --- |
| The page has one native command, which opens an address in the system browser. The Powerhouse shell has more | Code for another command of that shell does not work. One click opens one page, and an address with a password is refused | [Use `openExternal`](desktop.md#open-a-page-in-the-system-browser) |
| Each download opens the save dialog of the system, and the page has no `showSaveFilePicker` | Code that calls this function needs the normal download | [See downloads](desktop.md#save-a-download) |
| A start error is a dialog, and the log leaves out details that can quote a document | The log has less than the one of the shell | [See the log](desktop.md#start-log-and-error-message) |
| The native window checks each signature in the revision history. Connect shows each one as verified | An operation with a bad signature is red | [Read its details](desktop.md#read-the-revision-history) |
| The native window shows the actions and the state of a document only after a switch in the settings. In Connect each editor decides | Other people see a page without these tabs | [Turn them on](desktop.md#see-the-actions-and-the-state) |
| The native window installs only packages that its operator approved, and names the source and the version first. Connect also installs from a registry | Other packages come with `--package` | [Install a package](desktop.md#install-a-package) |
| The native window asks before it deletes a drive in the settings, and does not add a drive again that was deleted on the same computer | Clear the storage to add it again | [Read why](desktop.md#create-add-and-delete-a-drive) |
| The native window says how many documents exist only on this computer before it clears its storage | The question has one more line | [Clear the storage](desktop.md#clear-the-storage) |
| The account of the native window has the name and the picture of the Renown profile. Connect also asks the Ethereum Name Service | A person with only a name there sees their address | [See the sign-in](desktop.md#sign-in-to-the-native-app) |
| The documents of an account stay open to read in the native window after its sign-in ended. Connect signs the person out | The popover has **Sign in again** | [See the sign-in](desktop.md#sign-in-to-the-native-app) |
| The inspector of the native window has no pages for processors, their progress and a worker. Its database page only reads, and a queue that is paused goes on when the inspector closes | The other pages work as in Connect. A person can also try a dead letter again or discard it | [Read about each page](desktop.md#look-into-the-store) |
| When a server erases the open document, the native window closes it without a message. Connect says that it has been erased | The person sees the folder or the drive | [See the rules](desktop.md#share-documents-and-files) |
| The native window has no debug settings, no cookie page and no disclaimer | The question about a download with errors is missing too, because Connect asks it only for documents of the type `powerhouse/document-model` | [See the pages](desktop.md#change-the-settings) |
| The app opens only `.phd` and `.phdm` files of up to 64 MiB | A larger file is refused with a reason | [Synchronize the document](desktop.md#share-documents-and-files) instead |

The published shell cannot export a file or open one from the Finder on macOS, in its TypeScript apps too. See [the ways around it](desktop.md#limits-of-the-published-shell).

## Workflows

This table has the differences that you can notice first. [Workflows that differ](qualification.md#workflows-that-differ) has the details and some smaller ones.

| Difference | Effect | What to do |
| --- | --- | --- |
| Workflows need an administrator and a policy other than `OPEN`. A local TypeScript server runs them without a sign-in | The server does not start with workflows in its settings. It stores workflow documents but does not run them | [Set up the first workflow](operations.md#run-the-first-workflow) |
| Workflow documents need a setting of their own. In TypeScript, the setting for workflows is enough | A published document is stored and does nothing | [Turn them on](operations.md#run-workflow-documents) |
| A draft never starts | Only a published version runs | Publish the workflow |
| A workflow does not start if its piece is unknown or signs in with [client credentials](operations.md#oauth-connections-of-the-settings), its publisher cannot use a connection, or a variable has a wrong value. In TypeScript the run starts and fails | The log has the reason, and there is no failed run | [See the reasons](operations.md#run-workflow-documents) |
| A `schedule` trigger with a `cron` and no `mode` runs, because earlier versions took it. TypeScript refuses it | The log has a warning, and the workflow does not run in TypeScript | [Set `"mode": "cron"`](operations.md#workflows-with-a-schedule) |
| A loop whose body has a second way in is refused when the server loads the workflow. TypeScript starts the run and fails it | A document of this kind does not run, and with one in its settings the server does not start | [Correct the loop](operations.md#conditions-dates-and-loops) |
| A run that waited continues with the access of the person who published its version. TypeScript takes the last publisher | A new publisher does not change runs that wait | Start the run again |
| A step whose result is not known, for example after a timeout, is `INDETERMINATE`. TypeScript follows the retry and the `error` branch | The run fails, and a rerun is refused until somebody decides. So nothing happens twice | [Settle the step](operations.md#settle-a-step-whose-outcome-is-unknown), or say that a repetition is safe |
| A document that a workflow creates gets its signed permissions in the same job. In TypeScript a second job adds them | If the document cannot have these permissions, the step fails and there is no document. In TypeScript the document stays without them | Correct the piece and run the workflow again |
| Tests, also of a draft, `fire`, `rerun` and the use of connections need `WRITE`. In TypeScript `READ` is often enough | `FORBIDDEN` for a reader | [Give the grant](operations.md#who-may-use-a-workflow) |
| A workflow of the settings is no document. Drives and owners give no access to it | Only a grant for its id counts | [Give the grant](operations.md#who-may-use-a-workflow) |
| Administrators see every run. In TypeScript the signed policy of a document can hide a run from them too | A run can show them data of a document that they cannot open | Choose administrators with care |
| A run that goes on after a pause or a restart gets the real values of its secrets, which the vault stores encrypted until the run ends. TypeScript has only the redacted history then | The step works. In TypeScript it fails | Nothing |
| The Reactor piece of a workflow document cannot query an index or change permissions | The step fails | Do this outside the workflow |
| The workflow screens are in a Connect site only if they are on when it is built. TypeScript always has their code | A setting of a deployment cannot add them | Set `connect.app.workflowsEnabled` in the project, and build the site again |
| The MCP tools for workflows belong to the server. In TypeScript they belong to the assistant of Connect. `checkConnection` counts as a tool that writes | It gets `FORBIDDEN` without the setting | [Set `mcp.allowWrites`](operations.md#mcp-tools) |
| A server never downloads a piece. TypeScript downloads the version that a block names, and also searches the public catalog of Activepieces | A block runs on the closest installed version, and `searchPieces` lists only installed pieces | [Approve the piece](packages.md#use-a-published-workflow-piece) |
| The catalog of pieces needs a sign-in | An anonymous page gets `null` | Sign in |
| A sign-in with OAuth2 ends with a page that names the connection and the account that started it. TypeScript stores the token at once | One more click for each sign-in | [Read the page](operations.md#sign-in-with-oauth2), then continue |
| The secret of an OAuth app goes only to the hosts that the settings of the app list | The sign-in of a connection document fails for another host | List the token host of the provider |
| A run has limits for its steps, and its loops fail at a limit | A very long loop stops | [See the limits](operations.md#conditions-dates-and-loops) |
| An approval, a delay or a wait works inside a loop. TypeScript refuses it | Such a workflow does not run in TypeScript | Do not use it if the workflow must run on both |
| An `approvers` setting without an address fails the step. TypeScript lets everyone who can change the workflow decide | The run fails | [Name the approvers](operations.md#decide-who-approves) |
| A parked workflow still accepts deliveries of its core webhook. TypeScript answers 404 | Each one leaves a `CANCELLED` run | [Stop the sender](operations.md#deliveries-that-start-a-workflow) |
| Deliveries to the webhook of a piece wait while the workflow is parked. TypeScript answers 404, and the event is lost | They start their runs after `unparkWorkflow` or a new version | [Remove the workflow](operations.md#deliveries-that-start-a-workflow) if they must not run |
| An item of a piece trigger and a document event have a limit, `inputBytes`. TypeScript has none | A larger one leaves a `FAILED` run and is lost | [Raise the limit](operations.md#deliveries-that-start-a-workflow) |
| The output of a step has a limit, `outputBytes`. TypeScript only leaves a larger one out of the history | The step fails with `OutputLimit` after it did its work | [Raise the limit](operations.md#workflow-limits-and-addresses) |
| The items of one poll wait for each other in a `SINGLETON` workflow. TypeScript starts the first one and cancels the others | Each item gets its run | [See the rules](operations.md#deliveries-that-start-a-workflow) |
| The time limit of a run also ends a step that is safe to repeat. TypeScript lets each call end | Such a run ends sooner, and its last step can be `FAILED` | [Raise `runTimeoutSeconds`](operations.md#workflow-time-limits) |
| The whole server has a limit for the runs that did not start yet, `maxQueued`. TypeScript has only the limit for each workflow | A webhook answers 503 at the limit | [Raise the limit](operations.md#deliveries-that-start-a-workflow) |
| The history keeps the payloads of refused runs up to a size for each workflow, `refusedBytes`. TypeScript has no such limit | An old refused run shows only the size of its payload, and has no rerun | [Raise the limit](operations.md#deliveries-that-start-a-workflow) |
| The MCP tools for workflows say that `pollEverySeconds` is 1 at the least. TypeScript and the editor in Connect say 60, but both servers accept 1 | An assistant can choose a shorter interval | Nothing |
| A repeated delivery starts a run again when `retentionDays` removed the first one | A very late repetition runs twice | [Keep runs longer](operations.md#deliveries-that-start-a-workflow) than the sender repeats |
| Runs of a removed workflow stay until somebody cancels them | They do not go on, and stay in the lists | [Cancel them](operations.md#change-a-workflow-that-has-unfinished-runs) |
| The warnings about edges that a run never takes name at most 20 edges, with long names cut. TypeScript has no limit. Rust also gives none for an edge on `next` of a step that is turned off, because the run takes it | A run can have fewer warnings than in TypeScript | [See the ports](operations.md#conditions-dates-and-loops) |
| The fields of an object in a text are in alphabetical order | The text of `{{trigger.payload}}` can differ | Select single fields |

## Packages

| Difference | Effect | What to do |
| --- | --- | --- |
| A server never downloads a package. TypeScript loads each name of `PH_PACKAGES` and `installPackage` from its registry | `installPackage` fails for a name that is not approved | [Approve it once](packages.md#install-a-package-in-a-project). [Upload it](worker.md#install-a-package) to a server in a Worker |
| `installPackage` also starts the subgraphs, processors and jobs, and replaces an installed package. TypeScript loads only models, and refuses the second call | The whole package works without a restart | [A piece or a plugin](packages.md#add-a-published-package-to-a-server) still needs a restart, except a piece [in a Worker](worker.md#pieces-of-workflows) |
| Another `revision` in the options of a processor begins a rebuild when the package is updated. TypeScript has no such option | The processor is cleared, and gets every operation again | [Set it only for a rebuild](packages.md#update-or-rebuild-a-processor) |
| Package code runs in processes of its own. In TypeScript it runs inside the server | It does not see objects of the server, and it has [limits](operations.md#limit-the-code-of-packages) for time, memory and messages | [See what it can use](packages.md#what-package-code-can-use) |
| The process of a package without processors and jobs ends after 5 minutes without work | Values that a subgraph keeps in variables are lost then, and `onSetup` runs again | [Set `idleSeconds`](operations.md#processes-of-a-package) |
| A missing member of the host is an error with its name, such as `graphqlManager is not supported by this host` | Code that uses private objects needs a change | [See the members](packages.md#what-package-code-can-use) |
| Package code sees only the variables that the operator lists | Another variable is `undefined`, without an error | [List them](operations.md#give-variables-to-a-package) |
| Each package has its own tables. In TypeScript all share one database | A package cannot read the tables of another one | [Use its subgraph](packages.md#store-tables) |
| Authorization services answer only for the caller of the current request. TypeScript answers for each address at each time | A question about another person, or in a timer, is an error | [Ask during the request](packages.md#decide-who-can-read-your-data) |
| `documentPermissionService` applies the rules of the `auth` subgraph. TypeScript leaves them to the package | A change without the right to manage a document fails | Call it for a user who has the right |
| Readable documents are computed for each query. TypeScript keeps a table | A filter costs more on a large server | [Filter only where necessary](packages.md#decide-who-can-read-your-data) |
| The fields of a result become JSON before the next resolver runs. In TypeScript, all resolvers share the objects | `parent` has no methods and no getters of a class. An error of a promise inside a value fails the whole field | [Return plain fields](packages.md#write-a-resolver) |
| `info` has no `schema`, and its types are only names. `info.operation` has only its kind and its name | A library that reads the schema from `info` gets an error | [See what `info` has](packages.md#write-a-resolver) |
| Resolvers do not get `authorization`, `cookie` and other credentials. For a WebSocket they get its headers, not the `connectionParams` | Code that reads a token finds nothing | [Use `ctx.user`](packages.md#read-the-headers-of-a-request) |
| Some error codes are for the server only, and large `extensions` are left out | The client gets `INTERNAL_SERVER_ERROR` | [Use a code of your own](packages.md#throw-an-error-from-a-resolver) |
| A schema has only the shared types that it names, and cannot add a resolver to them | A subgraph that does so is refused | [Use `extend type`](packages.md#types-that-packages-share) |
| If two schemas conflict, only the first package is served, and the log names both. TypeScript keeps both endpoints, but the combined schema can fail | The second subgraph is missing | [Change the order or a name](operations.md#packages-that-fail-at-startup) |
| A wrong value of a scalar gets the same error with status 400 at `/graphql` and at the endpoint of the subgraph. At `/graphql`, TypeScript answers with status 200, `null` and `400: Bad Request` | The client learns the reason | None |
| A scalar that is written as an object or a list with a variable inside it, such as `{ from: $from }`, is checked before the operation runs. TypeScript checks it when it reaches the field | A wrong value refuses the whole request, and no earlier field of a mutation runs | Pass the whole value as one variable |
| If two packages export a scalar of the same name, the first package in the alphabet has it. TypeScript takes the first in the list of the server | Another package can check the values | [Give each scalar its own name](packages.md#export-a-scalar) |
| A path of a route cannot have text after a parameter, such as `:name.json`, two parameters in one segment, or an optional parameter directly before a `*path`. A `*path` is one text and not a list | The subgraph is left out, and the log names the route | [Take the whole segment](packages.md#name-the-path-of-a-route) |
| `schema.entity(...)` for GraphQL federation is refused | The import stops, or the subgraph is left out | [Use a query field](packages.md#graphql-federation) |
| A write of a processor is checked as the write of an anonymous caller. TypeScript does not check it | A write to a protected document fails | [See `dispatch`](packages.md#write-a-processor) |
| The list of processors also has those of a drive whose factory failed | They show the error of the factory | Correct the factory, and [retry the processor](operations.md#inspect-retry-and-replay-processors) |
| An operation without an installed model has no `resultingState`, and there is no `document-indexer` | Code must handle both | [See processors](packages.md#write-a-processor) |
| The package of `ph-rs build` has models only | It brings no editors, subgraphs or processors to TypeScript | [Publish those from TypeScript](packages.md#export-an-npm-package) |

`analyticsStore` has [a list of its own](#analytics-that-differ).

## Commands and tools

| Difference | Effect | What to do |
| --- | --- | --- |
| `ph-rs` has the names of `ph`, but not all commands and options | A missing command fails with exit code 2 and names the closest one | [Look it up](commands.md) |
| Nothing is published: no binaries, no crates and no image | The first installation compiles the source | [Install from Git](install.md) |
| Vetra, Vetra Studio and DevTools are not ported | A Rust project has no visual tools | [Write the source, or stay in TypeScript](applications.md#visual-tools) for designs |
| `ph-rs login` replaces an earlier sign-in, and stops at an unknown answer of the service. `ph login` asks for a logout first | No logout is necessary | Nothing |
| `ph-rs` has its own key, and does not look for the one of the TypeScript tools | Grants to the earlier key do not apply | [Import the key](operations.md#sign-in-with-a-renown-service) |
| A host file can have settings that a Rust server cannot follow | A harmless one gives a notice. Another one is an error that names what to use | [See each setting](operations.md#settings-of-a-host-file) |
| `ph-rs run HOST` has no `dev`, `preview`, `migrate` and `reset` | The error names what to use | [See the verbs](operations.md#verbs-of-a-host) |
| A member of a compound host cannot read the drive that a plugin of a package declares | The start fails with an error that names the drive. A `$map` over all drives leaves it out. A member also gets the address of MCP when `MCP_ENABLED=false` turns MCP off, and TypeScript leaves it out | [Declare the drive](operations.md#outputs-and-escapes-of-a-host-file) in `reactor.drives` too |
| `ph-rs run HOST build` needs the outputs of other hosts. TypeScript builds without them | The build fails with the name of the host | [Use `--outputs`](operations.md#outputs-and-escapes-of-a-host-file) |
| `endpoints.mcp` of a Switchboard is the only output that can be absent. TypeScript reads the schema of each runner | An absent optional output of another runner is an error | Read outputs that always exist |
| A generated Rust binding refuses a value of an interface or union without `__typename` when it can have several types. TypeScript takes the first type | The read is an error that names the types | [Write `__typename`](packages.md#generate-rust-bindings) in the reducer |
| `ph-rs mcp` needs a running server. `ph mcp` can start one | It fails without a server | [Start the server first](operations.md#connect-an-mcp-client-over-stdio) |

## Server

| Difference | Effect | What to do |
| --- | --- | --- |
| The store has another format, in SQLite or PostgreSQL. TypeScript migrates its own earlier stores | A server refuses a TypeScript store and changes nothing in it | [Move the documents](operations.md#move-the-documents-of-a-typescript-server) |
| A server stops when its port is in use. TypeScript tries the next 20 | The start fails with the port in the message | [Set another port](operations.md#a-port-that-is-in-use) |
| A host file without an address listens on `127.0.0.1`. TypeScript listens on every interface | Other computers cannot connect | [Set `runner.host`](operations.md#settings-of-a-host-file) and a sign-in |
| A server speaks HTTP only. TypeScript has `server.https` | A host with this setting stops with an error | [Put a proxy in front](deployment.md#serve-https) |
| A server refuses pages of other origins, and a local or `OPEN` server refuses unknown host names. TypeScript accepts both | A web app on another address is blocked | [Set `server.origins` or `allowedHosts`](operations.md#addresses-browsers-and-proxies) |
| Forwarded headers count only after a setting. TypeScript always trusts them | Links have the wrong address behind a proxy | [Set `publicUrl`](operations.md#addresses-browsers-and-proxies) |
| Only one server writes to a store by default. TypeScript has no such rule for PostgreSQL | A second server waits, and a rolling update never finishes | [Stop the first one before](operations.md#one-writer-for-each-store), or [let several servers share the store](operations.md#several-servers-with-one-store) |
| Servers that share a store say so with `node.instances`, and refuse settings that are only right for one server. TypeScript has no such setting | A setting such as attachments on the disk stops the start | [Read what each server needs](operations.md#several-servers-with-one-store) |
| With `server.syncUrl`, a drive link names a second address in `graphqlEndpoint`, and its own one in `ownEndpoint`. TypeScript names only its own | A TypeScript client syncs with the second address. A Rust client stays at the first one. An earlier version of it refuses the link with an error and needs the GraphQL address | [Set it only for a platform with small requests](operations.md#run-on-a-platform-with-small-requests) |
| While the database is away, GraphQL answers with status 503. TypeScript answers with 200 and an error | A proxy sees the failure | [Run it under a supervisor](operations.md#keep-a-server-running) |
| Queries, connections, subscriptions, requests, answers and the grants of a document have limits. TypeScript has only the body size and the timeouts of Node | A very large query gets `QUERY_TOO_COMPLEX`, a body with very many values status 413, and a query that asks for the same values very many times `ANSWER_TOO_LARGE`. Large answers to many callers at the same moment get status 503 with `SERVER_BUSY` | [Change the limits](operations.md#request-limits) |
| In a Worker, a request and a WebSocket message have at most 4 MiB by default, and a step of a workflow 10 minutes. TypeScript permits a body of 50 MiB. Pushes of a sync client and files have other limits | A larger request gets status 413, a larger message closes the socket with 1009, and a longer step fails | [Send less at once, or raise the limit](worker.md#limits), and [divide long steps](worker.md#workflows) |
| In a Worker, `server.limits.connectionSeconds` has no effect, because the platform has the connections. TypeScript has no such setting | A connection stays open until one side or the platform ends it | Nothing |
| [Several objects](worker.md#several-objects) of a Worker are one server, and each has its own drives. TypeScript has no such host | A subscription without its drive gets `DRIVE_NEEDED`, and so does an upload without its drive or document. A request that names more than 1,000 documents, jobs and channels gets `TOO_MANY_NAMES`. A backup has one object. The setting `privacy` is refused | [Name the drive](worker.md#what-a-client-has-to-do), or keep one object |
| A Worker refuses the settings `authorization.ownerClaim` and `authorization.offlineCredentials`. Both are of Rust alone | The server does not start with them | [Name the administrators](worker.md#the-address-and-the-administrators) |
| The server ends the subscription of a client that is more than 1,024 changes behind, with the code `SUBSCRIPTION_LAGGED`. TypeScript keeps all of them in memory | A slow client must read the state again | [Subscribe again](applications.md#follow-changes-without-a-gap) |
| `jobChanges` ends the subscription after the status `READ_READY` or `FAILED`. TypeScript keeps it open. Both send the current status first, and nothing for a job that does not exist or that the caller may not read. If the caller may read the document only after the last event of the job, or if another server runs the job, a job that becomes visible later can show its status up to 5 seconds late | The client gets `complete` after the last status | Nothing |
| The account that submitted a job can always read its status with `jobStatus` and `jobChanges`. TypeScript asks only whether the caller may read the document | A person sees that their deletion is done, although it ended their access | Nothing |
| A purge removes the permission record of the document at once, on every server that follows it and trusts its key for erasures. TypeScript removes it after the peers confirmed, and only on the server that erases | A peer that never had the document gets no marker for it | Nothing |
| `removeNode` refuses a document that is neither a node nor a child of the drive, with `NodeNotFoundError`. TypeScript deletes any document with that ID or slug from a Document Drive | Another document cannot be deleted by mistake | Use `deleteDocument` |
| A copy of a folder that fails deletes the documents that it wrote until then, or the error names them. TypeScript leaves them without a place in the drive | No parts of a copy that nobody finds. Peers can get a document together with its deletion | Copy the folder again |
| An action that the server makes itself, such as the entry of a new document in its drive, gets its time when it joins the queue of its document. In TypeScript it gets the time before that | Documents that are created at once do not replay the history of their drive | Nothing |
| The AI gateway takes 16 requests of one account at a time, and 256 together. TypeScript has no limit | The next one gets status 429 or 503 | [Wait for the end of another](operations.md#request-limits) |
| Attachments have a limit of 256 MiB, and a reservation ends after 1 hour. TypeScript has no limit, and 24 hours | A larger file gets status 413 | [Change the limits](operations.md#attachment-limits) |
| On an `OPEN` server, all callers without an account together can store 1 GiB of attachments. TypeScript has no limit | Their next upload gets status 507 | [Change `attachments.maxAnonymousBytes`](operations.md#request-limits) |
| An upload gets status 507 when the disk of the server is full, and status 400 when the client stops it. TypeScript answers with status 500 to both | The TypeScript client reports a failed upload in each case, with the status in its text | Make space on the disk |
| A wrong, expired or revoked token gets status 401 with `Authentication failed` from the attachment routes, also on an `OPEN` server. TypeScript ignores the token there, and has another text for a revoked credential | A client with an old token hears of it | Get a new token, or send none to an `OPEN` server |
| The body of a reservation needs the content type `application/json`, and `sizeBytes` must be a whole number also without `clientHash`. TypeScript accepts both, but no `clientHash` that is `null` | Status 400 with the reason | Correct the request |
| A document gives access to a file if one of its operations names the file, and the operation was applied without an error and allowed by the permissions of the document. TypeScript asks only whether it had an error | A file that only a refused operation names gets status 404 | Add the file with an account that can change the document |
| A server with S3 also takes an upload at the address of its reservation. TypeScript answers with status 405 | A peer that cannot reach the bucket can still send its files | Nothing. Clients [use the bucket](operations.md#direct-s3-uploads) when they can |
| [In a Worker](worker.md#attachments), in Connect, in the desktop app and with `ph-rs sync`, the erasure of a document also deletes its files that no other document uses. TypeScript and a native server keep them | The files are gone | Keep a copy before the erasure |
| Some variables and settings of TypeScript have no effect | The start logs a warning for each variable, and one for all server keys of `powerhouse.config.json`. It does not name keys for Connect, Studio or the generators | [See the variables](settings.md#typescript-variables-without-an-effect) and [the keys](operations.md#the-project-file) |
| A `.env` or `powerhouse.config.json` that cannot be read stops the start. TypeScript continues without it | A typing mistake is visible at once | [Correct the file](operations.md#where-a-server-reads-its-settings) |
| Without a list of plugins, a host has no MCP and no attachments. TypeScript has both | The endpoints are missing | [Name the plugins](operations.md#settings-of-a-host-file) |
| Metrics of the Node process do not exist, there is no profiler, and Sentry gets errors only | Some charts stay empty | [See the metrics](operations.md#exported-metrics) and [the reports](operations.md#metrics-traces-and-error-reports) |
| `telemetry.sampleRatio` decides whether the trace of a request is sent, and not the flag in its `traceparent` header | The trace of a caller can lack the part of the server | [Trust the callers](operations.md#metrics-traces-and-error-reports) if they all come through your proxy |
| Reactor Monitor can view a server, but not start or configure it. The inspector lists both types of drives | The host builder and the routing panel do not work | [See what works](operations.md#view-a-server-in-reactor-monitor) |
| The router for several servers refuses a document that no backend has. TypeScript selects a backend. A few calls are missing | An error where TypeScript sends the request on | [See the differences](../crates/ph-router/README.md#differences-from-typescript) |
| There is no gateway for GraphQL federation | A gateway cannot resolve entities | [Use one server](packages.md#graphql-federation) |
| The tools of MCP that write are off on a network address. TypeScript always offers them | A call gets `FORBIDDEN` with the setting | [Set `mcp.allowWrites`](operations.md#mcp-tools) |
| In a [Worker](worker.md#analytics-privacy-and-the-ai-gateway), the recovery of the platform keeps an erased document for 30 days. `erasureRequest` has the field `recoverableUntil` for this, and TypeScript does not have it | Until this time, the operator can take the whole database back to a moment before the erasure. On other servers the field is `null` | Name this time to the person who asked |
| Some answers of MCP differ, and `getCodegenStatus` does not exist | An assistant can see another code | [See the list](qualification.md#mcp-tools-that-differ) |

### GraphQL answers that differ

For invalid requests, reads of missing documents and errors that a model declares, a Rust server gives the same codes and HTTP status as TypeScript. The text of a declared error is the same too, and the text for a missing document is always `Document not found: <id>`. [The comparison](../interop/graphql-answers.mjs) sends the same requests to both servers. This table has the answers that are known to differ, and why. `INTERNAL` stands for `INTERNAL_SERVER_ERROR`.

| Request | TypeScript | Rust | Reason |
| --- | --- | --- | --- |
| Read a deleted document, also with a typed query or with `get` in package code | `NOT_FOUND` by default. The state at the deletion with `REACTOR_DOCUMENT_DECISIONS=true` | Always `NOT_FOUND` | A client must not show a deleted document. `documentOperations` keeps the history, and `documentServed` is true, so that a peer can fetch the deletion. TypeScript hides this history too, unless that setting is on. |
| Write to a deleted document with `execute` or `executeAsync` | Refused with the text `Document <id> was deleted at <time>`: `INTERNAL` for `execute`, a failed job for `executeAsync` | `INTERNAL`, `Failed to execute actions: Document not found: <id>` | It is the same answer as for a missing document. |
| `evaluateActions` on a deleted document | `allAllowed` is false | `NOT_FOUND` | It answers like the other queries of a client. |
| `evaluateActions` with more candidates than `node.limits.maxActions`, 4,096 | Answers | `BAD_USER_INPUT` | One job takes no more actions either. |
| Rename, delete or edit a missing document, or create one below a missing parent. `evaluateActions` or a list of relationships for a missing document | `INTERNAL` | `NOT_FOUND` | The client can tell a missing document from a failure of the server. |
| `execute` on a missing document | `INTERNAL`, `Failed to execute actions: Document <id> not found` | `INTERNAL`, `Failed to execute actions: Document not found: <id>` | One text for all missing documents. The TypeScript browser client looks for this one. |
| `executeAsync` or `executeBatch` on a missing document | A failed job | An error, `INTERNAL` for `executeAsync` and `NOT_FOUND` for `executeBatch` | Permissions are checked before a job starts, and a missing document has none. |
| `childIds`, `documentOutgoingRelationships` and `documentIncomingRelationships` of a document with more than 100 relationships | The first 100, and no cursor for the others | All, in pages | The others would be missing without a notice. |
| `findDocuments` below a parent with more documents than the limit | The first page, and no cursor for the others | All, in pages | The others would be missing without a notice. |
| `findDocuments` below a drive of the type `powerhouse/reactor-drive`, and the same search of the browser client | No files, because the search only follows relationships of the type `child` | The files too. They have the type `drive/child` | The command line, the MCP server and applications list a drive with this search. Other types of relationships, such as `reference`, give nothing in both. |
| `findDocuments` below a missing parent | An empty list | `NOT_FOUND` | An empty list would say that the parent exists. |
| A page limit below 0 in `findDocuments`, `documentModels` or `documentOperations`. A limit of 0, a cursor of another form or a negative `sinceRevision` in `documentOperations` | A list: empty, complete or without its last items | `BAD_USER_INPUT` | The request has a mistake, and the list would hide it. |
| An empty ID, or one that is too long | `NOT_FOUND` | `BAD_USER_INPUT` | No document can have such an ID. |
| `addRelationship` or `removeRelationship` with a missing target | Succeeds | `NOT_FOUND` | A relationship to nothing gives a parent a child that nobody can open. |
| `updateRelationship` for a relationship that is not there | An error without a code of its own | `RelationshipNotFoundError` with the same reason | The client can tell it from a failure of the server. |
| `moveRelationship` | Removes the relationship from the first parent, then adds it to the second one | Adds it first. With the same parent for both, it only adds | After an interruption between both, the document still has a parent. A repeated move completes it. |
| `removeRelationship` from a document to itself | Succeeds | `OPERATION_REJECTED` | No such relationship can exist. |
| `addRelationship` from a document to itself | `INTERNAL` | `OPERATION_REJECTED` | The document refuses it, not the server. |
| An action with an unknown scope | Stored | `INTERNAL`, `Failed to execute actions: unknown scope` | No reducer and no permission rule covers such a scope. |
| An action with an unknown type | Stored without an error | Stored with the error `undeclared operation <type>` | The history shows that the action did nothing. |
| `execute` or `mutateDocument` with an action that the permissions of the document deny | `INTERNAL`, `Failed to execute actions: Authorization denied: …` | `FORBIDDEN`, `Authorization denied: …` with the reason | The client can tell it from a failure of the server. Both store nothing, and `executeAsync` gives a failed job. |
| An action with an invalid signature | `INTERNAL`, `Failed to execute actions: Invalid signature …` | `InvalidSignatureError` with the same reason | Peers and clients can tell it from a failure of the server. |
| `createDocument` with an unsigned document whose state has no default `auth` part | Creates the document | `SIGNED_ACTION_REQUIRED` | Only a signed action may choose the permissions of a document. |
| `createDocument` with an operation that is not valid | Ignores it | `BAD_USER_INPUT` | A part of the import would be lost without a message. |
| A sync call for the channel of another user | `FORBIDDEN` | `ChannelOwnerMismatchError` | A Rust peer keeps its operations and tries again. After `FORBIDDEN` it gives them up. |
| An unknown remote in the inspector | `INTERNAL` | `NOT_FOUND` | The client can tell a missing remote from a failure of the server. |
| The `_empty` field of an input without fields | Stored in the action | Not stored | The schema needs the field, and the model does not have it. |
| A database or file error in a resolver | The text of the error | `Internal server error`, and the text in the log | The text can contain paths, addresses and table names. |
| A store that does not answer | Status 200 and an error | Status 503 and `STORE_UNAVAILABLE` | A proxy and a client can see that a later try can succeed. |
| A stored record that is damaged | `INTERNAL` with the text of the error | `RECORD_DAMAGED`, without the name of the record. With `DOCUMENT_PERMISSIONS`, the documents below a damaged one look like hidden ones until the repair. A sync call that needs a damaged record, or a drive with a damaged head, gets status 503 | A later try cannot succeed before the operator [repairs it](operations.md#an-outage-of-the-database). A peer keeps its operations after status 503. |
| A write whose end the server does not know, because its store went away meanwhile | An error with the text of the database | `WRITE_UNCONFIRMED` with `jobId`, `documentIds` or both, and status 200 | The write can be done. The client looks for the job and the new documents before it sends the write again. See [an outage of the store](operations.md#an-outage-of-the-database). |
| A write whose signer cannot be checked, because the service for it does not answer | A failed job after 4 attempts | Status 503 and `TRUST_UNAVAILABLE` after 2 seconds, or after 5 when the service holds the connection | The caller can send the request again. The operations of a sync peer wait in both, and here [the server goes on by itself](operations.md#an-outage-of-the-sign-in-service). |
| A token that cannot be checked, because the Renown service does not answer | Status 401, as for a wrong token | Status 503 with `TRUST_UNAVAILABLE` and `Retry-After`. A WebSocket closes with 1013 instead of 4403 | The token can still be valid. A client that hears 401 throws it away. See [an outage of the sign-in service](operations.md#an-outage-of-the-sign-in-service). |
| A query that is too large, costs too much, or has more than 64 nested levels | Runs | `QUERY_TOO_COMPLEX` | One caller cannot block the server. See [request limits](operations.md#request-limits). |
| A request with the hash of a persisted query instead of its text | `PERSISTED_QUERY_NOT_FOUND`, and the client sends the text once | `PERSISTED_QUERY_NOT_SUPPORTED` | Rust does not store queries. The client then sends the text of every query by itself, so you do not have to change its settings. |

The text of a syntax or validation error comes from the GraphQL library, so its words differ. Other texts can differ in their words too, and a Rust text has no prefix such as `Failed to fetch document:`, except in `execute`, `executeAsync` and `findDocuments`.

### The order of a search

A search for a type in GraphQL and in the browser client lists the document that changed last in this store first, as in TypeScript. The time when the change arrived here decides, not the time that its author wrote. Changes that arrive together, in one page of a sync or in one batch, keep the order that they have there, although this server runs several documents at the same time.

For example, a server got the documents A, B and C at 10:00, 11:00 and 12:00. At 13:00, a laptop that was offline sends an edit of A from 10:30. The server now lists A, C, B, and `lastModifiedAtUtcIso` of A is 10:30.

- The cursor is a number of rows, as in TypeScript. If a document of a later page changes before you read that page, it moves to the front. You then get the last document of the page before again, and see the changed one only when you start again.
- A document that a version before this rule changed last has the time of the author until its next change.
- A new calculation without a new operation moves no document, for example `ph-rs rebuild`, the restore of a backup or a drive that moves to another object. TypeScript sets all times again when it makes its index again, in the order in which the operations were written. So the order stays the same there too.

[A live test](../interop/search-order.mjs) compares both.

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
| A value with more than about seven digits, such as `1234567.89` | Stores it as a number of 4 bytes, and answers `1234567.9` | Answers `1234567.89` | The answer has what the package wrote. |
| A currency conversion without a `start` and without a price for a period | `value` is `null`, with a GraphQL error for each such value | `value` is `null` | The other periods are complete, and many clients drop an answer with errors. |

The `analyticsStore` of a package differs too:

- In a resolver, Rust gives it the rights of the caller, and it can write only in a mutation. TypeScript checks neither. `onSetup` of a subgraph cannot write either.
- `getMatchingSeries` sorts the rows by their start and has no row numbers in `id`. TypeScript sorts them in the order of the writes. In both, the answer has every row before the `end` of the query. In Rust, it must also fit in one message to the package, 16 MiB by default.
- A listener for a source in another process runs after the write has returned, and its error does not reach the writer. See [watch an analytics source](packages.md#watch-an-analytics-source).
- With the setting `analytics: true`, a Rust server also has [rows for its documents](operations.md#analytics).

## Access

| Difference | Effect | What to do |
| --- | --- | --- |
| A document without permissions of its own is protected. TypeScript opens it to every caller | Users lose access to such documents after a move. A server with the variables of TypeScript logs a warning | [Set `DEFAULT_PROTECTION`](operations.md#execution-and-service-settings) |
| An `OPEN` server listens only on this computer. TypeScript also opens it to the network | The start fails with a network address | [Turn on a sign-in](operations.md#choose-the-trust-boundary), or set `PH_ALLOW_PUBLIC_OPEN` for a network that you trust |
| New settings that open protected documents need a confirmation. TypeScript applies them at once | The start stops | [Add `--confirm-open`](operations.md#change-the-access-settings) to one start |
| A token needs an end, at most 7 days from now. TypeScript also accepts a token without an end | An older script gets `UNAUTHENTICATED` | [Make a shorter token, or raise the limit](operations.md#which-tokens-a-server-accepts) |
| `signIn` of the Renown SDK with a `username` or a `userImage` saves the profile with a token without an end. A server with `node.renownDirectory` refuses it, and TypeScript accepts it | The user is signed in, but the profile stays empty. The SDK shows no error | [Save the profile with a shorter token](operations.md#which-tokens-a-server-accepts): call `upsertUserProfile` with one from `getBearerToken` with `expiresIn` |
| A token can name the server that it is for. TypeScript refuses each token with an audience | A token for another server is refused in both | [Set `authorization.audience`](operations.md#which-tokens-a-server-accepts) |
| Without `node.requireCredentials`, a server stores an edit whose signer has no credential for the account in it, or names no account. TypeScript with `authEnforcement` refuses it | The edit has no account. A grant for an address does not apply to it, also when the credential comes later | [Set `node.requireCredentials`](operations.md#choose-the-trust-boundary) to refuse it |
| The credential behind a token is always checked | The start fails with `SKIP_CREDENTIAL_VERIFICATION=true` | [Approve your own identity](operations.md#develop-without-a-renown-service) |
| A server checks the credential of an open subscription each second. A Worker does it before each event, after a start, and when a credential or a permission changes on this server. TypeScript does it every minute | In a Worker, a socket without events can stay open after its credential was revoked. It gets no event | [See when a Worker checks](worker.md#subscriptions-while-the-object-sleeps) |
| A `RENOWN_SOURCE` other than `remote` needs a step before the first start. TypeScript uses `remote` for an unknown value | The start fails, and the message names the value | [Move the credential checks](operations.md#move-the-credential-checks-of-a-typescript-server) |
| A server with `node.renownDirectory` removes expired credentials, and one account has space for about 800 active ones. In a file, all credentials and profiles share 16 MiB. TypeScript keeps all of them, each in a document | An account above the limit cannot sign in with another app until a credential expires or is revoked | [See the directory](operations.md#choose-the-trust-boundary) |
| A kept credential ends at the date that its wallet signed. TypeScript accepts it longer while the Renown service is away | Users sign in again after that date | [See a private server](operations.md#run-a-private-server-on-your-own-computer) |
| A server makes a new key. It does not take the one of the TypeScript server | A policy that names the earlier key does not apply | [Give a grant to an account address](moving.md#what-does-not-move-by-itself) first |
| With a sign-in, an upload needs an account that can create or change a document. TypeScript accepts each verified account | Status 403 for a reader | [See attachment limits](operations.md#attachment-limits) |
| Secrets in a host file are errors, such as the URL of a database | The import stops and names the variable to use | [Set the variable](operations.md#settings-of-a-host-file) |

## Not decided or not tested

These points are open. Decide yourself if you need them before you depend on this port.

| Open point | State |
| --- | --- |
| Independent security review | Nobody outside the project has reviewed the code. The [tests](qualification.md#what-is-compared) check expected decisions only |
| Signed desktop releases | No release is signed or notarized for macOS or Windows. The [publisher](desktop.md#package-an-application) must do it |
| Updates of a desktop app | Tested on macOS with a throwaway key and a feed on the same computer, never from a hosted feed. Windows and Linux never installed one |
| Desktop apps on Windows and Linux | [Installed and used on test runners](qualification.md#installers), never by a person on a computer in use. Wayland, `pacman` and ARM are not tested, except an unpacked Debian package on ARM |
| Live provider accounts | OAuth, workflow pieces, S3, Renown, the licence check and AI models ran against local replacements. Try each provider that you need |
| Safari, Firefox and Edge | [Released Safari](qualification.md#checks-with-released-browsers) runs each night on macOS and in an iPhone simulator, never on a real iPhone. Released Firefox and Chrome were tested once by hand, and Edge never |
| Long load | There is no test that runs for days or with many real users. [The benchmarks](qualification.md#growth-with-the-size-of-a-server) are short |
| Kubernetes | [The example](deployment.md#restart-replace-and-upgrade-the-container) is not tested |
| Published releases | Binaries, crates, an image and the [contract kit](../contracts/KIT.md#get-the-kit) are not published. The owner of the port decides about them |

## About this page

This page and the lists that it links are complete as far as the differences are known. These lists have more details:

- [Workflows](qualification.md#workflows-that-differ)
- [MCP tools](qualification.md#mcp-tools-that-differ)
- [The router for several servers](../crates/ph-router/README.md#differences-from-typescript)
- [Variables without an effect](settings.md#typescript-variables-without-an-effect)

A change that adds or removes a difference also changes its row here. The owner of the port can still change this form and each difference that is a decision.
