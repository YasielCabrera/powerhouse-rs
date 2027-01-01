# Inside the Rust implementation

**Start at the boundary your application owns.** An online UI can use `ph-remote`. An offline application opens `ph-runtime` and uses `ph-sdk`. A service that accepts edits from other nodes adds `ph-switchboard`. A model author can work entirely in `ph-model`.

The Cargo workspace is the implementation. The package at the repository root preserves the [original experiment](proof.md). The [contract kit](../contracts/KIT.md) is a separate distribution that a new language implementation can use independently. See [qualification](qualification.md) for the tested scope and external dependencies.

## Which process owns what?

```mermaid
flowchart TB
  subgraph A["Desktop or embedded process"]
    Native["Native egui application"] --> SDK["Rust SDK"]
    Editor["Approved React editor"] --> Bridge["Scoped editor session"] --> SDK
    SDK --> Local["Local Reactor"]
    Local --> SQLite[("SQLite")]
    Local <--> Client["Requesting channel"]
  end
  subgraph B["Browser or native Connect window"]
    UI["Connect · Yew or React"] <-->|"RPC v4"| Worker["SharedWorker · Rust Wasm"]
    Worker --> BrowserStore[("PGlite")]
    Worker <--> BrowserSync["Requesting channel"]
  end
  subgraph C["Switchboard"]
    Entry["HTTP · GraphQL · subscriptions"] --> Access["Request context"]
    Access --> Graphs["Reactor API and approved graphs"]
    Access --> Server["Serving channel"]
    Server <--> Reactor["Server Reactor"]
    Graphs --> Reactor
    Reactor --> Store[("PostgreSQL or SQLite")]
    Reactor --> Projects["Processors and jobs"]
    Access --> Blobs["Attachment service"]
  end
  Client <-->|"GraphQL"| Entry
  BrowserSync <-->|"GraphQL"| Entry
  UI -. "remote mode" .-> Entry
  Online["Store-free Rust client"] --> Entry
  Other["TypeScript peer"] <-->|"GraphQL"| Entry
```

Every replica owns its own signing material, physical indexes, queue, channel positions and projections. Connecting peers does not give them access to each other's database. A browser with `reactorClient: "remote"` sends requests to the server without creating a local replica. A native application can also mount subgraphs directly on its local Reactor without opening a socket.

## Follow a write

1. **Prepare.** A versioned model declares the state, inputs, errors, reducer and upgrade. The caller chooses a document, branch and scope. Resolve slugs and any cross-document placement first. Sign the action against the relevant previous state. A browser wallet session and a document signature serve different purposes.
2. **Accept.** [Admission](../crates/ph-reactor/src/admission.rs) verifies the identity, target, request and policy requirements. Queue input and the pending job become durable. If the store does not answer this commit, the server looks for the job and sends it again under the same ID, up to five times. The pauses need about 1.5 seconds together, and after 10 seconds it stops in any case. The store accepts a job ID only once. Then the caller gets an error of the type [`Unanswered`](../crates/ph-reactor/src/jobs.rs) with the job ID, because the store can still have the write. GraphQL and MCP give it the code [`WRITE_UNCONFIRMED`](operations.md#an-outage-of-the-database). An error that says that nothing was written, such as a full disk, has no second try. A caller can keep the returned handle, leave and check the same job ID later. A client that loses the reply should reconcile the original job or action before issuing another write.

   **An edit whose caller waits for its end skips the queue if it can.** Such a caller uses [`submit_awaited`](../crates/ph-reactor/src/at_once.rs), and nobody else knows the job ID before the end. If no job of the document waits and the job gets an executor within a second, or a tenth of `node.limits.readSeconds` if that is less, it runs first, and one commit has the job, its operations and its result. The store never has it as pending. If this commit fails, or the job needs more than 5 seconds or half of `node.limits.readSeconds`, the job goes through the queue with the same ID. If the disk of the store is full, the caller gets that error instead, and nothing is queued. With one server, it stays before every job that the server accepted meanwhile. A mutation that returns the ID of a job at once and a batch always use the queue.

   **A new document in a drive usually needs two commits.** The first one has the document. The second one has the link in the drive and the lists of the drive. With the policy `DOCUMENT_PERMISSIONS`, the first one also has a record that the creation has not ended. The second one then has the owner of the document too, and removes that record. Nobody else sees the document before its owner is stored. The owner follows in a commit of its own if the second commit cannot have it, for example because another server changed the settings of the permissions, or because one request creates more than 16 documents. After a crash the next start does the same, or another server with the same store. With `projection_worker`, the lists of the drive need a commit of their own. Clients can create documents in one drive at the same time. Each link then waits in memory for the ones before it, without an executor. Together with the wait for an executor, that takes at most 2.5 seconds, or a quarter of `node.limits.readSeconds` if that is less. After that, or if too many edits wait in memory already, the link goes into the queue. A server that has a store on another computer for itself first reads the records of the new document and its drive with one question, because such a store needs the same time for one record as for twenty. It does not do that for a copy.

   **Several servers with one store do not see the edits that another one runs.** So each commit of a new edit has guards on the queue and the head that gave the edit its time. If another server was faster, or the job is too slow, the edit goes to the end of the queue and gets a later time. It then runs after a job that its own server accepted meanwhile. This is also true for an edit with a time that its author signed, which keeps that time. So the new edits of all servers only append, and no edit moves after its answer, if the [clocks of the servers agree within 5 seconds](operations.md#several-servers-with-one-store). An operation that is 5 seconds or more in the future, from a client with a wrong clock, stays the last one. A new edit then gets the time of the clock of its server, so the order of the edits is only as exact as these clocks. A new change of rights still comes behind the last one, however far ahead that is. A time that a person or a client chose never changes. Such an edit, and one that comes by sync, sorts by its time as in TypeScript.

   **Every write of new jobs reads the heads last and together.** If other servers are faster several times, it waits up to 20 ms before each further try.
3. **Execute.** The [scheduler](../crates/ph-reactor/src/scheduler.rs) orders work per document and limits parallel jobs. [Replay](../crates/ph-history/src/replay.rs) combines received actions with local history. It recomputes decisions, skips, retractions, dispatches and model errors. A late action can invalidate an earlier projection. Checkpoints are optional accelerators. The signed history remains the replay input.
4. **Commit.** [Execution](../crates/ph-reactor/src/execution.rs) guards the records used by the decision. The store publishes the job's event append, head and result together with durable projection work. A conflicting revision forces a fresh decision. `written()` can finish before a materialized view catches up. Inspect the outcome of each action. A committed domain rejection differs from a failed job.
5. **Read.** [The view](../crates/ph-reactor/src/view.rs) applies the caller's permissions. A consistency token names the coordinates a read must cover. `readable()` waits for publication. `document()` additionally requires the edit to have applied. Use change notifications to invalidate caches and refresh from the authorized view after gaps. Derived search and analytics indexes have independent progress.

The log is the only record that cannot be lost. This table tells what the store keeps beside it for one document:

| Record | Contents | Computed again from the log |
| --- | --- | --- |
| Event | The signed operation and the account that its signer was verified for | No |
| `reactor.accounts` | Verified accounts of operations that an earlier version wrote, or whose proof came after the operation. The other events have their own | No |
| `reactor.unnamed` | In a browser: a mark for a document with permissions where a signer has no verified account yet. The worker asks again for these signers | No |
| `reactor.head` | Current state without the relationships, the folders and the nodes of a `powerhouse/document-drive`, the next undo and redo target of each scope, replay checkpoint with the revision of each group that it used, referenced groups | Yes, by `rebuild` |
| `reactor.view` | The state that readers get, without the same parts, and the time when the last change arrived in this store | Yes, by `rebuild`, without the time of the arrival. `rebuild` keeps this time from the stored view, or from `reactor.recent` if the view is lost. Without both, the document gets the time that the author of the change wrote |
| `reactor.link` | One record for each operation that changed a relationship, a folder or the nodes of a `powerhouse/document-drive` | Yes, by `rebuild` |
| `reactor.link-incoming`, `reactor.type` | Indexes: the relationships by their target, and the documents by their type | Yes, by `rebuild`. A relationship that ended keeps a small mark, which a purge reads |
| `reactor.access` | The rules that decide who may read the document. A list asks it instead of the document | Yes, by `rebuild` |
| `reactor.card` | The name, the earlier names, the type and the deletion of the document, and the drives that list it | Yes, by `rebuild` |
| `reactor.recent` | An index: the documents of a type, the last changed one first. [The time when the change arrived in this store](differences.md#the-order-of-a-search) decides | Yes, by `rebuild`, with the time from `reactor.view`. `rebuild` also removes the entries that no document has any more |
| `reactor.drive`, `reactor.drive-node` | How far the nodes of a drive are prepared, and one record for each file and folder | Yes, by `rebuild` |
| `reactor.drive-order`, `reactor.drive-name` | Indexes: the nodes of a drive and of each folder in the order of a page, and the nodes that ever had an equal name, each with the times when it took a name or gave it back. A rename writes only the entries that change, for the last name and the new one. An entry of an earlier name that is lost, damaged or without its times is therefore only corrected by `rebuild` | Yes, by `rebuild` |
| `reactor.group-members` | The revision of the members of a group. A change of the name does not raise it | Yes, by `rebuild` |
| `reactor.group-change` | One record for each change of the members: its time and who came or left | Yes, by `rebuild` |
| `reactor.auth-references`, `reactor.auth-references-apart` | Indexes: the documents that name a group. The second one has the documents on other branches, and groups | Yes, by `rebuild` |
| `reactor.group-dirty` | A group whose other documents still wait for a check, and the time of its earliest new change | No. The check deletes it |
| `reactor.group-place` | How far the copy of a group is in the log of its home, on [a server with several objects](worker.md#several-objects) | Yes. The copy then takes all operations again |
| `reactor.keyframe` | State without the same parts, undo targets and checkpoint at one position. A read ignores a damaged one | Yes. The next writes add new ones |
| `reactor.job`, `reactor.batch` | Receipts. Nothing reads them to decide a write, except that a waiting job reads the ones it depends on | No. [Deleted after a time](operations.md#storage-growth-and-cleanup) |

An edit in the `global` or `local` scope continues from the checkpoint in the head, also after a model upgrade, in a group and in a document that names a group. A change in another scope needs a replay of the complete log.

**A late action and an undo start at a keyframe.** A late action starts at the last keyframe before its place. An undo, a redo and the search for their target start at the last keyframe before the oldest operation that they change. If an operation after this keyframe is a `RETRACT` too, the keyframe is also before its target. The result is the one of [a complete replay](../crates/ph-history/src/late.rs). In these cases, an undo still replays the complete log:

- The document was upgraded to another model version, or it got relationships.
- The reducer can read the other scopes, and the document has permissions or operations in both the `global` and the `local` scope. This applies to every model in JavaScript, and to a model of `Model::new` without [`without_context`](../crates/ph-model/src/lib.rs).
- The document is a group, whose members have a history of their own.
- One of these changed after the keyframe: the permissions of the document, its slug or preferred editor through the `header` scope, or the files and folders of a `powerhouse/document-drive`.
- No keyframe is left before this operation.

**A replay of an upgraded document has two steps.** The first one goes through the operations in the order of time and decides which ones are refused. The second one sorts them around the accepted upgrades and [selects the model version](../crates/ph-history/src/upgrades.rs) for each one. Without an upgrade both are one step. An upgraded document has no checkpoint, so each edit replays its history, in these cases:

- A condition in its permissions reads the content of the document.
- An upgrade names operations that did not arrive yet, or a later upgrade names a lower version.

**Who may use a document depends on its ancestors.** [`ParentIndex`](../crates/ph-reactor/src/parents.rs) has the links from a document to its parents, and [the access module](../crates/ph-api/src/access.rs) has the permissions of each document. Both work in one of two ways:

- A native server has all of them in memory. With several servers for one store, each server follows the changes of the others. A commit tells them about a document that is new, deleted or erased, or whose child links changed, also after a late operation. An edit that changes nothing of this tells nothing, so edits of different documents do not compete for one record. A server that has this index itself still tells about each edit of a draft branch or of a deleted document.
- With `Config::access_cache`, both keep [the ones that were used last](../crates/ph-reactor/src/parents/limited.rs) and read the others while they decide. This needs a store that answers without a wait, see `Store::at_once`, and that nobody else writes to. For other stores the setting has no effect.

The rules are the same code for both. [Generated trees and changes](../crates/ph-api/tests/generated.rs) compare the answers. A decision about a document whose parents a commit changes at that moment waits for the end of the commit.

**A start does a fixed amount of work and leaves the rest to [duties](applications.md#call-the-background-work)**, each with limited passes and a name that stays the same:

| Duty | Work | Code |
| --- | --- | --- |
| `powerhouse/jobs` | The queues of 256 documents in a pass. A start runs them itself if there are fewer than 32. The owner of a new document is stored before anybody can see it | [recovery.rs](../crates/ph-reactor/src/recovery.rs) |
| `powerhouse/models` | The rest of the log, to find missing models. The record `runtime.used-models` has the position | [registry.rs](../crates/ph-sdk/src/registry.rs) |
| `powerhouse/silent-channels` | The channels of clients that did not synchronize for 90 days | [background.rs](../crates/ph-switchboard/src/background.rs) |
| `powerhouse/channels` | The channels that stopped inside a page. The first use of a channel does this for itself | [background.rs](../crates/ph-switchboard/src/background.rs) |
| `powerhouse/unchecked-signers` | The received edits whose signer the sign-in service could not name. [unchecked.rs](../crates/ph-sync/src/unchecked.rs) decides when to ask again | [background.rs](../crates/ph-switchboard/src/background.rs) |
| Each processor | Its part of the log | [processor.rs](../crates/ph-processors/src/processor.rs) |

[The test](../crates/ph-switchboard/tests/start.rs) counts what a start reads, with 100 and with 2,000 documents.

**A GraphQL schema is built at its first request** if [the store knows](../crates/ph-api/src/engine.rs) that the same subgraphs fitted together before. The record `runtime.checked` has a digest of their schemas, of the types of the installed models, and of the source of `ph-api` and `Cargo.lock`, which [the build](../crates/ph-api/build.rs) adds. It holds no schema: a schema needs the resolvers of the program, so the program always makes it from its present text. The start that checks new subgraphs builds each schema once and does not keep it. A change of the packages also checks them all, and keeps those of the routes that had a request. A build runs beside the requests, and only the requests of its route wait for it.

**A sign-in is checked for each request and for each event of a subscription.** Two parts of this check do not repeat:

- [The file of the credentials](../crates/ph-identity/src/credentials.rs) is read again only if it is another file or has another size or time. The check takes no lock, because a writer always replaces the complete file. A change works on a copy, so checks go on with the registry in memory until the file is replaced. For 2 to 3 seconds after a change, each check locks and reads the file, because two changes can share the same time. On Windows, each check takes the lock, because only an open file tells there whether it is another one, and an open file cannot always be replaced.
- [The signature of a token](../crates/ph-identity/src/signed.rs) depends only on its text. The process remembers the SHA-256 of up to 10,000 tokens with a right signature. The end, the audience, the credential and the rights are checked each time.

**The members of a group come from two places.** [Members](../crates/ph-reactor/src/members.rs) describes the records.

- An access check, and an edit that is newer than every change of the group, use the present members in the head of the group. They never read the earlier changes.
- A replay needs the members at the time of each operation, so it reads the records of the changes.

A checkpoint remembers the revision of each group that it used. It is still good after a change of the group that is later than its last operation. The commit of an edit fails and starts again if a group changed in between. After a change that sorts before a stored change of the group, the next edit of each document that names the group replays the document once.

**The author of a group edit does not wait for the documents that name the group.** The commit of the edit also writes `reactor.group-dirty`. The events of the edit go out, and then a background task checks the documents. It reads the log only of a document with an operation that is not older than the change. After a failure it tries again, with pauses of up to one minute, and the next start of the process also goes on with it. `refresh_groups()` does this work and waits for it, and `ph-rs` calls it at the end of each command except `doctor`. [Change a group](operations.md#change-a-group) tells what users see until it is done.

**The records beside the log must not grow with the children of a drive.** A new child adds one `reactor.link` record and its index entries, in the commit that changes the head. The head tells how many entries belong to it, and a read adds them to the document. `get_bare` in the view skips the relationships and folders. Use it when they are not needed, and `edges` or `sources` for those of one document. `outline` also skips the nodes of a `powerhouse/document-drive`, for a caller that needs only the header, the permissions or whether the document is there. A subscription reads a document in this way too, so `Client::changes` gives documents without relationships unless the search asks for them. The first start after an upgrade [converts an older store](operations.md#storage-growth-and-cleanup). A [benchmark](qualification.md#growth-with-the-size-of-a-server) measures this kind of growth.

**The nodes of a `powerhouse/document-drive` are part of its state, and the store keeps them apart from it.** The [reducer](../crates/ph-system-models/src/document_drive/nodes.rs) of the drive says which nodes an operation changes, and the `reactor.link` record of the operation has only these. A reader who asks for the state gets it with all nodes, as before. The state, its hash, the operations and the sync protocol are the same as in TypeScript. Four rules hold:

- An edit needs all nodes, because equal names get a number and the hash covers the complete state. So [the reactor keeps the nodes](../crates/ph-reactor/src/contents.rs) of the drives that changed last, up to 32 MiB for all drives together, and 8 MiB in a browser. A drive with 5,000 files needs 1 to 2 MB. After a restart, the first edit of a drive reads its records once.
- The hash of the state tells whether the nodes in memory or in the records are the right ones. If they are not, the edit replays the history of the drive.
- One part of the work still grows with the drive: each operation writes the canonical JSON of the state into one SHA-1. [The benchmark](qualification.md#growth-with-the-size-of-a-server) shows how long that takes.
- A package can bring its own model for this type. Its reducer needs the complete state, so the nodes of such a drive stay in the state.

**The state of a document can have megabytes, so a request reads it as few times as it can.** A parsed state needs several times the memory of its text. A read of one document parses it once, and an edit at most four times. Three rules keep it that way:

- [`View::access`](../crates/ph-reactor/src/view.rs) decides with the small record `reactor.access`, which has the type and the permissions. The commit that changes the permissions in the head also changes this record, so a reader who lost the access gets nothing from this commit on, also while the views are behind. Only a permission that depends on the content (`doc.` in a condition) needs the head.
- Hash a state with [`state_hash_of`](../crates/ph-wire/src/lib.rs). It writes the canonical text directly into the hash, and it takes a value in pieces, so that nobody copies a state to put it into a larger value.
- The [cache for records](operations.md#what-holds-memory) makes no text of a record that is too large for it.

[A test](../crates/ph-api/tests/memory.rs) counts the memory of an edit of a document of 10 MB, and [another one](../crates/ph-api/tests/graph.rs) counts the reads.

**A host with little memory limits its answers in three places.** Only the Worker does this:

- `Config::page_weight` ends a page of documents, operations or a sync poll early. With it, [`Reactor::turn`](../crates/ph-reactor/src/loads.rs) also lets one caller at a time load a document or a page, because nobody knows the size before that. A sync channel first reads only the positions of its operations, with `Store::positions`, and then a few operations at once. Never wait for a package with this turn.
- [`Answer`](../crates/ph-api/src/http/room.rs) counts what the resolvers return and what goes into the answer, with the names of its fields, in the same `Room` as the requests. A query about the schema has no resolver here. [`Paths`](../crates/ph-api/src/paths.rs) counts its fields, and [`Scale`](../crates/ph-api/src/discovery/scale.rs) does it for the executor of `/graphql/r`, which makes its whole answer at once. The fields of a value point into it and need no copy.
- [`sending`](../crates/ph-api/src/http/sending.rs) gives a large answer to the client in small parts and watches that the client takes them.

**A field that only reads its value has no resolver.** The GraphQL library runs each field as a future of its own, through all extensions. So [`direct.rs`](../crates/ph-api/src/direct.rs) writes the whole answer below a resolver in one walk, also for each event of a subscription. The library still runs the fields if one of them has a resolver or arguments or is a part of the schema, if a value does not fit its type, or if the answer finds no place. So each error comes from the library. The walk must count the same place in `Answer` and about the same work in [`pace.rs`](../crates/ph-api/src/pace.rs) as the fields would. If you change one of them, change both. The tests of `direct.rs` compare the answers, the errors and the counted place with those of the library, in many sizes of the room.

**A page of a drive or of a search must not read the rest.** [`DrivePages`](../crates/ph-reactor/src/drives.rs) gives one node, some nodes, a page of a folder or everything below a folder. [`find_page` and `edge_page`](../crates/ph-reactor/src/pages.rs) give a part of a search and of the relationships of a document. They read the indexes above, and no document of a file. The commit that changes the name or the place of a node also changes its entries. So a page needs no tree of the drive in memory, and the memory of the server does not grow with the readers. Five rules hold:

- **A file that the reader may not open leaves no trace:** no gap, no cursor, no count, and no number in another name. A page looks up the permission record of each of its files and reads on until it is full. Two kinds of documents need their head as well: one with a permission that depends on its content (`doc.` in a condition), and a group that the reader can only see as a member.
- The number of an equal name depends on who reads. A page reads the nodes that ever had this name in this folder and counts the ones that the reader may see. The index entry of each has its times and whether its document has rules, so the page looks up only the permissions of documents with rules.
- Some drives have rows that change several nodes at once, such as a `MOVE_NODE` of an earlier format in a `powerhouse/reactor-drive`, or more than 1,024 rows for one node. A page of such a drive reads the records of all its nodes, still without the documents.
- Each question to PostgreSQL costs the way over the network, so a page usually needs two: one for the places of its files and folders together, and one for the equal names. Its nodes and their permissions are usually in the memory of the server, which keeps a record from its second use. Without it, they need one question each. If hidden files leave a page too short, it asks again for more places. If the names of a page have 1,000 entries or more together, each name needs a question of its own. The page reads the nodes before it asks for the permissions, so one decision is enough for one round. After several rounds it decides again.
- The offset of a search costs reads, because a cursor of a search is a number, as in TypeScript. The cursor of a drive is a place, and a late page costs the same as the first one.

`listing()` and `find()` still give everything. Use them only for a job that needs all nodes or documents.

**The rows of an analytics source must not make a new row or a query slower.** Each row is a record of its own. [The module of the rows](../crates/ph-analytics/src/rows.rs) lists all records:

| Record | Contents |
| --- | --- |
| `analytics.rows`, `analytics.spans` | One row. Its key has the time, the source and a number. The spans are rows with an end or a vesting function |
| `analytics.days` | The sum of the rows of one source, day, metric, unit and set of paths. |
| `analytics.heads`, `analytics.index` | The next number of a source, and the place of each of its rows for a deletion |
| `analytics.paths`, `analytics.labels` | The paths that rows used, and their labels. A label counts for its path in all sources |

- A commit changes a row together with its sum and its index entry. A query reads all its ranges from one commit, so it never sees half of a write.
- A result needs the balance of everything before its start. The query takes it from the sums of the earlier days, and reads single rows only for its own days. A query without a start reads all rows up to its end, because every row can be in a period.
- Rows share a sum only if all their paths are equal. A processor that puts the number of an operation in a path gets a sum for each row. A query then still reads one record for each earlier row. The TypeScript stores read every earlier row in all cases.
- A sum adds the values of a day first. So the last digits of a `sum` can differ from an engine that adds one row after another.
- An earlier version kept all rows of a source in one value. The new version gives each row its own record, some rows in each commit. The commit that moves the last rows of a source deletes the old value. No query reads rows before all sources are done.

A batch is a dependency graph of individual jobs. A job can touch several targets, for example creating a document and linking it to a parent. Do not assume that every sibling in a batch rolls back with a failed job. Check all receipts, including blocked descendants. The [scheduler tests](../crates/ph-reactor/tests/scheduler.rs) and [cross-target tests](../crates/ph-reactor/tests/targets.rs) exercise these cases.

[`Executors`](../crates/ph-reactor/src/executors.rs) gives out the executors by caller, which is the one of `ph_store::Share`. An edit that waits there without a queue has its time already, so later jobs of its document stay behind it. A job of another document can still change this one. So the edit looks at the heads again after the wait, and its commit guards them. If one changed, it goes into the queue and gets a later time. With several servers on one store, no edit waits like this. A job that has a place of `Scheduler::large` or of an engine goes before the others of its caller, because somebody can wait for that place.

Large jobs share `Scheduler::large`, which has places for half of the executors. The number of actions alone can make a job large: more than 100, or more than 128 if they come from a peer, because a page of a channel has that many. The scheduler knows this before the job starts. The rest depends on the state. The executor reads that anyway, so it decides there, before the model gets that state: `Reactor::check_room`. If no place is free, the job gives back its executor and starts again when it has one. A write whose caller waits starts without a queue and has a few seconds for that. A large one goes into the queue instead, because its model would go on after that time, beside the second attempt. With a shared store, the server that takes over the writes of others can still start a queued job that does not move for three seconds. Then both do the work, and one of them can store it. A job waits for a place without an executor, and never the other way round, so two jobs cannot hold each other up. A recovery does not wait for a place, and also not for a job that runs already. It goes on with the other documents, and workers of their own run the rest. Only the end of a host waits for all jobs of its process.

**A processor writes nothing for an operation that it does not want.** [The module of the leases](../crates/ph-processors/src/hold.rs) has the rules:

- A processor keeps its lease after a pass. It gives it back after five idle seconds, at a stop and before a command such as `retry` or `replay`. A lease that lasts for more than a minute goes back after each pass, because after a crash the next process waits for its end.
- A position without a new delivery is only in memory for these seconds. After a crash, the processor looks at the same operations again and still does not want them. The commit of a delivery always has the position, so the idempotency keys stay the same.
- If several servers share the store, or on a Worker, both go to the store at the end of each pass. Another server cannot ask for them, and a Worker can end at any time.
- On such a store, a pass takes the lease before it reads its position. Another server can install a new build or run a command until then.
- Nobody takes the lease of another process before its time is over, because a handler can still run there. This is also so when a start takes the lease of a dead writer early, because [the lock beside the SQLite file](../crates/ph-runtime/src/lock.rs) says nothing about handlers. A running processor looks again every five seconds, and this wait is no failure.
- A pass that takes the lease after it read its position reads the revision of the checkpoint again. If somebody changed it meanwhile, the pass begins again.

## Follow a synchronization round

```mermaid
sequenceDiagram
  participant A as Requester
  participant B as Responder
  participant R as Receiving Reactor
  A->>B: Touch collection, filters and protocol
  B-->>A: Agreement and channel progress
  A->>B: Push page of signed operations
  B->>B: Persist incoming page and dependencies
  B->>R: Submit accepted rows for replay
  R-->>B: Durable job outcomes
  B--xA: Acknowledgement lost
  A->>B: Resume with last confirmed position
  B->>B: Recognize delivered rows
  B-->>A: Confirm durable progress
  A->>B: Poll reverse direction
  B-->>A: Authorized page and next position
  A->>A: Stage, replay and advance acknowledgement
```

The two directions have separate state. A staging cursor alone cannot acknowledge application. The outbox references local events and tracks their source to avoid echoing a peer's own operations. It also skips replays, the events that only move an operation to a new position after a late edit or a changed decision. Unavailable dependencies can hold work while unrelated documents continue. A changed membership or permission can require backfill even when no new document edit arrived. A channel therefore keeps the list of its documents in `sync.visible`, with everything that the list depends on: the last event, the rebuilds, the access rules of the host and the features of the peer.

A channel makes the list again when a changed document is in it, when the walk to the list met that document, or when the document can give the peer a right. A group can change the rights of any document, so a drive with a group makes the list again after each change that is more than an edit of a content. A Worker has a limited access cache. It does not know which documents are below another one, so a changed right on a document with children counts for every channel. The process remembers in memory which of the last 8,192 documents changed. A channel that is further behind, and each channel after a restart, makes the list again. An `Access` implementation tells what changed with `versions` and `changed`. With only a `version`, each new version makes the lists again, and without one every poll does.

After an edit, a channel asks the log only for the documents that changed since its last look. A channel that is further behind than the memory of the process asks for all of its documents.

**During a long history, a client asks for the next page while it stores the last one.** It does this if the server has more, if it is not time to send its own edits, and if the page has at most 1 MiB. So it holds at most two pages, whatever the length of the history: this one, and the next one with the usual limit of a page. The question confirms only what the store of the client knows as processed. The end of a page has no commit of its own then: the commit that stores the next page has it, see `Ending` in [state.rs](../crates/ph-sync/src/state.rs). After a crash between the two, the page is still in the inbox, and the client finds that it has all of its operations. If the time of a part ends, the client drops a page that came early, and gets it again in the next part. Client and server agree on this with `readsAhead` in the manifest of the touch. The server then leaves out what the client says that it received, although it is not confirmed. If an answer was lost, the client names the lower position, and the server sends the page again. The client asks a peer without `readsAhead` as before, and such a client gets the same answers as before.

**An empty page of a TypeScript server is not always the end.** That server answers `touchChannel` first and then adds the operations of the channel in parts of 500, so a poll between two parts has nothing and no `hasMore`. After a touch, a client goes on until three answers in a row were empty and nothing came for half a second more than the longest pause before. A channel that never had an operation waits up to 5 seconds, because a whole drive has at least its own ones, and the report then has a `notice`. Own edits still go out during the wait, for at most 10 rounds. [A live test](../interop/first-sync.mjs) has a server that needs long for each part. A Rust server announces `readsAhead` and reads the operations for each poll, so its first empty page is the end.

The queue of a channel is in memory. The store has only the operations that the peer got and did not confirm, and the positions in the log before the first unsent one. That is at most one page, or three for a client that asks for a page early. A confirmation alone makes no commit: the next commit has it, or the one after a minute without any. Until then it is in the memory of the process, and the client repeats it with each poll. The confirmation of a deletion, of an erasure or of any other operation of a deleted document is stored at once, and so are more than 8 confirmations together. After a restart, or on another server with the same store, the channel finds the others in the log again. An earlier version reads the same record. Each document that a peer made has a small record in `sync.created`, and `sync.drive` lists the channels of each drive. `sync.sweep` has the time of the last search for channels of clients that are gone, and the channels whose removal a crash interrupted.

An erasure takes a position in the log. A channel has the position up to which its peer knows the erasures, the position up to which it looked at them, and the number of those that the peer cannot take. Its record therefore has the same size after one erasure and after thousands. Exceptions are the markers that wait for a confirmation and those that the peer refused, which the record names. The list of the held erasures is made on request, with `SyncManager::holds_of`. An erased document has no permissions any more, so a server that starts later cannot tell from them who could read it. If the peer of a server had the document, `sync.created` names it until the channel is gone. Each process reads the list of the erasures again after a new one, once for all channels.

A record of an earlier version names each erasure that its peer confirmed or could not take. The next poll replaces these names by the positions. After a rollback, the earlier version does not see the positions. It sends the markers of the drive once more, and peers skip those that they have. The same happens during a rolling update, each time that a client changes between a server of the earlier version and one of this version: neither of them keeps what the other one noted.

An idle poll therefore reads no document, no edit and no marker of an erasure, whatever happens in other drives. An idle client saves its channel at most once per minute. It calls `touchChannel` when a session starts, after an error, and when the page names another manifest. The [mixed relay](../interop/mesh.mjs) and [live contract](../contracts/live.mjs) exercise both roles.

Attachment bytes use a second transfer. The receiving peer finds the references of the stored operations in an index that follows its log, verifies authorization and content, then records a transfer receipt. Missing bytes remain retryable after the operation channel catches up. Neither a global hash nor knowledge of a file ID grants access.

## Workspace map

Each link opens the implementation. Internal database keys, service handles, scheduler choices and Rust trait names are local details. The shared contracts measure externally visible results.

### Models, evidence and history

| Crates | Responsibilities |
| --- | --- |
| [ph-wire](../crates/ph-wire) · [ph-signing](../crates/ph-signing) | Identifiers, action and operation shapes, scope coordinates, canonical bytes, checksums and v2 signature verification. |
| [ph-model](../crates/ph-model) · [ph-model-derive](../crates/ph-model-derive) | Rust declarations, typed inputs, scalar coercion, validation issues, reductions, versions, model cases and Wasm exports. |
| [ph-model-js](../crates/ph-model-js) · [ph-quickjs](../crates/ph-quickjs) · [ph-model-wasm](../crates/ph-model-wasm) | Trusted Node module host, optional QuickJS execution in the program or as a WebAssembly module, Wasmi guest host, and the TypeScript adapter for Rust families. |
| [ph-packages](../crates/ph-packages) · [ph-registry](../crates/ph-registry) · [ph-codegen](../crates/ph-codegen) | Artifact and definition pins, verified archives, npm assembly, registry lookup, integrity locks and generated typed Rust clients. |
| [ph-history](../crates/ph-history) · [ph-policy](../crates/ph-policy) | Deterministic ordering, retractions, replay, authorization evidence, group membership and conditions. |
| [ph-drive](../crates/ph-drive) · [ph-system-models](../crates/ph-system-models) | Drive nodes and placement, the code-first Reactor Drive and Group families, the workflow and connection documents, and an opt-in implementation of TypeScript's document-drive. |

### Storage, APIs and synchronization

| Crates | Responsibilities |
| --- | --- |
| [ph-store](../crates/ph-store) | Store contract, transactions, revision guards, append-only events, feeds, logical snapshots, leases, journal and memory implementations. |
| [ph-store-sqlite](../crates/ph-store-sqlite) · [ph-store-pg](../crates/ph-store-pg) | Persistent SQL adapters, migrations, guarded commits, restart, maintenance and writer takeover. PostgreSQL also takes several servers at once. |
| [ph-store-object](../crates/ph-store-object) | The SQLite store on the database inside a Cloudflare Durable Object, for WebAssembly. It has the SQL, guards and migrations of `ph-store-sqlite`. |
| [ph-store-browser](../crates/ph-store-browser) · [ph-store-hypercore](../crates/ph-store-hypercore) | PGlite journal for a browser worker and an optional trusted Node bridge to Hyperbee. Hypercore retains old blocks. |
| [ph-reactor](../crates/ph-reactor) · [ph-sdk](../crates/ph-sdk) | Queue, execution, recovery, versioned views, jobs, token-bounded reads, typed clients, drives, groups, upgrade helpers and subscriptions. |
| [ph-sync](../crates/ph-sync) · [ph-sync-graphql](../crates/ph-sync-graphql) | Both channel roles, holds, filters, local transport, GraphQL requests, streams and reconnect. |
| [ph-identity](../crates/ph-identity) · [ph-runtime](../crates/ph-runtime) | Profile and wallet keys, Renown grants, enrollment, signer trust, package activation, database ownership, drive provisioning and peer sessions. `Runtime::assemble` builds a runtime from its parts, also in WebAssembly. The feature `native` of `ph-runtime` has the files, the local databases, the lease and the processes. It also has [the servers that share one store](operations.md#several-servers-with-one-store), with the owner of each background work. |
| [ph-rt](../crates/ph-rt) · [ph-rt-macros](../crates/ph-rt-macros) | Tasks, timers and the clock, natively from Tokio and in WebAssembly from the event loop. |
| [ph-attachment-core](../crates/ph-attachment-core) · [ph-attachment-sync](../crates/ph-attachment-sync) · [ph-attachments](../crates/ph-attachments) | Typed references, authorized reconciliation shared with Wasm, streaming stores, HTTP reservations, verification, retention and S3. The trait `Blobs` is the interface for a storage: a folder, S3, memory, or the R2 bucket of a Worker. |
| [ph-remote](../crates/ph-remote) · [ph-router](../crates/ph-router) · [ph-cutover](../crates/ph-cutover) | Online read and signed write clients, [one client for several servers](../crates/ph-router/README.md), cutover checkpoints and rollback. |

### Server composition

| Crates | Responsibilities |
| --- | --- |
| [ph-api](../crates/ph-api) · [ph-switchboard](../crates/ph-switchboard) | Composed and individual subgraphs, generated model APIs, GraphiQL, WebSocket and SSE streams, permissions, server lifecycle, management and operations UI. `Services::build` assembles all services from their parts, also in WebAssembly. The feature `native` of `ph-switchboard` has the command line, the listener, the signals and the files. |
| [ph-worker](../crates/ph-worker) | One Switchboard in a Cloudflare Durable Object, for WebAssembly, with the Worker in front of it. It runs [locally in `workerd`](worker.md), `ph-rs cloud` deploys its [npm package](../crates/ph-worker/npm), and it is not ready for production. |
| [ph-host](../crates/ph-host) · [ph-processors](../crates/ph-processors) · [ph-extensions](../crates/ph-extensions) | Host exports, deployment settings, run records, plugin order, durable processor checkpoints, supervision and TypeScript service adapters. `ph_extensions::PackageHost` runs the code of packages. Its implementation with Node processes is behind the feature `native`. The program `ph-extension-host` runs such processes for a server in a Worker, behind the feature `companion`. |
| [ph-analytics](../crates/ph-analytics) · [ph-inspector](../crates/ph-inspector) · [ph-telemetry](../crates/ph-telemetry) | Analytics projections, scoped diagnostic views, execution observations, metrics, optional OTLP export and error reports. |
| [ph-workflow](../crates/ph-workflow) · [ph-secrets](../crates/ph-secrets) | Workflow definitions, execution journals, schedules, webhooks, polling triggers, subflows, waits, approved pieces, run files, OAuth and encrypted service credentials. |
| [ph-http](../crates/ph-http) | The one interface for the requests that a server sends itself: `reqwest` on a native host and `fetch` in WebAssembly, with the same limits for time and size, no redirects, and the rule against private addresses. |
| [ph-mcp](../crates/ph-mcp) · [ph-ai](../crates/ph-ai) · [ph-privacy](../crates/ph-privacy) | Tools for MCP clients, model gateway, disclosure, erasure planning and purge propagation. |

### Applications and evidence

| Crates | Responsibilities |
| --- | --- |
| [ph-cli](../crates/ph-cli) · [ph-conformance](../crates/ph-conformance) | Developer and operator CLI, document commands for a store or a running server, a stdio bridge for MCP clients, project scaffolding, package assembly, host commands, installers and the independent Rust contract driver. |
| [ph-desktop](../crates/ph-desktop) · [ph-window](../crates/ph-window) | Native egui workspace, embedded Switchboard, scoped React editor child and standalone Connect application window. |
| [ph-connect](../crates/ph-connect) · [ph-connect-worker](../crates/ph-connect-worker) · [ph-web](../crates/ph-web) | Connect site compiler and server, Rust worker and existing browser RPC, identity and file adapters, Yew editor bindings. |
| [ph-tracker](../crates/ph-tracker) · [ph-tracker-web](../crates/ph-tracker/web) | Project board, native app, server, search index and Rust browser editor. |
| [ledger](../crates/ledger) · [ph-examples](../crates/ph-examples) · [ph-sprint-example](../crates/ph-sprint-example) · [ph-field-notes](../examples/field-notes/models) | Lab guests, interoperable example models, versioned boards and file references. |

## Where to make a change

- **Model behavior** starts with a portable case. Run it on every enabled host. Publish new versions with the migration cases and the existing history chain.
- **Reactor or store logic** starts with an observable history. Compare cold replay, interrupted jobs and the durable view. Add a storage adapter by satisfying the [store contract](../crates/ph-store/README.md) and its failure tests.
- **Portable crates** also run as WebAssembly. The step `Portable crates` of [`npm run verify -- rust`](qualification.md#reproduce-the-checks) compiles them, and [its list](../scripts/verify.mjs) names them. Take tasks, timers and the clock from [ph-rt](../crates/ph-rt/src/lib.rs), and ask in the manifest of a crate only for the features that it uses. Put what needs an operating system in a section of the manifest for native targets, or behind a feature `native` that is on by default.
- **Work without a request**, such as a clean-up or a poll, is a [duty](../crates/ph-rt/src/duty.rs): one limited pass that tells when it is due again. Do not write an endless loop with a timer, because a serverless host cannot run it. Test a duty with a budget of one item, and compare the result with an unlimited pass.
- **A host without a listener**, such as a serverless Worker, uses [ph-api](../crates/ph-api) without its feature `native`. `ph_api::router` is a plain Tower service. The host gives it an `http::Request`, with the address of the client as the extension `Peer`. For a WebSocket, the host also adds the extension `ByHost`. The router then does all checks and answers `101` with a `Connection` in the extensions of the response. The host opens the socket, gives each message to the `Session` of the connection and does what its answers say. [`socket`](../crates/ph-api/src/http/socket.rs) documents the steps, and [the test](../crates/ph-api/tests/hosts.rs) shows them. A `Session` holds no socket and no timer. A subscription over server-sent events has `Events` there instead, and the host sends their parts. A host that can sleep saves the client with `Connection::save` and the messages of open subscriptions with `Session::keep_messages`. After the sleep it calls `Connection::restore`, `Connection::resume` and `Connection::listen`, and then `Host::recheck`, so that all connections check their credentials. [`sockets.rs`](../crates/ph-worker/src/sockets.rs) of the Worker does all of this.
- **A service of the server** goes into [the assembly](../crates/ph-switchboard/src/services.rs), which the native server and a host without disks share. Take secrets, files and package code from its `Place`, and not from the environment. What needs a listener, a signal or the command line goes into [`server.rs`](../crates/ph-switchboard/src/server.rs). [A test](../crates/ph-switchboard/tests/parts.rs) compares the schemas and routes of both.
- **Network changes** need both peer roles and an old peer. Keep tests for missing replies, stale acknowledgements, denial and replay. A change to a wire rule needs a reviewed new contract release.
- **Application capabilities** belong behind a public client or service boundary. A resolver, processor, editor or assistant tool has only the capabilities its host exposes. Test with denied data as well as an administrator.

## Rules for code that runs in a Worker

[A Switchboard in a Durable Object](worker.md) has the same crates as a native server, but other rules. They hold for everything that `ph-worker` compiles.

- **The clock stands still while code runs.** It moves only when the code waits for something outside, such as a request to another server. So measure nothing with it, and never write a loop that ends at a time.
- **Give a turn to others by amount, not by time.** Count items or bytes, and call `ph_rt::yield_now` after some of them. A [duty](../crates/ph-rt/src/duty.rs) counts its work with its `Budget`.
- **A panic ends the object, and not only its request.** All other requests of this moment end too. Return an error for everything that data or a client can cause.
- **There are no files, no threads and no processes.** Everything runs on one thread, so a long calculation stops all others. What needs a disk or a process belongs behind the feature `native`.
- **Read pages, not lists.** The object has 128 MB of memory, and WebAssembly never gives memory back. A store can have millions of rows, so read some of them, use them, and drop them before the next ones. Limit a page by its bytes if a row can be large.
- **The object can end at each `await`.** Put what belongs together into one commit. Everything else has to begin again without harm.

### Lists to keep up to date

The compiler does not see that one of these lists misses an entry. Read this table when you add something of its first column.

| You add | Change this list | Without it |
| --- | --- | --- |
| A record in a new namespace that a start writes into an empty store | `START` in [`restore.rs`](../crates/ph-worker/src/restore.rs) | A new server refuses a restore, because its store does not look empty |
| Something that keeps its place in the log of operations | `READERS` in [`segments.rs`](../crates/ph-switchboard/src/segments.rs). Its comment names the readers that need no entry | Operations move into files before the reader had them. It still gets them, but slower |
| A record that the program writes about itself, and that is no data of a user | `PROGRAM` in [`moved.rs`](../crates/ph-store/src/moved.rs) | A server on a store that moved away fails when it writes the record |
| A record that is only right for this one store | `stays` in the same file | A backup or a move takes it to another server |
| Something that belongs to a document or a drive, and is stored outside of its history | `Moves::list` in [`moves.rs`](../crates/ph-switchboard/src/moves.rs). Copy it with the drive, or refuse the move | It stays in the old object when the drive moves, and is lost |
| A file that the server gives to a browser | `files()` in [`build.mjs`](../crates/ph-worker/js/build.mjs), and `OWN` in [`site.mjs`](../crates/ph-worker/js/site.mjs) for a server with a prefix | The Worker answers 404 for it |
| A migration of the SQLite store | `store` in the [`package.json`](../crates/ph-worker/npm/package.json) of the Worker: the name, `slow` for one that converts records, and `reads` if older versions cannot read the result. A test of `ph-cli` compares them | `ph-rs cloud` says that an update does not change the store |
| Another header or order between the Worker in front and the object | `VERSION` of `ph-calls` in [`worker.mjs`](../crates/ph-worker/js/worker.mjs). Each side has to understand this version and the one before. A method has no version, so keep its arguments and its result, and add another method instead | During an update, both versions run at the same time, and requests between them fail |
| An argument in GraphQL with the ID or the slug of a document | `DOCUMENTS` in [`names.rs`](../crates/ph-api/src/objects/names.rs). The lists after it are for content, graphs and fields that need the first object or all of them | With several objects, the request goes to an object that does not have the document |

Continue with [building an application](applications.md), [running a package across languages](packages.md) or [operating a deployment](operations.md).
