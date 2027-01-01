# Reactor storage

`ph-store` commits physical document events and JSON metadata together. The Reactor owns job semantics, model checks, authorization and peer acknowledgements. A transaction can guard the inputs it used, append history, advance a cursor and save a result before the caller acknowledges a job.

| Adapter | Open | Lifetime |
| --- | --- | --- |
| `ph_store::MemoryStore` | `MemoryStore::default()` | The last clone owns the data. Works on native and WebAssembly targets. |
| `ph_store_sqlite::SqliteStore` | `SqliteStore::open(path).await?` | A UTF-8 SQLite file in WAL mode with full synchronization. `memory().await?` opens a temporary store. |
| `ph_store_object::ObjectStore` | `ph_store_object::open(storage)?` | The SQLite database inside a Cloudflare Durable Object, from its `ctx.storage`. Only for WebAssembly. |
| `ph_store_pg::PgStore` | `PgStore::connect(url).await?` | A UTF-8 PostgreSQL database. `from_pool(pool)` accepts a SQLx pool with a consistent search path. |

The SQL stores share one source for their statements, their guards and the order of their steps, in [engine.rs](src/engine.rs). SQLite in a file and in a Durable Object also share [the migrations](migrations/sqlite), except that only a file loses the index of the live keys. So a change of the format reaches both, and both refuse a store of a later version and convert one of an earlier version in the same way.

The native adapters use Tokio and run migrations when they open. Give the application its own database or PostgreSQL schema. Use `sslmode=verify-full` with trusted roots for remote PostgreSQL connections.

Their connections are divided, so that the reads of one caller leave room for others. `Share::reads(caller).hold(work)` and `Share::edits(caller).hold(work)` say for whom a future reads, and edits come first. Hand the share to a task that you spawn, with `Share::now()`. Work without a share counts as the reads of one more caller, and commits and renewals always come first. The rules are in [places.rs](src/sql/places.rs). One call of the store has one connection until it returns, so a call never waits for a second one while it has the first.

Keep polling a future that is in a call of the store. It has a connection, or a place in the line for one, and gives it to nobody while it stands still. So do not wait for other work in the body of a `select!` while such a future waits for its next turn, and do not leave one inside a stream whose reader can be slow. Poll both together, or give the call a task of its own.

## Commit a job

```rust
use ph_store::{Append, Commit, MemoryStore, Result, Store, Stream};
use serde_json::json;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let store: Box<dyn Store> = Box::new(MemoryStore::default());
    let stream = Stream::new("invoice-7", "main", "global");
    let mut batch = Commit::default();
    batch.guard("jobs", "issue-7", 0)
        .expect_stream(stream.clone(), 0)
        .append(Append {
            stream,
            index: 0,
            operation_id: "op-7".into(),
            payload: json!({"action": "ISSUE"}),
            source_peer: None,
        })
        .put("jobs", "issue-7", json!({"status": "committed"}));

    let receipt = store.commit(batch).await?;
    assert_eq!(receipt.ordinals, [1]);
    assert_eq!(receipt.revisions, [1]);
    assert_eq!(store.feed(0, 10).await?[0].operation_id, "op-7");
    Ok(())
}
```

## Read and retry

- `get` returns revision zero for a key that has never existed. A deletion increments the revision and leaves a tombstone, so a writer that saw revision zero cannot overwrite a create and delete cycle. JSON `null` remains a live value.
- `Commit::forget` removes a key together with its revision. The key then looks as if it had never existed. Use it only for keys that nobody writes again, such as the ID of a job, and that no other commit guards. `Store::deleted` lists the tombstones of a namespace, so that a program can forget the ones of an earlier version.
- `scan` returns live keys in UTF-8 byte order. It treats prefixes literally and starts after the supplied key. Separate pages can observe different commits. Guard a catalog key in the same batch if a decision depends on membership across a range. `scans` does several scans, and PostgreSQL answers up to four of them with one question.
- `visit` gives the entries of several key ranges, all from the same commit, also while somebody writes. It hands over one entry at a time, so the caller decides what it keeps in memory. `visit_short` gives the same. Use it for ranges that mostly have few entries: PostgreSQL answers them with one question if they have less than 1,000 together.
- `stream` starts at an inclusive zero-based physical index. The same operation ID can recur at another index. `document` returns all scopes on one branch. Both `document` and `feed` use an exclusive database ordinal.
- Ordinals begin at one and follow database commit order. SQLite takes a write lock with `BEGIN IMMEDIATE`. PostgreSQL locks the clock row until commit. Writers serialize within a store. The adapters read and write affected keys and streams in batches.
- A receipt lists ordinals in append order and revisions in metadata mutation order. A conflict rejects the full batch. Read the changed dependencies before retrying. If the connection breaks during commit, look up the guarded job result before submitting more work.

## One write for several commits

A store may offer `Store::ahead`, a view that already holds commits that are not durable yet. The Reactor runs queued jobs on this view and then calls `settle`. `settle` returns after everything that was decided before is durable, and several callers share one write. All other readers use the store itself, which shows a commit only after its write. So no edit, event or job result is reported before it is durable. A failed write refuses the complete group, and the store must be opened again.

`JournalStore` offers this view if `Journal::groups` returns `true`. The browser journal does, because each of its writes has a high fixed cost.

SQLite in a file and PostgreSQL do not offer it. There the commits that wait at the same time share a transaction and its flush, in the order of their arrival ([group.rs](src/sql/group.rs)). At most 64 commits and about 4 MB go into one, and it takes no more of them after 250 ms, because every other server waits for its lock. `commit` returns after the flush, so its caller notices nothing of this:

- Each commit has a savepoint and sees the records of those before it. If its guard fails or the database refuses it, only its own part goes back. An error that ends the whole transaction, such as a full disk or a lost connection, takes back all commits that the group has by then. Each of them then gets an attempt of its own before its caller hears anything.
- In PostgreSQL, the usual commits of a group share one read and one write, because each answer of a server on another computer takes time while all others wait for the lock. The same function as for one commit decides about each of them in memory, in their order, and each sees what those before it changed. So a refused guard costs the others nothing. An error of the database has no savepoint to go back to, so each commit then gets an attempt of its own. The first two commits show the pace of the database, and then as many follow together as fit into the time by their number and size. A commit that changes a lease, closes the store, or purges or removes something ends such a group. It begins the next one, in which each commit has a savepoint.
- The same happens if the database refuses the common end. If nobody knows what became of it, each caller gets `StoreError::Backend`. `StoreError::Unwritten` still says that the store has nothing of the commit.
- A commit whose caller goes away is written completely or not at all.
- The time of the database decides about a lease. It is new for each commit, or for the commits that share a read. A lease that ends within a second does not wait for more commits of others.
- A commit that is alone has no savepoint, and nobody waits to collect a group.
- A direct connection to PostgreSQL keeps one plan for each statement of a commit, so each statement must look up its rows one by one through an index. A plan for the values of each commit costs more than the statement itself. A plan of a join can be from the time when the tables were almost empty, and it would read them completely. The settings belong to the transaction, so a pooler may share the connection. Without kept statements, as behind a pooler in transaction mode, each statement still gets a plan each time.

A Durable Object writes each commit in a transaction of its own.

## Inside a Durable Object

`EmbeddedStore`, behind the feature `embedded`, works on a database that is a function and not a connection. The host implements the trait `Sql`: run one statement, run a function in a transaction, and tell the time. `ph-store-object` does this for Cloudflare. These rules keep the store within the limits of that platform:

- **A long value lies in parts.** A row can have 8 MB there. The store splits a JSON text above 1 MB into rows of the table `ph_store_parts`. Reads join it again, and the parts go away with the value. A program that opens such a database as a SQLite file cannot read these values. `SqliteStore::exported` can.
- **The store gives others a turn.** No call waits for the database, so nothing else in the program would run otherwise. After at most 16 commits, 1,024 statements or rows, or 4 MB of text, each next call first waits for one turn of the event loop. Then it goes on, whatever the others do. A turn after each commit would make an edit several times slower. The store never decides this by time, because the clock of a Worker stands still while code runs.
- **No call waits between two statements.** Each statement returns all of its rows, because a cursor has no stable view after a wait. So `visit` holds up everything else until it ends. Give it short ranges.
- **An export gives others a turn between two pages.** While it runs, the store notes the records that a commit changes and the documents that it purges, and the export reads them again. The last page has everything that was left, so it is the moment of the export. The notes are in the memory of the `EmbeddedStore`, so a database can have only one.
- **An import takes many transactions.** Until its end the store refuses everything else with `StoreError::Unfinished`, also in an earlier version of this program. If the object stops, open the store with `EmbeddedStore::unfinished` and import again, which first deletes what the last attempt left.
- **Rows cost money.** A scan reads only live keys, through the index `ph_store_live_keys`, and not the markers of deleted ones. `store.sql().rows()` returns what the platform counted since the store was opened. [A test](../ph-store-object/tests/workerd.mjs) counts one signed edit: 28 rows written and 44 read.
- **Old operations can lie in files.** Give the store a place for them with `EmbeddedStore::with_files`, and move them with `Store::segments`. Every read finds them there, and waits only if it needs one. A commit never does, because the last operation of each stream stays in the database. [`segments.rs`](src/segments.rs) has the rules, and a duty of `ph-switchboard` decides what is old.
- **Counters go up to 2^53 - 1**, the highest exact number of JavaScript. An import refuses a higher one.

A store belongs to one object. Objects of one class can share an isolate, so give each of them its own instance of the WebAssembly module.

## Ownership, purge and recovery

Acquire a named lease with `acquire_lease(name, owner, ttl_ms)`. Include `batch.fence(&lease)` in each protected write. The store checks the token and expiration inside the write transaction. Renewal rotates the token. Use the returned lease for later commits and release it when the worker stops. The namespaces `$ph/lease` and `$ph/lease-length` belong to the store. The second one has the time that each owner asked for. So a lease that ends much too late, because a clock was wrong, holds nobody up for longer than this time.

`batch.purge(document_id)` removes history across branches and permanently rejects new events for that document. It leaves the ordinal unchanged, so readers can encounter gaps. Include the corresponding metadata deletions in the same batch. The host manages external attachment bytes, old backups and peer notification.

The commit deletes only the first 500 rows of a long history. No reader sees the others, and `purge_rest()` deletes the next 500 in a transaction of its own. Call it until it returns `false`, also after a restart. The namespace `store.purges` belongs to the store, and has a row for each document with rows left. An export leaves out these rows and this namespace, and an import refuses the namespace.

## Move a whole store

`begin_export` reads the whole store in pages of about 1 MB, and `begin_import` fills an empty one with them. `transfer::copy` does both. The pages have the events, the records with their revisions, also of deleted ones, and the purged documents.

- **All pages together show one moment**, also while others write. A SQL store reads them in one transaction. PostgreSQL then gives the moment of the first page, and a Durable Object the one of the last. PostgreSQL ends an export if nobody asks for the next page within ten minutes, because it keeps the old rows for it.
- **A later line replaces the earlier ones** about the same record. A purge removes the events of its document in earlier lines. So a purge during an export of a Durable Object does not come back with an import, but the text of the operations can be in the pages. The other stores show an earlier moment. Their last page then fails with a conflict, and you have to start again.
- **An import is complete or absent.** It checks names, revisions, positions in the streams and the head. It keeps the ordinals and ends the leases. Authenticate an archive from somebody else first.
- `export` and `restore` do the same with one `Snapshot` in memory. Use them only for a small store.

The feature `archive` adds the file of `ph-rs backup`: lines of JSON, compressed with gzip. `archive::Writer` writes it and `archive::Reader` is an export that reads it. The first line has the version and the key of the server, and the last one the head, the number of lines of each kind and a digest of all lines. The reader gives the last page only if they match, so a cut or changed file never fills a store. Show the lines of an archive with `gunzip -c store.jsonl.gz`.

For a host that takes no large request, `archive::Cutter` cuts an archive into parts, and each one is a gzip file with whole lines. A part has a place: the number of the lines before it and the digest of these lines. `archive::Reader::part` reads one after the place of the part before it. The embedded store keeps this place in the same transaction as each page, so `continue_import` goes on after a crash. `EmbeddedStore::give_up` turns a store that has only the entries of a start into one that waits for an import.

## Errors

`StoreError::is_temporary` divides the errors. `Backend`, `Unwritten`, `Conflict`, `LeaseLost` and `Schema` can go away, so a caller can wait and try again. `Invalid` and `Purged` come again for the same request, so a caller must give it up.

`Damaged` is a value that the store has and nobody can read, for example after a fault of the disk. It comes again too, until somebody writes the record. The error has the namespace, the key and the revision, which is enough to guard the record and to replace it. Its text names the document, if the record belongs to one. It leaves out all other keys, because a key can be a secret. A page with a damaged record fails as a whole. `scan_around`, `lookup_around` and `feed_around` return the others of the page, and the places of the damaged ones.

Only `Backend` leaves the end of a commit open: the store can have it, although the caller got no answer. Look for the records of the commit before you send it again. After every other error, the store has nothing of the commit. If an adapter knows that a connection broke before the store could write, it gives `Unwritten` and not `Backend`.

## Portable limits

Pages contain 1 to 10,000 rows. Counters fit a signed 64-bit database integer. JSON values support up to 120 nested containers. `fits(&value, around)` tells whether a record can hold a value inside of `around` other containers. Identifiers must be nonempty UTF-8 strings without NUL. Namespaces and scopes allow 256 bytes each, branches 512 bytes, document and operation IDs 768 bytes each, and keys, lease owners and source peers 2,048 bytes each.

## Verification

```sh
cargo test -p ph-store -p ph-store-sqlite
cargo check -p ph-store --target wasm32-unknown-unknown
npm run verify -- worker
cargo test -p ph-store-pg --test all -- --include-ignored postgres::
```

`cargo test -p ph-store` also runs the contract on the embedded store, with a native SQLite that refuses what a Durable Object refuses. `npm run verify -- worker` runs it inside a real Durable Object of the local runtime `workerd`. It needs the [wasm-bindgen CLI](../../docs/qualification.md#reproduce-the-checks), and no account.

The PostgreSQL test requires `initdb` and `pg_ctl` on `PATH` and a non-root Unix account. It starts a disposable cluster under the workspace target directory with TCP disabled, forces an immediate restart during a transaction, verifies recovery and stops the server.
