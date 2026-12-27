# Reactor storage

`ph-store` commits physical document events and JSON metadata together. The Reactor owns job semantics, model checks, authorization and peer acknowledgements. A transaction can guard the inputs it used, append history, advance a cursor and save a result before the caller acknowledges a job.

| Adapter | Open | Lifetime |
| --- | --- | --- |
| `ph_store::MemoryStore` | `MemoryStore::default()` | The last clone owns the data. Works on native and WebAssembly targets. |
| `ph_store_sqlite::SqliteStore` | `SqliteStore::open(path).await?` | A UTF-8 SQLite file in WAL mode with full synchronization. `memory().await?` opens a temporary store. |
| `ph_store_object::ObjectStore` | `ph_store_object::open(storage)?` | The SQLite database inside a Cloudflare Durable Object, from its `ctx.storage`. Only for WebAssembly. |
| `ph_store_pg::PgStore` | `PgStore::connect(url).await?` | A UTF-8 PostgreSQL database. `from_pool(pool)` accepts a SQLx pool with a consistent search path. |

The SQL stores share one source for their statements, their guards and the order of their steps, in [engine.rs](src/engine.rs). SQLite in a file and in a Durable Object also share [the migrations](migrations/sqlite). So a change of the format reaches both, and both refuse a store of a later version and convert one of an earlier version in the same way.

The native adapters use Tokio and run migrations when they open. Give the application its own database or PostgreSQL schema. Use `sslmode=verify-full` with trusted roots for remote PostgreSQL connections.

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
- `scan` returns live keys in UTF-8 byte order. It treats prefixes literally and starts after the supplied key. Separate pages can observe different commits. Guard a catalog key in the same batch if a decision depends on membership across a range.
- `visit` gives the entries of several key ranges, all from the same commit, also while somebody writes. It hands over one entry at a time, so the caller decides what it keeps in memory.
- `stream` starts at an inclusive zero-based physical index. The same operation ID can recur at another index. `document` returns all scopes on one branch. Both `document` and `feed` use an exclusive database ordinal.
- Ordinals begin at one and follow database commit order. SQLite takes a write lock with `BEGIN IMMEDIATE`. PostgreSQL locks the clock row until commit. Writers serialize within a store. The adapters read and write affected keys and streams in batches.
- A receipt lists ordinals in append order and revisions in metadata mutation order. A conflict rejects the full batch. Read the changed dependencies before retrying. If the connection breaks during commit, look up the guarded job result before submitting more work.

## One write for several commits

A store may offer `Store::ahead`, a view that already holds commits that are not durable yet. The Reactor runs queued jobs on this view and then calls `settle`. `settle` returns after everything that was decided before is durable, and several callers share one write. All other readers use the store itself, which shows a commit only after its write. So no edit, event or job result is reported before it is durable. A failed write refuses the complete group, and the store must be opened again.

`JournalStore` offers this view if `Journal::groups` returns `true`. The browser journal does, because each of its writes has a high fixed cost. The other adapters write each commit alone.

## Inside a Durable Object

`EmbeddedStore`, behind the feature `embedded`, works on a database that is a function and not a connection. The host implements the trait `Sql`: run one statement, run a function in a transaction, and tell the time. `ph-store-object` does this for Cloudflare. These rules keep the store within the limits of that platform:

- **A long value lies in parts.** A row can have 8 MB there. The store splits a JSON text above 1 MB into rows of the table `ph_store_parts`. Reads join it again, and the parts go away with the value. A program that opens such a database as a SQLite file cannot read these values.
- **The store gives others a turn.** No call waits for the database, so nothing else in the program would run otherwise. After at most 16 commits, 1,024 statements or rows, or 4 MB of text, each next call first waits for one turn of the event loop. Then it goes on, whatever the others do. A turn after each commit would make an edit several times slower. The store never decides this by time, because the clock of a Worker stands still while code runs.
- **No call waits between two statements.** Each statement returns all of its rows, because a cursor has no stable view after a wait. So `visit` and `export` hold up everything else until they end. Give `visit` short ranges, and do not call `export` for a large store.
- **Rows cost money.** A scan reads only live keys, through the index `ph_store_live_keys`, and not the markers of deleted ones. `store.sql().rows()` returns what the platform counted since the store was opened. [A test](../ph-store-object/tests/workerd.mjs) counts one signed edit: 28 rows written and 44 read.
- **Counters go up to 2^53 - 1**, the highest exact number of JavaScript. `restore` refuses a snapshot with a higher one.

A store belongs to one object. Objects of one class can share an isolate, so give each of them its own instance of the WebAssembly module.

## Ownership, purge and recovery

Acquire a named lease with `acquire_lease(name, owner, ttl_ms)`. Include `batch.fence(&lease)` in each protected write. The store checks the token and expiration inside the write transaction. Renewal rotates the token. Use the returned lease for later commits and release it when the worker stops. The namespace `$ph/lease` belongs to the store.

`batch.purge(document_id)` removes history across branches and permanently rejects new events for that document. It leaves the ordinal unchanged, so readers can encounter gaps. Include the corresponding metadata deletions in the same batch. The host manages external attachment bytes, old backups and peer notification.

The commit deletes only the first 500 rows of a long history. No reader sees the others, and `purge_rest()` deletes the next 500 in a transaction of its own. Call it until it returns `false`, also after a restart. The namespace `store.purges` belongs to the store, and has a row for each document with rows left.

`export` materializes a consistent snapshot in memory. It includes tombstones and purge fences. Authenticate external snapshots before import. `restore` validates the version, identifiers and ordering, accepts an empty destination and revokes imported leases. A restore preserves database ordinals. A peer still tracks its own delivery positions.

## Errors

`StoreError::is_temporary` divides the errors. `Backend`, `Conflict`, `LeaseLost` and `Schema` can go away, so a caller can wait and try again. `Invalid` and `Purged` come again for the same request, so a caller must give it up.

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
