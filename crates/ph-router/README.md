# ph-router

`ph-router` gives an application one client for documents on several servers. It is a supported public API of this repository, like [ph-remote](../ph-remote) and [ph-sdk](../ph-sdk). It corresponds to `packages/reactor-router` of upstream.

A backend is a server behind GraphQL or a Reactor in the same process:

```rust
let router = Router::new(
    vec![
        Backend::new("eu", Graphql::new("https://eu.example.com/graphql")?.authenticated(token)),
        Backend::embedded("local", api, identity),
    ],
    Options::default(),
)?
.signed_by(signer);

let document = router.rename(&key, "Budget").await?;
let folder = router.drive("drive-id").add_folder("2026", None).await?;
```

Use the address `/graphql` of a server. Its part `/graphql/r` has the documents too, but not the facts that `Options::requirements` and the check of document types need. Create one router for each user. Its routes and streams belong to the credentials of its backends.

## Operations

| Task | Methods |
| --- | --- |
| Read | `get`, `at`, `read`, `get_many`, `operations`, `related`, `edges`, `resolve_id_or_slug`, `has` |
| Search all backends | `find`, `models` |
| Create | `create`, `new_document`, `create_document`, `create_defaults` |
| Edit | `execute`, `submit`, `write`, `batch`, `rename`, `editor`, `undo`, `redo`, `targets`, `evaluate`, `upgrade` |
| Relationships | `link`, `update_link`, `unlink`, `move_link` |
| Delete | `delete`, `delete_many` |
| Jobs | `job`, `wait` |
| Drives | `drive(id)` with `node`, `nodes`, `descendants`, `add_folder`, `add_file`, `create_file`, `rename_node`, `move_node`, `remove_node` |
| Changes | `watch` |
| Routes | `locate`, `place`, `set_placement`, `clear_placement`, `forget`, `refresh_facts`, `snapshot`, `changes` |
| Requests of your own | `dispatch` |

The operations forward to `ph-remote`. To create a drive, make a draft with `new_document` and store it with `create_document`.

`signed_by` signs the actions that the router sends. The servers themselves perform the calls for relationships, deletions and empty documents. A server that needs a signature of the user for them refuses these calls. A signed write with more than one action also needs `with_models`.

## Where an operation runs

1. A backend that accepted what another one refused.
2. The placement of `set_placement`, and then the one in `Options::collections`.
3. The backend that the router found by asking all of them.
4. For a drive that nobody has, `Options::default_backend` or a stable hash of its ID. A document that nobody has is an error.

A route is only a hint. These rules protect a write:

- **The router asks before the first write to a document.** If the backend does not have it, and another one has it or gives no answer, nothing is sent. The router looks for the right backend instead.
- **A write is sent again only after an explicit refusal**, which a server gives before it runs anything. After a timeout or a lost connection, the result is unknown and the call fails. If an operation has several steps, a refusal after its first write is also an error.
- **An ID that another backend has is not created again.** That backend gets the request and refuses the duplicate. With a parent or a drive on this backend, the call fails with `CrossBackendBatch`. As in TypeScript, a backend that gives no answer does not stop the creation.
- **A batch, a relationship and `delete_many` need one backend.** Before the router refuses one, it asks again about each document. Nothing runs when they are apart.
- **A route can be provisional.** When an earlier backend in the list gave no answer or did not have the document, the router asks again after `Options::provisional_route`, 30 seconds by default.
- **When several backends have a document**, the router uses the one of its drive if it knows a route for that drive. Otherwise it uses the first one in the list.
- **The facts of a backend are read again** before the router refuses a new document. Facts that you declared with `Backend::facts` stay as they are. `set_placement` does not ask, so call `refresh_facts` before it when the drive has requirements.

A failed read is tried once on another backend that has the document.

The router sends `Drive-Id` as TypeScript does: for a request about a drive, or in a drive, that this backend proved to hold, and for a new drive. It also names the drive that you pass to `at`, `write` or `dispatch`. The server can then refuse a request that belongs to another one.

## Failures

After three requests in a row without an answer, a backend gets no request for 30 seconds. An answer with status 500 or higher counts as none. Then one request finds out whether it is back. Change the time with `Backend::pause`, or stop a backend yourself with `set_available`.

`find` and `models` wait 30 seconds for each backend. Change the time with `Options::list_timeout`. A list that comes later is a failure of this call, but it does not count as a request without an answer, so the backend stays in use. A backend that accepts no connection for 10 seconds does count. `Options::probe_timeout` is only for the question whether a backend has a document.

`find` and `models` fail with `Partial` when a backend fails. With `Mode::Tolerant` they return the results of the others and list the failures.

`watch` keeps the events of the other backends when one fails. Each item is one of these:

| Item | Meaning |
| --- | --- |
| `{"backend","event"}` | A change. The router delivers the same change of several backends once |
| `{"backend","error"}` | This backend failed. The router tries to follow it again, first after `Options::watch_retry` and later every 30 seconds |
| `{"backend","resumed":true}` | The router follows the backend again. Read its documents again, because it does not repeat the changes in between |

`watch` itself fails only when no backend accepts the subscription.

## Differences from TypeScript

- A document that no backend has is an error. When a backend gave no answer, the error is `Partial` and names it. TypeScript sends such a request to the backend that a hash selects.
- `watch` reports a failed backend in the stream and follows it again. TypeScript writes a diagnostic.
- `delete_many` sends one request. TypeScript deletes the documents one by one.
- `unlink` works when no backend has the target anymore.
- `has` also answers whether an ID is taken. GraphQL has no other question for this, so an ID that the caller may not see is not found, and the server refuses the duplicate.
- These parts of TypeScript are missing: `loadBatch`, which GraphQL does not offer, `copyNode` of a drive, the separate read and write clients with their handles, `describe` and `undoRedoAvailability` (use `read` and `targets`), and changes of `Options::collections` while the router runs.
