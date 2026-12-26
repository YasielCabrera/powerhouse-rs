# Run a Switchboard in a Durable Object

[ph-worker](../crates/ph-worker) is a Switchboard for Cloudflare Workers. One Durable Object is one server: the program runs as WebAssembly in the object, and its documents are in the SQLite database of the object. This guide runs it on your own computer in `workerd`, the open source runtime of Cloudflare Workers. You need no account.

**It is not ready for production yet.** It was only tested in `workerd` on one computer and never on a real account. [Some work does not run yet](#what-does-not-work-yet), and the settings and the data can still change without a way to move them.

## Start it

Install the tools of the [qualification guide](qualification.md#reproduce-the-checks). `wasm-bindgen` must have the version in `Cargo.lock`. Then run this from the root of the repository:

```sh
npm ci --ignore-scripts
npm run build:worker
node crates/ph-worker/js/local.mjs --config examples/switchboard.worker.json
```

Open `http://127.0.0.1:4001/explorer`. The server listens only on this computer. **With the settings of the example, everybody who reaches it can read and write.**

| Option | Meaning |
| --- | --- |
| `--config FILE` | The [settings](settings.md) of a server as JSON |
| `--data DIR` | The folder for the database and the key. The default is `.powerhouse-worker` |
| `--port NUMBER` | The default is 4001 |
| `--secret NAME` | Gives this environment variable to the server as a secret. Repeat it for more |

The first start creates a signing key in `key.json` in the folder of the data. It takes the key from `PH_RENOWN_PRIVATE_KEY` instead if you set this variable. Keep the key together with the data: with another key, the server is another signer.

## Settings and secrets

The Worker reads these bindings:

| Binding | Kind | Meaning |
| --- | --- | --- |
| `SWITCHBOARD` | Durable Object namespace | The class `Switchboard`, with SQLite |
| `PH_CONFIG` | JSON | The settings, with the names of a [settings file](settings.md) |
| `PH_RENOWN_PRIVATE_KEY` | Secret | Required. The signing key, as [for a server with its identity in the store](operations.md#keep-the-identity-in-the-store) |
| `PH_ACCOUNT_CREDENTIAL` | Secret | Optional. The signed credential of the account of the server, as JSON |
| `PH_SWITCHBOARD_NAME` | Text | Optional. The name of the object. The default is `switchboard`. **Another name is another, empty server** |

Every other secret has the name of the [environment variable](settings.md#environment-variables) that the settings ask for. A secret in `PH_CONFIG` would be readable for everybody who can see the deployment.

- **The key is enough for a start.** Without a credential, the server signs as a device and not for an account. The accepted credentials and the owner are always in the database of the object, so `node.identityStore` has no effect. No command can write an account into this database, so `PH_ACCOUNT_CREDENTIAL` is the way to give the server one.
- The server counts as one with a public address. So it refuses the policy `OPEN` without `server.allowPublicOpen`, and it gives no rights to callers from the same computer.
- For sign-in, set `node.renown` to a [Renown service](operations.md#sign-in-with-a-renown-service), and `authorization.policy` and `authorization.admins`.
- Settings for a folder, a database, an address or a port have no effect, or the server refuses them. [Serve requests without a listener](applications.md#serve-requests-without-a-listener) has the list.

If a setting or a secret is wrong, each request gets the status 503 with the code `SERVER_NOT_STARTED`. The reason is only in the log.

### Limits

An object has 128 MB of memory for the program, its documents and the requests. So two [limits of a server](operations.md#request-limits) matter more here:

- **`server.limits.maxBodyBytes` is 4 MiB if you do not set it**, and not 50 MiB. A request needs several times the size of its body. A peer that sends many edits at once can need more. Measure the memory before you raise the limit.
- `server.limits.maxConnections` counts only event streams here, because the platform owns the connections. Seven eighths of the number can be open. The next stream gets status 503 with the code `TOO_MANY_STREAMS`. **Each open stream keeps the object awake.**

## How it works

- **The Worker in front has no state.** It gives each request to the object with the configured name. A caller cannot choose the object. It removes the headers `Forwarded`, `X-Real-IP` and all `X-Forwarded-` ones of the caller. The server then takes the address of the client from `CF-Connecting-IP`, which the platform writes.
- **Requests and answers are streams**, also server-sent events. The platform tells only at the next write that a client left. The server writes at least every 15 seconds, so a closed stream can keep its place and the object awake for that long.
- **Each object has its own instance of the program.** The platform can put several objects into one isolate, but the storage of one must never serve another.
- **An error that the program cannot survive ends the object.** The waiting requests get the status 503 with the code `SERVER_RESTARTED`, and the next request starts a new object. An edit that got this answer may be stored. Read the document before you send it again.
- **Background work needs no request.** It runs after each request and when the [alarm](#the-alarm) of the object comes. It deletes old job receipts, asks peers for changes, continues workflows and brings processors up to date. One round ends after 30 seconds at the latest, and the next alarm does the rest. A peer that does not answer can keep the object awake for this time, but it holds up no other work.

### The alarm

An object has one alarm. The platform wakes the object at its time, also after the program or the machine ended.

- **Each commit makes sure that an alarm comes within 5 seconds**, or within 10 seconds while the work of an alarm runs. This happens in the same step that stores the data. So an accepted edit always gets its result, even if the server ends right after the answer.
- After the work, the alarm moves to the time when the next work is due, for example the next exchange with a peer. An object without such work has only one alarm in an hour, which deletes old receipts. It sleeps in between.
- The database keeps the due times, so a start does not run everything again. After an error, work waits 10 seconds, and then twice as long each time, up to an hour. Other work goes on.
- A workflow with a schedule or a pause goes on at its time. If the server ends in the middle of a step, the run goes on after a minute, when nobody can still work on it.
- If the server does not start, for example because of a wrong secret, a waiting alarm tries again every 10 minutes.
- An edit that comes alone changes the alarm twice. The platform counts each change as a written row.

### Work that ends the server

A panic in the reducer of a model, or work that needs more than the 104 MiB of the program, ends the whole object here. On a native server a panic ends only one task. The edit is accepted already, so the next start would run it again and end again. The server gets out of this by itself:

1. Two starts in a row that find unfinished work make the server careful. It then runs one job at a time and stores its name before it begins. `/ready` shows this in its text, and still answers 200.
2. A job that then ends the server two more times fails with `EXECUTOR_CRASHED`. This is the fifth start at the latest. All other documents take edits again, and so does the document of this job.
3. Background work that does this waits for an hour, and then twice as long each time, up to a day.

The server is careful until it has done all work that is due.

**Only an error of the program itself counts, and only for the work that ran at that moment.** A job that waits is not to blame for a request that fails beside it. The platform also ends healthy objects, for a new version or a move, and then no job is to blame. But the server cannot see the difference to an isolate that needed more than its 128 MB, for example with two busy objects in it. So a job also fails if the server ended 10 times without a reason while it ran in the careful mode.

An administrator can ask for the last 20 of them:

```graphql
query { inspection { crashes { careful starts setAside { kind name documentId reason at } } } }
```

The reason of the first error is also in the log. Correct the model before you send the edit again. A server that everybody can write to, with the policy `OPEN`, has no administrators. Read its log instead.

## What does not work yet

- WebSockets. The server answers 501 with `WEBSOCKET_NOT_SUPPORTED`. Subscribe with server-sent events at `/graphql/stream`. A subscription keeps the object awake.
- Attachments, the MCP route, the Connect site, metrics at an address of their own, traces and error reports.
- Code of packages that needs Node.
- Commands of `ph-rs` that open a data directory, and with them the backup.

## Size and speed

`npm run build:worker` writes `worker.js` and `ph_worker.wasm` into `target/worker`. It prints the versions of its tools and both sizes, and it fails above 8 MB with gzip. It does not use `wasm-opt`.

These numbers are from 2026-12-26 on a Mac with an Apple processor and `workerd` 1.20261223.1. **A real account will show other numbers**, because its storage and its processors differ.

| What | Result |
| --- | --- |
| Program | 25.4 MB, 7.5 MB with gzip |
| First request after a start | 165 ms, with an empty database and also after 1,000 edits |
| Signed edit | 2.5 ms for half of them, 3.5 ms for 95% |
| Query of one document | 0.6 ms and 0.8 ms |
| Memory of the program | 16.4 MB after a start, 17.4 MB after 1,000 edits |
| Rows of the database for one edit, with the work after it | 24 written and 51 read, and 2 changes of the alarm |
| Growth of the database | About 3 KB for each edit |

Measure them again with `node crates/ph-worker/tests/edit.mjs 1000`.

## Test it

`npm run verify -- worker` builds the Worker and runs its tests in `workerd`:

- [edit.mjs](../crates/ph-worker/tests/edit.mjs) creates, edits and reads a document, also after a restart.
- [crash.mjs](../crates/ph-worker/tests/crash.mjs) kills the process 20 times while edits arrive. No accepted edit is lost, and none is there twice.
- [alarm.mjs](../crates/ph-worker/tests/alarm.mjs) sends no request and waits for the alarm: after 10 kills in the middle of its work, for a workflow with a pause and other work that is due later, beside work that always fails, and after requests whose body is slow.
- [loop.mjs](../crates/ph-worker/tests/loop.mjs) has a job and background work that end the program each time that they run.
- [host.mjs](../crates/ph-worker/tests/host.mjs) checks two objects in one isolate, errors that end the object, headers that a caller invents, streams, limits, sign-in, a drive that two Workers keep in sync, and peers that never answer.
