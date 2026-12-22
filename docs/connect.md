# Ship a Connect application

A single ZIP contains the original Connect shell, project editors, model declarations and executables. In worker mode a Rust Reactor inside a WebAssembly SharedWorker owns the local journal. Tabs use the existing Powerhouse RPC interface. A storeless deployment omits the worker and uses a remote Reactor.

![A Rust project board in Connect](images/tracker-web.png)

## Build an offline board

Run these commands in the Rust SDK checkout. Set `PH_TS_SOURCE` to a prepared TypeScript checkout with the production Connect entry point, generated routes, dependencies, `apps/connect/dist/style.css` and offline assets. The builder reads the official UI and drive explorer there. A team can also reuse a [compiled shell](#reuse-the-connect-shell) and build applications without the TypeScript checkout.

```sh
npm ci --ignore-scripts
rustup target add wasm32-unknown-unknown
cargo install --locked wasm-bindgen-cli --version 0.2.130
cargo build --locked -p ph-cli -p ph-switchboard
export PATH="$PWD/target/debug:$PATH"
export PH_TS_SOURCE=/absolute/path/to/prepared/powerhouse-cf
ph-rs connect build crates/ph-tracker -o target/tracker.zip
ph-rs connect inspect target/tracker.zip
cargo run --locked -p ph-tracker --bin service -- \
  --data-dir .server --connect target/tracker.zip --starter
```

Open the service's root URL. Create a local drive, add a project board and edit cards. The starter also creates a drive **on the server** and prints its ID in a desktop join command. To share that board, add `http://127.0.0.1:4001/d/DRIVE_ID` to Connect. A local drive with the same name is independent. Use one origin consistently. Browser storage for `localhost` and `127.0.0.1` is separate.

Try an offline edit after the service worker finishes installing. Stop the server, reload, add a card and close all tabs. Reopen the site, check the card, then restart the same server profile. For the shared drive, reopen a second client and compare the card. For the local drive the edit stays on the device. Use HTTPS for deployment and a browser supporting WebAssembly, module SharedWorkers, dedicated workers, IndexedDB and Web Locks. Loopback works for development. Clearing site data can erase unsent edits and local credentials.

## Reuse the Connect shell

A release engineer with the prepared TypeScript source can compile the shared UI once. The [shell compiler](../crates/ph-connect/js/shell.mjs) records the source commit, package version, license and worker protocol. The resulting archive is a build input with no project data. Preserve its notices and license.

```sh
ph-rs connect shell --source "$PH_TS_SOURCE" -o target/connect-shell.zip
ph-rs connect inspect target/connect-shell.zip --shell
```

The shell contains `licenses.json`, a list of the npm packages that it bundles. A shell from an earlier version does not have this file and must be built again. `ph-rs connect build` adds the packages of your project and writes `LICENSE.txt` and `THIRD-PARTY-LICENSES.txt` into the site ZIP. [License notices](desktop.md#license-notices) describes the list. `ph-rs connect pack` packs your own files. It warns when the list is missing.

Give developers the shell and its SHA-256 through an authenticated release channel. A developer with the Rust SDK, its npm dependencies and the Wasm tools can then run the following commands. Set `PH_CONNECT_SHELL_SHA256` to the approved digest from the release channel.

```sh
export PH_CONNECT_SHELL=/absolute/path/to/connect-shell.zip
ph-rs connect inspect "$PH_CONNECT_SHELL" --shell --sha256 "$PH_CONNECT_SHELL_SHA256"
ph-rs connect build examples/field-notes -o target/notes.zip
```

`--shell PATH` and `--shell-sha256 HEX` select the same inputs on one command. A supplied shell takes precedence over `PH_TS_SOURCE`. Only the final site ZIP can be mounted in Switchboard or a [desktop window](desktop.md#open-connect-in-a-desktop-window). Keep a previous site ZIP available for rollback.

## Put a project in the browser

`ph-rs new ../notes` and `ph-rs new --template tracker ../planner` generate a Cargo workspace, cases, desktop application, service and Rust web editor. First run `cargo test --all-features` in the project to create its lockfile. Then use `ph-rs connect build . -o site.zip` there. Use `--sdk PATH` if the CLI moved. The generated README includes the service command.

| Project input | Purpose |
| --- | --- |
| `powerhouse.config.json` | Public Connect settings. Override with `--settings`. |
| `Cargo.toml` or `models/Cargo.toml` | A code-first Rust guest with a `cdylib` target. The top-level fallback is used when a Rust editor is present. |
| `web/Cargo.toml`, `web/src/editors`, `web/style.css` | Optional browser UI built with Yew and wasm-bindgen. Styles are optional. |
| `models.mjs` | TypeScript code-first model array and upgrade manifests, if provided. |
| `app.tsx` | React editors and project metadata. Supply this, a Rust editor or both. |
| `worker.mjs` | Optional trusted setup, including account resolution, endpoint approval and package selection. |
| `manifest.webmanifest` and `icon.png` | Optional installed-site description and icon. |

The [build command](../crates/ph-cli/src/connect.rs) compiles models and UI separately. The model is an import-free executable for deterministic replay. The UI can access browser APIs. Keep the wasm-bindgen CLI at the exact [locked version](../Cargo.lock). Use `--no-build` only to reuse the worker, platform guests, model and editor built from the same sources. Use a fresh ZIP path. `ph-rs connect pack PUBLIC_DIR -o site.zip` packages a separately compiled public directory. Inspect the files before packing.

### A Yew editor

Use the same Rust state and input types as the native editor. The [notes component](../crates/ph-cli/templates/web.rs.in) holds unsaved changes across remote updates. The [tracker](../crates/ph-tracker/web/src/lib.rs) supports adding, editing, filtering, moving and deleting cards. Both export components through [ph-web](../crates/ph-web/src/lib.rs).

```rust
ph_web::export_editors!((Notes, TYPE, "notes-editor", "Notes"));
```

A generated project keeps each component in `web/src/editors` and `ph-rs generate web-editor NAME` maintains this call. In a hand-written crate, write it yourself.

A component takes `&ph_web::EditorProps`. Read typed state with `props.document.global::<State>()`. Clone `props.dispatch` into the event handler. Await `dispatch.send("SET_TEXT", &input)` for a single edit or `dispatch.batch(&actions)` for a group. The returned document is the read result of the write. Display errors to the user and keep their draft. The adapter updates a component in place, releases it when selection changes and refuses stale writes.

### A TypeScript editor and a Rust model

![Field Notes with the Sprint checklist open](images/field-notes.png)

The [Field Notes project](../examples/field-notes) combines the TypeScript Sprint model, a Rust Files model and React components using the original hooks.

```sh
ph-rs connect build examples/field-notes -o target/field-notes.zip
ph-switchboard --examples --data-dir target/field-notes-db --connect target/field-notes.zip
```

Open the site, create a drive, add **Sprint** or **Files**, and try an attachment. In `worker` mode the file editor uses the local binary store even when a drive has a remote. The limit is 32 MiB per file. When the document syncs, the worker checks applied typed references, authorizes the transfer and verifies the stored digest. Remote reads can populate the cache. Uploads also need the matching account, chain, network and app signing key. Keep the original profile until the receiving peer has confirmed both the reference and the bytes.

In `worker.mjs` return `attachmentReplication: "auto"` for both directions, `"download"` for reads only or `"off"` for local bytes only. The default is `"auto"` when the local file service is active. A failed transfer can be retried independently of the document operation. Test this with [the offline file exercise](../crates/ph-connect/tests/files.mjs), which stops the server, closes the browser, reopens cached bytes, adds a second file offline and checks the published reference after reconnection. A storeless client uses the server's file service directly.

For a trusted external project run `ph-rs package import PROJECT OUTPUT --discover --connect`. Build the destination with `ph-rs --package OUTPUT/powerhouse.json connect build APP -o site.zip`. Repeat `--package` for dependencies. Use a project with different model IDs from the added packages. Repeat `--wasm FILE` for additional Rust model families. See the [package guide](packages.md) for selecting exports and locking dependencies.

The browser receives selected model and editor builds. Server-only resolvers, Node environments, credentials and database paths stay out of the public package. Anything in an approved browser module is public. Review transitive imports. The CLI inspects the modules at build time, checks family pins and writes `powerhouse.models.json`. Switchboard checks shared versions at startup and during package replacement. A server may host a site with a client-only model. To synchronize that model, register it on both peers and run its behavior cases.

## Select a deployment

Start with the [example configuration](../examples/field-notes/powerhouse.config.json). Choose a unique `connect.instance.namespace` for each independent application profile. Keep it stable across intended upgrades. Changing the namespace opens a different browser store.

| `connect.instance.reactorClient` | Storage and routing |
| --- | --- |
| `worker` | Local signed edits shared across tabs with durable sync. Set `reactorWorker` to `true`. |
| `router` | A local worker and named remote backends. Set `multiReactor` to `true`. Choose the backend per remote drive. |
| `remote` | Online client with no local Reactor or worker payload. Configure at least one backend and omit local drive declarations. Writes require connectivity. |

For a replicated drive set `connect.drives.defaultDrives` to `[{"url":"${origin}/d/DRIVE_ID"}]`. Keep `${origin}` literal and replace the ID. A local seed looks like `{"local":true,"id":"work","name":"Work"}`. The worker creates it once and remembers the declaration even after deletion. Use `connect.app.offline` for static asset caching. An online-only API still requires connectivity.

For a remote client, use these values inside `connect` and set `app.offline` to `false`.

```json
{
  "instance": {
    "namespace": "team-online",
    "reactorClient": "remote",
    "reactorWorker": false,
    "remoteBackends": [{ "name": "team", "url": "${origin}/d/DRIVE_ID" }]
  },
  "drives": {
    "defaultDrives": [
      { "url": "${origin}/d/DRIVE_ID", "backend": "team", "sync": false }
    ]
  }
}
```

The [default worker](../crates/ph-connect-worker/js/connect.mjs) accepts same-origin endpoints. For other servers supply an explicit `allowRemote` policy in `worker.mjs`. The [wallet adapter](../crates/ph-connect-worker/js/session.mjs) takes a trusted `wallet.resolve` callback and a list of permitted peer URLs with audiences. It pins the account, chain and app key to the profile. Resolve a current delegation and expiry on each login. The [protected browser test](../crates/ph-connect-worker/tests/protected.mjs) covers admission, logout, rejection of a second account and resumption of a pending signed write.

## Bind an account and trusted peers

A worker with a Renown session can use the same application signing key for the page and Reactor. In the project's public settings, merge the `renown` entry into `connect` and place `rustRenown` at the top level. Keep the placeholder literal. The authority and peers can also use explicit HTTPS origins.

```json
{
  "connect": {
    "renown": {
      "url": "${origin}",
      "switchboardUrl": "${origin}/graphql/renown"
    }
  },
  "rustRenown": {
    "peers": [{ "url": "${origin}/graphql/r" }],
    "offlineSeconds": 3600
  }
}
```

An offline window of zero requires an online check. A nonzero value allows an already verified, unexpired session to be reused for the specified duration. It delays discovery of a revocation while offline. The worker partitions guest and signed-in stores. It closes an invalid session and requires fresh admission before resuming transfers. The signing worker owns the private signing operations. The [Renown adapter](../crates/ph-connect-worker/js/renown.mjs) and [browser test](../crates/ph-connect/tests/files.mjs) show cross-tab login, logout and online revalidation. For a local server see [identity settings](operations.md#choose-the-trust-boundary).

In a host that brokers an actual `MessagePort`, return `allowLocalPeer(spec)` in the worker setup. Check the authenticated user, peer ID, channel, collection and filter against the application's own permissions. Without that callback, local peers are refused. A restart can recover the session's channel state. A new browser session needs a new port. See the [port broker](../crates/ph-connect-worker/js/ports.mjs) and [test owner](../crates/ph-connect-worker/tests/owner.mjs). This is a trusted in-process integration, separate from a GraphQL URL.

A package with `./processors` browser exports can install a browser processor during [package discovery](packages.md#mount-a-package-with-several-roles). Use the [Field Notes projection](../examples/field-notes/processor.ts) as an example. The rules in [Write a processor](packages.md#write-a-processor) also apply to it. It runs in the owning worker, so opening two tabs does not create two independent consumers.

## Restart, clear and inspect the local store

A user of the page can always choose **Restart Worker** in the inspector and **Clear Storage** in **Settings > Danger Zone**. Clear Storage asks for a confirmation, then deletes the local documents, attached files and processor data of the open account in this browser, and every tab reloads. Edits that no server received are lost. The signing key and the documents of other accounts stay. Both controls also work before a user signs in, so use a separate browser profile for each person on a shared computer.

The site refuses every other control that changes the worker, and the page shows the reason. Return `allowAdmin` in `worker.mjs` to permit them by name: `queue.pause`, `queue.resume`, `processors.retry`, `processors.rerun`, `catchUp.setPriority`, `catchUp.sweepNow`, `integrity.rebuildKeyframes`, `integrity.rebuildSnapshots`, `repair.resetChannel`, `deadLetters.requeue` and `deadLetters.clear`.

```js
export default function configure() {
  return {
    allowAdmin: (method) => ["queue.pause", "queue.resume"].includes(method),
  };
}
```

Everyone who can open the page can then use these controls on their own local store. The callback does not change permissions on a server. The database tab of the inspector shows no tables, because the Rust store does not have the schema of the TypeScript Reactor.

### When the workspace does not open

| Message | Cause and action |
| --- | --- |
| **Waiting for another Connect tab** | Another tab, often of an older release, still owns the store. The page connects when that tab releases it. Close the other tabs if the message stays. |
| **The local workspace did not open** | The message gives the reason. Retry, or clear the storage of this browser after a confirmation. |
| **This site cannot use your account for local documents** | The site has no [`rustRenown` entry](#bind-an-account-and-trusted-peers), so the worker cannot verify the account. The page continues with the guest store. |
| **Local storage is unusable** | Writes to the browser failed again after two reloads. Free disk space and reload, or clear the storage. |
| **Connect tabs are on different builds** | Open tabs of different releases keep replacing the worker. Close the other tabs, then reload. |
| **The workspace reloads again and again** | The page stopped after five reloads in short succession. The message gives the last reason. |

A browser keeps each database file as one value, and Chromium refuses a value above 127 MiB. The worker cleans replaced records regularly, so their file follows the size of the current documents. The file of the operations grows with the history and has the same limit, and so does the file of all attachments. If a write fails, the worker keeps the last complete copy in the browser, stops, and opens the store again. A store that an older release filled is made smaller when it opens. An attachment is refused with `AttachmentStorageFull` when it does not fit.

## Deploy or replace a site

1. Record the ZIP SHA-256 independently at build time. Run `ph-rs connect inspect site.zip --sha256 EXPECTED` on the deployment machine.
2. Start `ph-switchboard --connect site.zip --connect-sha256 EXPECTED` with matching node settings, or set `server.connect.bundle` and `server.connect.sha256`. A custom product binary can pass these to the same builder.
3. Open `/` and verify the application and the drive. Check `/ready`, `/graphql/r` and `/explorer`. The ZIP server supports compressed responses and cache validators. API routes remain separate from client navigation.
4. Keep the previous ZIP and compatible model versions. Test the update with pending edits and an offline browser restart. A code rollback is safe only while the previous code can read the stored profile and signed model history.

Tabs of two releases can be open during an update. The first tab of the new release makes the old worker finish the writes that it accepted and stop. All tabs then reload and connect to one worker of the new release. An old tab that is served from the offline cache can keep the old release until it reloads.

For a custom shell, `ph-rs worker ./worker.mjs -o dist/__reactor_worker__` packages the Rust owner, key worker, PGlite assets and setup module. Include the approved models in the worker configuration. Await `prepareConnect({ namespace })` from `/__reactor_worker__/prepare.js` before importing the Connect entry. Use the same namespace in the app. See the [owner adapter](../crates/ph-connect-worker/js/host.mjs) and [production build](../crates/ph-connect/js/build.mjs).

The [worker handoff helper](../crates/ph-connect-worker/js/handoff.mjs) keeps the TypeScript and Rust stores separate. Route writes through its shared lock in every tab, pause peer sync, enumerate complete readable documents and run `switchTo` with the other worker. It verifies signed prefixes and applied results before changing the active profile. A divergent destination blocks the switch. Resume sync after releasing the lock. Test rollback with the same procedure. This helper does not transfer attachment caches, identity secrets or private plugin state. See the [two-tab test](../crates/ph-connect-worker/tests/connect/journey.mjs) and [installed site tests](../crates/ph-connect/tests/site.mjs).
