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

The shell contains `licenses.json`, a list of the npm packages that it bundles. A shell of an earlier release does not work with this one. `ph-rs connect build` then asks you to build the shell again. `ph-rs connect build` adds the packages of your project and writes `LICENSE.txt` and `THIRD-PARTY-LICENSES.txt` into the site ZIP. [License notices](desktop.md#license-notices) describes the list. `ph-rs connect pack` packs your own files. It warns when the list is missing.

Give developers the shell and its SHA-256 through an authenticated release channel. A developer with the Rust SDK, its npm dependencies and the Wasm tools can then run the following commands. Set `PH_CONNECT_SHELL_SHA256` to the approved digest from the release channel.

```sh
export PH_CONNECT_SHELL=/absolute/path/to/connect-shell.zip
ph-rs connect inspect "$PH_CONNECT_SHELL" --shell --sha256 "$PH_CONNECT_SHELL_SHA256"
ph-rs connect build examples/field-notes -o target/notes.zip
```

`--shell PATH` and `--shell-sha256 HEX` select the same inputs on one command. A supplied shell takes precedence over `PH_TS_SOURCE`. Only the final site ZIP can be mounted in Switchboard or a [desktop window](desktop.md#open-connect-in-a-desktop-window). Keep a previous site ZIP available for rollback.

## Put a project in the browser

`ph-rs init ../notes` and `ph-rs init --template tracker ../planner` generate a Cargo workspace, cases, desktop application, service and Rust web editor. First run `cargo test --all-features` in the project to create its lockfile. Then [`ph-rs run connect`](applications.md#run-the-apps-of-a-project) builds and serves the browser app, and `ph-rs connect build . -o site.zip` writes a site for a server. Use `--sdk PATH` if the CLI moved. The generated README includes the service command.

| Project input | Purpose |
| --- | --- |
| `powerhouse.config.json` | Public Connect settings. Override with `--settings`. |
| `Cargo.toml` or `models/Cargo.toml` | A code-first Rust guest with a `cdylib` target. The top-level fallback is used when a Rust editor is present. |
| `web/Cargo.toml`, `web/src/editors`, `web/style.css` | Optional browser UI built with Yew and wasm-bindgen. Styles are optional. |
| `models.mjs` | TypeScript code-first model array and upgrade manifests, if provided. |
| `app.tsx` | React editors and project metadata. Supply this, a Rust editor or both. |
| `worker.mjs` | Optional trusted setup, including account resolution, endpoint approval and package selection. |
| `manifest.webmanifest` and `icon.png` | Optional installed-site description and icon. A key of this file replaces the same key of the [built manifest](#name-icons-and-installed-app). |
| `public` | Images that `connect.pwa.manifest` names. |

The [build command](../crates/ph-cli/src/connect.rs) compiles models and UI separately. The model is an import-free executable for deterministic replay. The UI can access browser APIs. Keep the wasm-bindgen CLI at the exact [locked version](../Cargo.lock). Use `--no-build` only to reuse the worker, platform guests, model and editor built from the same sources. Use a fresh ZIP path. `ph-rs connect pack PUBLIC_DIR -o site.zip` packages a separately compiled public directory. Inspect the files before packing.

### A Yew editor

Use the same Rust state and input types as the native editor. The [notes component](../crates/ph-cli/templates/web.rs.in) holds unsaved changes across remote updates. The [tracker](../crates/ph-tracker/web/src/lib.rs) supports adding, editing, filtering, moving and deleting cards. Both export components through [ph-web](../crates/ph-web/src/lib.rs).

```rust
ph_web::export_editors!((Notes, TYPE, "notes-editor", "Notes"));
```

A generated project keeps each component in `web/src/editors` and `ph-rs generate web-editor NAME` maintains this call. In a hand-written crate, write it yourself.

A component takes `&ph_web::EditorProps`. Read typed state with `props.document.global::<State>()`. Clone `props.dispatch` into the event handler. Await `dispatch.send("SET_TEXT", &input)` for a single edit or `dispatch.batch(&actions)` for a group. The returned document is the read result of the write. Display errors to the user and keep their draft. The adapter updates a component in place, releases it when selection changes and refuses stale writes.

`props.context` is what the page offers besides the document. It is an `Option`, so a component that passes only the document and the dispatcher to another component still compiles. Connect always sets it. `context.state()` and `context.nodes()` return what the page knows now. A component that has read one of them renders again when it changes. The first call of `nodes` loads the list of the drive. The methods run in the page with its session and its worker, as the hooks of a React editor do, so they have the same rights and no other way to the store. A call for a document that is no longer open returns an error.

```rust
let Some(context) = props.context.clone() else { return html! {} };
let undo = {
    let context = context.clone();
    move |_| {
        let context = context.clone();
        spawn_local(async move { let _ = context.undo().await; });
    }
};
html! { <button onclick={undo} disabled={!context.state().can_undo}>{"Undo"}</button> }
```

To write a drive app, export the component with the document type `ph_web::DRIVE`. It opens drives of both kinds, `powerhouse/document-drive` and `powerhouse/reactor-drive`. `props.document` is the drive. Connect uses the app for a drive whose preferred editor is the id of the app, and offers it in **Create New Drive**.

```rust
ph_web::export_editors!(
    (Notes, TYPE, "notes-editor", "Notes"),
    (Home, ph_web::DRIVE, "team-home", "Team home"),
);
```

| Feature | In a Yew component |
| --- | --- |
| Undo and redo | `context.undo()`, `context.redo()`, `state.can_undo` and `state.can_redo`, for the `global` scope as in the toolbar of Connect |
| Read-only page | `state.read_only`: Connect shows an earlier revision, or the site does not let this user edit |
| Permission for an action | `context.allowed(&actions)`, as `useCanExecute`. `None` is no verdict: the site does not enforce policies, or its client cannot ask, as in the `remote` mode. Ask again when the user or the document changes |
| User | `state.user` with the address, DID, name and image. It has no credential |
| Attached files | `context.upload`, `context.download`, `context.save` and `state.attachments`. Send the returned reference in an action |
| Documents of the drive | `context.nodes()` lists them with their folders. `context.read(id)` reads the state of one, `context.open(id)` opens one and `context.open_drive()` goes to the root |
| Drive app | `ph_web::DRIVE`, `state.drive` with the open folder |
| Create, rename, move, copy or delete in the open drive | `context.create(type, name, folder)`, `add_folder`, `rename`, `move_to`, `copy` and `delete`, with the names and rights of the explorer of Connect. No folder is the root of the drive. A denied change returns an error. `delete` does not ask the user first, so ask in the component. The `remote` mode can only add folders, rename and move |
| Theme | `state.theme` |
| `DocumentToolbar` and the other components of the design system | React only. Build the controls in Yew |
| Revision history screen, and the state at an earlier revision | React only. The component gets `read_only` and the current state |
| Updates of another document while it is on the screen | React only. `read` answers once |
| Drag and drop of files, dialogs and messages of Connect | React only |
| Settings of an editor or a drive app, such as external controls and allowed document types | React only |
| State of the connection and the synchronization | React only |
| Sign-in and sign-out | React only. Connect has its own button |
| Progress and cancellation of an upload | React only |
| Analytics hooks, tables of processors and tools of the assistant | React only |

These decisions can still change:

- `read_only` does not include the policy of the document. A verdict can depend on the input of an action, so a component asks with `allowed`. Only the write itself decides.
- An open document takes the place of a Yew drive app. The app stays mounted and hidden, and keeps its state. A React app can show its own frame around the document.
- The page passes the state and the nodes as two texts, so that an undo does not parse a large drive again.
- A component gets the list of the whole drive, not of the open folder.

A component of an earlier version needs no change, and it still renders only for its document. Only code that names every field of `EditorProps` has to add `context`.

### A TypeScript editor and a Rust model

![Field Notes with the Sprint checklist open](images/field-notes.png)

The [Field Notes project](../examples/field-notes) combines the TypeScript Sprint model, a Rust Files model and React components using the original hooks.

```sh
ph-rs connect build examples/field-notes -o target/field-notes.zip
ph-switchboard --examples --data-dir target/field-notes-db --connect target/field-notes.zip
```

Open the site, create a drive, add **Sprint** or **Files**, and try an attachment. In `worker` mode the file editor uses the local binary store even when a drive has a remote. The limit is 32 MiB per file, and `maxAttachmentBytes` in `worker.mjs` sets another one. When the document syncs, the worker checks the typed references of the stored operations, authorizes the transfer and verifies the stored digest. Remote reads can populate the cache. Uploads also need the matching account, chain, network and app signing key. Keep the original profile until the receiving peer has confirmed both the reference and the bytes.

In `worker.mjs` return `attachmentReplication: "auto"` for both directions, `"download"` for reads only or `"off"` for local bytes only. The default is `"auto"` when the local file service is active. A failed transfer can be retried independently of the document operation. A transfer can take any time, and ends when nothing moves for 30 seconds. The page and the other tabs keep working meanwhile. `attachmentStallMs` sets another time. Test this with [the offline file exercise](../crates/ph-connect/tests/files.mjs), which stops the server, closes the browser, reopens cached bytes, adds a second file offline and checks the published reference after reconnection. A storeless client uses the server's file service directly.

`maxAttachmentBytes` can be up to 114 MiB. The worker holds a complete file in memory while it checks it. The browser store keeps the attached files in an IndexedDB database of their own, so they need no memory while nobody reads them. The space that the browser gives to the site is the limit. A file that would leave less than 32 MiB of it is refused with `AttachmentStorageFull`, and the other files and the documents stay. An earlier release kept these files in the memory of the worker. This one moves them once after the profile opens, and needs space for a second copy of them until the end. Without that space they stay where they are, and the worker tries again at the next start. The editor gets an `UploadTooLarge` error for a larger file. The worker does not download a larger file from a peer. The page then gets an `AttachmentTooLarge` error, and can still use a download link.

For a trusted external project run `ph-rs package import PROJECT OUTPUT --discover --connect`. Build the destination with `ph-rs --package OUTPUT/powerhouse.json connect build APP -o site.zip`. Repeat `--package` for dependencies. Use a project with different model IDs from the added packages. Repeat `--wasm FILE` for additional Rust model families. See the [package guide](packages.md) for selecting exports and locking dependencies.

The browser receives selected model and editor builds. Server-only resolvers, Node environments, credentials and database paths stay out of the public package. Anything in an approved browser module is public. Review transitive imports. The CLI inspects the modules at build time, checks family pins and writes `powerhouse.models.json`. Switchboard checks shared versions at startup and during package replacement. A server may host a site with a client-only model. To synchronize that model, register it on both peers and run its behavior cases.

### The features of Connect around an editor

A React editor uses the components and hooks of the original packages. [The journey of the original UI](../crates/ph-connect-worker/tests/product/journey.mjs) opens the same site with the worker of TypeScript and with the one of Rust. [Its last part](../crates/ph-connect-worker/tests/product/features.mjs) checks these features with both:

| Feature | What works |
| --- | --- |
| `DocumentToolbar` | Undo, redo, download and revision history |
| Revision history | The screen lists each edit with its action |
| Export and import | Another Rust peer imports the downloaded `.phd` file. Connect imports a file of that peer. The extensions `.phd`, `.phdm` and `.zip` have the same content |
| `connect.composition` | The plugins `generic` and `assistant` of Connect turn their parts on, and the build applies the plugin [`workflows`](#edit-and-run-workflows). The page reports another plugin in the console and skips it, because Connect of the pinned version does not load plugins of other packages. A package adds a page or a settings tab with `registerConnectRoutes` |
| Assistant | The panel opens, sends a message to the model and reads a document with a tool |
| Analytics hooks | `useAnalyticsQuery` and `useAddSeriesValue` work on a store that the package opens in the page. Connect does not open one, in TypeScript either. The series of the processors in the worker are not in it |

Connect asks when the profile already has the document of an imported file. **Create Copy** then fails for a signed document with `HASH_MISMATCH`, with both workers: the copy gets a new id, and the signatures in the file are for the old one. The copy stays in the drive without the edits. Use **Duplicate** in the menu of the document.

In the `remote` and `router` modes, the online client of TypeScript cannot add a document to a `powerhouse/reactor-drive`. A new or imported document gets stored, but the drive does not list it. Use a `powerhouse/document-drive` for such a site, or the `worker` mode.

### Edit and run workflows

A site can contain the workflow screens of TypeScript: the editor of a workflow, the editor of a connection and Workflow Studio, which lists the workflows of a drive with their runs. They are off by default. Turn on each part that you need:

| To do this | You need |
| --- | --- |
| See and edit workflows | `"connect": { "app": { "workflowsEnabled": true } }` in `powerhouse.config.json`, and a new build of the site |
| Store them on a server | A drive on that server. Workflow Studio opens by itself in a drive with the app `workflow-studio` |
| Run what somebody publishes | [`workflows.documents`](operations.md#run-workflow-documents) on the server, an administrator and a policy other than `OPEN` |
| Let the steps use documents | The person who publishes signs in, and the server has the piece `@powerhousedao/piece-reactor` |

A project from `ph-rs init` has `workflows.documents` on and the screens off.

As in TypeScript, `workflows.enabled` also turns on the screens if `connect.app.workflowsEnabled` is missing. If `connect.composition` exists, only an entry for `@powerhousedao/connect/plugins/workflows` turns them on, and `drive` in its `config` adds that drive to the site. `ph-rs run connect` follows the same rules. So does a [host file](operations.md#settings-of-a-host-file), with its `runner.plugins`, its `config.app.workflowsEnabled` and then its `reactor.workflows`. It does not read `powerhouse.config.json`, so `workflows.enabled` of the project has no effect there.

**The drive.** A workflow runs only if its drive is on a server. A drive that somebody creates in the browser stays there. Declare the drive in the `--config` file of the server, and open it in the site:

```json
{
  "node": {
    "drives": [
      { "slug": "workflows", "name": "Workflows", "preferredEditor": "workflow-studio" }
    ]
  },
  "workflowDocuments": true
}
```

```json
"connect": {
  "app": { "workflowsEnabled": true },
  "drives": { "defaultDrives": [{ "url": "${origin}/d/workflows" }] }
}
```

**The piece for documents.** The npm package of the screens contains it. Import it once in your project, and start the server with `--package target/reactor-piece/powerhouse.json`:

```sh
npm install --save-exact @powerhousedao/workflow@6.3.0-dev.30
ph-rs package import node_modules/@powerhousedao/workflow/dist/node/pieces/reactor \
  target/reactor-piece --no-models --piece reactor
```

**A published version runs at once**, without a restart of the server. Until you publish, an edit changes only the draft. The editor also works without the server, and the browser sends the edits later. In the `remote` and `router` modes, use a `powerhouse/document-drive`: the limit for a new document in a `powerhouse/reactor-drive` also applies to a new workflow.

**Secrets.** The value of a credential goes to the server that stores it, and the server never sends it back. The connection document and the store of the browser have only its reference.

These choices can still change:

- **The screens are the published ones** of `@powerhousedao/workflow`, the same as in TypeScript. This port has no copy of them. Rust checks and applies every edit, in the browser and on the server, with the same code.
- **A site without the setting has no code of the screens.** With them, the ZIP of the example `field-notes` grows by 1 MB to 22.9 MB. The WebAssembly file of the worker grows by 526 KB, or 102 KB compressed, for the two document types.
- **A site without the screens can open a drive that has workflows.** It shows `Document type not supported` for them, or does not list them if the browser never had them. The other documents work as usual, and nothing is lost: edits that wait in the browser still reach the server, and the documents appear after you build the site with the screens.
- **Vetra Studio is not part of a Rust site**, because TypeScript 6.4 removes it.

[A browser test](../crates/ph-connect/tests/workflows.mjs) does all of this in Chromium, Firefox and WebKit. For what the server does with these documents, see [workflow documents](operations.md#run-workflow-documents).

### Settings that a build refuses

`ph-rs connect build` checks `powerhouse.config.json` with the schema of TypeScript and stops at these settings, because a Rust site has nothing for them. The message names the key.

| Key | What to do |
| --- | --- |
| `connect.app.studioMode` | Remove it. It is for Vetra Studio, which TypeScript 6.4 removes. Workflow Studio has [its own setting](#edit-and-run-workflows). |
| `connect.composition` | Remove the entry for Vetra Studio. The build accepts every other entry. |
| `connect.packages.liveReload` | Remove it. [The packages of a site are fixed](#the-packages-of-a-site-are-fixed). |
| `connect.instance.reactorClient` | Use `worker`, `router` or `remote`. See [Select a deployment](#select-a-deployment). |
| `connect.renown.url` with an empty text | Set it, or `connect.renown.switchboardUrl`. A site that enforces permissions needs one of them to [learn who signed an edit](#learn-who-signed-an-edit). |
| `connect.reactor` | See [the legacy signature policy](#a-site-with-the-legacy-signature-policy). |

A build also stops when a setting names a file that does not exist or has the wrong type. TypeScript prints a warning and continues without the image.

### Name, icons and installed app

The build applies these settings as TypeScript does, with the same file names.

| Key | Effect |
| --- | --- |
| `connect.branding.appName` | The name of the installed app and of the page. |
| `connect.branding.icon` | A PNG or SVG file. It is the logo and the icon of the installed app. For a PNG, the build also uses the files next to it that end in `_16x16.png`, `_32x32.png`, `_64x64.png`, `_192x192.png` and `_512x512.png`. The first three are the tab icon and the logo. |
| `connect.branding.favicon` | An `.ico`, `.svg` or `.png` file for the tab icon. |
| `connect.branding.loader`, `connect.home.background`, `connect.drives.icons` | Images of the page. |
| `connect.pwa.manifest` | Keys of the web app manifest. Icons and file handlers are added to the ones of Connect. The build copies the images from the project or its `public` folder. |
| `connect.pwa.runtimeCaching`, `navigateFallbackDenylist`, `globIgnores` | Rules for the offline cache. `globPatterns` and `maximumFileSizeToCacheInBytes` have no effect, because the cache already contains every public file. |

An installed site opens `.phd` and `.phdm` files. A site works offline unless `connect.app.offline` is `false`, also when the key is missing.

The first visit stores the files of the site for offline use. This starts when the page had nothing to do for a second, at the latest after ten seconds. TypeScript starts it at once. The reason is a fault in WebKit, the engine of Safari. When a person leaves or reloads the page in the moment in which the service worker starts, the worker can stay unfinished until the browser quits. No site can repair this, because WebKit then also stops each later attempt. The site still works with a connection, and the first visit after a restart of the browser stores the files. The fault was seen in the WebKit builds for tests on macOS and Linux, and not in 73 attempts with released Safari 27.2.

A browser can also give up the installation, for example when one file does not arrive. Safari did it once without a visible reason. The page then tries again after 5 seconds, 15 seconds, one minute, 5 minutes and 15 minutes, as long as the visit lasts, and loads only the files that are still missing, its start page and its settings. Without a connection it waits for one first. TypeScript tries once in each visit. If the browser or the security policy of the site forbids a service worker, there is no other attempt.

### Serve a site below a base path

Set `connect.app.basePath`, for example to `/connect`, when the address of the site has a path. All files and pages are then below `/connect/`. The path is fixed when the site is built. In TypeScript, a container can also set it at the start with `PH_CONNECT_BASE_PATH`.

- The API of Switchboard stays at the root, so `${origin}/d/DRIVE_ID` and `${origin}/graphql/r` do not change. The page `/` goes to the site, and GraphiQL is at `/explorer`.
- With `server.prefix`, the base path must include the prefix, because it is the address that the browser sees. For the prefix `/team`, use `/team` or `/team/connect`.
- The path cannot start with a name of the API, such as `/graphql` or `/d`.
- Another web server must serve the content of the ZIP below the same path.

### The packages of a site are fixed

A site contains only the packages of its build, so its ZIP and digest describe all the code that it runs. Nobody can add a package from a registry later, and Connect does not offer it. **Settings > Packages** shows a read-only list of the packages, document models and editors in place of the TypeScript package manager. To change a package, build and deploy the site again.

- `ph-rs connect build` stops when `packages` in `powerhouse.config.json` names a package that is not in the build. Add it with `--package`, or remove it from the list.
- The build leaves out `packageRegistryUrl`, because other Powerhouse tools read the same key. It sets `connect.packages.externalEnabled` to `false`.
- The worker refuses a request to load a package from an address with `PackagesFixedAtBuildTime`.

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

The [default worker](../crates/ph-connect-worker/js/connect.mjs) syncs with its own origin and [the servers that the settings name](#permit-other-servers). A project can replace that rule with an `allowRemote` policy in `worker.mjs`. The [wallet adapter](../crates/ph-connect-worker/js/session.mjs) takes a trusted `wallet.resolve` callback and a list of permitted peer URLs with audiences. It pins the account, chain and app key to the profile. Resolve a current delegation and expiry on each login. The [protected browser test](../crates/ph-connect-worker/tests/protected.mjs) covers admission, logout, rejection of a second account and resumption of a pending signed write.

## Supported browsers

The `worker` and `router` modes keep the Reactor in a shared worker that is a module. The site also uses `Promise.withResolvers`, `URL.canParse` and `AbortSignal.any`. These browsers have all of them:

| Browser | First version |
| --- | --- |
| Chrome and Edge on a computer | 120 |
| Firefox on a computer and on Android | 124 |
| Safari on macOS and iOS | 17.4 |
| Chrome on Android | 148 |

Another browser on Android that is based on Chromium needs the same version of Chromium. The versions come from the [compatibility data of MDN](https://developer.mozilla.org/en-US/docs/Web/API/SharedWorker/SharedWorker#browser_compatibility).

In another browser the site says so instead of starting. When only the shared worker is missing and `connect.instance.remoteBackends` has a server, the message also offers to **work online**, as in the `remote` mode, and the browser remembers that choice until it supports the worker. TypeScript can also run the Reactor inside the page with `reactorWorker: false`. A Rust site has no such mode.

The mode is a setting of the site. In TypeScript a link with `?reactorClient=` or `?reactorWorker=` can change it, and the browser keeps that choice. A Rust site removes these values from the address and from the browser before it starts, so the documents of the user stay visible. The one exception is `reactorClient=remote` in a browser where the user chose to work online.

## Permit other servers

A user can add a drive by its address. The worker of a site syncs only with these servers:

- the server of the site
- the servers in `connect.drives.defaultDrives` and `connect.instance.remoteBackends`
- the origins in `connect.drives.allowedOrigins`

```json
{
  "connect": {
    "drives": { "allowedOrigins": ["https://hub.example"] }
  }
}
```

An origin has a scheme, a host and a port, and no path. `["*"]` permits all servers. [A deployment can change the list](#change-the-settings-of-one-deployment) without a new build. When the worker refuses a drive, Connect shows a message with the origin and the setting. TypeScript has no such setting and syncs with every server.

**The other server must permit the site too.** Put the origin of the site in its [`server.origins`](operations.md#addresses-browsers-and-proxies) or `PH_SWITCHBOARD_ORIGINS`. Otherwise the browser blocks the requests.

The default is strict to protect the account of the user. A token of Connect names no server that it is for, so a server that gets it can use it at another server until it expires. For the same reason the worker sends a token only to the [peers in `rustRenown`](#bind-an-account-and-trusted-peers), and a signed-in user can sync only with these peers. That list is fixed when the site is built, and `allowedOrigins` does not extend it. **The rule covers the worker, not the page.** Before the worker gets a new drive, Connect looks up its address and sends the token of a signed-in user with that request. Do not enter an address that you do not trust.

### When a remote syncs

The worker syncs each remote on its own schedule. An application can set these values when it adds a remote with `sync.add`. The names are those of TypeScript.

| Value | Default | Meaning |
| --- | --- | --- |
| `channelConfig.parameters.pollIntervalMs` | `interval` of `worker.mjs`, or 3000 | Time between the end of an exchange and the next one |
| `channelConfig.parameters.retryBaseDelayMs` | 1000 | Longest delay after the first failure. It doubles with each further failure |
| `channelConfig.parameters.retryMaxDelayMs` | 300000 | Limit for the retry delay |
| `channelConfig.parameters.requestTimeoutMs` | 60000 | Time for one request, at most 60000. Other remotes do not wait for it, and a sign-out or the removal of the remote ends the request |
| `options.pollBehavior` | `"auto"` | `"manual"` exchanges only after `sync.triggerPull` and for an edit |
| `options.sinceTimestampUtcMs` | `"0"` | Start time, such as `"2026-01-31T00:00:00.000Z"`. The browser does not send older operations of its own |

`sync.add` fails for any other option or parameter that does not have its default value of TypeScript, and the message names it. Examples are `persistence: "session"` and `maxQueueDepth`.

**A start time limits what the browser sends, not what it receives.** This is the behavior of TypeScript too. A document without its first operations has no valid state, so the server sends the whole history. A document that had to wait because the server did not know its model is sent whole.

A retry waits for a random time between half of its delay and all of it, so that many clients do not come back to a server at the same moment. The delay starts again when the browser is online again, when a tab starts the worker and with each new edit for that server. An edit is sent within the interval of the site, also to a manual remote.

**The first download of a large drive takes time.** The worker stores up to 16 documents at once, so 300 small documents take about 7 seconds on a fast computer. A link to one of them opens the document when it arrives. As in TypeScript, Connect waits for it until 15 seconds after the drive itself arrived, and then shows the drive. The download goes on, and the link works after it.

### When a server refuses a drive

When a server refuses a new drive because the user has no access, Connect asks the user to sign in. **The browser keeps the drive.** The worker tries it again after a delay, at the next start and after the sign-in, and the user does not enter the address again. `sync.add` still fails with `RemoteAccessError`, as in TypeScript. The refused drive is in the list of remotes in the inspector, and the user can remove it there. While it is in that list, Connect does not add the same drive a second time, so another try in the dialog shows no new question. Use the sign-in of Connect instead.

On a site with [accounts](#bind-an-account-and-trusted-peers), a sign-in opens another store. The first account that signs in gets the refused drives of the guest, if the site permits their servers for accounts. The guest store keeps them too and offers them again when it runs, so remove a drive that nobody wants there. A drive of a server that is not permitted waits, and the console of the worker names it. **Clear Storage** also removes the drives that wait.

For any other refusal, such as an address without a drive, Connect shows the reason and the drive is not added. A server that does not answer within 5 seconds does not hold up the user: the drive is added, and its documents arrive when the server is back. A drive that a server refuses later has the sync state `error`, and Connect shows its sign-in page for it.

### When a server erases a document

**The browser follows the erasure of a server**, also one from a time when the browser was offline or closed. At the next exchange the document goes from the store of the browser, with its history, its views, its entry in the search and its rows in the tables of processors. The browser keeps only a mark, so that the document cannot come back.

- **An open document closes in every tab**, and Connect says that it has been erased. The same happens with an open drive.
- **An edit that no server has yet is lost.** This is also the behavior of TypeScript. The worker first finishes the edits that wait in its queue. While the queue is paused, the erasure waits, and so does the sync with this server.
- **The attached files of the document go too**, unless another document in this browser uses them. If an edit that waits names one of them, that file stays until the edit ends. A file that somebody attached during the last 15 minutes stays until this time is over, so that the edit of another document can still name it. If the worker ends before that, the next one removes them.
- **Only a server that shares the document can erase it here.** The document must be in the drive of that remote now or earlier, or have been exchanged with it. The same rule counts for a [local peer](#connect-a-local-peer) that the site permits. The worker refuses every other erasure, and the inspector lists it as the dead letter `MARKER_REFUSED`. If two servers share a document, the erasure of one of them is enough. On a site that asks for accounts, the server also needs a key with an account.

The browser does not ask the user first. Permit only [servers](#permit-other-servers) that may decide about their documents.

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

A sign-in waits 10 seconds for the authority, and then asks once more and waits 20 seconds. An offline window of zero requires an online check. A nonzero value allows an already verified, unexpired session to be reused for the specified duration. It also applies when the authority does not answer within the first 10 seconds. A refusal, a redirect and a malformed answer are answers, so it does not apply to them. A browser does not tell the worker why it withheld an answer. So an authority without CORS headers for the site, or one that `connect-src` in the security policy of the site forbids, counts as one that does not answer. It delays discovery of a revocation while offline. The worker partitions guest and signed-in stores. It closes an invalid session and requires fresh admission before resuming transfers. The signing worker owns the private signing operations. The [Renown adapter](../crates/ph-connect-worker/js/renown.mjs) and [browser test](../crates/ph-connect/tests/files.mjs) show cross-tab login, logout and online revalidation. For a local server see [identity settings](operations.md#choose-the-trust-boundary).

## Learn who signed an edit

A grant for an address or a group names a person, but an edit has the signature of an application key. The worker must know that the key belongs to the person. It asks the Renown service of the site for the credential of the key, and checks the signature of the wallet itself. So the service can hold back a proof, but it cannot invent one. The worker also accepts a credential that is expired or revoked now: an edit from before the revocation stays valid, as in TypeScript and on a server. For the same reason it accepts an edit that a revoked key signed later, if a server delivers it. Whether that server takes such an edit from the key is its own decision.

The worker uses `connect.renown.switchboardUrl`, or the service at `connect.renown.url`. Without these settings that is `https://www.renown.id`, as in TypeScript. This works with and without `rustRenown`, and also for a visitor who did not sign in.

- **What the service gets:** the address, the chain and the application key of the people who signed an edit in a document with permissions. The worker sends nothing about a document without permissions, and the profile of the browser keeps each proof, so it does not ask about that key again.
- **The service does not answer:** the edit waits in the browser and has no effect yet if only a grant for a person permits it. The rest of the drive syncs as usual, in both directions. The worker asks again after 15 seconds, then less often, up to every 2 minutes.
- **The service does not know the key:** the edit has no effect yet if only a grant for a person permits it. The worker asks again after one minute, then less often, up to every 15 minutes, and at each start. In both cases, as soon as there is a proof, it decides again and the edit appears. The history can still show the earlier refusal.
- **A profile of an earlier version** refused all these edits. The worker finds the documents at the first start and decides again.

The build stops if a site enforces permissions and has no service. If a deployment removes the address later, the site starts, writes the reason to the console of the worker, and edits of unknown people in documents with permissions have no effect until there is a service.

A REST service at `connect.renown.url` does not list expired and revoked credentials. Set `connect.renown.switchboardUrl` if people replace their keys.

## Connect a local peer

In a host that brokers an actual `MessagePort`, return `allowLocalPeer(spec)` in the worker setup. Check the authenticated user, peer ID, channel, collection and filter against the application's own permissions. Without that callback, local peers are refused. A restart can recover the session's channel state. A new browser session needs a new port. See the [port broker](../crates/ph-connect-worker/js/ports.mjs) and [test owner](../crates/ph-connect-worker/tests/owner.mjs). This is a trusted in-process integration, separate from a GraphQL URL.

Local peers also exchange the attached files of the documents that the port carries, without a server. A worker asks the other one for each file that it does not have, and checks the hash before it stores the file. The other worker sends a file only while the port carries a document with a reference to it, and the current account can read that document. Files move in blocks of 1 MiB, and a worker sends one file at a time. Both workers need `localAttachments`. With `attachmentReplication: "download"` a worker receives files and sends none. A peer with an earlier version, or with the TypeScript worker, syncs documents without their files. The TypeScript packages use another protocol on a separate port for this.

A package with `./processors` browser exports can install a browser processor during [package discovery](packages.md#mount-a-package-with-several-roles). Use the [Field Notes projection](../examples/field-notes/processor.ts) as an example. The rules in [Write a processor](packages.md#write-a-processor) also apply to it. It runs in the owning worker, so opening two tabs does not create two independent consumers. Its tables are in a separate database, which stores a large file in parts, so a table can be larger than one value of the browser. The worker keeps this database in its memory. It frees the space of replaced and deleted rows when it starts, and again after about every 16 MiB of changes. This runs between two deliveries, and an edit does not wait for its result.

## Read processor tables in an editor

An editor reads the tables of a browser processor with `useRelationalQuery`, as in TypeScript, and needs no setting. The rows stay current, also on a drive that the user creates later.

**Every editor and app package of the site can read all tables of all processors of the open profile, for every drive.** So put nothing in these tables that one of these packages must not see. The packages cannot change the tables. They cannot read the documents, the operations, the keys or the settings of the worker in this way, because those are in another database. PostgreSQL enforces this with a read-only transaction and a role that has only the right to read these tables. This role cannot use the file functions, `pg_sleep` or other functions with an effect.

The worker refuses these statements with `QueryNotApprovedError` and the reason:

- everything except a single `SELECT`
- a result with more than 10,000 rows
- a query that would take longer than about five seconds, by the estimate of PostgreSQL
- a recursive query, because its end is not known

The time limit is an estimate made before the query starts. It can be wrong, and nothing in the browser can stop a query that runs. Edits and other tabs wait until it ends. So install only packages that you trust.

To allow a refused statement, list its exact text in `worker.mjs`. A listed statement has none of these limits, and it can also change the tables. The list `queries` does the same for the database of the worker, which has no other access. Its tables can change with each release.

```js
export default () => ({
  relationalQueries: ["SELECT name FROM reports.tree ORDER BY name"],
});
```

The database tab and the SQL calls of the inspector have the same access to the processor tables if `allowAdmin` permits `db.query`.

## Restart, clear and inspect the local store

A user of the page can always choose **Restart Worker** in the inspector and **Clear Storage** in **Settings > Danger Zone**. Clear Storage asks for a confirmation, then deletes the local documents, attached files and processor data of this site in this browser, for the guest and for every account, and every tab reloads. Edits that no server received are lost. The signing key stays, as in TypeScript. If another tab has the documents of the guest or of an account open in a second worker, they stay, and the page names them after the reload. A store of an earlier version is in no list of accounts, so Clear Storage reads its account from its files. It leaves a store in which it finds no account of this site, because the store can belong to another site at this address. If it cannot read such a store within 20 seconds, the page says after the reload that documents of an earlier account can remain. If the store has your documents, remove the data of the site in the settings of the browser. Both controls also work before a user signs in, so use a separate browser profile for each person on a shared computer.

The site refuses every other control that changes the worker, and the page shows the reason. Return `allowAdmin` in `worker.mjs` to permit them by name: `queue.pause`, `queue.resume`, `processors.retry`, `processors.rerun`, `catchUp.setPriority`, `catchUp.sweepNow`, `integrity.rebuildKeyframes`, `integrity.rebuildSnapshots`, `repair.resetChannel`, `deadLetters.requeue`, `deadLetters.clear` and [`db.query`](#read-processor-tables-in-an-editor).

```js
export default function configure() {
  return {
    allowAdmin: (method) => ["queue.pause", "queue.resume"].includes(method),
  };
}
```

Everyone who can open the page can then use these controls on their own local store. The callback does not change permissions on a server. The database tab of the inspector lists no tables, because the Rust store does not have the schema of the TypeScript Reactor.

### Many edits at the same time

The worker writes edits that arrive together to the browser storage in groups. It reports an edit, and sends its event to the tabs, only after the group is in the storage. So an edit that the page saw as written is still there after the worker or the browser ends.

A tab can miss changes, for example while the browser holds a background tab still. The worker stores at most 1,024 messages for such a tab. When the tab answers again, the worker sends it each document of its open views that changed, once and in its current state. The page does not reload, so text that is not saved yet stays in its form.

### Several tabs

All tabs of a site share one worker, which keeps one line about each document for all of them. So another tab does not read the documents again, and its start does not take longer when the store is large. An event reaches only the views that show the document.

When a tab closes, reloads or crashes, the worker removes its connection and its views within about two seconds. It still finishes the edits that the tab sent. The tab tells this with a Web Lock with a name that starts with `ph-tab:`, because browsers do not tell a shared worker that a page is gone. A tab that only stands still keeps its lock and its views. A page that opens the worker itself, without `prepareConnect` or the client of this repository, has no such lock. Its connection stays until it sends `disconnect` or the worker ends.

The worker sends an event about a server only when something changed for the user: its connection, the peer or the status of a document. A poll without news sends none. `inspect.remotes` always has the time of the last success.

### Sync status of a document

Each document in a shared drive has the status icon of TypeScript.

| Status | Meaning |
| --- | --- |
| Synced | Every server confirmed every edit of this browser. |
| Syncing | An edit waits for a server, or received edits are not applied yet. An edit waits until the server confirms it, also after the browser was closed. |
| Error | A server refused an edit, or this browser cannot apply a received one. The dead letters in the inspector give the reason. |

An edit that moves more than 1,000 later operations is refused, in the browser and on a server, as in TypeScript. This can happen after a long time offline. The edit stays in the document of the user, and the status is Error. When every server is Rust, [raise the limit there](operations.md#execution-and-service-settings) and return the same number as `maxRewind` in `worker.mjs`.

A new tab gets the status of every document at once. In TypeScript it stays empty until the next change. An edit that a server cannot receive, for example because it runs an older version, also counts as waiting.

### When the workspace does not open

| Message | Cause and action |
| --- | --- |
| **An earlier version of this site is still open** | A tab of the TypeScript site uses its worker. Close its tabs, then retry. See [Replace a TypeScript site](#replace-a-typescript-site). |
| **Waiting for another Connect tab** | Another tab, often of an older release, still owns the store. The page connects when that tab releases it. Close the other tabs if the message stays. |
| **The local workspace did not start** | The message gives the reason. Either nothing of the worker arrived for 15 seconds, or the worker did not answer in ten seconds after its download, or it reported an error. Retry. |
| **The local workspace did not open** | The message gives the reason. Retry, or clear the storage of this browser after a confirmation. |
| **This site cannot use your account for local documents** | The site has no [`rustRenown` entry](#bind-an-account-and-trusted-peers), so the worker cannot verify the account. The page continues with the guest store. The person can edit local documents, and the signature of an edit names the guest and not the account. In TypeScript it names the account. |
| **Local storage is unusable** | Writes to the browser failed again after two reloads. Free disk space and reload, or clear the storage. |
| **Connect tabs are on different builds** | Open tabs of different releases keep replacing the worker. Close the other tabs, then reload. |
| **The workspace reloads again and again** | The page stopped after five reloads in short succession. The message gives the last reason. |

The history has no fixed limit in the browser. The worker stores a database file above 256 KiB in parts of 64 KiB, and a write replaces only the parts that changed. An earlier release wrote parts of 1 MiB. Such a part stays until something in it changes, and the last part of a file until the next write to that file. The space that the browser gives to the site is the limit, and the worker needs memory for the whole history. A small edit adds about 3.4 KB, so 1 GiB is about 300,000 edits. A profile of that size opened in 4 to 14 seconds with edits of 2 MB, and in 25 to 32 seconds with small edits. The worker then needs about 1.1 GiB of memory. See [the measurements](qualification.md#long-histories-in-a-browser). The worker cleans replaced records regularly, so their file follows the size of the current documents. If a write fails, the worker keeps the last complete copy in the browser, stops, and opens the store again. A store that an older release filled is made smaller when it opens.

## Deploy or replace a site

1. Record the ZIP SHA-256 independently at build time. Run `ph-rs connect inspect site.zip --sha256 EXPECTED` on the deployment machine.
2. Start `ph-switchboard --connect site.zip --connect-sha256 EXPECTED` with matching node settings, or set `server.connect.bundle` and `server.connect.sha256`. [A server in a Worker](worker.md#the-connect-site) takes the same settings. Each deployment can have [its own settings](#change-the-settings-of-one-deployment). A custom product binary can pass these to the same builder.
3. Open `/` and verify the application and the drive. Check `/ready`, `/graphql/r` and `/explorer`. API routes remain separate from client navigation.
4. Keep the previous ZIP and compatible model versions. Test the update with pending edits and an offline browser restart. A code rollback is safe only while the previous code can read the stored profile and signed model history. **A release from before the parts of 64 KiB cannot open a profile after this release wrote to it, which happens at the first start.** It changes nothing. Its page says **The local workspace did not open** with `StorageSchemaMismatch: a later release wrote the files`, or with a `VersionError` if it is from before the files had parts. The page also offers to clear the storage. **Do not clear it:** that deletes all documents of the browser, also edits that no server has yet. The documents are complete, and the page opens again after the next update. Clear Storage of an earlier release does not know the databases with the attached files, `ph-files-v1-*`. This release removes the files from them when the same account opens the site again. To remove them at once, delete the data of the site in the settings of the browser.

A browser keeps the files that the build named after a hash of their content, such as `chunk-AB2CD7EF.js`, for a year and does not ask for them again. The build lists them in `powerhouse.hashed.json`. Four large files in `__reactor_worker__/` also have such a name: the program of the worker, its WebAssembly, and the program and the data of the database. A release that changes only the page loads none of them again. The file `reactor.worker.js` keeps its address and only loads the program, so a page of an earlier release can still start the worker. The browser asks for every other file each time, and gets it only after a change. The server compresses a file at the first request for it and keeps the result in memory. For [a site in a Worker](worker.md#the-connect-site), the platform compresses the files. There, a file of your own in the folder `public` whose name starts with `chunk-` or `asset-` makes the browser ask each time for all files with the same start. If a proxy or a CDN is in front of the server, let it keep the header `Cache-Control`.

Tabs of two releases can be open during an update. The first tab of the new release makes the old worker finish the writes that it accepted and stop. All tabs then reload and connect to one worker of the new release. An old tab that is served from the offline cache can keep the old release until it reloads.

## Change the settings of one deployment

One ZIP can serve several environments. Put the differences in `server.connect.settings` of the Switchboard configuration, or as JSON in the environment variable `PH_CONNECT_CONFIG_JSON`. Both have the shape of the whole `powerhouse.config.json`, as in the TypeScript container.

```json
{
  "server": {
    "connect": {
      "bundle": "site.zip",
      "sha256": "EXPECTED",
      "settings": {
        "connect": {
          "drives": { "defaultDrives": [{ "url": "${origin}/d/DRIVE_ID" }] },
          "renown": { "switchboardUrl": "https://renown.example/graphql" },
          "sentry": { "dsn": "https://KEY@sentry.example/1", "env": "staging" }
        }
      }
    }
  }
}
```

The server merges the settings into the packaged file in memory. The ZIP and its digest do not change. The settings win over the packaged file, and the environment variable wins over `server.connect.settings`. A list replaces the whole list, and `null` keeps the packaged value. An empty text turns off an address or an image that the build has, such as `connect.sentry.dsn`. **The served file is public.** Never put a secret in it.

| A deployment can change | The build decides |
| --- | --- |
| `connect.app.logLevel`, `cookieBanner`, `offline` | `connect.app.basePath`, `studioMode`, `workflowsEnabled` |
| `connect.branding.appName` and `icon`, `connect.home`, `connect.ai` | `connect.branding.favicon` and `loader`, `connect.pwa` |
| `connect.drives` | Local drives in `connect.drives.defaultDrives`, `rustLocalDrives` |
| `connect.renown`, `connect.sentry`, `connect.openPanel` | `rustRenown` |
| `connect.instance.remoteBackends`, `collections`, `router` | The rest of `connect.instance`, such as the namespace, the mode and the storage |
| | `connect.reactor`, `connect.packages`, `packages`, `packageRegistryUrl` |

The server does not start when a setting is not in the first column or has the wrong type, and the message names the key. A value that is equal to the packaged one is accepted. `offline` can be `true` only for a site that was built for offline use. An image must be an address or a data URI. A server without a site logs a warning and ignores the settings.

- **The worker** reads the same settings when it starts. It uses `connect.renown.switchboardUrl` as the authority for accounts, which must then be an HTTPS address without a query, and it [permits the servers that they name](#permit-other-servers) when `worker.mjs` has no `allowRemote` policy. The peers that receive the token of an account are always the ones in `rustRenown`. A changed setting reaches the worker after all tabs of the site are closed or reloaded.
- **OpenPanel never gets events about operations.** `connect.openPanel.trackOperations` has no effect, and `ph-rs connect build` prints a warning when `clientId` is set and it is not `false`. `trackUiEvents` has no effect either, as in TypeScript. OpenPanel still learns who signs in, after the visitor accepted the cookies for analytics.
- **Offline**, a tab sees the settings that it last loaded from the server. The service worker stores them when it installs and with each later visit.
- `ph-rs run` accepts the environment variable for a host. A desktop app has no such settings.

## Limit what the pages can load

Each page of a site has a `Content-Security-Policy` header. It is on by default, also in a desktop window and for a host that `ph-rs run` starts:

| Rule | Why |
| --- | --- |
| `script-src 'self' 'unsafe-eval' 'wasm-unsafe-eval' 'sha256-…'` | Only the scripts of the site run. Each digest permits one script inside the page. An editor can compile code, and the worker compiles WebAssembly |
| `worker-src 'self' blob:` | The shared worker, the service worker and workers that an editor creates |
| `object-src 'none'`, `base-uri 'self'` | No plugins, and no other base address |
| `frame-ancestors 'self'` | No other site can show Connect in a frame |

The rules are the ones of the TypeScript build, with these differences. A digest for each script takes the place of `'unsafe-inline'`. The registry is not a source of scripts, because the packages are part of the site. `'wasm-unsafe-eval'` keeps WebAssembly when a policy of your own drops `'unsafe-eval'`. The last rule is new. Images, frames and connections have no limit, because a user can add a remote drive at any address, and the hosts for sign-in and analytics come from the settings. The pages of the API keep their own rules.

To add sources, set `server.connect.contentSecurityPolicy` to an object. This example lets another site embed Connect, for example with `?embed=1`:

```json
{
  "server": {
    "connect": {
      "bundle": "site.zip",
      "contentSecurityPolicy": {
        "frame-ancestors": ["https://studio.example"]
      }
    }
  }
}
```

- A rule that the default does not have, such as `connect-src`, starts with only your sources and limits the site to them.
- A text replaces the whole policy. It must permit the scripts inside the page, so copy the digests from the header that the server sends.
- `false` turns the policy off. Use it only when a proxy adds a policy.
- `PH_CONNECT_CONTENT_SECURITY_POLICY` takes the same three forms and replaces the value of the file.

The server does not start with an invalid value. A page that a tab opens offline has the policy from its last visit.

**On another web server**, the page of a built site has the same rules in a tag, without `frame-ancestors`, because a browser accepts that rule only as a header. Add `Content-Security-Policy: frame-ancestors 'self'` to the answers of that server. Switchboard removes the tag and sends the header instead.

## Replace a TypeScript site

The Rust worker has its own browser database and never writes to the TypeScript one. Deploy the Rust site on the same origin, and set `connect.instance.namespace` to the namespace of the TypeScript site. A site without this setting uses `reactor` at the root path. With another namespace, the new site cannot find the earlier documents.

At the first start, a user with earlier documents in this browser sees one screen with their names. **Copy documents** adds them to the new store, and **Start empty** continues without them. The page `/?copy-documents` below the base path of the site opens the screen again at any time. If a tab of the TypeScript site is still open, the page asks the user to close it, because two workers must not use one database.

A browser can also have the offline copy of the TypeScript site, with its worker. The first page of the Rust site then removes this copy and loads once more. A tab of the TypeScript site that is still open keeps its files and its edits. If the browser still gives the earlier worker after that, the page asks the user to close all tabs of the site and to open it again.

| Part | What the copy does |
| --- | --- |
| Documents, drives and edits that no server received | Copies them. Operation IDs, timestamps, hashes and signatures stay the same. |
| Drives with an ID that the site chose, such as local `defaultDrives` | TypeScript gives these drives an earlier format. The copy makes a new drive with the same address, name and folders, and adds the copied documents to it. A drive like this that synchronizes with a Switchboard stays in the TypeScript database. Its documents are copied, and they appear when the Switchboard has a new drive with them. |
| Connections of drives to a Switchboard | Copies them when the site permits the address. The screen names the others. Unsent edits then go to the Switchboard. |
| Documents that the site cannot open | Names each one with the reason. It stays in the TypeScript database. Reasons are a missing model or model version, a change without a signature, and a format from before `v2-required`. |
| Attached files | Does not copy them. The TypeScript site keeps files on a Switchboard, and the new worker can load them from there. The screen names the documents that have files. |
| Application key, account sign-in, processor data and settings | Does not copy them. |

The TypeScript worker keeps its application key as readable data. A copy would have to handle the private key, so the Rust worker makes a new key. Earlier edits keep the signature of the earlier key. A signed-in user signs in again, and grants to the account address apply as before. A policy that names the earlier key itself, as its creator or in a grant, does not apply to the new key. Before the change, give such a document a grant for an account address.

The copy can stop at any time, for example when the user closes the tab. The next start offers it again, and it continues without duplicates. If the browser ends the worker during the copy, for example together with another tab, the page reloads and offers it again. If the site cannot read the TypeScript database, the screen shows the reason, and the user can still start empty. The worker records when it is complete. A later copy adds only new changes. The TypeScript database stays in the browser until the user deletes the site data, and **Clear Storage** does not remove it. On a site with [accounts](#bind-an-account-and-trusted-peers), each account has its own store and gets its own offer, so users sign in before they copy.

A database of PostgreSQL 16, which older Connect releases wrote, is read with the PGlite version for it. The files for the copy are not part of the offline cache, so the copy needs a connection to the site. Other visitors do not load them.

### A site with the legacy signature policy

`ph-rs connect build` stops when `powerhouse.config.json` has one of these values, because the Rust Reactor supports only the value in the last column.

| Key in `connect.reactor` | Refused | Supported |
| --- | --- | --- |
| `createSignaturePolicy` | `legacy` | `v2-required` |
| `unsupportedStoredDocuments` | `read-only` | `refuse` |

Keep the TypeScript worker until these steps are complete.

1. Update every peer that synchronizes with the site to a version that accepts `v2-required` documents.
2. Set `createSignaturePolicy` to `v2-required` in the TypeScript site and deploy it. New documents then have the supported format. Existing documents keep their format.
3. Create a new document for each legacy document that the site still needs, and enter its content again. A legacy document cannot be converted, because its ID and signatures belong to its format.
4. Open the TypeScript site without `unsupportedStoredDocuments`. If it refuses to start, it names the document versions that it cannot run. The Rust worker cannot open those documents either.
5. Remove both keys, or set the supported values, and build the site again.

For a custom shell, `ph-rs worker ./worker.mjs -o dist/__reactor_worker__` packages the Rust owner, key worker, PGlite assets and setup module. The names that start with `asset-` contain a digest, so a server can let a browser keep these files for good. It must let the browser ask for the others each time. Include the approved models in the worker configuration. Await `prepareConnect({ namespace })` from `/__reactor_worker__/prepare.js` before importing the Connect entry. Use the same namespace in the app. See the [owner adapter](../crates/ph-connect-worker/js/host.mjs) and [production build](../crates/ph-connect/js/build.mjs).

A custom shell with both workers can use the [worker handoff helper](../crates/ph-connect-worker/js/handoff.mjs). It keeps the TypeScript and Rust stores separate. Route writes through its shared lock in every tab, pause peer sync, enumerate complete readable documents and run `switchTo` with the other worker. It verifies signed prefixes and applied results before changing the active profile. A divergent destination blocks the switch. Resume sync after releasing the lock. Test rollback with the same procedure. This helper does not transfer attachment caches, identity secrets or private plugin state. See the [two-tab test](../crates/ph-connect-worker/tests/connect/journey.mjs), the [site upgrade test](../crates/ph-connect/tests/upgrade.mjs) and the [installed site tests](../crates/ph-connect/tests/site.mjs).
