# Operate a Rust Reactor

Start with a private profile on one machine. A Switchboard owns a Reactor, its signing key and its writer lease. A desktop app owns a second profile. They communicate over the Reactor GraphQL protocol. Running both processes against one data directory will fail the writer check.

A data directory holds the signing key. When the runtime creates one, it adds a `.gitignore` file, so that Git ignores everything in it. It never changes an existing directory. Only your account can open a new one, and on Windows also `SYSTEM` and `Administrators`. See [data folders on Windows](#data-folders-on-windows). If a data directory of an older project is in a Git repository, add it to the `.gitignore` of that repository.

## Serve the local example

Build the tools once from the repository root. These examples use a POSIX shell.

```sh
cargo build --locked -p ph-switchboard -p ph-cli -p ph-cutover
export PATH="$PWD/target/debug:$PATH"
ph-switchboard --config examples/switchboard.local.json --check
ph-switchboard --config examples/switchboard.local.json
```

The [example](../examples/switchboard.local.json) listens on `127.0.0.1:4001`, stores data in `.powerhouse/example-server` and allows every caller to read and write. Keep this profile isolated. Open [GraphiQL](http://127.0.0.1:4001/graphql) to browse the composed schema or the [operations console](http://127.0.0.1:4001/admin) to inspect jobs, projections and sync. The explorer assets ship with the binary. All routes below are relative to `server.prefix`.

| Path | Purpose |
| --- | --- |
| `/health` and `/ready` | Liveness and readiness for the loaded service. `/ready` answers 503 and names a JavaScript model whose [worker cannot restart](../crates/ph-model-js/README.md#failures-and-restarts). It also answers 503 while the server [waits for its store or cannot write to it](#one-writer-for-each-store), and `/health` still answers 200. It answers 200 and names each model that stored documents need and the server lacks, each [package subgraph that is left out](#packages-that-fail-at-startup), and each processor that [has much to catch up](#what-a-start-does) |
| `/graphql`, `/graphql/r`, `/graphql/{name}` | Composed API, Reactor API and individual subgraphs |
| `/graphql/{name}/schema.graphql` | Schema for a named graph |
| `/explorer`, `/explorer/{name}` | Open the browser explorer for a specific target |
| `/graphql/subscriptions`, `/graphql/stream` | WebSocket and server-sent events. Named graphs have the same suffixes |
| `/d/{drive}` | Resolve a shared drive link to its canonical ID and GraphQL endpoint, or to a [second address](#run-on-a-platform-with-small-requests) for sync |
| `/attachments/reservations`, `/attachments/{hash}` | Reserve and upload bytes, then fetch via an authorized document reference |
| `/metrics`, `/operations`, `/admin` | [Metrics](#scrape-the-metrics), JSON status and operator console if enabled. `omittedSubgraphs` in `/operations` lists the packages and the parts of them that are left out |
| `/api/{package}/…`, `/webhooks/{token}` | Registered HTTP handlers and webhook receivers |

`--check` opens the store, loads configured packages and prepares the application without accepting HTTP traffic. It can initialize a new store and execute trusted package code. Use `ph-rs package verify` to check files offline. Stop a running server with Ctrl-C or SIGTERM. Allow the configured drain interval for tasks and requests to finish.

## Run a host

Use a `ph-host-export` version 1 JSON file to transfer a host definition without executing project JavaScript. Exporting a named host executes the project's trusted `host.js` with the original TypeScript exporter. Both run with your rights, so do this only in a project that you trust, and keep that step on a build machine. The following uses a project with a host named `desktop` and its installed npm packages.

```sh
export PROJECT=/absolute/path/to/my-project
ph-rs host export desktop --project "$PROJECT" -o desktop.json
ph-rs host inspect desktop.json --project-root "$PROJECT"
ph-rs host import desktop.json --project-root "$PROJECT" \
  --user-data "$PWD/profiles" -o deployment
```

The exporter is the package `@powerhousedao/host-core` that Node finds from the project, or else from its `@powerhousedao/ph-cli`. This works with npm and pnpm. `--source PATH` or `PH_TS_SOURCE` names a prepared TypeScript checkout instead and always wins. `ph-rs run NAME` and `ph-rs dev NAME` use the same exporter.

Read `deployment/deployment.json` for notices. The deployment contains only the relevant `switchboard.json`, `desktop.json` and public `connect.json` files. These two commands do not look for running hosts. Use `--outputs producers.json` for the [outputs of other hosts](#outputs-and-escapes-of-a-host-file). `ph-rs host resolve expression.json` resolves a token template independently. Neither command installs packages. [Supply the models and packages](#models-and-packages-of-a-host) of the project with `--package`.

To start the host directly, provide the JSON export or substitute the host name in its trusted project. Use `--connect site.zip --connect-sha256 HEX` for a prebuilt site or `--app PATH` to compile the host's Connect member. The [reusable shell](connect.md#reuse-the-connect-shell) also works here. Leave both options off for a server without a site. A compound host shares one HTTP origin.

```sh
ph-rs run desktop.json --project "$PROJECT" --user-data "$PWD/profiles" --check
ph-rs run desktop.json --project "$PROJECT" --user-data "$PWD/profiles" --port 6411
```

In a second terminal with the same variables and working directory run the next two commands. The host name in the stop request is the name inside the export.

```sh
ph-rs ps --project "$PROJECT" --user-data "$PWD/profiles"
ph-rs stop desktop --project "$PROJECT" --user-data "$PWD/profiles"
```

The launch command publishes a host-core v2 record only after the service starts. Its record and lock live under `.ph/run` inside the selected user-data directory, or the project root if omitted. `ph-rs ps` also reads TypeScript records. It distinguishes live, foreign and stale owners. The Rust stop request addresses a specific active Rust session. It cannot signal another process from a stale PID. The original host-core stop path can also stop a Rust launcher. It sends a signal on macOS and Linux and uses the pipe `\\.\pipe\ph-stop-PID` on Windows. The [stop check](../interop/host-stop.mjs) runs it. Use [`ph-rs dev` and `ph-rs build`](desktop.md#open-connect-in-a-desktop-window) for a desktop window and installer.

### Verbs of a host

`ph-rs run HOST VERB` takes the verbs of `ph run` that a Rust host has:

| Verb | Rust | Difference from TypeScript |
| --- | --- | --- |
| `run`, or none | Starts the host | A Connect is a built site and never a dev server |
| `serve` | Starts the host in the same way, with the plugins for `serve` | None |
| `build` | Makes an app to install from a desktop or Connect host. See [Open Connect in a desktop window](desktop.md#open-connect-in-a-desktop-window) | The app starts with `run`, so it gets the plugins for `run`. For a site alone, use `ph-rs connect build` |
| `dev`, `preview`, `migrate`, `migrate-status`, `reset` and others | An error that names what to use instead | Rust has no such verb |

An entry in `runner.plugins` with a `verbs` list works only for those verbs, and an entry for another verb stays off. `runner.defaultVerb` replaces `run`, first for a compound host and then for each member that names one. Rust follows a default of `serve`. For any other, such as the `dev` that `ph init` writes into `hosts/vetra`, `ph-rs` prints a notice and starts the host with `run`. To open a host in a window, use `ph-rs dev HOST`.

### Variables of a host file

`{ $env: "NAME" }` in a host reads `NAME` from the shell or from the `.env` file of the project, as in TypeScript. `--variables settings.json` is a JSON object of names and values, and it wins over both. A missing variable is an error that names it. Rust accepts `$env` for every value of a host. The types of TypeScript refuse it in some places, such as `runner.host`.

`ph-rs` never prints the value of such a variable. The output of `host inspect` and `run`, a notice or an error shows `${NAME}` instead. The files of `host import` contain the values, because a server and a site need them. Treat every value in the configuration of Connect as public. A notice lists the variables whose values it contains. `ph-rs host resolve` is a tool for templates. It reads only the names in `--variables`, and it prints the result.

### Outputs and escapes of a host file

A member can use the outputs of the Switchboard of its host with `$output`, such as `drives.SLUG.url` and `drives.SLUG.id`. A server creates its drives, so nobody knows their ids before the first start. `host inspect` and the files of `host import` have `${drive:SLUG}` instead. The server replaces it when it serves the site, and refuses to start with a site that needs a drive of another server. As in TypeScript, a drive with a `remote` has no outputs.

A host without members reads the outputs of another host that runs. Start the producer first:

```sh
ph-rs run api
ph-rs run web --shell connect-shell.zip   # in a second terminal
```

- `ph-rs run` and `ph-rs dev` look in the run records of the project. `{ host: "api" }` finds the host from the folder `hosts/api`, or a member from this folder in a compound host. With `member`, it finds only that member.
- A site gets the outputs when it is built. This example builds it from a [reusable shell](connect.md#reuse-the-connect-shell) at each start. A finished site of `--connect` keeps the outputs of its own build. The start fails when the host needs an address that this site does not have. The [settings of one deployment](connect.md#change-the-settings-of-one-deployment) can replace such an address.
- With a JSON export, `api` is the name inside the host file of the producer.
- The start fails when no such host runs, or when more than one does. The error names them and the command to use.
- With a data folder for each host, list the folders of the others in `PH_OUTPUT_DATA_DIRS`, separated as in `PATH`.
- `--outputs producers.json` is an object of host names and outputs, and it wins over a running host, also for a token with a `member`. An installer needs it, because `ph-rs run HOST build` does not read running hosts.
- A page on another port also needs [`server.origins`](#addresses-browsers-and-proxies) on the server.

`endpoints.mcp` exists only when MCP is on. Without it, a property that reads this output is left out. Every other output that does not exist is an error.

The outputs of a running server have the drives that its packages declare. A member of the same compound host cannot read these, because Rust resolves all members before the start. A `$map` over all drives leaves them out without a message. Copy the declaration of such a drive to `reactor.drives`, with the same `projectHash`. The host then has the drive once.

`{ $$: VALUE }` protects a value that looks like a token. The settings get `VALUE` as it is.

### Models and packages of a host

A TypeScript host loads the models in the `documentModelsDir` of its project and the `packages` of `powerhouse.config.json` by itself. A Rust server runs only code that you approved. So `host inspect`, `host import` and `run --check` have a notice for each model folder and each package without an approved manifest, and the notice has the command that makes one. In a project with the model folder `todo` and the package `@team/board`:

```sh
ph-rs package add @team/board@1.0.0 --at-start
ph-rs package import . ph-packages/team-app --discover
ph-rs --package ph-packages/team-app/powerhouse.json run desktop.json --check
```

`ph-rs package add` approves a package for every server of the project folder, so it needs no option. Import your own models again after you change them, or serve them from the source with [`ph-rs dev HOST --watch .`](packages.md#reload-a-package-while-you-edit-it).

`run`, `dev` and `build` stop with the same messages, because a server without its models does not know the documents of the project. `--allow-missing-packages` starts it anyway. An installer has only the packages of `--package`.

- A model counts as supplied if an approved package provides its type. If only the code of the model tells the type, the name of the project's package or of the model's folder decides.
- The packages in `config.switchboard.packages` and in the backend of the host count too. `config.switchboard.packages.disableLocal` leaves out the models of the project.
- Versions are not compared, because a manifest has none.
- A project folder without models and packages, and a host with only a Connect, start as before.

### Settings of a host file

A host file is a complete source for the settings that a Rust server has. You need no second `--config` file for it. `ph-rs` checks the file with the strict schemas of TypeScript. An unknown key stops every command that reads the file, and the error names the member and the key, such as `the member api (team-switchboard): unknown setting runner.prot`. An error never repeats the value.

A valid setting that Rust does not have becomes a notice of `host inspect`, `host import` and `run`. It is an error when the server would otherwise be less safe or lose data, and the error names the Rust setting or command to use.

| Setting | On a Rust host |
| --- | --- |
| `profile` | `name` names the app. `appId`, `icon` and `description` are for the installer |
| `reactor.protocol`, `reactor.drives`, `reactor.renown` | Supported |
| `reactor.workflows` | Supported. On Connect it adds [the workflow screens](connect.md#edit-and-run-workflows). If `runner.plugins` exists, only its entry for the workflows of Connect does. Otherwise `config.app.workflowsEnabled` wins over this setting |
| `reactor.backends` of a Switchboard | One `in-process` backend with `memory`, `path` or `postgres` storage. PostgreSQL needs `PH_REACTOR_DATABASE_URL`. [Approve](#models-and-packages-of-a-host) the packages in `packages.specs`. `dynamic` and `cdnUrl` give a notice |
| `kind: "worker"` of a Switchboard | An error. Use `in-process`, and set the number of workers with `config.switchboard.workers.executor.count` or `REACTOR_WORKERS` |
| `kind: "remote"` of a Switchboard | An error. Declare the drive in `reactor.drives` with `remote.url` |
| A second backend of a Switchboard | An error. Run another server for it |
| `storage.url` of a backend | An error, because it can hold a password. Set `PH_REACTOR_DATABASE_URL` |
| `readModel.url` of a backend | An error. The read model is in the store of the backend |
| `reactor.backends` of Connect | One browser backend with `idb` or `memory` storage, and any number of `remote` backends on different servers. Other storage settings, `readModel` and `packages` of the browser backend give a notice |
| `reactor.placement` | Supported by Connect without `primary`, which TypeScript refuses too. A server has one backend, so `drives` and `newDrives` give a notice there, and `primary` can only name that backend. A name that is not in `backends` is an error |
| `reactor.router`, `reactor.namespace` | Supported by Connect. A notice on a server |
| `runner.port` | Supported on a server and on a host with only a Connect. The server of a compound host serves its Connect too, so the port of that member gives a notice |
| `runner.host`, `config.switchboard.server.host` | An IP address or `localhost`. The default is `127.0.0.1`, where TypeScript listens on every interface. A network address needs a sign-in, such as `config.switchboard.auth.enabled`. `PH_ALLOW_PUBLIC_OPEN` does not change this for a host file. Only a server with `auth.access.mode: "licensed"` and no other sign-in needs that variable too |
| `runner.plugins` | The plugins of TypeScript that Rust has. Others need an approved [package](packages.md). Without the list, a Rust server has neither MCP nor attachments, where TypeScript has both. `config.switchboard.features.mcp` turns on MCP |
| `runner.strictPort` | A Rust server is [always strict](#a-port-that-is-in-use). `false` gives a notice |
| `runner.dev` | A notice. Use [`ph-rs dev`](packages.md#reload-a-package-while-you-edit-it) |
| `runner.defaultVerb` | `run` and `serve` work as in TypeScript. Another verb gives a notice, and the host [starts with `run`](#verbs-of-a-host) |
| `runner.outDir`, `runner.openBrowser`, `runner.routes`, `runner.proxy`, `runner.devPlugins`, `cspRegistrySync` | A notice |
| `config` of Connect | Supported, without packages from a registry |
| `config.switchboard` | See the next table |
| `config.startOrder` of a compound host | Checked. The Switchboard always starts before Connect |
| `config.runtimeRecord` | `false` gives a notice, because `ps` and `stop` need the record |
| `runner.shell` of a desktop host | `window`, `tray` and `fileAssociations`. `shell.project` and the options for the TypeScript backend give a notice |
| Two Switchboards or two Connects in one host | An error. Export and run each one as its own host |
| A compound host as a member | An error. List its members directly |
| `https` | An error. See [Serve HTTPS](deployment.md#serve-https) |

`config.switchboard` has the settings of a TypeScript server. Each supported key acts as the environment variable with the same meaning. It wins over `powerhouse.config.json`, and a variable from `.env` or the shell wins over it, key by key, as in TypeScript.

| Key in `config.switchboard` | On a Rust host |
| --- | --- |
| `auth.enabled`, `auth.admins`, `auth.documentPermissions.enabled`, `auth.defaultProtection` | Supported. Without `defaultProtection` a Rust server [protects documents by default](differences.md#access) |
| `auth.requireAuthenticatedCaller`, `auth.requireAuthenticatedCallerExemptPaths`, `auth.resolveIdentity`, `auth.credentialCacheTtlMs` | Supported |
| `auth.access` | `mode`, `gateUrl`, `appId` and `graceMs`. `gateToken` is an error. Set `VETRA_GATE_TOKEN` |
| `auth.renown` | `url`, `switchboardUrl` and the source `remote`. Other sources are an error. Set `node.renownDirectory` in a `--config` file |
| `auth.skipCredentialVerification` | `true` is an error |
| `auth.ownerClaim`, `auth.offlineCredentials` | Supported, with the limits of [a private server](#run-a-private-server-on-your-own-computer) |
| `auth.wsRecheckMs`, `auth.documentPermissions.cacheTtlMs`, `auth.attachmentReadsFollowDocumentPolicy: false` | A notice |
| `server.basePath`, `server.publicUrl`, `server.host` | Supported |
| `server.strictPort: false`, `server.gatewayAdapter` | A notice |
| `storage.inMemory`, `storage.keyframes` | Supported. `inMemory` cannot contradict the storage of the backend |
| `storage.userDataDir` | An error. Use `--user-data` |
| `storage.pglite`, `storage.migratePglite`, `storage.forcePgVersion` | A notice |
| `inspection`, `features.documentModelSubgraphs`, `features.workflows` | Supported |
| `features.mcp`, `features.privacy` | Supported. With a `runner.plugins` list, the plugin must be in the list too. `privacy.deploymentSecret` is an error. Set `PH_PRIVACY_DEPLOYMENT_SECRET` |
| `workers` | Supported without `poolSize`, because one pool serves every worker. Size it with `hostPoolSize` |
| `packages` | `disableLocal` is supported. [Approve](#models-and-packages-of-a-host) the packages in `list` and `registryPackages`. The other keys give a notice |
| `attachments` | `downloadTargetMaxTtlSeconds` and `serviceUrl`. `urlSigningSecret` and S3 storage are errors, because they hold secrets. Set `PH_ATTACHMENT_URL_SIGNING_SECRET`, or `PH_ATTACHMENT_STORAGE=s3` and the `PH_ATTACHMENT_S3_` variables |
| `identity` | `keypairPath` and `requireExisting` are errors. Set `PH_RENOWN_PRIVATE_KEY` to use another key. `baseUrl` gives a notice |
| `configFile` | An error. The server reads `powerhouse.config.json` of `--project` |

`host import` writes the access settings that the file names to `switchboard.json`. The project file and the environment decide the others.

## Enroll a client and synchronize a private drive

Run this rehearsal in an empty directory with `ph-rs` and `ph-switchboard` on your path. Use a fresh development wallet. The server remains local and only this wallet is an administrator. Read [the executable scenario](../interop/deployment.mjs) for a version with dynamic ports, denial cases and a large attachment.

```sh
umask 077
ph-rs --data-dir client identity create
ph-rs --data-dir client identity credential > client.json
ph-rs --data-dir server identity grant client.json
ph-rs --data-dir server drive create Workspace
```

`identity create` prompts for a new keystore password. Record `account.address` and `account.appKey` from the first command and `header.id` from the last one. Never send the wallet file or password to the server. To use an existing wallet, run `ph-rs --data-dir client identity login --wallet /private/path/wallet.json`. To accept a delegation signed elsewhere for this application DID, use `identity bind credential.json`.

`identity login` opens keystores of the format Web3 V3 with the cipher `aes-128-ctr` and one of these key derivations. A file with another format is refused before the password is used. Open such a wallet in another program and export it again.

| Key derivation | Accepted values |
| --- | --- |
| `scrypt` | `n` up to 262,144, `r` 8 and `p` 1. `identity create` writes this format with `n` 262,144 |
| `pbkdf2` | `prf` `hmac-sha256` and `c` up to 10,000,000. The limit stops a file that would keep the computer busy for minutes |

Save the following as `team.json`. Replace the placeholder address with the wallet address, including `0x`.

```json
{
  "node": {
    "dataDir": "server",
    "examples": true,
    "issuedCredentials": ["client.json"]
  },
  "server": { "host": "127.0.0.1", "port": 4001, "prefix": "/team" },
  "authorization": {
    "policy": "ADMIN_ONLY",
    "admins": ["<wallet address>"],
    "requireAuthenticatedCaller": true,
    "audience": "team-server"
  },
  "attachments": { "directory": "assets" }
}
```

```sh
ph-switchboard --config team.json --check
ph-switchboard --config team.json
```

`node.examples` is for this rehearsal only. It adds the `lab/*` example models, such as the `lab/sprint` document below. A server offers them only on request.

In a second terminal, select the drive ID recorded above. Use absolute paths for the data directories if the terminals start in different directories.

```sh
export DRIVE='<drive ID>'
ph-rs --data-dir client sync --channel team --authenticated --audience team-server \
  "http://127.0.0.1:4001/team/d/$DRIVE"
ph-rs --data-dir client document create lab/sprint "Release" --drive "$DRIVE"
ph-rs --data-dir client sync --channel team --authenticated --audience team-server \
  "http://127.0.0.1:4001/team/d/$DRIVE"
ph-rs --data-dir client channels
ph-rs --data-dir client doctor
```

The two syncs surround a local write. The client can close between calls. Reuse the channel for the same identity, endpoint and collection. Use a new ID when changing the endpoint. To automate ongoing replication, add a `peers` array to a **separate** Switchboard with its own profile, trusted key and grants. A peer takes `id`, `url`, `drive`, `branch`, `authenticated`, `audience`, `intervalMs`, `idleMs` and optional `documents` and `scopes` filters. Use the full `/graphql/r` URL with a canonical drive ID. Empty filters include all authorized documents or scopes in the collection.

**A native server asks each peer every `intervalMs`**, 2 seconds by default. With a larger `idleMs`, the pause doubles up to that while nothing changes, and an edit for the peer ends it. [A server in a Worker](worker.md#other-switchboards) does this by default.

**A peer needs HTTPS, except on the same computer.** Two servers in one container network, where TLS ends at the edge, can use plain HTTP with `"allowInsecureHttp": true` in that peer. `node.drives[].remote` has the same setting, and `ph-rs sync` has `--allow-insecure-http`. Everybody on that network can then read the documents and the tokens of the connection, so the server logs a warning at each start. TypeScript accepts every address without a setting. The browser worker has no such setting: a page that was itself opened over plain HTTP can use peers over plain HTTP, and a page over HTTPS cannot.

Run `ph-rs --data-dir client access-token --expiry 1h --audience team-server` for a short-lived GraphiQL credential. This also works while a server uses the data directory. The command prints only the token, so the value of the `Authorization` header is `Bearer` and then the token. Keep the value out of URLs, logs and screenshots. Run `ph-rs --data-dir server identity revoke '<wallet address>' '<app DID>'` to withdraw a local binding, including on a running server. If the server has [its identity in the store](#keep-the-identity-in-the-store), add `--url` and `--token-env`. `ph-rs logout` only ends the client session. Previously downloaded data remains on the device.

### Sign in with a Renown service

`ph-rs login` signs in like `ph login` of TypeScript. Your wallet stays in the browser:

```sh
ph-rs --data-dir client login --renown-url https://<your Renown service>
```

The command prints the address of a page and opens it. Connect the wallet there and approve the app key. The command waits, checks the credential, and stores it in the data directory like every other sign-in.

- **Without a browser on this computer**, open the printed address on another one. `--no-browser` never opens a browser. On macOS and Windows the variable `BROWSER` names another program to open the page with, and on Linux `xdg-open` decides.
- Without `--renown-url`, the command uses the variable `PH_CONNECT_RENOWN_URL` or `https://www.renown.id`, as TypeScript does.
- The command waits 300 seconds, or the time in `--timeout`. A failed sign-in keeps the earlier account. A finished one replaces it, so no `ph-rs logout` is needed first. TypeScript asks for it.
- `--status` prints the account, `--show-did` prints only the DID of the app key, and `--logout` does the same as `ph-rs logout`.
- The address must start with `https`, except for a service on this computer.
- The account must use the network of the data directory, which is chain 1 unless `node.chainId` names another one. TypeScript takes the chain that the page reports.

**To act as the app key of the TypeScript tools**, import it once. Permissions that somebody granted to that key then also work here:

```sh
ph-rs --data-dir client identity import-key .ph/.keypair.json
```

- `ph-rs` never looks for this file itself, and it does not change the file. The copy is `app-key.der` in the data directory, which only your user can read. Both tools now sign as the same app, so a leak of one file concerns both.
- To take over the sign-in too, save the value of `user.credential` in `.ph/.renown.json` as a file and run `identity bind` with it. Or sign in again.
- A data directory that already has another key refuses the import. `--replace` gives up that key in the same way as [`identity rotate`](#2-replace-the-keys): stop the server first. The command lists the protected documents that nobody else could manage, and continues only with `--abandon-documents`. It also asks for that option when it finds no store, because it cannot check the documents then.

**For scripts, `access-token` prints only the token**, without `Bearer`. The account and the lifetime go to stderr:

```sh
TOKEN="$(ph-rs --data-dir client access-token --expiry 1d)"
curl -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"query":"{__typename}"}' http://127.0.0.1:4001/graphql
```

`--expiry` takes days, hours or seconds, such as `7d`, `24h` or `3600s`. A token lasts at most `authorization.maxTokenSeconds`, 7 days by default, and never longer than the sign-in. A longer time is an error, because servers refuse such a token. Without `--expiry`, a token lasts 7 days, or as long as that limit when it is shorter.

`access-token` needs a sign-in, as in TypeScript. A wallet file counts too. `ph-rs identity token` takes the same options and also prints a token for the account of the app key, which exists without a sign-in.

### Choose the trust boundary

The [threat model](threat-model.md) says what each caller, peer and package can do, and what nothing protects.

* `OPEN` is for development. `ADMIN_ONLY` gates requests to the configured addresses. `DOCUMENT_PERMISSIONS` applies host-level permissions alongside the document's own scope grants. Set `protectedByDefault` and `requireAuthenticatedCaller` explicitly for a deployment. Scope any exemptions to exact absolute paths. Verify anonymous access fails before admitting real data. [What anonymous callers can read](#what-anonymous-callers-can-read) lists what stays public.
* A device key can sign an operation without a wallet delegation. The `actor` setting alone supplies no proof of account ownership. Separate **live caller authorization** from **historical signer evidence**. `issuedCredentials` lists signed proofs for replay. For strict attribution set `node.requireCredentials` and supply evidence for every other historical signer. A server accepts its own key without evidence, but its peers need it. Test a recovery first.
* A Renown deployment can set `PH_RENOWN_URL` for REST or `PH_RENOWN_SWITCHBOARD_URL` for GraphQL. Choose one. `PH_RENOWN_CACHE_TTL_MS` controls the lookup cache. A managed authority owns enrollment and revocation.
* For licensed access configure `authorization.access.mode` as `licensed`, set `VETRA_GATE_URL` and provide `VETRA_GATE_TOKEN` through the configured environment. Choose the outage grace interval and test denial after expiry.
* Treat a purge as privileged and irreversible. Only add trusted issuer keys to `authorization.purgeAuthorities` after qualifying erasure across all peers, backups and object stores. See [protected sync](../interop/protected.mjs) and the [relay test](../interop/mesh.mjs).

For a self-hosted development authority, set `node.renownDirectory` to an object such as `{"chainId":1,"accounts":["<wallet address>"]}`. Choose a concrete list of accounts allowed to enroll with wallet proofs. A remote Renown authority and this local mode are mutually exclusive. When requiring a caller for all other routes, an enrollment client without an existing credential needs the exact exemption `authorization.requireAuthenticatedCallerExemptPaths: ["/graphql/renown"]`. Issuance and revocation still require proof. Inspect [the directory](../crates/ph-identity/src/directory.rs) and [the SDK rehearsal](../interop/renown-directory.mjs) before deploying. Never use a development seed or example wallet for a live account.

The directory cleans itself up with each sign-in, so expired credentials do not fill it:

- An expired credential goes when its app key gets a new one, or when space is needed. The last credential of a key stays as long as there is space. It proves the account of operations that the key signed and that arrive later.
- A revoked credential stays until it expires, and for 30 days more unless space is needed. The same credential cannot be stored again.
- The active credentials of one account can use 2 MiB, which is enough for about 800. After that a new sign-in of this account gets the error `FORBIDDEN` until one of them expires or is revoked. All apps that are signed in stay signed in. A script that runs often can keep its app key and its credential, or sign in for a shorter time. Revoked credentials that are not expired can use another 2 MiB. If they fill it, only waiting helps, and the text of the error says so.
- With the identity in a file, the credentials, the profiles and the grants share 16 MiB. An account can use at most half of what the profiles, the grants and the other accounts leave. If that is not enough, a new sign-in fails with `StoreFullError`, and all apps that are signed in stay signed in. Then [move the identity into the store](#keep-the-identity-in-the-store), which has no such limit. A profile image can have 256 KiB, so do this early for more than about 30 accounts with images.

### Run a private server on your own computer

Two settings of the `authorization` section help a server that only you can reach. **Both are off by default, and the server refuses to start with one of them unless it listens on a loopback address.**

```json
{
  "node": { "renown": { "source": "rest", "url": "https://<your Renown service>" } },
  "authorization": { "policy": "ADMIN_ONLY", "ownerClaim": true, "offlineCredentials": true }
}
```

**`ownerClaim` makes the first verified account the administrator** of a server whose settings name none. Verified means that the sign-in check passed: the token is valid, and Renown or an earlier `identity grant` confirms its account. This can also be the account of another server that synchronizes with this one, so sign in yourself first.

- The server writes the address to `owner.json` in the data directory before it answers the request, and reads it at each start. Later accounts do not change it.
- A list in `authorization.admins` or `ADMINS` always wins. The file then has no effect and stays as it is.
- To give the server to another account, stop it, delete `owner.json`, start it and sign in.
- With [the identity in the store](#keep-the-identity-in-the-store), the owner is a record there.
- The policy must be `ADMIN_ONLY` or `DOCUMENT_PERMISSIONS`. `server.publicUrl`, `server.trustForwardedHeaders` and `allowedHosts` are refused, because others could then reach the server through a proxy before you do. **The server cannot see a proxy or a tunnel that you do not configure**, so do not put one in front of it before you signed in.
- `workflows`, `privacy` and `server.inspectionAdmin` still need an administrator in the settings. With `workflowRuntime` alone, workflows run after the restart that follows the claim.

**`offlineCredentials` keeps each credential that Renown confirms**, in `offline-credentials.json` in the data directory. While the service does not answer, the server accepts the kept credential of the same account, chain and app key. This also works after a restart. It needs a remote service in `node.renown` or the variables.

- A kept credential ends at its own `expirationDate`, which is part of what the wallet signed. The default is 7 days after the sign-in with the TypeScript SDK, and 365 days with a wallet file of `ph-rs`. TypeScript also accepts it after that date.
- When the service says that a credential is not active, the server deletes the kept copy at once, and a later outage does not bring it back. A server error, a timeout or the page of a proxy does not count as an answer.
- **A revocation during an outage has no effect until the service answers again.** The last contact counts for each credential separately. The server asks again after `cacheTtlMs`, 60 seconds by default. To withdraw access without the service, for example after a key leaked, stop the server and delete the file.
- If the file cannot be written, the server logs an error and deletes it, so that a revoked credential does not come back after a restart. If the file cannot be deleted either, the log asks you to do it.
- The server also asks for a proof of each signer who is not the caller, for example when a peer sends the edits of several people. During an outage it has the proof only for signers that it checked since its start and for those in `node.issuedCredentials`. Until the service answers, [other writes fail, and other edits of a sync peer wait](#an-outage-of-the-sign-in-service). Reads work. The server never asks about its own key, or about a key that signs without an account.
- If you turn the setting off, the next start deletes the file. Another Renown address starts with an empty file.

### An outage of the sign-in service

A server with a Renown service asks it about each new token, and again after `cacheTtlMs`. It waits up to 5 seconds for the answer, and requests with the same account and app key wait for the same answer. If the connection fails at once, it tries a second time within these 5 seconds.

**When the service gives no answer, a client must keep its token and try again later.** The token can still be valid, so the server does not call it wrong:

| Way in | Answer |
| --- | --- |
| GraphQL, event streams, `/mcp`, attachments, uploads of packages, `/operations`, `/metrics` and HTTP routes of packages | Status 503 with `Retry-After`. The code is `TRUST_UNAVAILABLE`, except for the routes of packages, which only have a text |
| A WebSocket that opens or is open | The close code 1013 with the reason `trust-unavailable` |
| An event stream that is open | An error with the code `TRUST_UNAVAILABLE`, and then the end |

- An edit of a signer that the server cannot check now gets `TRUST_UNAVAILABLE` too, and the server stores nothing of the request. Send it again later. Without this, the server could not apply a grant for the account of the signer, also after the outage. With `authEnforcement` off in `node.protocol` and without `node.requireCredentials`, the server stores the edit, because no permission needs the account.
- **In a sync channel, only the documents of that signer wait.** The server keeps the operations that arrived, and tells the peer that it has them. All other documents go on in both directions. The server asks again after a second, and then less and less often, but at least every 5 minutes. One question is enough for all documents of a signer, and up to 16 signers have a question at the same time. A service that takes long to answer does not hold up the peer. After the answer, the operations run in their order. You need no command. Until then, the channel lists [a dead letter](#repair-one-document-of-a-channel) with `TRUST_UNAVAILABLE` in its message for each document. The peer does not see it. TypeScript also stops only the document, but until a person tries it again.
- When several servers share a store, the one that received the operations asks about their signers. If it stops for good, another one goes on after the next change of the channel, for example when its client synchronizes again, or after its own start.
- A drive with such documents [cannot move](worker.md#move-a-drive) until the service has answered. Do not clear their dead letters to move it, because that drops the edits.
- A server error, a timeout and the page of a proxy count as no answer. The same happens while the server has no place for the answer about another account. See [the limit for Renown](#what-holds-memory).
- Status 401 and the close code 4403 mean that the service has no active credential for the token, or that the token is wrong in itself. The client then needs a new one.
- The log has a line with the reason, such as `the Renown service gives no usable answer: no connection to https://…`. It names no token and no account.
- A private server can [keep confirmed credentials](#run-a-private-server-on-your-own-computer) for an outage.

### Which tokens a server accepts

A client signs its own token with its app key and sends it in the `Authorization` header. Everybody who has the token can act as that user until it ends, so a server limits which tokens it takes.

| Rule | Default | Setting |
| --- | --- | --- |
| **The token has an end time.** One without it is refused | Always on | None |
| **It has started.** The clock of the client can be up to 5 minutes ahead of the clock of the server, as in TypeScript. This applies to the time of issue (`iat`) and the start (`nbf`), never to the end (`exp`) | 5 minutes | None |
| **It ends soon enough.** A token can be valid for this many seconds from now, plus 5 minutes for a client whose clock is ahead | 7 days | `authorization.maxTokenSeconds` or `PH_TOKEN_MAX_SECONDS`, at least 60 |
| **It is not for another server.** A token that names an audience must name this server | See below | `authorization.audience`, or the public address |

What a server accepts as its audience depends on what it knows about itself:

| Setting | Accepted audience |
| --- | --- |
| `authorization.audience` | Exactly this text. A token without an audience is refused |
| Only the [public address](#addresses-browsers-and-proxies) | The address with `server.prefix`, the same address with `/graphql`, `/attachments`, `/mcp` or `/d` and anything below it, or no audience |
| Neither | No audience. A token that names one is refused, as in TypeScript |

**Set `authorization.audience` when your clients can send one.** Without it, a token without an audience also works on every other server that trusts the same account. That is the default because Connect, Renown and the TypeScript CLI name no audience when they sync and query, so sign-in would fail. Rust clients take `--audience`, or `audience` in `peers`.

These clients work with the defaults:

| Client | Lifetime | Audience |
| --- | --- | --- |
| Connect, for sync and attachments | 10 seconds | None |
| Connect, for GraphQL queries | 10 minutes | None |
| Connect, for a link to a document on a server | 10 minutes | The sync address, such as `https://docs.example.org/graphql/r`. The link needs a public address in the settings |
| `ph access-token` of TypeScript | 7 days, or `--expiry` | None, or `--audience` |
| `ph keyframes` and `ph-rs keyframes` | 1 hour | None |
| `ph-rs access-token` and `ph-rs identity token` | 7 days, or `--expiry` | None, or `--audience` |

If you set less than 600 seconds, Connect can sync but its queries fail. `ph keyframes` needs at least 3600 seconds. `ph access-token --expiry 30d` needs a higher limit. An application that calls `signIn` of the Renown SDK with a `username` or a `userImage` can sign in, but the SDK then saves the profile with a token that has no end time. A server with `node.renownDirectory` refuses that, so the profile stays empty. Call `upsertUserProfile` with a token from `getBearerToken({ expiresIn: 600 })` instead.

### What anonymous callers can read

A restricted policy protects documents. It does not hide which software runs, because a client can open a server before its user signs in, and tools such as GraphiQL read the schema first. TypeScript does the same. To refuse every query without a token, set `authorization.requireAuthenticatedCaller` or `REQUIRE_AUTHENTICATED_CALLER=true`. It is off by default.

| A caller without a token can read | `OPEN` | `ADMIN_ONLY` | `DOCUMENT_PERMISSIONS` | Any policy with `requireAuthenticatedCaller` |
| --- | --- | --- | --- | --- |
| Pages without data: GraphiQL at `/` and `/explorer`, the console at `/admin`, a Connect site | Yes | Yes | Yes | Yes |
| `/health` and `/ready`, which name missing models and omitted subgraphs | Yes | Yes | Yes | Yes |
| The GraphQL schema of every graph | Yes | Yes | Yes | No |
| The document models with their definitions | Yes | Yes | Yes | No |
| Installed packages: name, version, document types, registry and time | Yes | Yes | Yes | No |
| Version and Git commit, storage engine, number of sync channels, and defaults for a new document without a parent | Yes | Yes | Yes | No |
| Whether workflows run | Yes | Yes | Yes | No |
| The names and descriptions of the [MCP tools](#mcp-tools) | Yes | Yes | Yes | No |
| The address and key that sign for workflows | No | No | No | No |
| Credentials and profiles in the graph of `node.renownDirectory` | Yes | Yes | Yes | No |
| Analytics: metrics, currencies, dimensions and series | Yes | No | No | No |
| Documents, their files, history, names, slugs and relationships | All | None | Only documents that their protection or a grant opens to everybody | None |
| `/metrics` and `/operations` | Only on loopback | No | No | No |

A document that the caller cannot read looks like one that does not exist. The paths in `requireAuthenticatedCallerExemptPaths` stay open. A package decides itself what its own subgraphs and routes return. See [who can read your data](packages.md#decide-who-can-read-your-data).

[A test](../crates/ph-switchboard/tests/anonymous.rs) sends every query of every graph without a token and compares the answers with this list. When you add a public field, change both.

### Refused signatures

A server verifies the last signature of each action. A client can sign an action again, for example when it sends an edit that was prepared offline, and the earlier signatures stay in the list. An action can carry at most 16 signatures.

A refusal has one of the codes of TypeScript. The code is in the GraphQL message, in brackets after `Invalid signature in document`, in the `SIGNATURE_REFUSED` event of the browser worker and in the `code` label of the `reactor.signature.refusals` metric. The `extensions.code` of the GraphQL error is `InvalidSignatureError`.

| Code | Meaning |
| --- | --- |
| `UNSIGNED_REQUIRED` | The action has no signer or no key |
| `MALFORMED_TUPLE` | The signer, the key or one of the signatures has the wrong form, or the list is too long |
| `KEY_MISMATCH` | The last signature names another key than the signer |
| `SCHEME_BELOW_POLICY` | The last signature is older than v2 |
| `HASH_MISMATCH` | The action, its document or its account is not the signed one |
| `BAD_SIGNATURE` | The key did not make the signature |
| `TIMESTAMP_MISMATCH` | A received operation and its action have different times |
| `ID_MISMATCH` | The id of a new document does not follow from its content |
| `DUPLICATE_ACTION` | A client sent another action with an id that the document already has |
| `SIGNER_UNAUTHORIZED` | The key may not sign as the account, or its delegation is not valid |

A peer can send an action under an id that the document already has, with other content or other signatures. The server keeps its own action, skips the received one without a refusal and applies the rest of the page.

The server also skips a received operation that fails its own check, for example with a bad signature, a bad delegation or another time than its action. It applies the rest of the page and reports the operation. If the server does not trust the signer, the received operations of that document wait, because the credential can still arrive. All other documents continue. TypeScript skips only the refused operation. See [repair one document](#repair-one-document-of-a-channel).

A server always enforces signatures. The TypeScript setting `signatureVerification: "log"`, which reports a bad signature and accepts the action, does not exist here.

### Keep the identity in the store

A server keeps its account, its owner and the credentials that it accepts in private files in `node.dataDir`. A host without a disk of its own loses them. With `"identityStore": "store"` in `node`, or `PH_IDENTITY_STORE=store`, they are records in the store of the documents, in SQLite, PostgreSQL or Hypercore. The default stays `file`, and an existing data directory works as before. Use `store` if the folder is on a network file system. There, a server can still accept a credential that another computer revoked in the file for as long as the file system keeps old file information, often up to a minute. This is also so for a folder that a container or a virtual machine shares with its host.

**The keys never go into the store**, so a copy of the database does not contain them:

| What | With `store` |
| --- | --- |
| Signing key | The variable `PH_RENOWN_PRIVATE_KEY`, or an `app-key.der` that is already there. The server never creates one, because it would lose it with its folder |
| Secrets key of workflows | As before: `PH_WORKFLOWS_SECRETS_MASTER_KEY` or `secrets.key`. On a host without a disk, set the variable |
| Account of the server | `identity login`, `identity bind` or `ph-rs login` write it to the store. `PH_ACCOUNT_CREDENTIAL` with the signed credential as JSON takes its place, also with files |
| Accepted credentials, owner, kept offline credentials | In the store |

Create a key pair with this command, and keep it with the secrets of your platform:

```sh
node -e 'const c=crypto.subtle;c.generateKey({name:"ECDSA",namedCurve:"P-256"},true,["sign","verify"]).then(async k=>console.log(JSON.stringify({publicKey:await c.exportKey("jwk",k.publicKey),privateKey:await c.exportKey("jwk",k.privateKey)})))'
```

**An existing server moves at its next start.** Stop it, add the setting and start it. It puts `credentials.json`, `member.json`, `owner.json` and `offline-credentials.json` into the store in one step, and renames them to `*.moved`. `app-key.der` stays where it is. If the store already has the identity of another server, the start stops and changes nothing. Delete the `.moved` files when the server works.

**Only one process writes to a store** with the default settings, so `ph-rs identity` and `ph-rs login` need a stopped server for a change. The commands that only read work at any time, except with Hypercore. Only one process can open its folder, so stop the server for them too, or ask it with `--url`. To change the accepted credentials of a server that runs, ask the server itself, as one of its administrators:

```sh
export ADMIN_TOKEN="$(ph-rs --data-dir admin access-token --expiry 1h)"
ph-rs identity accepted --url https://team.example.org --token-env ADMIN_TOKEN
ph-rs identity grant client.json --url https://team.example.org --token-env ADMIN_TOKEN
ph-rs identity revoke '<wallet address>' '<app DID>' --url https://team.example.org --token-env ADMIN_TOKEN
```

These commands use the graph `/graphql/identity-admin`. Only a server with this setting has it, and not one that asks a remote Renown service. It accepts nobody but an administrator, so approve the first administrator before the first start:

```sh
PH_IDENTITY_STORE=store ph-rs --switchboard-config team.json identity grant admin.json
```

`ph-rs` needs the same settings as the server, because they name the store. Use `--switchboard-config`, or run the command in the folder of the server with `PH_IDENTITY_STORE` in the shell or in `.env`.

- **A revoked credential is refused at the next request**, also by another process that reads the same store. The server compares one small record for that at each request. The server that writes to the store has this record in memory, so it does not ask the database. While the database does not answer and the record is not in memory, a request with a token gets the status 503 and the code `STORE_UNAVAILABLE`, not 401.
- **To replace the signing key**, use the steps for keys in variables in [Replace a leaked key](#replace-a-leaked-key). `identity rotate` and `identity import-key` need the identity in files.
- **A backup of the store contains these records.** They are signed public proofs and addresses, and no secrets. An older backup can accept a credential that you revoked later, so look at `identity accepted` after a restore and revoke it again.
- **OAuth clients** in `workflowOauth` still name a file. The server also keeps the ID of the client in the store, and its secret encrypted, so a later start works without the file. Without the file and an earlier start, the server starts [without this client](#sign-in-with-oauth2).
- **The owner** of `ownerClaim` stays in the store. To give the server to another account, name that account in `authorization.admins`.

**To go back to files**, stop the server, delete the `.moved` files and remove the setting. Before you start it again, sign in and approve the credentials again. A `.moved` file does not know what you revoked since. So the server does not start with files while there is only a `credentials.json.moved`, or while only the store has an identity.

The desktop app always keeps its identity in files and refuses this setting.

### Key files on Windows

A server creates its keys and credentials, and the `.lock` file beside each of them, so that only the current user, `SYSTEM` and `Administrators` can open them. It does not start with a file that another account can open, except `SYSTEM` and `Administrators`. A file that an earlier version, a TypeScript host or a copy created has the access list of its folder. Outside your user folder, that list often includes other accounts. The error names the file. In PowerShell, remove the other accounts, and repeat the commands if the next start names another file:

```powershell
icacls FILE /reset
icacls FILE /inheritance:r /grant:r "${env:USERNAME}:F"
```

If other people used the computer, someone could already have read the key. Replace such a key.

### Data folders on Windows

What the server, the tools and the desktop apps create is private from its first moment: only the account that creates it, `SYSTEM` and `Administrators` can open it. This applies to:

- the data directory with everything in it, a folder for attachments and a `--hypercore` folder
- the snapshot of `ph-rs backup`, the temporary files of an import, and the file of `ph-rs document export`
- the settings and tokens that the inspector keeps, and an `.npmrc` that `ph-rs` changes
- the documents, the log and the browser profile of a desktop app, and a document that it saves

A folder that you create yourself has the access list of the folder above it, and it keeps that list. If a group with every account can read such a folder, for example `Users`, the server logs a warning and starts. The warning names the command that makes the folder private, for example:

```powershell
icacls "D:\Data\team" /inheritance:r /remove:g "*S-1-5-32-545" /grant:r "OFFICE\ada:(OI)(CI)F" "*S-1-5-18:(OI)(CI)F" "*S-1-5-32-544:(OI)(CI)F"
```

It gives access to the account that ran the server. Files with an access list of their own, such as the keys, keep it. A folder that you share with single accounts or with a group of your own gives no warning.

- **A Windows service with an account of its own** opens what it created. Let the service create its data directory, and run commands such as `ph-rs doctor` with the same account. To give an existing data directory to another account, stop the server. As an administrator run `icacls FOLDER /setowner ACCOUNT /T`, the command above with the new account, and the two commands for [key files](#key-files-on-windows) with the new account.
- **A drive without file permissions**, such as FAT, exFAT or some network drives, cannot protect a file. The server or tool logs one warning for the drive and continues, also with keys on such a drive. Use an NTFS drive for them.

### Change the access settings

The policy, the administrators and the default protection come from the settings of each start. Grants, owners and the protection of single documents are stored, and no settings change removes them.

| Change | Effect at the next start |
| --- | --- |
| `authorization.admins` or `ADMINS` | Only the new list has administrator rights. A removed administrator keeps the grants that they have on single documents |
| `authorization.protectedByDefault` or `DEFAULT_PROTECTION` | Documents without a protection of their own follow the new value. A document that a user created under `DOCUMENT_PERMISSIONS` keeps the value that applied when it was created |
| `authorization.policy` to a stricter one | Applies at once. Under `DOCUMENT_PERMISSIONS` the stored grants count again |
| `authorization.policy` to `OPEN`, or default protection from true to false | The start is refused until you confirm it, because it gives everyone access to documents that were protected |
| `ADMIN_ONLY` to `DOCUMENT_PERMISSIONS` | The start is refused until you confirm it if default protection is off, or if an owner opened a document. Grants apply again in any case |
| `authorization.requireAuthenticatedCaller` or the licence check (`authorization.access`) removed | The start is refused until you confirm it, unless the policy is `ADMIN_ONLY` |

To confirm, add `--confirm-open` to one start of `ph-switchboard`, `ph-rs switchboard`, `ph-rs run` or `ph-rs dev`. The server then stores the new settings, and later starts do not need the option. No settings file or variable can confirm, so a missing `.env` does not open a protected server. The server compares with the settings of its last start, so start it once with the protected settings after an update from a release without this check.

## Match peer behavior

Use `ph-rs host protocol protocol.json` with the contents of `node.protocol` to validate a host's declaration and print its fingerprint. A fleet enabling all document features can start with this file.

```json
{
  "featureFlags": {
    "documentDecisions": true,
    "authEnforcement": true,
    "authGroups": true,
    "authConditions": true,
    "undoV3": true
  },
  "createSignaturePolicy": "v2-required",
  "unsupportedStoredDocuments": "refuse"
}
```

A Rust profile with `featureFlags` omitted enables the four document features. Explicit `featureFlags: {}` uses the TypeScript defaults of false for the four features. This port requires v2 signatures and base reducer 3 with undo V3. Set all the values intentionally. Compare with the peer's protocol, model inventory and replay cases before accepting traffic. Stored profiles pin the selected behavior. A mismatched fingerprint needs an explicit migration or an isolated replacement, never a silent change during restart. See [protocol validation](../crates/ph-reactor/src/protocol.rs).

A `node.drives` declaration such as `[{"slug":"projects","name":"Projects"}]` seeds a drive once. The runtime keeps its receipt across restarts. With `remote`, each store gets its own channel at the other server. So several servers can declare the same drive, and a server that lost its data folder gets all documents again. If the other server does not answer at the first start, this one starts without the drive, tries again, and follows it later. The log and `/operations` then show the task `powerhouse/drive-links/<slug>`. The configured slug, ID and model selection determine whether a declaration can join an existing collection. Use `ph-rs document access --help` for scope grants and group controls. With `ph-rs document delete ID`, `--cascade` follows the `child` relationship. `--cascade-files` also follows drive membership. Other incoming references, including unreadable parents, prevent an apparent orphan from being deleted by cascade. Review the deletion plan through the SDK before choosing propagation. `--keep-slug` preserves the document's slug. Soft deletion and a signed privacy purge have different recovery properties.

## Configuration and services

`ph-rs --config runtime.json` and the desktop app take a [runtime configuration](settings.md#node) with `dataDir` at the top level. `ph-switchboard --config team.json` and `ph-rs --switchboard-config team.json` take a [server configuration](settings.md#settings-file) with that same object under `node`. Relative paths resolve from the configuration file.

A `ph-rs` command accepts only the runtime options that it uses, before or after its name. Any other option is an error, for example `--data-dir` with `ph-rs init`. `ph-rs COMMAND --help` lists the options of a command:

| Commands | Runtime options |
| --- | --- |
| `switchboard` | All options except `--branch` |
| `run`, `dev` | As `switchboard`, without `--config` and `--switchboard-config`. The host file has these settings |
| `backup` | The options of `doctor`, or `--url` and `--token-env` for a server that runs |
| `document import`, `channels` | The settings file, `--data-dir`, `--postgres-env`, `--hypercore`, `--memory`, and `--package`, `--examples` and `--no-examples` for the models |
| `doctor`, `compact`, `rebuild`, `processors` | The same options, or `--url` and `--token-env` for a server that runs |
| `maintenance` | `--url` and `--token-env` |
| The other `document` commands, `drive`, `sync` | The same options and `--branch` |
| `restore` | The options of `doctor` without `--memory`, or `--url` and `--token-env` for a [new Worker](worker.md#restore-into-a-worker) |
| `hypercore import`, `import-server` | The options of `doctor` without `--memory` |
| `hypercore check` | The settings file, the model options, `--data-dir` and `--memory` |
| `models`, `model inspect`, `bindings`, `cases` | The settings file and the model options |
| `keyframes` | The settings file, `--data-dir`, `--url` and `--token-env` |
| `login`, `logout`, `access-token`, `identity` | The settings file and `--data-dir`. `identity rotate` and `identity import-key` also take `--postgres-env` and `--hypercore` |
| `workflow secrets rotate` | The settings file, `--data-dir`, `--postgres-env` and `--hypercore` |
| `import-desktop` | The settings file, `--package`, `--examples` and `--no-examples`. The command chooses the database. See [Replace a TypeScript desktop app](desktop.md#replace-a-typescript-desktop-app) |
| `connect build`, `host inspect`, `host import` | `--package` |
| `run HOST build`, `bundle` | `--package` and `--no-examples` |
| `init`, `use`, `use-local`, `generate`, `build`, `model check`, `list`, `inspect`, `ps`, `stop`, `worker`, `cloud`, `package`, `registry`, and the other `connect` and `host` commands | None |

The settings file is `--config` or `--switchboard-config`. Repeat `--package` on one side of the command name. Values on both sides are not combined, and the later side counts.

### A port that is in use

A server stops with an error when another program uses its port. The error names the port. TypeScript tries the next 20 ports unless `strictPort` is set. Rust does not, because clients, proxies and health checks would then look for the server at the wrong address. To run several servers on one computer, give each one its own `--port`, or use `--port 0` for a free port. `ph-switchboard` prints its address as JSON on the first line of its output.

### Where a server reads its settings

A server combines these layers. Each layer wins over the layers above it in the table.

| Layer | Contents |
| --- | --- |
| Defaults | The values in this guide |
| `powerhouse.config.json` in the working directory | The [keys that a server shares](#the-project-file) with TypeScript |
| `--config` file | [Every setting](settings.md#settings-file) |
| `.env` in the working directory | [Environment variables](settings.md#environment-variables) |
| Shell | Environment variables |
| Command-line options | See `ph-switchboard --help` |

This applies to `ph-switchboard`, and to `ph-rs switchboard`, `run`, `dev`, `import-server`, `identity rotate`, `workflow secrets rotate` and every `ph-rs` command with `--switchboard-config`. With `PH_IDENTITY_STORE` in the shell or in `.env`, it also applies to the commands for the documents, the store and the identity of a server. `ph-rs run` and `ph-rs dev` read both project files from the project root, and the host file takes the place of the `--config` file. For the protocol, the storage and `reactor.workflows`, a host file also wins over `.env`, as in TypeScript. The variables of `.env` win over its [`config.switchboard`](#settings-of-a-host-file). `ph-switchboard` and these commands, except `run` and `dev`, also take the path of the `--config` file from `PH_SWITCHBOARD_CONFIG`. Other `ph-rs` commands and the desktop app read neither project file.

Inspect the environment before maintenance. A global `PH_DATA_DIR` can override the CLI's intended destination.

**The `.env` file** has the format of the `dotenv` package. The server reads it once at startup, and a variable that the shell sets keeps its value. To ignore the file, set `PH_NO_DOTENV=1` in the shell. The server does not read `.env.local` or the `.env` of a parent directory. A `.env` file that cannot be read, or a `.env` link without a target, stops startup, because the file can hold the access policy.

#### The project file

A server reads these keys of `powerhouse.config.json`. Each key acts as the variable next to it, but only when neither the environment nor the `--config` file sets that value.

| Key | Same as |
| --- | --- |
| `auth.enabled` | `AUTH_ENABLED` |
| `auth.admins` | `ADMINS` |
| `auth.renown.source`, `auth.renown.url`, `auth.renown.switchboardUrl` | `RENOWN_SOURCE`, `RENOWN_URL`, `SWITCHBOARD_URL` |
| `workflows.enabled` | `PH_WORKFLOWS_ENABLED` |
| `workflows.documents` | `PH_WORKFLOWS_DOCUMENTS` |
| `reactor.keyframes` | `PH_KEYFRAMES` |
| `switchboard.port` | `PORT` |
| `ai.demoKeyFile` | `ai.demoKeyFile` of the `--config` file. It applies when that file configures `ai` |

Startup logs one warning that lists the other server keys of the file, such as `packages`. They have no effect here. For `packages`, the warning names the command that [approves a package](packages.md#add-a-published-package-to-a-server). The keys for Connect, Studio and the code generators are not listed. A file that is not valid JSON, or that has a wrong type in one of the keys above, stops startup.

An explicit `OPEN` policy in the `--config` file or the environment wins over `auth.enabled`, and startup warns about it. Files that an earlier `ph-rs host import` wrote contain that policy. Remove their `authorization` section, or import the host again.

A project that `ph-rs init` generates has its own server. It reads the same environment and project file.

### Storage, network and packages

* Default persistent storage is SQLite. PostgreSQL must have version 12 or later. To use it, set `node.postgresEnv` to the **name** of an environment variable holding the connection URL. Switchboard also recognizes `PH_REACTOR_DATABASE_URL` and `PH_SWITCHBOARD_DATABASE_URL`. Keep `node.dataDir` private and durable on both backends. The data directory still contains identity and other deployment state. When PostgreSQL cannot be opened, the error names the database, the host, the port and the SQLSTATE of the server. It never has the user or the password. Percent-encode special characters such as `@` in every part of the URL. A server waits up to `node.postgresAcquireTimeoutMs` for a PostgreSQL that is still starting.
* `node.memory` is disposable. `node.hypercore` selects a private append-only Hypercore directory and requires Node. Historical blocks are retained, so erasure is disabled. Choose only one database. A server refuses the [store of a TypeScript server](#move-the-documents-of-a-typescript-server).
* `node.packages` lists approved manifests. `node.catalog` contains packages that an administrator can install and remove in the running server. [`ph-rs package add`](packages.md#add-a-published-package-to-a-server) adds a published package to one of them. The server also reads both lists from `ph-packages/catalog.json` in its project folder, if that file exists. It reads the catalog again when an administrator calls `reloadPackages`. A server does not offer the `lab/*` example models. Use `node.examples` or `--examples` for a demo, or to open a store that already has example documents. Local `ph-rs` commands and the desktop app without `--services` include them, and `--no-examples` leaves them out. `node.systemModels` enables the code-first Reactor drive and group. `node.documentDrive` adds the drive model of [TypeScript clients](#drives-from-typescript). Install matching definitions on each peer before admitting writes.
* `PH_USER_DATA_DIR`, `PH_SWITCHBOARD_HOST`, `PH_SWITCHBOARD_PORT` (or `PORT`) and `PH_SWITCHBOARD_PUBLIC_URL` select deployment settings. `PH_ALLOW_PUBLIC_OPEN=true` lets an `OPEN` server listen on a network address. The [deployment guide](deployment.md) runs the server in a container. Use a TLS-terminating ingress for shared deployments. Verify subscriptions through it. See [addresses, browsers and proxies](#addresses-browsers-and-proxies).
* The service stores files under `node.dataDir/attachments` by default. The server creates this folder with access for its own user only, and on Windows also for `SYSTEM` and `Administrators`. It leaves a folder that exists as it is, and logs a warning if every user of the machine can read it. Set `attachments.directory` for a dedicated volume or `attachments.bucket` for S3 using the [object store environment settings](https://docs.rs/object_store/0.14.3/object_store/aws/struct.AmazonS3Builder.html#method.from_env). For stable signed download links configure `server.publicUrl` and inject `PH_ATTACHMENT_URL_SIGNING_SECRET` with at least 32 characters. Loopback otherwise uses an ephemeral key. An upload needs an account that can create or change a document. On an `OPEN` server without `authorization.requireAuthenticatedCaller` everybody can upload. Under `ADMIN_ONLY` only administrators can, and others get status 403. TypeScript asks only for a verified account. Only typed attachment references grant access. Limit object size and link lifetime independently. If the disk lost bytes of a stored file, for example after a power failure, upload the same file again. The server compares the size and takes it. The server removes the rest of an upload that broke off, for example because the server was killed, when nobody has written to it for longer than a reservation lasts.
* The operations console requires an administrator outside local open mode. [Metrics, traces and error reports](#metrics-traces-and-error-reports) can go to other services. Run `ph-rs --switchboard-config team.json doctor` **after stopping** the server to replay projections and inspect held work.

### Exported metrics

The metrics that OTLP export sends have the names, units and labels of the TypeScript package `opentelemetry-instrumentation-reactor`, so its dashboards and alerts work. [A test](../crates/ph-switchboard/tests/telemetry.rs) compares them with a recorded list. Earlier versions of this server used other labels, such as `success` for `job.success`.

| Only TypeScript has | Reason |
| --- | --- |
| `reactor.host.cpu.utilization` | It measures the Node process. Use the metrics of the system or the container |
| `reactor.host.eventloop.utilization` | Rust has no event loop |
| `reactor.host.eventloop.delay.p50`, `.p95`, `.p99` and `.max` | Rust has no event loop |

- `http.server.request.duration` exists only in Rust.
- `remote.name` of `reactor.sync.dead_letters.added` is `client` for each channel that a client opened. TypeScript has the name there, which the client chooses.
- `reactor.catchup.settle_lag` counts the operations in the store that readers do not see yet. In TypeScript it counts those that a database transaction still holds back.
- The documents and their links are one read model, with the name `document-view`. Each processor is a `consumer` of its own, where TypeScript has one for all of them.
- `pool` is always `host`.

### One writer for each store

One process at a time writes to a store, unless [several servers share it](#several-servers-with-one-store). It holds a lease in the database and renews it while it runs. `node.leaseMs` sets the length, 30 seconds by default. Use the same length for all servers of a store. The database checks the lease inside each write, so two processes never both write. Never delete the lease record to take over from a running server.

**A server waits for the lease of another one.** `ph-switchboard`, `ph-rs switchboard`, `ph-rs run` and `ph-rs dev` wait 5 seconds longer than their lease, so one start succeeds after a crash. With a SQLite file they [usually need no wait](#a-start-after-a-crash). Set another time with `server.leaseWaitMs` or `PH_LEASE_WAIT_MS`. `0` turns the wait off. During the wait, `/health` answers 200 and everything else answers 503. The log names the process that has the lease and the time left. `--check` and the other `ph-rs` commands do not wait. Their error names the same things, and what to do instead. See [work with a running server](#work-with-a-running-server).

- **To replace a server with the same version**, start the new one and stop the old one. The new server becomes ready within a few seconds after a clean stop. If both use the same address, the new one answers health checks only after the old one has stopped.
- **For an upgrade**, stop the old server first. The start of a new version can change the tables before it waits, and the old server cannot write to them after that.
- The wait must be longer than the time between the two steps. A rolling update in Kubernetes stops the old pod only after the new one is ready, and the new one is never ready while the old one runs. Use the `Recreate` strategy.
- Requests fail between the stop of the old server and the start of the new one. Clients that sync try again.
- **On Windows, a server also stops when somebody closes its console.** Windows ends the process after five seconds. A server that needs longer gives its lease back after three seconds and stops writing, so the next start does not wait. The writes that it had accepted run then. The same applies to a sign-out and a shutdown if Windows tells the program about them, which it does not for each one. A server in a Windows service goes on when a user signs out.

#### A start after a crash

**With a SQLite file, the next start does not wait for the lease of a dead process.** The writer also has a lock of the operating system on `reactor.lock` beside `reactor.sqlite3`. The system drops the lock when the process ends, however it ends. The next start then takes the lease of the dead process and accepts edits as soon as it is ready. A process that still runs or that somebody paused keeps the lock, so the lease decides as before.

- **A processor that had work in the last seconds before the crash still waits**, by default for up to 30 seconds. This is [`processorSeconds`](#limit-the-code-of-packages) and 10 seconds more. A handler, or a program that it started, can still run for a moment after the server died, and two of them must not do the same work at once. Until then, [`processors retry` and `replay`](#inspect-retry-and-replay-processors) fail with `SERVER_BUSY` and the seconds that are left.
- **The start waits for the lease if the file system can hide a lock.** The lock counts on ext4, XFS, Btrfs, ZFS, F2FS, bcachefs, tmpfs and the files of a container on Linux, on APFS and HFS+ on macOS, and on NTFS and ReFS on the fixed drives of Windows. It does not count in a network folder or in a folder that a virtual machine shares with its host, such as a folder of a Mac in Docker Desktop.
- **A lock covers one computer.** If a cluster moves a volume to another computer by force, the lock is free there, and the start does not wait. The store is safe, because the old computer cannot reach the volume any more.
- **Each process needs the right to write to `reactor.lock`.** If another user made the file, for example with one command as `root`, the log has a warning with its path, and a start after a crash waits.
- An earlier version of this port, PostgreSQL and Hypercore have no such lock. The start waits for the lease of these too.
- You can delete `reactor.lock` while no process uses the store. After a crash, the next start then waits for the lease. A backup does not need the file.

**A computer whose clock jumped and then went back leaves a lease that seems to last too long.** Such a lease ends later than its length and 5 seconds more allow, so the clock was wrong. The next process then does not wait until that time. It watches the lease for its real length, and takes it over if nobody renewed it meanwhile. This is also true for the leases of processors. A lease from an earlier version of this port has no stored length, so it lasts until its end. A start must wait at least for the length of the old lease, as it does by default. One that waits less begins to watch again each time.

#### An outage of the database

**A server survives an outage of its database.** A GraphQL request that needs the database then gets status 503 and the code `STORE_UNAVAILABLE`, so that sync clients of Rust and TypeScript try again. When the lease ends during the outage, the server refuses every read and write of documents at once in the same way. Only with [a full disk](#a-full-disk) can reads go on. An MCP tool reports the reason as a tool error. A request that finds a closed connection uses another one. If the database fails for a moment while an accepted write runs, the server tries it again after 0.1 seconds, and then after longer pauses of up to 5 seconds. After the database returns, the server takes the lease again and finishes the jobs that it had accepted. If another process had the lease in between, the server stops with an error and never writes again.

**One damaged record stops only what needs it.** After a fault of the disk, the store can have a record that is no valid JSON any more. A request that needs it gets the code `RECORD_DAMAGED`. The generic mutations, such as `mutateDocument`, only have its text. Neither names the record. The log has its namespace and the document: a line for each such request, and one line for all exchanges with peers. Nothing waits for it like for a lost connection:

- **Sync** goes on with the other documents, in both directions. The peers keep what they have of the damaged document, and they never hear that it is deleted. Their edits of it wait on this server. After the repair the server applies them within 5 minutes, and the peers get everything that they missed, without a restart. A dead letter about the document reaches the peer only after the repair too.
- **Lists and searches** leave out the damaged document and have all others, also the lists of a drive and `findDocuments`. Only a request that cannot do without the damaged document gets the error: one that names it or its node, also among others, one for the incoming relationships of a document that it leads to, and a command on a folder with it, such as a copy or a download. The answer never tells that the document does not exist. But somebody who may not see the document gets the same answer as for one that does not exist. If the record of a slug is damaged, nobody can tell whose slug it is, and everybody who uses the slug gets the error.
- **A drive whose own head is damaged stops all exchanges about this drive until the repair**, and so does a folder or another document with children in it. Nobody can tell what is still below it. The peers get status 503, keep their edits and erasures, and send them again. The server stores nothing of such a request and changes nothing in the channel. The other drives go on. If the damage is in an app or a server that connects to a drive, its connection has an error with the same reason, and the peer notices nothing. After the repair the next exchange goes on. Only a damaged operation in the log of the drive does not stop the documents below it.
- **The documents below a damaged drive or folder are unavailable until the repair**, if the server has the policy `DOCUMENT_PERMISSIONS`. The damaged document can pass on grants and also its protection, so nobody can decide about them. This includes everything below them. A request for one gets the same answer as for a document that the caller may not see, lists leave them out, and only an administrator can use them. The log names the damaged document once. A peer that pushes to one gets status 503 with `SERVER_BUSY` for the whole request, and sends it again. No restart is necessary after the repair.
- **A peer whose own channel is damaged** gets the error, and the other peers go on. An erasure waits until the channel is repaired, because this peer can have the document.
- **Operations of a peer that wait for a document**, in `sync.quarantine`, are in no log yet. If they are damaged, only this document waits, and the dead letter has the text `RECORD_DAMAGED`. `ph-rs rebuild` cannot calculate them, so restore a backup. Or use [`syncClearDeadLetter`](#repair-one-document-of-a-channel), which drops the damaged operations and continues with the later ones.
- **A damaged record about the parents of a document** does not change its rights. [A server in a Worker](worker.md), which does not keep all parents in memory, then finds them in the records of the parents. The first time it looks at the relationships of all documents for this, which takes longer in a large store. If the record of the parent about this relationship is damaged too, nobody knows the parents. Then the document is unavailable until the repair, like the documents below a damaged drive.
- **An erasure from a peer** waits for the repair of the document, and then the server does it within 5 minutes. Until then the peer hears that this server still has the document. The report of the erasure on the peer keeps this, also after the repair. To give up such an erasure, use `syncClearDeadLetter`.
- **A damaged record of an earlier erasure** changes nothing for the document, and everybody still refuses it. But a peer that did not hear of the erasure yet does not hear of it now.
- **A damaged record about tokens** gives requests with a token the status 503 and the code `RECORD_DAMAGED`, so that clients keep their tokens.
- **A processor** waits at the first operation of the damaged document, because it must not leave out an operation. Its status has the error.
- **Workflows** in documents wait at the start of a server while one of them is damaged, because a workflow that is gone ends its waiting runs. The runs go on after the repair, without a restart.
- **A record that only saves time**, such as `runtime.checked`, is written again. If an entry of a list or of a drive is damaged, the next write that needs it calculates it again from the operations. A server with a damaged `sync.manifest` announces itself again, and its peers negotiate once more.
- **The start ends** if `reactor.settings` or `processor.checkpoint` is damaged. Without the settings the server could calculate other documents than before, and without the position a processor could repeat all its effects. The error names the record and what to do.

Stop the server, run `ph-rs doctor` for a list, and then `ph-rs rebuild`. See [Check a store](#check-a-store).

**A write that was running when the connection broke can be done already.** Its answer has the code `WRITE_UNCONFIRMED`. In `extensions`, `jobId` has the ID of its job, and `documentIds` has the new documents that the store has already. An answer has at least one of them. They belong to the whole request: to all fields of a GraphQL operation, and to all calls that one resolver, HTTP route or MCP tool makes. So a read that fails after a finished write has this code too. A request with several jobs names only the last one that the store took, and a batch names its first job. If one field of a mutation has this code, look also for what the other fields write. A field can also fail with `SERVER_BUSY`, `TRUST_UNAVAILABLE`, `DRIVE_MOVING`, `STORE_MOVED` or `STORE_UNAVAILABLE` although another field wrote. The error then keeps its code, but it has `jobId` or `documentIds` too, and the answer has status 200 instead of 503 or 421. The answer has status 200, because some clients repeat each request that gets 503. An MCP tool has the same code, `jobId` and `documentIds` in `_meta.error`. An HTTP route of a package answers with status 500 and the same fields, if its code does not catch the error. Do not simply send the write again, because the server gives new IDs to new documents and to actions without an ID. Then there are two documents, or the document has the change twice:

1. When the server answers again, read each document in `documentIds`. If the request had to give it a place in a parent or a drive, look for it there too. Send only what is missing.
2. Ask for `jobStatus(jobId: "…")`. Through MCP, read the document.
3. If the job is there, wait for its end. The server finishes it without another request. If the request had more parts, such as the move of a relationship, read the document and send only what is missing.
4. If there is no such job or if it failed, send the write again.

A write whose actions have an ID and a time of their own can be sent again without a look, because the server recognizes them. Sync clients do this, so their requests get status 503 here too.

**A change of document permissions on one server applies on the next one at once.** Only the server with the lease answers, and it reads the permissions from the store when it takes the lease. A server without the lease refuses to answer from the permissions and the records in its memory, and it forgets them when the lease ends. With SQLite and [a full disk](#a-full-disk), a server without its lease answers a read only after it asked the store that nobody else has it. No restart is necessary. One case takes longer: a computer or container that was suspended for longer than the lease can answer with the earlier permissions after it wakes up, until its next renewal. That usually takes at most a third of `node.leaseMs`, 10 seconds by default. If a renewal gets no answer, it can take the whole lease, 30 seconds by default. A shorter lease makes both times shorter. Open subscriptions of packages end with `STORE_UNAVAILABLE` when the reads of the server end, so clients must subscribe again. This is a decision of this project, and it can change.

#### A full disk

**A write that finds the disk full ends soon, with the reason.** The log has it in the words of the database. There are two answers:

- **Status 503 and `STORE_UNAVAILABLE`** if the store has nothing of the write. This is usual for an edit whose caller waits for its end, and for each write to a document that has a job without room. The client can send the write again. An MCP tool gives a tool error with this reason.
- **`WRITE_UNCONFIRMED` with the `jobId`** if the store took the job, because a small record can still fit. This can happen to a deletion, a batch, an edit with more than 100 actions, or an edit that had to wait. The answer comes after about a second, also if the job waits for another one that has no room. The server tries the jobs again every second and does them when there is room. The same is true for the jobs of `mutateDocumentAsync`, whose callers do not wait.

The reads depend on the store:

- **Reads go on with one server and SQLite**, also after the lease ended because it did not fit on the disk. The server asks the store twice in a second, and answers a read only if nobody else had the lease in the last 1.5 seconds. Another process that takes the lease meanwhile waits for two seconds before it writes, if the first one still has the lock on [`reactor.lock`](#a-start-after-a-crash). Reads end with the lease if the file system can hide that lock, if the last renewal failed for another reason, or if a write got no answer since the last renewal. The server never writes to a document without its lease.
- **Reads end with the lease with PostgreSQL, Hypercore and [several servers](#several-servers-with-one-store)**, because nothing but the lease tells them that nobody else wrote.
- **`/ready` answers 503 while the server has no lease**, and says that the disk of its store is full. A load balancer that asks this route then sends no requests, so its clients get no reads either. `/health` answers 200.

**Nobody can revoke a right while the disk is full**, because that is a write too. If somebody must lose access at once, stop the server.

Make room, and the server continues by itself within a few seconds. No restart is necessary. SQLite needs room for `reactor.sqlite3` and for the files `-wal` and `-shm` beside it.

### Several servers with one store

Set `node.instances` to `"many"`, or `PH_INSTANCES=many`, on every server. They then share one PostgreSQL database, and each of them answers every request. Use it where a platform starts and stops servers by itself, for a rolling update, or to go on when one server fails. The default is `"one"`.

**What each server needs:**

- **PostgreSQL** for the documents. The start is refused with SQLite, Hypercore or `--memory`. If a server stands still in the middle of a commit, PostgreSQL ends that commit after 3 seconds, so that the others can go on.
- **The identity in the store**, with `node.identityStore` `"store"`, and the same `PH_RENOWN_PRIVATE_KEY`.
- **The same settings and the same variables**, such as `PH_WORKFLOWS_SECRETS_MASTER_KEY` and `PH_SWITCHBOARD_PUBLIC_URL`. The servers do not compare their settings.
- **S3 for attachments.** The start is refused while attachments use the disk. Turn them off if you do not need them.
- **The same installed packages on its disk, or a registry that it can reach.** Bring packages with the image, or install them on a server that runs. The others then load them from the registry.

The start is also refused with `privacy`, with `authorization.ownerClaim`, with `authorization.offlineCredentials` and with packages in development, because these are only right for one server.

**What to expect:**

- **A permission that you remove on one server ends at the next request to any other.** Each request asks the store for changes before it reads a document. A new document is hidden on the other servers until its owner is stored, and its `CREATED` event comes after that. Accepted credentials and drive links follow in the same way.
- **An installed package works on the other servers without a restart**, usually after about 2 seconds and the start of its processes. An uninstalled one leaves in the same time. If another server creates a document of its type in these seconds, the document stays and is read-only.
- **A subscriber gets the changes of all servers**, each one once and in order. As on one server, two edits of a document at the same moment can share one event, which has the state with both. A change from another server arrives after about a quarter of a second, or after up to 2 seconds if the store was quiet before. A server reads these changes only while somebody subscribes. There is one exception: when a document that not everybody could read is erased, no subscriber gets an event, because its permissions are gone from the store before the other servers read the event. With one server, those who could read it get one.
- **An accepted write is never lost with its server.** Another server continues its jobs and workflow runs when the lease of the dead one ends. This takes 5 to 7 seconds. A step of a workflow that can run twice is repeated. Any other step ends [with an unknown outcome](#settle-a-step-whose-outcome-is-unknown), as after a restart of one server.
- **Background work runs on one server at a time**, such as schedules, workflow runs, processors, cleanup and links to remote drives. The record of each work guards its commits, so a server that lost the work cannot store a late result. The one that runs the workflows also looks at all schedules and triggers again each minute, in case it did not hear of a change. The processes of packages run on each server that needs them.
- **Every request reads the store.** The [cache for records](#what-holds-memory) is off, because another server can change what it holds. So a query makes some more small reads. Keep the servers near their database.

**What each server counts or keeps for itself:** the limits for requests and connections, the entries of the licence gate, the preview of a webhook, the progress of a running step, and the numbers of its memory and metrics. With 3 servers, a client can send up to 3 times its limit. The priority of processors counts only in the server that runs them. Values of workflow steps that are too large for the store without a secrets key also stay in one server, so set the key.

**The clocks of the servers must agree within 5 seconds.** A new edit gets the time of its server, and a time after the newest operation if that one is less than 5 seconds ahead. If the clock of another server is further ahead, a new edit sorts before the edits of that server. The log then has those edits again behind it, although their callers have an answer. Nothing is lost, but the result can differ from what a caller saw. Synchronize the clocks, for example with NTP. A server compares its clock with PostgreSQL when it starts, and logs a warning if they are more than 1 second apart. Only the clock of PostgreSQL decides whether a lease has ended. A lease is 5 seconds long, or `node.leaseMs` if that is shorter.

**A pooler such as PgBouncer can be in transaction mode**, because the servers use no `LISTEN`, no lock of a session and no setting of a session. Add `statement-cache-capacity=0` to the URL of the documents, so that no prepared statement has to last. [The tables of packages](#store-the-tables-of-packages) need session mode or a direct URL: name one with `DATABASE_URL`.

**An upgrade can need a stop of all servers.** A version that changes the tables or the stored records cannot work beside an earlier one. After most changes of the tables, the earlier servers cannot write any more. [The notes about the first start](#storage-growth-and-cleanup) name the others. With other records, the new server waits until the earlier ones have ended, and so does a change from `"one"` to `"many"` and back. A rolling update between other versions needs no stop. `ph-rs identity` and `ph-rs login` also need a stop of all servers for a change.

#### A write waits for a model that no server has

This can happen after an update that removes a package. The document is read only then, and the write waits in the queue. A write to several documents, such as a batch, also stops the later writes to the other ones. As an administrator, ask `/graphql/inspection` on one of the servers:

```graphql
{ inspection { queueState { totalPending pendingJobs { id documentId missingModel } } } }
```

`missingModel` is the model that this server lacks for the job, such as `lab/sprint v1`. Only the first job of a queue has it, because the others wait for that one. Another server can have the model, so ask each of them if their packages differ. Then choose one:

- **Start a server with the model**, or install its package. It runs the job, and then the ones behind it.
- **Set the write aside, if you do not want the package back.** Stop all servers. Start one on the same database with `PH_INSTANCES=one`, with `PH_ROLE=all` if it has another role, and without `server.runDueTokenEnv` in its settings file. Wait until `/ready` says `accepted writes that wait for a missing model`, and then stop the server normally, not with `kill -9`. With many waiting writes, `/ready` can answer before it says that. The server takes the job out of the queue and keeps it. Then start the others as before. The job runs if a server with the model starts one day. It then goes behind the edits that came meanwhile, with a new time. Some keep their time, and so sort before a later edit, as any late edit does: those that a client signed, those that a peer sent, and those with a time that the client chose. The server sees that it did if the time is more than about 5 seconds away from the signature, or has another form than `2026-01-31T12:00:00.000Z`. No command cancels a single job.

Nobody can use such a write after its document is erased. So if a peer sends an erasure of the document, that erasure also ends the write and what depends on it. This happens when no server ran the write for a minute. Until then, and on a server with the role `requests`, the erasure answers `PURGE_BUSY`, and the server asks for it again.

#### Separate the requests from the background work

Some platforms give a server time only while it answers a request, and start and stop servers with the load. There, let some servers answer requests and one do the rest. Set `node.role`, `PH_ROLE` or `--role`, together with `node.instances` `"many"`:

| Role | What the server does |
| --- | --- |
| `all` | It answers requests and takes its share of the background work. This is the default |
| `requests` | It answers requests, and leaves the background work to the others |
| `background` | It does the background work, and answers only `/health`, `/ready` and `/metrics` |

**A server with `requests` can stand still between two requests.** Its next request first gets the lease and the changes of the others, and then its answer. This usually takes some milliseconds. It takes up to 7 seconds if the database is slow or if another server just installed a package, which then starts beside the requests. Permissions are always the current ones. An installed package and a connected drive can be a second late, or 30 seconds after an error. A server can also end between two requests, because the answer comes after its own work:

- **It ends the jobs that it accepted before it answers**, for at most 10 seconds. This is also true for a mutation that only returns the ID of a job. If several requests run, the one that ends last waits for the jobs of all. If it writes to a document that has jobs of a dead server, it ends those, too.
- **It tells the background server about the rest**, such as a workflow run that the request started. That server begins with it after about a second.
- **It does the same when the last client goes away before its answer**, but the platform sees no request then. If it stops the server at that moment, a stored job waits for a background server, as below.
- **It does nothing else.** What a server leaves behind when it ends in the middle of a job waits for a background server, which goes on with it after 5 to 7 seconds, or for the next call of `run-due`. A task of an application [without duties](applications.md#call-the-background-work) runs only on servers with `all` or `background`.

**Without a server for the background work, call `POST /operator/run-due` each minute**, with the timer of the platform. Put a token of at least 32 characters into `PH_RUN_DUE_TOKEN` on the servers with `requests`, and send it as `Authorization: Bearer <token>`. `GET` works as well, because some platforms call only with that. Without the token in the variable, the route is not there.

```sh
curl -X POST -H "Authorization: Bearer $PH_RUN_DUE_TOKEN" https://docs.example.org/operator/run-due
```

One call runs the schedules, workflow runs, processors, links to other servers and cleanup that are due. It ends after 30 seconds, or after half of `server.requestSeconds` if that is shorter. What is left waits for the next call. A step of a workflow that runs at this moment ends first. Two calls at the same time never do the same work twice, and a call takes nothing from a living background server. The answer says what is still due:

```json
{ "done": true, "next": "2026-12-26T12:01:00.000Z", "duties": [{ "name": "…", "state": "ran", "passes": 1, "due": "…" }] }
```

- `done` is false if work is due now. You can call again at once.
- `next` is the time of the next work. It is `null` if all work waits for a change.
- `state` is `ran`, `waiting` or `elsewhere`, which means that another server or call has it. `error` says why the work failed. It is due again after 10 seconds, and later after up to an hour.

A schedule and a change from another server can then be late by the time between two calls. **`/ready` has a line about it if nobody did the background work for a minute.** It still answers 200, because the server can answer requests.

#### Run on a platform with small requests

Some platforms refuse large requests before the server sees them. Vercel takes at most 4.5 MB for a request, and for an answer that is not a stream. [`ph-rs cloud init --platform vercel`](deployment.md#deploy-to-vercel-cloud-run-or-flyio) makes a project with these settings. Otherwise, tell the server about it with `server.limits.platform` `"vercel"` or `PH_PLATFORM=vercel`:

- **Requests**: `maxBodyBytes` and `routeBodyBytes` are at most 4.4 MB. A Rust peer hears of this limit and sends its operations in smaller parts.
- **Answers**: a page of sync ends below 4 MiB, and any larger answer is a stream.
- **Attachments**: clients upload and download files directly with the bucket. So the server needs [S3 with `PH_ATTACHMENT_STORAGE=s3`](#direct-s3-uploads) and refuses to start with another store. A Rust peer takes files above 4 MiB from the bucket, and a TypeScript peer takes all of them from there. The bucket must accept requests from the origin of your web pages.

**A TypeScript client needs a second address.** It sends everything that it wrote offline in one request, and it does not know the limit. After the refusal it gives up these operations, and they stay only on that computer. Start one more server with the same store in a place without the limit, such as a small container, and set its address on the servers of the platform:

```sh
# On the platform
PH_INSTANCES=many
PH_ROLE=requests
PH_PLATFORM=vercel
PH_SWITCHBOARD_PUBLIC_URL=https://docs.example.org
PH_SYNC_URL=https://sync.example.org

# In the container, with the same store, key and settings
PH_INSTANCES=many
PH_ROLE=all
PH_SWITCHBOARD_PUBLIC_URL=https://sync.example.org
PH_SWITCHBOARD_ORIGINS=https://docs.example.org
```

- **Drive links then lead TypeScript clients to the second address**, also Connect in a browser. Without `server.syncUrl`, the server logs a warning when it starts.
- **A client that has the drive already stays at the first address.** After you set `server.syncUrl`, let it send its changes, and then remove the drive there and add it again.
- A [Connect site](connect.md#permit-other-servers) with the Rust worker must permit the second address in `connect.drives.allowedOrigins`. For users who sign in, its GraphQL address must also be one of the [peers in `rustRenown`](connect.md#bind-an-account-and-trusted-peers) when you build the site.
- **A Rust client stays at the address of the link**, because it sends its token to no other origin.
- A server that you connected with its GraphQL address follows no link. Connect it to the second address yourself.
- With the role `all`, this server also does the background work, so you need no timer.
- A token can name an audience. Without `authorization.audience`, each server accepts only its own address there.

| What does not work through the platform | The other way |
| --- | --- |
| A TypeScript client that sends more than 4.4 MB at once to the first address | The second address |
| One operation above 4.4 MB from a Rust peer. Its document gets an error, and this peer sends no more of it | Connect with the second address. A new peer uses its link, such as `https://sync.example.org/d/team`. A server that has the drive needs a new entry in `peers`, with another `id` and the `url` `https://sync.example.org/graphql/r` |
| A mutation, an MCP call or a package route with a body above 4.4 MB | Send it to the second address, or in parts |

Operations of any size that are already on the server reach every client through both addresses.

### Keep a server running

**Run each server under a supervisor** that starts it again after an exit, such as systemd, Docker with a restart policy or Kubernetes. The exit code is 0 after a normal stop, and 1 if the server failed or another process took its store, so a policy such as `on-failure` works, too. A server with [its own `main`](applications.md#run-the-apps-of-a-project) from an earlier version can need a change for this. Use `/health` to decide about a restart and `/ready` to decide about traffic. A liveness check on `/ready` would restart a healthy server during every outage of the database.

### What a start does

**A start takes about the same time with few and with many documents.** The server listens as soon as it can answer correctly, and does the rest beside the requests, in small steps:

| Work | What a request notices meanwhile |
| --- | --- |
| Accepted edits that the last server did not run. With fewer than 32 such documents, the start runs them itself | These documents still have their earlier state, and new ones are not there yet. A new edit of one of them runs after the old ones. The first write takes longer, because the server first looks for waiting edits whose model is missing |
| The channels of peers that stopped in the middle of a page | Nothing. A peer that connects goes first |
| A search for models that stored documents need and the server lacks, if the log grew much or a model is missing | A write to such a document is refused at once, but `/ready` names the model only later |
| Processors that did not see the last changes, for example analytics | Their own results are old. Documents are not |

- **`/ready` names each processor that is more than 1,000 entries of the log behind**, or that fails. An answer can be two seconds old. It still answers 200: every document is right, a restart would not help, and a new processor can need hours for a long log. If your clients must not see old results of a processor, let your own check read `powerhouse_processor_lag` from [the metrics](#scrape-the-metrics).
- A processor that cannot run at all, for example because its tables cannot be made, still stops the start with an error.
- **The first start after an update or with other packages takes longer.** The server then builds all GraphQL schemas, to find [packages that do not fit together](#packages-that-fail-at-startup). It stores a digest of everything that decides about this: the schemas, the installed models and its own version of these rules. The next start with the same digest builds the schema of a route at its first request.
- A native server reads the permissions and links of all documents before it listens. This part still grows, by about half a second for each 20,000 protected documents.

### Work with a running server

A server keeps its store for itself, so most `ph-rs` commands cannot open that store at the same time. **Add `--url` to send a document command to the server instead**:

```sh
ph-rs document list --url http://localhost:4001
export TEAM_TOKEN="$(ph-rs --data-dir client access-token --expiry 1h)"
ph-rs drive list team --url https://docs.example.org --token-env TEAM_TOKEN
```

| Command | With `--url` |
| --- | --- |
| `document create`, `list`, `get`, `apply`, `undo`, `redo`, `history`, `upgrade`, `rename` and `delete` | Yes |
| `drive create`, `list`, `mkdir`, `add`, `move`, `rename` and `remove` | Yes |
| `doctor`, `compact`, `rebuild` and `processors` | Yes, for [an administrator](#maintain-a-running-server) |
| `maintenance status` and `maintenance cancel` | Always |
| `mcp` | Always. It [connects an MCP client](#connect-an-mcp-client-over-stdio) |
| `document duplicate`, `access`, `export` and `import`, `drive copy`, `sync`, and the other commands for the store | No. Stop the server first |
| `access-token`, `identity status`, `models` | They never open the store |

- The address can have the prefix of the server, or end in `/graphql`, `/graphql/r` or `/mcp`. It must use HTTPS. Plain HTTP works only on the same computer.
- `--token-env` takes the **name** of an environment variable, never the token, because every user of the computer can read the arguments of a process. The value works with and without `Bearer`. An `OPEN` server needs no token.
- The token goes only to the address in `--url`. No command follows a redirect. A connection to the same computer uses no proxy from the environment.
- The server checks the permissions and signs the changes with its own key. A [protected document](#choose-the-trust-boundary) that needs your signature must be changed with a local store.
- The output is smaller: a document has `header` and `state`, and `delete` prints `true` in the place of a number.
- Options that select a store or its models cannot be used with `--url`. Neither can `--protected`, `--version`, `--group`, `--deleted`, `--effective`, `--cascade-files`, `--keep-slug` and `--delete-files`. `create`, `delete` and `drive` use the branch `main`.
- `list` without `--model` and `--parent` asks for the types that the server has models for. It leaves out a document whose model is not installed. A local `list` shows it.
- `create` needs more than one request. If one fails after the first, the error has the ID of the new document.

No command starts a server by itself.

### Maintain a running server

An administrator can check, compact and rebuild the store of a server that runs, also of [one in a Worker](worker.md):

```sh
ph-rs doctor --url https://docs.example.org --token-env TEAM_TOKEN
ph-rs compact --url https://docs.example.org --token-env TEAM_TOKEN
ph-rs rebuild --url https://docs.example.org --token-env TEAM_TOKEN
```

The server needs `server.inspectionAdmin`, or `INSPECTION_ADMIN_ENABLED`, and `processors` also needs `server.inspection`. Each command prints the same report as on the store of a stopped server.

- **The server does the work in small steps beside its requests.** It stores its place after each step, so it goes on after a restart or a crash. If one step ends the server or meets an error of the database five times in a row, the work stops with an error.
- **You can stop the command with Ctrl+C, and the server goes on.** The same command joins the work that runs. `ph-rs maintenance status --url …` shows the running or the last work with its report. `ph-rs maintenance cancel --url …` stops it after the current step, and what it did stays.
- One kind runs at a time. A command for another kind is refused until then. If [several servers share one store](#several-servers-with-one-store), one of them does the steps.
- **People can read and edit during a rebuild.** Each document gets all its new records in one commit, so nobody sees half of them, and an edit at the same time counts.
- The check compares each document when nobody writes to it. A report has at most 500 entries of each kind, and the command says how many more there are.
- `compact` gives space back in steps of half a second, because nobody can write during such a step. PostgreSQL does it in one step.
- `processors list` shows only the processors that run. On the store of a stopped server it also shows the ones whose package is gone.
- The database in a Worker has no version of its tables, so its report has no `schemaVersion`.

A program can use the graph `/graphql/inspection-admin` directly. `kind` is `check`, `compact`, `rebuild`, `vault-rotation` or `key-rotation`. The last two [change the keys](worker.md#change-the-keys):

```graphql
mutation { startMaintenance(kind: "rebuild") { id state } }
query { maintenance { kind state documents report error } }
mutation { cancelMaintenance { state } }
```

### Move the documents of a TypeScript server

Both servers read the same variables for the database, but they store documents in different formats. This server refuses to start with either of these stores, and it changes nothing in them:

- a PostgreSQL database that has the table `"Operation"` in the schema `reactor` and no tables of this server,
- a folder with the file `PG_VERSION`. This is a PGlite folder, such as `.ph/reactor-storage`.

There are two ways to move the documents:

- **Import the store.** The TypeScript server must stop, and its store needs one command. The import also takes the documents outside every drive, the erased documents, the attachments and the grants.
- **Synchronize.** The TypeScript server keeps running. Each drive needs a command, and you copy the rest yourself.

#### Import the store

The command needs Node and an SDK checkout with its npm dependencies, because it reads the store with the TypeScript database packages. It never writes to the old store.

1. Prepare the settings of the new server. Give it a new data directory and, for PostgreSQL, a new empty database. Install the document models that your documents use. Set `node.documentDrive` if you have [drives from TypeScript](#drives-from-typescript). Set `node.protocol.featureFlags` to the [values of the old server](#match-peer-behavior), because the import fixes them for this store.
2. Look at the result first. `--check` replays all documents in a temporary store and writes nothing else:

   ```sh
   ph-rs --switchboard-config team.json import-server --from /srv/old/.ph --check
   ph-rs --switchboard-config team.json import-server --from-env OLD_DATABASE_URL --check
   ```

   `skipped` lists each document that cannot move, with its reason. Install a missing model with `--package` or in the settings. The check does not know packages that you installed in the running server. For a document with an unsupported protocol, first [copy it in TypeScript](#copy-documents-of-an-earlier-protocol).

3. Stop the TypeScript server and run the same command without `--check`. If it stops before the end, run it again. A second run adds only what is missing.
4. Read the result, do the work that `manual` lists, and start the new server.

An import copies the store into a folder `ph-typescript-store-*` in the temporary folder of the system, and deletes it at the end. **If the import was killed, the copy with all documents stays until the next import on this computer.** That import deletes it, but not the folder of an import that still runs. To delete it yourself, make sure that no import runs. An earlier version left two folders that nothing deletes: `ph-typescript-store-*`, whose path the next import prints, and `.tmp*` with the file `records.jsonl`, which has all documents too. Look for both in the temporary folder, and delete them yourself.

| Source | Options |
| --- | --- |
| PGlite | `--from` takes the folder `.ph` or its folder `reactor-storage`. The import finds `read-storage` and `attachments` beside it. The command refuses a store that a running process has open. |
| PostgreSQL | `--from-env` takes the name of an environment variable with the URL, so that no password is in the list of processes. Without `--check`, the command refuses a database that other programs use, and it names them. For programs other than the TypeScript server, such as a monitor, add `--ignore-connections`. |
| Two stores | The old server can keep its documents and its read models apart, and the read models have the list of attachments. Add `--from-read-env` if `DATABASE_URL` was another database than `PH_REACTOR_DATABASE_URL`. If only the documents were in PostgreSQL, add `--from-read` with the folder `read-storage`. If only the read models were, use `--from` with `--from-read-env`. |
| Attachment files | `--attachments` names their folder. For PostgreSQL, the default of the TypeScript server is `reactor-attachments` in the folder for temporary files. For S3, first download everything below the prefix to a folder and name that folder. |

The import compares the state hash of every operation with the original. It does not store a document that would differ. These rules apply to the rest:

- A drive with a chosen ID, such as `office`, has an earlier format. It gets a new drive with the same name, folders and documents, and `newDrives` has its new ID. It keeps its slug. Without a slug, the old ID becomes the slug. Clients must connect to the new drive.
- The accounts of the signers stay as the old server accepted them. This server does not ask its own Renown authority about old operations.
- The peers of a drive receive the markers of its erased documents. They accept them only if they trust the key of the old server for erasures.
- Only attachments that a moved document names are copied. `attachments.missing` lists those without a file, or with a file that has other contents.
- Owners, protection and grants move for the documents that have none here, before the documents themselves. The policy, the administrators and the default protection come from the settings of this server.
- Positions of processors, connections to other servers and the tables of packages do not move. `manual` lists them, and `remotes` has each connection.

To connect to another server again, copy the `peer` of its connection in `remotes` to [`peers`](#enroll-a-client-and-synchronize-a-private-drive) in the settings of this server. It has the address, the drive, the branch, the document and scope filters and the poll interval of the old connection. The import does not connect by itself, because the exchange goes both ways and the other server does not know the key of this server yet.

- `notKept` names what this server has no setting for, such as `retryBaseDelayMs`, `requestTimeoutMs` or `headers`. It has only names, because a value can be a token. It also says when an address needs `allowInsecureHttp`, or lost its user, password or query.
- If the old server signed in to the other server, set `authenticated` and give the identity of this server access there. The store does not say if it did.
- A connection without `peer` has a `reason`, for example that its drive did not move.

Keep the old store until you have checked the result.

#### Copy documents of an earlier protocol

This server supports only documents with base-reducer 3 and signature 2. The TypeScript server also keeps documents with an earlier protocol. An import, a sync and `--check` refuse them and name the protocol of the document. The protocol is part of the ID of a document, so TypeScript cannot change it in place. It can make a copy.

[A script](../scripts/copy-drive-to-protocol-3.mjs) copies a `powerhouse/document-drive` with all its documents, or one document outside every drive. It does not copy a `powerhouse/reactor-drive`, only the documents in it, one at a time. It runs the original TypeScript packages.

1. Stop the TypeScript server and make a backup of its store.
2. Run the script in this repository after `npm ci --ignore-scripts`, or copy it to your TypeScript project and run it there:

   ```sh
   node scripts/copy-drive-to-protocol-3.mjs --drive <drive ID> \
     --store /srv/old/.ph/reactor-storage --package ./my-models.mjs
   ```

   For one document, use `--document` with its ID instead of `--drive`. For PostgreSQL, use `--store-env` with the name of the variable that has the URL. `--package` takes a module with your document models. Repeat it for more. If the old server had feature flags, pass them as JSON with `--feature-flags`. If the drive or a document is protected, add `--account` with an address that may change it.

3. Read the result. It lists the old and the new ID of the drive and of each document. `skipped` lists the files whose document does not open.
4. Import the store. The copies move, and the originals stay in `skipped`.

The copy has the same contents, folders, grants and relationships. In the contents, the script replaces each ID of a copied document or folder with the new one. It replaces an ID that you chose, such as `office`, only where it is the whole text. These things do not move:

- The history. Each copy starts with the present contents, so the earlier operations and their signatures stay in the old store.
- The slug of the drive. After the import, set it with `ph-rs document apply <new drive ID> SET_SLUG '{"slug":"archive"}'`. For a protected drive, an account with a grant must do this in Connect or over GraphQL.
- Links from documents outside the drive, and grants to a group outside the drive. They still name the old IDs.

The script also copies the documents of the drive that already have the supported protocol. The import moves their originals too, with a second drive if the original drive had an earlier format. Delete the one that you do not need.

If the script stops with an error, restore the backup before you run it again. Otherwise the store keeps an incomplete copy.

#### Synchronize with a server that keeps running

1. Give the new server a new data directory and, for PostgreSQL, a new empty database. Set `node.documentDrive` if you have [drives from TypeScript](#drives-from-typescript). Install the document models that your documents use.
2. Stop the edits of your users. Before you start the new server, copy each drive:

   ```sh
   ph-rs --switchboard-config team.json sync --channel move "https://old.example/d/<drive ID>"
   ```

   Use another channel name for each drive. For a server with access control, [enroll the new server](#enroll-a-client-and-synchronize-a-private-drive) and add `--authenticated`. In the result, `pending`, `held` and `deadLetters` must be 0, and `heldByServer` must be an empty list. It names the documents that the old server does not send, because this server does not support their protocol. It is `null` if the old server does not tell, which needs an administrator there. [Copy those documents](#copy-documents-of-an-earlier-protocol) first.

3. Compare the documents of both servers. A document outside every drive does not sync. Export it and use `ph-rs document import`.
4. Copy what does not sync: grants and other access settings, attachments, and the tables of packages.
5. Start the new server and point your clients to it. Keep the old store until you have checked the result.

**To keep both formats in one PostgreSQL database**, set `node.allowTypescriptDatabase` or `PH_ALLOW_TYPESCRIPT_DATABASE` to `true` for the first start. The server then creates its own empty tables beside the others. Later starts find these tables and need no setting. A PGlite folder has no such setting.

**A folder can have both formats**, because earlier versions of this server did not check it. It then has `PG_VERSION` and `reactor.sqlite3`. Stop both servers and move the files of this server to a new folder: `reactor.sqlite3` with its `-wal` and `-shm` files, `app-key.der`, `credentials.json` and, if they exist, `member.json`, `attachments` and `package-databases`. Then set `node.dataDir` to the new folder.

### Move the credential checks of a TypeScript server

A TypeScript server chooses with `RENOWN_SOURCE`, or `auth.renown.source` in `powerhouse.config.json`, who confirms that a wallet still trusts an app key. `remote` works here without a change. For the other values, and for `SKIP_CREDENTIAL_VERIFICATION`, do the steps of the table before the first start. The server refuses to start until then.

| Setting of the TypeScript server | What it did | What to do here |
| --- | --- | --- |
| `RENOWN_SOURCE=self` | Read the credentials that this server stored itself, in the documents of the Renown package | Set up [a directory on this server](#move-the-credentials-of-a-server-that-hosts-them) |
| `RENOWN_SOURCE=local` | Nothing of its own. TypeScript has no such source, logs a warning and asks the remote service | Remove it or set `remote`. If you meant credentials on this server, follow the steps for `self` |
| `RENOWN_SOURCE=kept` | Read only the file `.ph/.credentials.json`, and asked nobody | Remove it. Save each credential of that file in a file of its own, and approve it with `ph-rs --data-dir data identity grant credential.json` |
| `SKIP_CREDENTIAL_VERIFICATION=true` | Believed the account that a token names | Remove it, and [approve the identities that you develop with](#develop-without-a-renown-service) |

#### Move the credentials of a server that hosts them

`RENOWN_SOURCE=self` works here together with `node.renownDirectory`. The variable alone is not enough. The Renown package of TypeScript lets every wallet store a credential, and this server only takes them from the accounts that you list. The addresses in `RENOWN_URL` and `SWITCHBOARD_URL` have no effect with `self`, as in TypeScript.

1. Add the directory to the `--config` file. List every wallet that may sign in:

   ```json
   { "node": { "renownDirectory": { "chainId": 1, "accounts": ["<wallet address>"] } } }
   ```

2. Exempt its graph if all callers must identify themselves: `"requireAuthenticatedCallerExemptPaths": ["/graphql/renown"]` in `authorization`.
3. Start this server. Clients of the Renown SDK now use `<address>/graphql/renown` as their `switchboardUrl`.
4. Let each user sign in again with their wallet, which stores a new credential here. To keep the credentials that the old server issued, copy each one with the SDK while both servers run. `appDid` is the app key of the client. `ph login --show-did` prints it for the TypeScript command line.

   ```js
   import { SwitchboardClient } from "@renown/sdk";

   const from = new SwitchboardClient("http://localhost:4001/graphql/renown-read-model");
   const to = new SwitchboardClient("http://localhost:4002/graphql/renown");
   const credential = await from.getCredential({ address, chainId: 1, appDid });
   if (credential) await to.issueCredential(credential);
   ```

A copied credential stays valid until its own end, and its user does not sign in again. `getCredential` returns only a credential that is active, so a revoked one stays behind. Do not copy the result of `getIssuedCredentials`, because it also has the revoked ones. [A test](../interop/credential-move.mjs) moves a credential of the TypeScript SDK in this way.

#### Develop without a Renown service

This server always checks credentials, because with `SKIP_CREDENTIAL_VERIFICATION=true` everybody can name the address of an administrator. Two setups need no network:

- **Without a sign-in.** Leave out `AUTH_ENABLED`. The policy is then `OPEN`, and the server only listens on a loopback address.
- **With a sign-in.** Create an identity, approve it once, and make it an administrator. Its tokens then work on this server only:

  ```sh
  ph-rs --data-dir data identity create
  ph-rs --data-dir data identity grant
  ph-rs --data-dir data access-token --expiry 1h
  ```

  To approve the identity of the TypeScript command line, save the value of `user.credential` in `.ph/.renown.json` as a file, and name that file after `identity grant`.

### Storage growth and cleanup

The operation log keeps every signed operation. The records beside it stay small: the record of the current state follows the size of the document, not the number of edits. Only a rename, a change of folders and a move in a drive add a few bytes for good, because the listing of a drive needs their times. The state is also saved after every 10 operations of a scope, so that a read of an old version need not start at the first operation. For documents with a large state, set a longer `interval` or a limit `keep` in `node.keyframes`. The defaults are those of TypeScript, which keeps all saved states.

**The receipt of a finished job is deleted after 7 days.** Set another number of days with `node.jobRetentionDays` or `PH_JOB_RETENTION_DAYS`. `0` keeps every receipt. A server looks for expired receipts one minute after it starts and then every hour. Connect uses the default.

- A job that still waits or runs keeps its receipt, and so do the other jobs of its batch.
- A repeated action is still recognized after its receipt is gone, because its ID is in the operation log.
- `waitForJob` fails at once for a deleted receipt. `jobStatus` gives the status `FAILED` with "Job not found", the same answer as for a job that never existed.
- The account that submitted a job can read its status, also when the job took away its right to read the document. It then gets no operations. The receipt keeps the address of that account until it is deleted. For anybody else the answer is "Job not found".
- A job leaves nothing in the database after its receipt is deleted. An earlier version left up to four empty rows for each job, and one for each batch of several jobs. The server removes these rows in small steps, with the first search for expired receipts after an upgrade.
- A receipt names the operations that its job added to the log, and does not store them again. Receipts of an earlier version keep their copies until they expire. If you return to an earlier version, it shows no operations for the receipts of this one. The operations themselves are in the log.
- Only the server, Connect and a `Runtime` of `Builder::open` delete receipts by themselves. An app that uses a `Reactor` without a `Runtime` calls `prune_receipts` itself. An app that [assembles its `Runtime`](applications.md#start-without-a-disk-or-processes) calls the [background work](applications.md#call-the-background-work) of the runtime. Without these calls, all receipts stay.

**The channel of a client that is gone is deleted after 90 days without an exchange.** Set another number of days with `node.channelRetentionDays` or `PH_CHANNEL_RETENTION_DAYS`. `0` keeps every channel. A server looks for such channels after it starts and then once a day. Several servers with one store share this work.

- A client that returns later registers again by itself, also a TypeScript client. It gets the history of its drive once more and skips what it has. Its own offline edits arrive as before.
- A channel stays while operations that it received wait for a repair. It also stays while its client has not confirmed the deletion of a document that it has, or an [erasure](#erase-documents). An erasure waits for the client until it ends, at the latest after `privacy.markerGraceMs`, which is 7 days by default. A deletion keeps the channel only for four times the retention without an exchange, which is 360 days by default.
- A client keeps its copy of a document that was deleted after its channel was gone, because its new channel does not know that the client has it. To remove such copies, reset the local data of the client. To avoid them, keep channels longer than your clients stay away.
- After more than two days without this search, no channel is deleted for 7 days. So clients can return after the server was off, after the restore of an old backup, or after a wrong clock. It is the same after the first start of a version that has this search.
- Channels to servers that this one follows stay until you remove them.

**After an upgrade from a version without this section, clean up once.** Such a version stored the address of every signer again in each saved state, and it kept every receipt. The store opens as it is and gives the same results. It becomes smaller when you stop the server and run this command, or [run it with `--url`](#maintain-a-running-server):

```sh
ph-rs --switchboard-config team.json compact
```

The command converts the old records, deletes expired receipts, removes the empty rows of finished jobs and gives the free space back to the file system. It never changes the operation log. You can stop it at any time and run it again. After a forced stop, it can have to wait until [the lease of the stopped process](#a-start-after-a-crash) ends. Its error then tells how long. It reports what it changed, and the size of the database before and after. When the database is busy or cannot give space back, `message` tells what to do. A large PostgreSQL table takes longer than the limit of 10 seconds. The database then reuses the free space, and `message` names the statement that makes the table smaller. A Hypercore store is append-only, so its directory does not become smaller. Connect converts the store in the browser by itself, one minute after it starts.

**The first start after an upgrade also converts the store** if the earlier version kept the children of a drive inside the record of the drive. This needs no command. It takes longer for a store with many documents, and it continues where it stopped after a crash. Stop every process of the earlier version before you start the new one, also when several servers share one PostgreSQL database.

**The members of a group are stored as one record for each change now.** An earlier version stored the complete list again for each change. The first start converts these lists in small commits, also in the browser. A crash does no harm, because the next start goes on. After the conversion, the first edit of each document that names a group replays its history once. Later edits do not. If the server logs `cannot prepare group`, the old record is damaged. Edits that need this group then fail with `cannot be read`, until you stop the server and run `ph-rs rebuild`.

**The group model follows the rules of TypeScript now**, and the first start applies them to the stored groups once. The rules:

| Operation | Refused with |
| --- | --- |
| `SET_GROUP_NAME` | `InvalidGroupName` for an empty name, or one with more than 200 characters |
| `SET_GROUP_DESCRIPTION` | `InvalidGroupDescription` for more than 2,000 characters |
| `ADD_MEMBER` | `InvalidMemberAddress` for an empty address, `DuplicateMember` for one that is there, `GroupMemberLimitExceeded` for more than 1,000 members |
| `REMOVE_MEMBER` | `MemberNotFound` for an address that is not there |

Names and addresses lose the whitespace around them, and addresses are equal without regard to capital letters. A refused operation stays in the history with its error and changes nothing.

- The first start replays each group in a small commit of its own, also in the browser and in a Worker. After a stop, the next start goes on. **A group that cannot be replayed has no members until it is repaired**, for example because one of its operations is damaged. The server starts, and the log says `this group has no members until it can be replayed`. It tries the group again in the background. [Open a group again](#open-a-group-again) says what happens meanwhile and what to do if it stays closed.
- If the members of a group change by this, the server also checks the documents that name the group, as after any other [change of a group](#change-a-group).
- The signed operations stay as they are, with the state hashes that the earlier version stored, and `ph-rs document history` still shows them without an error. `ph-rs doctor`, `ph-rs document import` and `ph-rs hypercore import` accept such a hash after they replayed the group with the earlier model too. The last one also accepts the earlier decisions in a document that names such a group.
- A store that moved to another server before this version takes no change. Its groups keep their earlier members, and `ph-rs doctor` checks them with the earlier model.

**The permissions around a model upgrade are decided again once.** An earlier version decided about some operations by their place before or after an upgrade, and not by their time. A TypeScript peer decides by the time, and now this version does so too. The first start checks each document that has an upgrade and also permissions or a deletion. This includes every document with a refused upgrade. The result of such a document can change: an edit that was refused can count now, and one that counted can be refused. The signed operations stay as they are, and all other documents keep their results.

- Each document is one small commit, also in the browser. After a stop, the next start goes on.
- If the model of a document is not installed, or its operations cannot be read, the server logs `keeps its stored result until it can be replayed`. The next start that can replay it decides about it.
- A document that had to wait because two people upgraded it before their peers synced continues at the start. This needs no command, but [the migration must accept its own result](../crates/ph-model/README.md#execution-and-evolution). In the log and in the dead letters its reason was `invalid upgrade chain`.

[Upgrades of a document](differences.md#upgrades-of-a-document) lists what counts, and what is different in TypeScript.

**An operation that failed because its functions called each other too deeply can succeed now.** This concerns only models that run in [QuickJS](packages.md#the-time-limit-in-quickjs). An earlier version gave a small function about 690 nested calls on Linux, 510 on macOS and 110 on Windows, and now it has at least 1,000 on each system. An action that needed more than the earlier number is stored with the error `Maximum call stack size exceeded` and changed nothing.

- The stored result stays until something replays the document, such as a late edit that sorts before the operation, an undo or `ph-rs rebuild`. The replay applies the operation. This changes the state, and the hashes of the operations after it.
- `ph-rs doctor` replays each document too, but it changes nothing. It reports `the head differs from the replay` for such a document, and also `the read view differs from the replay`. The store has no damage. Run `ph-rs rebuild` and check again. After that, the operations keep the hashes of the earlier version, and the check only logs a warning for each of them.
- Upgrade the servers and the apps that sync the same documents together. Until all of them have this version, they can have different states for such a document.

The first start also converts the rows of analytics sources, if analytics is on. The server moves them before it accepts requests. It writes "preparing the stored analytics rows for this version" to the log. Connect does it in the browser before the first use.

**The first start also writes the indexes for the pages of drives and searches.** They need about 1.6 KB for each file in a drive, and about 0.3 KB more for each document since the index has its ID, slug, type, revision and times. A store that already has these indexes gets the new part at its first start. The server does this before it accepts requests, and Connect before it opens the store. The log says `preparing the pages of the stored drives`. It reads each document once and writes small commits. After a stop, the next start goes on. No operation, name or permission changes.

**The nodes of each `powerhouse/document-drive` have records of their own now.** An earlier version stored the complete list of files and folders again for each change of such a drive, so a change took longer as the drive grew. The first start of this version moves the lists out of the stored state, before the server accepts requests, and Connect does it before it opens the store. It reads each of these drives once and writes small commits. After a stop, the next start goes on. No operation, hash or name changes, and other peers notice nothing. If the server logs `cannot prepare the drive`, the old record is damaged. The other documents work, and `ph-rs rebuild` makes the record of this drive again. The states that an earlier version saved for old versions of a drive stay as they are.

**A relationship that is added again keeps its metadata now.** An earlier version replaced the metadata, and a TypeScript peer keeps the first one until an update. The first start replays each document that added one relationship more than once, so its metadata can go back to the first value or to the last update. The start reads the `document` history of each document with relationships once, and writes one small commit for each document that it replays. After a stop, the next start goes on. The signed operations stay as they are. If the model of a document is not installed, the start after its installation does it.

**A search for a type goes by the time when a change arrived in this store now.** An earlier version used the time that the author of the change wrote. [The order of a search](differences.md#the-order-of-a-search) has the rule. The first start converts nothing: a document keeps its old place until its next change. Servers of both versions can use one store during a rolling update, and you can go back to the earlier version. The earlier version then shows the time of the arrival as `lastModifiedAtUtcIso` of the documents that this version changed, until their next change. Its `ph-rs doctor` reports two problems for each of them, `the read view differs from the replay` and `the index of pages differs from the document`, and its `ph-rs rebuild` repairs both.

**The permissions of each document have a record of their own now.** The first start of this version divides the one record of the earlier version, and the log says so. It keeps every permission and takes less than a second for some thousand documents. The start works for a server with document permissions and for all others.

**The processors of packages receive the operations of the whole server now.** In earlier versions, a processor received only the operations of its drive and of the documents in it. The first start converts the stored positions in small commits, and it continues where it stopped after a crash. Then:

- Each processor goes on at its position, and no operation that it had is delivered again. From there it also receives the operations of other drives and of documents in no drive.
- Older operations of a document that a processor never received arrive once, in order, before the next new operation or link of this document. Documents that nobody changes stay out. To deliver everything at once, [replay the processor](#inspect-retry-and-replay-processors). The first edit of an old document therefore delivers its whole history to the processors of every drive that did not have it. This is a burst of work on a server with many drives and long histories, once for each document.
- A package that counted on seeing one drive only must [select the documents itself](packages.md#write-a-processor).
- Processors exist once for each drive, and not for each branch of a drive. The positions of other branches are dropped, and the log names them.

**An earlier version cannot open the store any more** after the new version opened it, wrote to it or compacted it. It stops with ``missing field `bindings` ``, ``unknown field `documentsIn` ``, `this version cannot read the stored records, version 7` or a message that names the version of the data. This holds from the first step of the conversion on. [Make a backup](#backup-and-recovery-drill) with the earlier version first if you need a way back.

**Each later change of the tables says what it does to the store.** A quick change touches a fixed number of rows or drops something, and the server does it before its first request. A slow one converts the records while the server works. It is [maintenance](#maintain-a-running-server) that starts by itself, so it goes on at its place after a restart, and `ph-rs maintenance status` shows it. If you cancel it, or if it fails five times in a row, it goes on with the next start. Until it is complete, the server reads both forms. If an earlier server still changes the same PostgreSQL database, the work begins again every five minutes, until that server ends.

**The first start of this version drops an index of SQLite stores that no query used**, `ph_store_live_keys`. A commit writes about a quarter less then. The start takes about a second longer for 100,000 documents, and the space of the index stays in the file for new records until you [compact the store](#maintain-a-running-server). This start needs free space on the disk of about the size of the index, because the server overwrites deleted data. That was 5 % of a store with 2,000 documents. If the space is missing, the server does not start and nothing is lost. The earlier version still works then. PostgreSQL keeps the index, because it reads keys through it there, and so does a server in a Worker. No record changes. The version before this one can still use the store, so servers of both can share one PostgreSQL database during a rolling update, and you can go back. But it cannot restore a backup of this version, take a store that this version moves to it, or import into a store that this version opened. So keep a backup of the earlier version until you are sure.

The store also notes which versions can still use it. An earlier version that cannot read it stops with `this program is too old for the store`, names the version that you need, and changes nothing. For a server in a Worker, [`ph-rs cloud rollback`](worker.md#update-it-and-go-back) goes back. For a native one, use your backup.

### Tested load

A [load test](qualification.md#load-test) drives a release build of the server with clients over HTTP and WebSocket. These are the results for this repository in December 2026 on a machine with an Intel Core 7 150U (12 threads), 7.4 GB of memory, an NVMe SSD with ext4 and Linux 7.0 x64. The clients and PostgreSQL 18 ran on the same machine. All runs passed: no request failed, no accepted edit was lost, and each replica had the same documents as the server.

| Sizes | 200 documents, 10 drives, 8 clients | 10,000 documents, 200 drives, 100 clients |
| --- | --- | --- |
| Edits per second, on the server and in replicas | 8 and 4 | 5 and 5 |
| Events to subscribers per second | 70 | 500 |
| Length | 3 runs of 1 minute for each store | 3 runs of 5 minutes and one of 45 for each store |

The times are p50 / p95 in milliseconds, with the lowest and the highest of the three runs.

| Request | Small, SQLite | Small, PostgreSQL | Large, SQLite | Large, PostgreSQL |
| --- | --- | --- | --- | --- |
| Edit | 22 / 38–987 | 24–25 / 36–41 | 57–64 / 1,328–1,556 | 81–99 / 202–215 |
| Event at a subscriber | 20 / 51–1,090 | 21–22 / 39–50 | 57–65 / 4,027–4,812 | 72–90 / 198–215 |
| Read a document | 6–8 / 10–237 | 7–8 / 11 | 9–10 / 252–352 | 8–9 / 42–48 |
| List a drive | 13–15 / 17–382 | 13–14 / 17–18 | 26–37 / 447–590 | 23–24 / 75–86 |
| Exchange of a replica | 71–78 / 110–3,505 | 72–75 / 107–112 | 27–32 / 3,369–4,908 | 30–33 / 153–191 |
| Processors of the server | 0.8 | 0.7 | 3.1–3.2 | 3.0–3.1 |

In 45 minutes, the server with SQLite went from 203 to 255 MB of memory and still gained 25 MB per hour in the second half. With PostgreSQL it stayed at 206 MB, with 5 MB per hour, and PostgreSQL itself at 176 MB. The store grew by about 240 MB per hour with SQLite, and the uploaded files by 110 MB. On PostgreSQL, one exchange without news read 5 rows of the small store and one list of 50 documents 157 rows of the large one.

The times above are from an earlier version of the test. Its replicas were in memory, and the clients without a replica stayed in one drive. The next runs are from the present test, with SQLite for the server and the replicas and each store on a disk in memory:

| | Soak | Soak | Day profile |
| --- | --- | --- | --- |
| Sizes | 400 documents, 20 drives, 20 clients | The same | 10,000 documents, 200 drives, 100 clients |
| Edits per second, on the server and in replicas | 30 and 10 | 30 and 10 | 5 and 5 |
| Length | 3 runs of 15 minutes | 45 minutes | 12 minutes |
| Also on the machine | Nothing | Builds, tests and the day profile | The run of 45 minutes |
| Highest memory of the server | 188–205 MB | 357 MB | 240 MB |
| Highest memory of all clients | 205–209 MB | 253 MB | 374 MB |
| Edit, p50 / p95 in ms | 23–24 / 55–57 | 22 / 556 | 49 / 107 |
| Subscriptions that the server ended and the clients opened again | 116–117 | 510 | 116 |

No request failed, and no subscriber missed a change. In the second half of the 45 minutes, the memory of the server and of the clients did not grow, after 110,000 operations. A drive then had more history than after 24 hours of the day profile. A replica needs longer to open a longer history: half of them opened within 2.4 seconds in the runs of 15 minutes, and within 9 seconds in the run of 45. The slowest one there took 34 seconds.

The numbers for the memory of the server in this section are from versions with another allocator. [What holds memory](#what-holds-memory) has newer ones.

**Clients need less memory than before.** For the same 4,790 edits in one minute, all clients of the short profile needed 349 to 354 MB in the earlier version of the test, and 93 to 95 MB now, with their replicas in SQLite files. The server had 79 to 92 MB before and 82 to 89 MB now. An edit in a replica in memory needed 18 KB and needs 2.5 KB now. A server with 25,000 channels had 180 MB after 18 requests of `/metrics`, and has 55 MB now.

**The disk limits the slow requests with SQLite.** The rates are fixed, and the processors were never all busy. But this disk sometimes needs 15 to 40 ms for a flush instead of 0.6 ms, for some seconds every one or two minutes. Each slow period of the large SQLite runs began with that, and the requests waited until the server caught up 10 to 15 seconds later. The same runs with the store in memory had no slow period, with 42–45 / 92–121 ms for an edit. For many clients, use PostgreSQL or a disk with steady flushes. These runs are from a version in which each commit had a flush of its own.

**Commits that wait at the same time share a flush**, up to 64 in one, with SQLite and with PostgreSQL. A group takes no more commits after a quarter of a second. A server that has only one commit at a time gains nothing from this. An executor waits for the flush of its edit, so `REACTOR_WORKERS` limits how many edits share one: 8 at most without the setting. A higher number helps when many documents change at once and the disk is slow. In PostgreSQL, one commit after the other has the lock that keeps the operations in order, until its flush ends. So two servers with one database never share a flush, and each commit waits for the groups of the other servers. A database far away makes this longer: a commit waits for four answers while it has the lock, so with 1 ms between the server and its database no other server writes for 4 ms and a flush. A statement that is new to its connection needs one answer more. Through a transaction pooler this is always so, which makes seven. In a group, the first two commits share three answers, and then so do as many of the others as the time allows. So with 1 ms, 8 clients made about 270 edits per second in a test, and about 125 when each commit had answers of its own. A commit that changes a lease or purges a document still has its own, and so does each commit of a group again if the database reports an error. The limit of a quarter of a second keeps the time with the lock short, so that the other servers can renew their leases, but it also means that a group is small when the database is far away. Put the database near its servers.

**Edits get the executors in turns.** One caller with many edits at once waits for itself, and the others go on:

- The caller with the fewest running jobs gets the next executor, and equal ones take turns. A caller alone can have all of them. The edits of one caller keep the order in which they came, and so do the jobs of one document.
- For a tenth of a second, an executor stays free for a caller that just had one, if it came back that fast before. So one caller with many edits does not have all executors while others edit all the time. At most half of the executors stay free like this, and a caller has a quarter of them in any case, but at least one.
- Nobody waits without an end. For each job that a caller has running, others get at most 16 turns before it, and one more for each other caller that waits then. So a caller with a job that runs for minutes still gets its other edits done.
- It is the same caller as in [the request limits](#request-limits): the account, or the IP address without one. A peer that pushes is a caller like each other one. The work of the server itself, such as processors, workflows, its own exchanges with peers and the jobs that it finds after a start, is one more caller. The jobs that wait for one document take the turns of the caller that added the last one.
- Large jobs have [their own limit](#execution-and-service-settings). Among themselves they run in the order in which they came.
- A Worker has one line for all callers.

**An edit waits up to a second for an executor before the server stores it as a job.** So edits of different documents cost one commit each, also with more clients than executors. An edit costs a second commit if it waits longer, if another edit of the same document runs or waits, or if another job changed the document meanwhile. An edit that waits this way is not confirmed. A server that stops still runs it or stores it. After a crash it is gone, and the client got no answer. The edits that wait can have a quarter of `maxJobBytes` as memory, 16 MiB by default, and each one counts 16 KiB more than its actions. One caller can have half of that. The next edit is stored as a job at once. With several servers on one database, no edit waits this way, because another server could change the queue of its document meanwhile. `mutateDocumentAsync` always stores a job before it answers.

**Searches leave connections for the edits.** A server has 8 connections to PostgreSQL, or the number in `node.postgresConnections`, and for a SQLite file 2 more than the processors, from 6 to 12. Work gets them in this order:

1. The renewal of the lease and the commits. One connection is only for them.
2. What an edit reads: the document, the rights of the caller and the relationships.
3. Searches and other reads, processors, sync and the background work. They leave 2 connections free.
4. Backups and other long reads, with a quarter of the connections at most, but always one. That is half of them with 2 connections, and a third with 3.

One caller can have about three quarters of the connections in the second and the third row, and the caller with the fewest is next. It is the same caller as in [the request limits](#request-limits). After four edits that went first, a waiting search has its turn. With one connection only the order is left, and with two, all reads share the second one. A request that waits longer than `node.postgresAcquireTimeoutMs`, or 30 seconds with SQLite, fails as before. The server opens a connection only when it needs one.

**Compared with the TypeScript server.** The npm packages `6.3.0-dev.30` ran only with a small load: 200 documents, 10 drives, 8 clients, 4 edits, 8 reads and 4 lists per second, three times for 50 seconds. Both servers kept their data in memory and allowed everything to everyone. TypeScript used its built-in PGlite and Rust SQLite. The TypeScript test server had no subscriptions and did not check tokens, but the Rust server did both.

| Request, p50 / p95 in ms | TypeScript | Rust |
| --- | --- | --- |
| Create | 456 / 578–614 | 47–53 / 77–95 |
| Edit | 35 / 45–58 | 17–18 / 22 |
| Read | 13–14 / 29–38 | 8 / 11 |
| List | 31–33 / 48–53 | 15 / 18 |
| Exchange of a replica | 43–46 / 71–83 | 39–42 / 54–55 |
| Memory | 815–824 MB, with the test program | 131–141 MB |

**What grows with the server**

- **Clients.** Each change goes to every subscriber, so five changes per second and 100 subscribers are 500 messages per second. This is a large part of the work above.
- **Channels.** The server keeps the channel of each client for [90 days after its last exchange](#storage-growth-and-cleanup), because the client can return. A channel needs about 3 KB in the store for a drive with 20 documents, also while many operations wait for the client and after many erasures. `/metrics`, `/operations` and the export of metrics count them in memory: the first request reads all channels, and then one request in ten minutes. Between servers with one store it is one request in each minute, so `powerhouse_sync_holds` can be a minute old there. `syncHolds` and the inspector read all channels each time: 0.2 seconds for 10,000 channels. `syncHolds` reads one page after the other. The inspector and an erasure hold all channels until they answer.
- **New documents, links and permissions.** Each one makes the channels of its own drive look through that drive once at the next exchange. That reads the record of each document in the database, and leaves out its content unless a permission depends on it. The channels of a drive with a group do so after each such change in any drive. In a Worker, all channels do so after a change of the permissions of a document that has children. Ordinary edits do not: for them a channel asks only for the documents that changed.
- **Edits during an exchange.** An exchange ends after both sides had everything ten times, although there is more by then. The next exchange takes the rest.
- **Own edits during a long download.** A side that is behind sends its own edits between two received pages. If it finds none, it looks again after 20 times the time that the search took: after a second in a small drive, and at most after a minute. In a debug build, one search took 0.04 seconds with 2,000 documents and 0.2 seconds with 10,000. After an error of the server it tries again after three seconds.
- **Long exchanges have parts.** A server that follows another one, the desktop app and the browser end an exchange after 20 to 30 seconds and go on at once. Between two parts, an erasure, a repair or a retry of the same channel gets its turn. If nothing moves for the whole time limit, the exchange fails, whatever the number of parts.
- **A replica that opens** gets the whole history of its drive. 100 clients that open 50 documents each at the same moment wait 4 to 5 seconds.
- **Memory** follows the number of connections and of requests at the same time, and the documents in use. See the next section.

The server writes the time of the last exchange of an idle client once per minute, and so does a server that follows another one. After a restart, the inspector and `disclose` can show a time that is up to one minute old.

**A server also stores late that a client has an edit.** An edit costs one commit for each client that synchronizes: before the edit leaves. The confirmation comes with the next poll and is stored with the next commit of the channel, or after a minute. If the store lacks more than 8 of them, they are stored at once. The client repeats it with each poll, so nothing is sent twice after a restart or by another server with the same store. The confirmation of a deletion or of an erasure is stored before the answer, because other work waits for it.

- The server that the client uses shows the right number of waiting operations at once, in `/metrics`, `/operations` and the inspector.
- Another server with the same store, and the same one after a restart, can count up to 8 confirmed operations of each client as waiting for a minute more. For `/metrics` and `/operations` of another server, that is on top of the minute between two reads of the channels.
- If the client leaves within that minute, up to 8 of its last operations count as waiting until it comes back or its channel is deleted. The server that it used begins with that when it [forgets the channel](#what-holds-memory).

**What was not tested:** a run of 24 hours with this version, more than 100 clients at once, documents with a large state, packages with their own code, S3, a slow network, several servers behind a balancer, and other systems than Linux x64.

### What holds memory

These parts of the server stay in memory between two requests. All have a limit except the permissions and links, which grow with the number of documents:

| What | Limit | Setting |
| --- | --- | --- |
| Pages of SQLite | 2 MB for each connection. There are 2 more than the processors, from 6 to 12. One opens only while all others are busy. It closes 30 to 60 seconds after its last use, and opens again only if it is needed. A server with steady requests uses all of them in turns, so they stay open. One more connection stays open without work and needs less than 1 MB, so that the files of the database stay as they are while nobody uses it | None. PostgreSQL has its own |
| Changes for subscribers | The last 1,024 changes, once for all subscribers. [A subscriber that is further behind](applications.md#follow-changes-without-a-gap) must subscribe again | None |
| The documents of each client that synchronizes | Forgotten 10 to 20 minutes after the last exchange. The next exchange reads the drive again | `node.channelCacheMinutes` or `PH_CHANNEL_CACHE_MINUTES` |
| Document states for the processors of packages | 32 MB. Nothing until a processor asks for a state. The server builds a state again that is not there. With [several servers](#several-servers-with-one-store), it keeps states only while a processor catches up | `node.stateCacheMb` or `PH_STATE_CACHE_MB` |
| Records of the store that the server uses again and again | 32 MB. A record that is only read comes with its second use, so a list of all documents does not fill it. It leaves after 30 seconds without a use, and all of them leave with the writer lease | `node.recordCacheMb` or `PH_RECORD_CACHE_MB` |
| The files and folders of each `powerhouse/document-drive` that changed last | 32 MiB for all of them. The next change of another drive reads its records | None |
| Answers of Renown | 10,000 | `node.renown.cacheEntries` or `PH_RENOWN_CACHE_ENTRIES` |
| Tokens with a right signature | 10,000, in less than 2 MB. Only the SHA-256 of a token whose account had access is there. The server checks its end, its audience and the credential for each request | None |
| Answers of the licence gate | 10,000 | `authorization.access.cacheEntries` or `PH_GATE_CACHE_ENTRIES` |
| Traces of running jobs, only with telemetry | 16,384 | None |
| Callers that wait for their turn | 1,024 without a request at the moment | None |
| Permissions and links of documents | One entry for each document that has them. The server needs all of them to answer. [A server in a Durable Object](worker.md#limits) keeps the ones that were used last | None |

**A smaller limit never deletes data.** The server reads or asks again.

**Keep the limit for Renown above the number of accounts that are connected at once**, each counted once per app. The server does not forget an answer that a connection still uses. If all of them are in use, further accounts get status 503 with `TRUST_UNAVAILABLE` until a connection ends. The gate only needs one entry for each account that it checks at the same moment.

**The process has more memory than it uses.** The allocator keeps free blocks for the next requests. `powerhouse_memory_used_bytes` in [the metrics](#scrape-the-metrics) is the memory in use by the Rust code. This is one run of the soak for 60 minutes, with 151,000 operations. The server started again after 3 minutes:

| Minute | In use | Process of the server | Process of 20 clients |
| --- | --- | --- | --- |
| 5 | 19 MB | 60 MB | 91 MB |
| 10 | 20 MB | 63 MB | 93 MB |
| 20 | 22 MB | 67 MB | 98 MB |
| 30 | 22 MB | 79 MB | 102 MB |
| 40 | 22 MB | 74 MB | 101 MB |
| 50 | 24 MB | 80 MB | 107 MB |
| 60 | 24 MB | 73 MB | 103 MB |
| After 5 minutes of rest | 11 MB | 45 MB | 85 MB |

**On Linux with glibc the programs use jemalloc**, also for SQLite and other code in C. It gives free memory back after a second. Earlier versions used mimalloc. That one gives each thread pages of its own, so a few small blocks in use kept most of the pages of about 45 threads, and more of them each hour. A soak of 65 minutes then went from 115 to 191 MB. These runs compare both on the same machine, with the same clients:

| Load | mimalloc: load, then rest | jemalloc: load, then rest |
| --- | --- | --- |
| Soak, 2 minutes | 113 MB, 108 MB | 65 MB, 56 MB |
| 1,200 reads, 300 lists and 60 edits per second, 3 runs of 1 minute | 143–149 MB, 134–140 MB | 82–87 MB, 65–66 MB |
| 10,000 documents and 100 clients, 12 minutes | 343 MB, 193 MB | 144 MB, 83 MB |

The heavy load needed 6.9 processors instead of 7.2, and 99 of 100 edits took at most 35–49 ms instead of 52–63 ms.

An idle server needs 55 MB although its Rust code uses 22 MB. About 10 MB more are in use by SQLite, and the rest is free blocks, the stacks of the threads and the program itself. To change the settings of the allocator, set `MALLOC_CONF`, for example to `dirty_decay_ms:10000`. The defaults are in [memory.rs](../crates/ph-switchboard/src/memory.rs). Other systems use their own allocator, which was not measured.

**After a busy moment the server gives most of its memory back within a minute.** Earlier versions kept two parts of it: the connections to SQLite stayed open for 10 to 20 minutes, and each of their threads kept free blocks of up to 32 KB. A computer with more processors opens more connections, so it kept more. This is the memory after a soak of 15 minutes and one minute of rest, with 12 processors, for a server and for a process with 20 clients and 10 replicas:

| | Server | Clients |
| --- | --- | --- |
| Before | 74 MB, 12 connections | 151 MB, 120 connections |
| Now | 55 MB, 7 connections | 59 MB, 10 connections |

At full speed, the server now takes about 1 % fewer edits and reads per second. The times at the rates of the soak are the same.

**Programs for Linux arm64 work with memory pages of up to 64 KB**, because some systems have them. The allocator then keeps larger parts, and a server needs about 20 MB more. If all your systems have pages of 4 KB, build the server yourself with `JEMALLOC_SYS_WITH_LG_PAGE=12`. Set it to `16` if you build a program with `cargo` for a system with larger pages.

To find a leak, watch the memory in use first. It does not have the memory of SQLite and of other libraries in C, so a process that grows for hours is also a reason to look. The caches had no part in the growth of earlier versions: with a limit of 1 MB for both of them, the process did not have less memory.

**A replica in memory keeps the whole history of its drives**, because a history that is not in a store cannot be read again. An edit needs about 2.5 KB there. For an app that runs for a long time, use [a store on the disk](applications.md#use-an-embedded-or-remote-reactor). The replica then needs memory for the documents in use, and not for the history.

### Give variables to a package

Code of a package starts without the environment of the server. List the variables that a package needs in the `--config` file:

```json
{ "extensionEnvironment": { "@team/billing": ["BILLING_API_KEY"] } }
```

- The setting has only names. The server reads the values from its environment or its [`.env` file](#where-a-server-reads-its-settings) at startup.
- Subgraphs, processors, jobs, plugins and pieces of the package get the variables. Reducers of its models and other packages do not.
- Startup fails if a listed variable is not set or is empty. The error names the package and the variable.
- `PATH`, `NODE_OPTIONS` and `PH_EXTENSION_DATABASE_URL` cannot be listed, because the server sets them.
- The server replaces the values with their names, such as `[BILLING_API_KEY]`, in errors and in the log. Values shorter than 6 characters are not replaced. A package can still send a value anywhere, so only list what it needs.

TypeScript runs packages in the server process, where they can read every variable. When you move such a package, list the variables that it reads.

### Store the tables of packages

Subgraphs, processors and plugins of a package can write their own tables. The server takes the first of these places that applies:

| Place | When |
| --- | --- |
| The PostgreSQL database that `extensionDatabases` names for the package, such as `{"@team/billing": "BILLING_DATABASE_URL"}` | You list the package. Its code gets the URL and uses the database without a schema of its own |
| The PostgreSQL database in the variable that `extensionDatabase` names | You set it. `DATABASE_URL` with a PostgreSQL URL does the same, as in TypeScript |
| The PostgreSQL database of the Reactor | `node.postgresEnv` is set, for example by `PH_REACTOR_DATABASE_URL` |
| `package-databases` in `node.dataDir` | The server stores documents in SQLite. Each package has a PGlite directory |
| Memory | The server runs with `--memory` |

Both settings have names of variables, never a URL. [A server in a Worker](worker.md#tables-of-packages) has only the first two places, and each package has its own schema in both.

- **In PostgreSQL** each package has one schema, such as `package_team_billing_1a2b3c4d`, and more schemas whose names start with it. The role of the server needs the right to create schemas. If the role does not have it, or the database does not answer, only the queries of packages fail, and the log has the reason. Each package opens at most 8 connections, and closes one after 10 seconds without a query. PostgreSQL accepts 100 connections by default. Raise its `max_connections` if more than about 10 packages work at the same time.
- **The connection** uses the URL as the Reactor does. Without `sslmode` it uses TLS if the server has it, and does not check the certificate. `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE` and `PGSSLMODE` complete the URL. Use a pooler such as PgBouncer only in session mode, because the schema is a setting of the connection.
- **Extensions** in the schema `public` are not in the search path. Name the schema, such as `public.uuid_generate_v4()`.
- **A schema is not a security boundary.** It stops packages from using the same table by accident. All packages connect with the same role, so code that names another schema can read it, also the documents of the Reactor. The server does not give the URL to the package, but the package brings the `pg` module that opens the connection. Install only packages that you trust with the database, or give a package its own database and role with `extensionDatabases`.
- **PGlite** needs one more Node process for each package that uses its tables, with about 350 MB of memory, and each directory starts at 27 MB. Only one process can open a directory, so a second server on the same directory waits for 15 seconds and then fails its queries. PGlite does not force each write to the disk. After a power failure the last rows can be missing or the directory can be damaged. Then delete the directory and [replay the processors](#inspect-retry-and-replay-processors) of the package. Use PostgreSQL if this is not acceptable.
- When you uninstall a package, its tables stay. When you change the place, the server does not move them. Replay the processors to fill the new place.
- [A backup](#back-up-the-tables-of-packages) does not have these tables.

### Read the output of packages

The log has what package code writes to its console, line by line:

```text
 WARN package: invoice 7 has no customer package="@team/billing" extension="Billing"
```

- `console.debug`, `console.warn` and `console.error` set the level of a line. `console.log`, `console.info` and `process.stdout` give `INFO`. `process.stderr` and Node itself give `ERROR`.
- `RUST_LOG=info,package=debug` shows the debug lines of packages without those of the server. `package=off` hides all output of packages. `ph-rs` commands show package output from `INFO`.
- `extension` names the export that wrote the line. Node itself writes for all exports in its process, so such a line names all of them.
- An uncaught error ends the process of the package. Except for a piece, the log has its stack and then the reason for the end. The next call starts a new process. Only the process of a host plugin does not start again.
- The error of a call that lost its process has the exit code or the signal. The log and `ph-rs` commands also show the last errors that the process wrote. A client of the server does not get these lines, because they can name files and values.
- A line has at most 8 KiB. Colors and control characters are removed, and values from `extensionEnvironment` are replaced with their names.
- A process can write 500 lines at once and then 100 lines per second. The log reports once that a part is missing. The package never waits for the log.
- Output of workflow pieces is not in the log, because a piece has the credentials of a connection.
- [In a Worker](worker.md#code-of-packages), the log has no output of packages at all.

### Limit the network of a package

A package can reach every host that the server can. Name the hosts that it needs, and the server refuses the others:

```json
{ "extensionNetwork": { "@team/billing": ["api.example.com", "*.example.org"], "@team/notes": [] } }
```

- An entry is the name of a host or an address, without a scheme, a port and a path. `*.example.org` permits each name below `example.org`, but not `example.org`. An empty list permits no host.
- A refused request fails in the package with the code `EGRESS_DENIED`. In a Worker, the error has only a message that begins with `Egress denied`. A redirect to a host that is not in the list fails too.
- The database that the server gives to the package always stays permitted.
- The list counts for all exports of the package except its models, which have no network with QuickJS or WebAssembly. A model that runs in Node has no limit.
- **On a native server this stops mistakes and not an attacker.** The server refuses the connections that code makes with `fetch`, `node:http`, `node:net` and UDP. Code can still get around it, for example with another process or with the lookup of names. Use the firewall of the system against code that you do not trust.
- In an isolate of a [Worker](worker.md), code cannot get around it. In [a companion](worker.md#code-that-needs-node) it can.

### Limit the code of packages

Package code runs in [Node processes of its package](#processes-of-a-package). TypeScript has no limits for this code. Set the limits in `extensionLimits`, or with a variable:

| `extensionLimits` | Variable | Default | Applies to |
| --- | --- | --- | --- |
| `callSeconds` | `PH_EXTENSION_CALL_SECONDS` | 59. With another `server.requestSeconds`, one second less than that, or 90% of it below 10 seconds | One call of a resolver, a route or a plugin hook, and one run of a job. From 1 to 3,600 |
| `processorSeconds` | `PH_EXTENSION_PROCESSOR_SECONDS` | 20 | One operation in a processor. A batch has this time for each of its operations, up to 5 minutes or one longer operation. The processors of other drives go on meanwhile, and a processor that is over its time stops with an error. After a crash of the server, a processor that had work in the last seconds continues when this time and 10 seconds are over. With more than 50 seconds here, that is only so for a processor that was at work at that moment |
| `workerMemoryMb` | `PH_EXTENSION_WORKER_MEMORY_MB` | 256 | The JavaScript heap for each export. A process with three exports can use three times as much. From 128 to 65,536 |
| `maxMessageBytes` | `PH_EXTENSION_MAX_MESSAGE_BYTES` | 16 MiB | One message between the server and the process, such as the answer of a resolver. From 1 MiB to 256 MiB |
| `idleSeconds` | `PH_EXTENSION_IDLE_SECONDS` | 300 | How long a process without work stays. From 0 to 86,400, where 0 keeps each process |

An invalid value stops startup.

- **A call that takes too long** gets an error with the code `TIMEOUT`, and a package route gives status 504. The log names the package. The request itself ends after `server.requestSeconds`, so also raise that setting for a slower resolver.
- After the limit, `ctx.signal` is aborted and the call can use no service of the host. Its open transaction in [the default database](#store-the-tables-of-packages) is rolled back. Other calls of the package continue. If the code does not let go, for example in an endless loop, the server ends the process and starts a new one for the next call. It always ends the process of a late processor, job or piece, so that the old call cannot run beside its next try. The other exports in the process lose their calls then, and [run apart from it](#processes-of-a-package) from then on.
- **A process that needs too much memory** ends. The log names the package and `workerMemoryMb`, and the next call starts a new process.
- The process of a **host plugin** never starts again on its own. Restart the server after it ended. Only [in a Worker](worker.md#host-plugins) it starts for each call.
- One export runs at most 128 calls at a time.
- A process has at least 2 minutes to load its package.
- The server compares all files of a package, with its `node_modules`, with the approved digests before its code runs. A start of the server does this once for each package, and once more for a package with a host plugin. When a process starts again later, the server checks the files again. Requests continue during a check.
- Up to four packages load at the same time. The exports of one package start one after the other, in the order of the package. This does not change which package wins [a conflict](#packages-that-fail-at-startup).

### Run code that needs Node beside a Worker

A native server starts Node itself and needs nothing of this. A server [in a Worker](worker.md#code-that-needs-node) cannot, so it gives such code, [models that need Node](worker.md#models-that-need-node) and the host plugins to the program `ph-extension-host`.

**On Cloudflare**, the program runs in a container. No image is published, so build it from a checkout of this repository with the version of your server. Then make the project with it:

```sh
docker build --platform linux/amd64 -f docker/companion.Dockerfile -t powerhouse-companion .
ph-rs cloud init my-server --companion powerhouse-companion
```

`ph-rs cloud dev` and `ph-rs cloud deploy` then build `companion/Dockerfile` of the project with the Docker of your computer, and `deploy` also sends the image to your account. **Your account pays for the container while it runs.** The plan of `deploy` names it before you agree.

For a project that you have already:

1. In `wrangler.jsonc`, add these parts. The entry in `migrations` must be a new one at the end, with a tag of its own:

   ```jsonc
   "durable_objects": {
     "bindings": [
       { "name": "SWITCHBOARD", "class_name": "Switchboard" },
       { "name": "COMPANION", "class_name": "Companion" }
     ]
   },
   "migrations": [
     { "tag": "v1", "new_sqlite_classes": ["Switchboard"] },
     { "tag": "v2", "new_sqlite_classes": ["Companion"] }
   ],
   "containers": [{
     "class_name": "Companion",
     "image": "./companion/Dockerfile",
     "instance_type": "basic",
     "max_instances": 1
   }]
   ```

2. Add `"extensions": { "companion": true }` to `PH_CONFIG`.
3. Export the class in `src/worker.js`: `export { Companion, default, Gateway, Switchboard, Tables } from "@powerhousedao/ph-worker";`
4. Write `companion/Dockerfile` with the line `FROM powerhouse-companion`.

For a new version of the server, also build the image again. `ph-rs cloud deploy` stops if a part is missing, and names it.

A model needs nothing more than another part of a package. `ph-rs install` and `ph-rs package bundle` try QuickJS first, and [write a file for Node](packages.md#the-archive-of-a-package) if the models cannot run there:

```sh
ph-rs install @team/boards --url https://docs.example.org --server-token-env SERVER_TOKEN
```

**While the program is away, the edits of documents with these models wait in the database**, and the log says so. Nothing is lost, and nobody has to send them again. If you want to remove the companion, first install a version of the package that runs in QuickJS. Otherwise its documents are read-only after the next start.

**On your own computer**, the program needs Node 24 in its `PATH`, and one server:

```sh
cargo build --release --locked -p ph-extensions --bin ph-extension-host
export PH_COMPANION_TOKEN=$(openssl rand -hex 32)
PH_EXTENSION_HOST_TOKEN=$PH_COMPANION_TOKEN target/release/ph-extension-host &
node crates/ph-worker/js/local.mjs --config settings.json --companion 127.0.0.1:8788
```

`settings.json` needs `"extensions": { "companion": true }`. The program has no arguments and no settings file, only these variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `PH_EXTENSION_HOST_TOKEN` | Required | At least 32 characters. **Make a new one for each start.** The server has the same one as `PH_COMPANION_TOKEN` |
| `PH_EXTENSION_HOST_LISTEN` | `127.0.0.1:8788` | The address for the server. With port 0 the system chooses one, and the first line of the output has it |
| `PH_EXTENSION_HOST_NODE` | `node` | The program of Node |

- **Never open its port to the internet.** Who has the token can run any code on this computer. The connection is not encrypted, so it must stay on one computer or inside of one platform.
- The server does not send the token. It proves with each connection that it has it, and a proof works once. The code of a package cannot read the token on Linux.
- One server has one connection. A new one ends the earlier one with its processes and the programs that they started, so nothing of a server that crashed works on. Only a program that a package starts as `detached` can stay, and on Windows each one.
- The program keeps the files of packages in a temporary folder until it ends. It needs no volume and no backup.
- End it with `SIGTERM` or Ctrl+C. The open calls fail, and the next one finds the new start. Before that, the host plugins get `onShutdown`, for at most seven seconds.

### Processes of a package

The subgraphs, processors and jobs of a package share one Node process, so it loads their common modules once. As in TypeScript, they also share the variables of these modules. Different packages never share a process.

These parts do not share it:

- **Models.** The code of a subgraph waits for the answer of a model without giving up its thread, so a model in the same process could never answer. A reducer also must not see the variables of `extensionEnvironment`.
- **Host plugins**, because their process never starts again on its own.
- **Workflow pieces**, which have [one process for each call](#settle-a-step-whose-outcome-is-unknown).
- **The PGlite tables** of the package, because only one process can open their directory.

**When the process ends because of an error, all calls in it get an error.** The server makes none of them again, except that a processor gets its operations again and a job runs again, as after any error. The next call starts the process. An export that ended the process has a process of its own from then on, until the server starts again, so it cannot stop the others a second time. If nobody can see which export it was, as after an endless loop or too much memory, each export gets its own. A process that the system or a person killed starts again with all its exports. On Windows the server cannot tell this from an error.

**A process that nobody used for `idleSeconds` ends.** First the server calls `onDisconnect`, and a new process waits for its end. The next call starts the process and calls `onSetup` again. What the package kept in its variables is lost, so keep it in [a table](packages.md#store-tables), or set `idleSeconds` to 0. The process stays while one of these is true:

- It has a processor or a job, a call that still runs, or an open subscription.
- It watches [a source of analytics](packages.md#watch-an-analytics-source).
- Its code waits for something: a timer, a file, a connection or a worker thread. In Node, `unref()` says that it need not wait for a timer.
- It has the package option `database: "memory"`.

A subgraph that fails at the start can leave a timer or a connection behind. As in TypeScript, these go on beside the other exports of the package, and the process then does not end.

The processes of models and of pieces end after the same time. The process of the PGlite tables ends a few seconds after the last process that used it. With `node.memory` it stays, because the tables would be lost.

The memory of a process depends on what the package imports. These numbers are from macOS with Node 24:

| Process | Memory |
| --- | --- |
| Node alone | 42 MB |
| A model | 98 MB |
| A subgraph that imports `@powerhousedao/reactor-api` | 184 MB, also together with a processor |
| A package with three exports: a model, a subgraph and a processor | 282 MB in two processes. With one process for each export it was 636 MB |
| Ten such packages | 2,823 MB in 20 processes. With one process for each export it was 5,473 MB |

After the idle time, the first call of a subgraph took 0.6 to 1.1 seconds and the first call of a model 0.1 seconds. The [measurement](../crates/ph-switchboard/examples/package_processes.rs) runs with `cargo run --release -p ph-switchboard --example package_processes -- memory 10`.

### Packages that fail at startup

A server starts without a package subgraph that fails to load, to set up or to compose with the schemas of the others. Everything else runs, also the other parts of the same package. The log and `omittedSubgraphs` in `/operations` name the package, the export and the reason. `/ready` still answers 200 and names the package and the export. It does not have the reason, because it needs no login. Restart the server after you fixed the cause.

A model, a processor, a job or a plugin that cannot start still stops the server with an error that names it, because results would change without it. A processor that fails later, while it reads the log, [shows this in `/ready`](#what-a-start-does).

**When two packages conflict, the one whose name comes first in the alphabet is served.** The order of `node.packages` does not matter, but a package comes after those whose models it requires. The later subgraph is left out as a whole, on `/graphql` and on its own endpoint, and the reason names both packages. The schemas of the server, of models and of plugins come before all packages. Packages that an operator installed at run time come last. These are conflicts:

- Both packages define a type with the same name in different ways. The order of fields and the descriptions do not count. With the same definition, both load, and each package resolves the values that it returned.
- Both define the same field of `Query`, `Mutation`, `Subscription` or an extended type.
- Both subgraphs have the same name.

Set `strictExtensions` or `PH_STRICT_EXTENSIONS=true` to stop the start for every failure. Use it with `--check` before a deployment. The installation of a package on a running server always fails as a whole.

### Addresses, browsers and proxies

These settings decide who can reach a server and which address it gives to clients. They apply to GraphQL, WebSockets, event streams, MCP, attachments and package routes.

| Setting | Variable | Effect |
| --- | --- | --- |
| `server.origins` | `PH_SWITCHBOARD_ORIGINS` | Web pages of another origin that can use the server, such as `http://localhost:3000`. Separate several origins with commas in the variable. `*` allows every page |
| `server.allowedHosts` | `PH_SWITCHBOARD_ALLOWED_HOSTS` | More host names that requests can use, such as `docs.example.org`. A port has no effect. `*` allows every name |
| `server.publicUrl` | `PH_SWITCHBOARD_PUBLIC_URL`, `PUBLIC_URL` | The one address that clients use. It wins over every request header |
| `server.trustForwardedHeaders` | None | Reads `X-Forwarded-Proto`, `X-Forwarded-Host`, `X-Forwarded-Prefix` and `X-Forwarded-For`. Only set it behind a proxy that overwrites these headers |
| `server.clientAddressHeader` | None | The header in which that proxy writes the address of the client, such as `Fly-Client-IP`. Without it, this is the last address in `X-Forwarded-For`. On Fly.io, the last one is the address of your app |

**Pages of another origin are refused by default.** TypeScript allows all of them. When Connect or another web app runs on its own origin, list that origin. A server without `origins` logs one line about this at startup. Pages that the server itself serves, such as a mounted Connect site and GraphiQL, need no setting. The server never allows cookies from another origin, so `*` gives a page no more rights than any other caller. Do not use `*` on an `OPEN` server on your own computer: every web page that you visit could then read and change its documents.

**A server checks the host name of a request** if it listens on a loopback address or has the `OPEN` policy. Without this check, a hostile web page could point its own name at the server and use it from your browser. These names always work:

- IP addresses, `localhost`, and names that end in `.localhost`.
- Names without a dot, such as the container name `switchboard`.
- The hosts of `publicUrl`, `origins`, `allowedHosts` and `mcp.allowedHosts`. A name must be complete. Patterns such as `*.example.org` stop startup.

Any other name gets status 403 with the code `HOST_NOT_ALLOWED`. The first refusal is logged. `/health` and `/ready` accept every name, because load balancers and container platforms choose the name themselves.

A server with sign-in that listens on a network address, including `0.0.0.0`, accepts every name, because such a page has no token and can only do what the server allows without one. Set `allowedHosts` to make it check too. Do so on a private network if callers without a token can read documents, for example with `DEFAULT_PROTECTION=false`. Otherwise a web page could reach them through the browser of someone on that network. An `OPEN` server on `0.0.0.0` does check, so list the names that its clients use, such as `switchboard.default.svc.cluster.local` or `host.docker.internal`.

**Behind a proxy**, set `publicUrl` if the server has one public address. If it has several, set `trustForwardedHeaders`, and list the names in `allowedHosts` when the proxy passes the original `Host` header on. Once `allowedHosts` has names, `X-Forwarded-Host` must match them too. Without the list, the proxy must refuse the names that it does not serve. Drive links, attachment links and the `request.url` of package routes then use the address that the client used. Providers store the addresses of webhooks and OAuth callbacks, so those only come from `publicUrl`.

A request with a `Drive-Id` header gets status 421 when the server does not hold that drive, also when the caller could not read it. Someone who knows a drive ID can therefore learn whether a server holds that drive, as in TypeScript.

### Scrape the metrics

`/metrics` has the values of the server in the text format of Prometheus. An administrator can read it, and so can everybody on a loopback `OPEN` server. A scraper has no wallet, so it uses a token of its own:

| Setting | Variable | Effect |
| --- | --- | --- |
| `server.metricsTokenEnv` | `PH_METRICS_TOKEN` | A token of at least 32 characters that opens `/metrics` and nothing else. The setting names another variable |
| `server.metricsAddress` | `PH_METRICS_ADDRESS` | Another listener, such as `0.0.0.0:9464`, that serves only `/metrics`, without `server.prefix`. An address that is not loopback needs the token |

Create a token with `openssl rand -hex 32`, and give it to the server and to Prometheus:

```yaml
scrape_configs:
  - job_name: switchboard
    authorization:
      credentials_file: /etc/prometheus/switchboard-token
    static_configs:
      - targets: ["switchboard:9464"]
```

A [Worker](worker.md#logs-metrics-traces-and-error-reports) has no other address, and more values than the ones below.

`/metrics` on the main address accepts the same token. A request without it is still refused there. Use the separate address to keep the metrics off the public network. It checks host names [like the main address](#addresses-browsers-and-proxies).

| Name | Value |
| --- | --- |
| `powerhouse_queue_depth`, `powerhouse_queue_executing` | Jobs that wait and jobs that run |
| `powerhouse_jobs_completed_total`, `powerhouse_jobs_failed_total` | Jobs since the start. An application that embeds the server counts them, and workflow runs, with its own observer |
| `powerhouse_executors`, `powerhouse_executors_active` | Size and use of the execution pool |
| `powerhouse_db_pool_size`, `powerhouse_db_pool_idle`, `powerhouse_db_pool_waiting` | Database connections, and requests that wait for one |
| `powerhouse_log_head`, `powerhouse_processor_lag` | Last stored operation, and how far the slowest processor is behind it. With more than 256 records of processors, one for each drive and processor, the lag can be a minute old. `/operations` always reads it |
| `powerhouse_sync_holds` | Operations that a channel holds back |
| `powerhouse_sync_older_copies` | Channels on which one side has [an older copy of its data](#a-server-with-an-older-copy-of-its-data) |
| `powerhouse_workflow_runs_total` | Runs that ended or paused, with the labels `status` and `trigger` |
| `powerhouse_workflow_runs_in_flight`, `powerhouse_workflow_runs_waiting`, `powerhouse_workflow_runs_suspended` | Runs that work, that wait for a free place, and that wait for an answer or a time. Only with workflows |
| `powerhouse_memory_used_bytes` | Memory in use by the Rust code, without SQLite. The process has more, because [the allocator keeps free blocks](#what-holds-memory). An application that embeds the server gets it when it declares `ph_switchboard::Memory` as its global allocator |
| `powerhouse_http_requests_total`, `powerhouse_http_server_errors_total` | Requests, and answers with status 500 or more |

Status 503 means that the server could not read its values. The log has the reason.

### Metrics, traces and error reports

A server sends nothing to another service by default. These settings start an export:

| Variable | Effect |
| --- | --- |
| `PH_OTEL_ENDPOINT`, `OTEL_EXPORTER_OTLP_ENDPOINT` | Sends metrics and traces to this OTLP/HTTP collector. The server adds `/v1/metrics` and `/v1/traces`. The first name wins |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `TEMPO_ENDPOINT` | Sends traces to this full URL, such as `http://tempo:4318/v1/traces`. The first name wins. Without a collector for metrics, only traces are sent |
| `OTEL_SERVICE_NAME` | Name of the server in all exported data, `switchboard` by default as in TypeScript. If your dashboards or alerts look for another name, such as `powerhouse-rs`, set it here |
| `OTEL_RESOURCE_ATTRIBUTES` | More attributes, as `key=value,key=value` with percent-encoded values |
| `TENANT_ID`, `NODE_ENV` | Set `tenant.id` and `deployment.environment`. `OTEL_RESOURCE_ATTRIBUTES` wins. TypeScript exports `default` and `development` when they are not set, and Rust exports nothing |
| `OTEL_METRIC_EXPORT_INTERVAL` | Milliseconds between two exports of metrics, 5000 by default as in TypeScript |
| `OTEL_SDK_DISABLED=true` | Stops the export of metrics and traces |
| `SENTRY_DSN` | Reports failures to Sentry or a service with its protocol |
| `SENTRY_ENV`, `SENTRY_RELEASE` | Environment and release in each report. The release is `powerhouse-rs@<version>` by default |

The `telemetry` and `errorReports` sections of the `--config` file have the same settings. `telemetry.sampleRatio` sends only a part of the traces.

A request can have a `traceparent` header. Its span then belongs to the trace of the caller, but `telemetry.sampleRatio` decides whether the server sends it, whatever the header asks for. If all requests come through a proxy of yours that sets the header, `telemetry.trustCallers` lets the header decide.

A [Worker](worker.md#logs-metrics-traces-and-error-reports) reads the same variables from its bindings.

**Workflows** have seven metrics with the names, units and labels of TypeScript: `workflow.runs`, `workflow.run.duration`, `workflow.step.duration`, `workflow.phase.duration`, `workflow.runs.in_flight`, `workflow.runs.waiting` and `workflow.runs.suspended`. A run that waits for an approval counts once with the status `WAITING`, and again when it ends. A firing that starts no run counts with the status `REFUSED`: the caller may not start the workflow, the workflow is not published or not enabled, an input of its manual trigger does not fit, or its publisher lost the access to a connection. If a trigger tries again, each attempt counts. A run that `SINGLETON`, a full queue or `PARK` refuses is in the history and counts as `CANCELLED`. TypeScript also uses `REFUSED` for a run that somebody cancels between its wait and its next step. Rust counts it as `CANCELLED`. The phases of Rust are `load`, `journal.start`, `journal.step`, `journal.finish` and `worker.run`.

**An error report says where something failed, not why.** It has the kind of the failure, the environment, the release, and the names of the package, subgraph, type and field. It never has the text of the error, a header, a user, a document or the name of the machine, because the text can contain a token or a part of a document. The log has the text and the ID of the report. The server reports:

- a resolver that fails in a way that this server did not foresee: package code threw an error, or a library or the database failed. An answer that the server chose, such as `FORBIDDEN` or `No search criteria provided`, is not reported, also when its code is `INTERNAL_SERVER_ERROR` as in TypeScript.
- a package route that fails.
- a process of a package that ends, or that the server ends because it does not answer. The requests that waited for it are not reported again.
- a panic of the server, with its place in the source, and a start that fails after the settings were read.

A job that fails is not reported. `powerhouse_jobs_failed_total` counts it.

The server sends at most 60 reports in a minute, and at most 10 with the same names. It only logs the rest. `SENTRY_DSN` turns on errors alone, without traces or performance data.

**The server has no profiler.** `PYROSCOPE_*` has no effect, and startup says so. Attach an external profiler to the process, such as `perf`, Grafana Alloy with eBPF, or `samply`.

### Models that change or disappear

One channel, document or model with a problem does not stop the server. It makes only that part unavailable.

* **A stored document has no installed model.** The document is read only. Queries and outgoing sync still serve it. Every write fails with `ModelUnavailable`, including a rename, a deletion and a change of the document's own access rules. Attachments of the document are not transferred. To erase the document, install the model first, because an erasure needs a deletion. `ph-rs doctor` and a restore replay every document, so they fail until the model is installed. The log and `/ready` name the model, and `/ready` still answers 200 because all other documents work. With many documents, this takes [a moment after the start](#what-a-start-does).
* **A peer sends an operation for such a document.** The operations of that document wait on the server, and the channel reports a dead letter with the type `MODEL_UNAVAILABLE`. A document that tightened access settings refuse has the type `FORBIDDEN`. The other documents of the page and all other channels continue. [Repair one document](#repair-one-document-of-a-channel) tells how to continue.
* **The model is installed again.** Restart the server. It first applies the writes that it had accepted and not yet run, in their original order, and then the waiting operations of each channel. Until that restart the documents with such writes stay read only, also after a live package install. `/ready` counts these writes. With several servers, the writes wait in the queue instead. They need no restart, and `/ready` counts only those that you set aside. [`missingModel`](#a-write-waits-for-a-model-that-no-server-has) shows them.
* **Several servers share the store, and one of them lacks the model.** An accepted write then stays in the queue, and a server with the model runs it, after about 15 seconds if the server that accepted it is gone. A server with the [role](#separate-the-requests-from-the-background-work) `requests` does not look for such writes, so give the model to one with another role. [A write that no server can run](#a-write-waits-for-a-model-that-no-server-has) stops the later writes of its documents.
* **A definition changed without a new version.** The server starts. It logs a warning if the edit can change the result of stored operations. [Model an edit](applications.md#model-an-edit) lists the edits that need a new version.

Set `node.strictModels` to true to refuse a start with a missing model or with such an edit. Removing a package from a running server is refused while stored documents use its models. Only [a server in a Worker](worker.md#install-a-package) permits it, because it has no start without the package.

### Find out why a peer does not sync

A background task that fails starts again after a delay of up to 26 seconds. This covers each peer in `peers`, the privacy workflow and the removal of old attachments. The reason is in three places:

- **The log** has a line `restarting worker` with the name of the task, which is the ID of the peer, and `error`.
- **`/operations`** has at most 100 channels, those with the most rejected and held operations first, then those with a `notice`, and the numbers of all channels in `channelTotals`. It also has `lastFailure` and `lastFailureAt` for each task under `workers`. The admin console shows them too. They stay after the task recovers.
- **The inspector** has the state of each connection. It needs [an account in `authorization.admins`](#who-can-use-the-inspector).

```graphql
query { inspection { remotes { remoteName connection { stalenessMs snapshot } } } }
```

| `snapshot.state` | Meaning |
| --- | --- |
| `connecting` | No exchange has ended since this server started |
| `connected` | The last exchange succeeded |
| `error` | The last exchange failed. `failureCount` counts the failures since the last success, `lastFailureUtcMs` has the time and `lastError` the reason. `requiresAuth` is true when the peer refused the user of this server. With `failureCount` 0, the exchanges succeed, but one side has [an older copy of its data](#a-server-with-an-older-copy-of-its-data) |
| `disconnected` | The channel is stored, but the server has no such peer in its settings now |

These states are for channels that this server opened. A channel that a client opened here is `connected` after its first request, or `error` after this server went back to an older copy. The counts start again with the process.

The server replaces passwords, tokens, the query of a URL and the values that a parser or a reducer refused with `…`. It recognizes them by their usual forms. A package that puts a secret into the text of its own error can still expose it. A reason has at most about 500 characters.

#### Failed file transfers

A large file on a slow line can take any time, also in `ph-rs sync`: its `--timeout` is only for the operations, and counts from their last progress. A file that stands still for a minute counts as failed, and the command goes on with the next one. No speed is too low, so a server that sends only a few bytes at a time keeps the command running, and no other process can write to its data directory meanwhile. Give a scheduled command a time limit of its own. Ctrl+C stops the command, and the next one begins with the unfinished file again.

A failed upload or download of an attached file does not stop the operations of the document. The operator console of the server lists these files under **Channels**. `/operations` has the first 100 in `transfers` and their number in `failedTransfers`. An administrator can also ask over GraphQL:

```graphql
query { inspection { failedTransfers { results { remoteName documentId hash fileName direction reason failedAtUtcMs nextAttemptUtcMs } } } }
```

- **The server tries again by itself**, at the time in `nextAttemptUtcMs`. The wait doubles with each failure, up to about 4 minutes. There is no request to start an attempt earlier.
- **The row goes away** when the file arrives, or when the document does not use it any more. After a restart, the list is empty until the first exchange with the peer.
- **A file that the peer does not have yet is not a failure at first.** It gets a row after 5 attempts, because the author can still be uploading it.
- **The file has its hash, and its name if this server knows it.** The name of a file arrives with its content, so a failed download has only the hash. The answer never has the content, an address or a token.

TypeScript has no such list.

### Who can use the inspector

| Part of `inspection` | Who |
| --- | --- |
| `info`, `documentModels`, `loadsModelsOnDemand`, `drives` | Everybody. `drives` has only the ones that the caller can read |
| `validateDocument`, `driveIntegrity` | Everybody who can read the document, at most `server.inspectionCallsPerMinute` times in a minute. The answer leaves out the problems of scopes that the caller cannot read. A Worker does one check at a time, and has [a limit for the size](worker.md#memory) |
| The rest, such as `queueState` and `remotes` | Accounts in `authorization.admins`, also on an `OPEN` server. They have no limit |

A mutation of `inspection-admin` always needs an administrator and a policy other than `OPEN`.

### View a server in Reactor Monitor

The Reactor Monitor of TypeScript can view a remote Rust server through this inspector. Only this use is in scope. The parts of the monitor that start and configure servers do not work with Rust: the host builder, the routing panel and managed servers.

The answers have the fields of TypeScript, with these differences:

- `drives` lists documents of the types `powerhouse/reactor-drive` and `powerhouse/document-drive`. TypeScript lists only the second type.
- `unreadableNodeCount` counts the damaged nodes in the state of a `powerhouse/document-drive`. It is always 0 for a `powerhouse/reactor-drive`, which has no such list.
- An unknown name in `remote` returns the code `NOT_FOUND`. TypeScript returns `INTERNAL_SERVER_ERROR`.

### Report what the server holds about a person

`disclose` returns the documents, channels and permissions that name one address or key. It needs an administrator and the `privacy` settings.

```graphql
query { disclose(identifier: "0x…") { documents { documentId role } boundSyncRemotes { name channelType } peerManifests { remoteName heardAtUtcMs } permissions { table column documentId detail } notCovered } }
```

- `channelType` is `polling` for a channel that a peer opened here, `gql` for one that this server opened, and `local` for one between two tabs or processes.
- `permissions` uses the table and column names of TypeScript. A person who granted a permission is found under `grantedBy`. A row never names the other person of a grant.
- `notCovered` lists the places that the report does not search. Check them yourself before you answer a request of that person.

### Erase documents

`requestErasure` at `/graphql/privacy` removes deleted documents with their history, and needs an administrator and the `privacy` settings. Delete a document first, or the answer is an error. Only a [group that cannot be replayed](#open-a-group-again) needs no deletion. `erasurePlan` shows what a request would remove, for a drive also the documents that only this drive has.

```graphql
mutation { requestErasure(ids: ["<id>"]) { requestId status } }
```

- **Nobody can read the document or its history after the first step of the purge.** The server then deletes the operations in transactions of 500, so that a long history does not hold up other work. If the server ends in the middle, it goes on with the operations that are left.
- **A purge also removes the permission record on every server that follows it and trusts its key for erasures.**
- **The apps of people follow the erasures of the servers that they connect to**, without a list of keys: [Connect](connect.md#when-a-server-erases-a-document), the desktop app and `ph-rs sync`. They take an erasure only for a document that this server shares with them. They list at most 100 dead letters with the ones for refused erasures, and only count each further refusal of an erasure. `ph-rs channels` shows this number as `progress.unlistedRefusals`. `ph-rs sync` also deletes the files of the document from the data directory. It leaves the files in a bucket, because other servers can use them. With `--switchboard-config` it works for a server, so it follows only `authorization.purgeAuthorities` and keeps the files.
- **Nobody can download the files of the document any more**, if no other document uses them. A Worker deletes their bytes at once. A native server keeps the bytes until [`attachments.unusedDays`](#remove-unused-attachments) removes them, so set this option if an erasure must include the files.
- **A peer that refused an erasure keeps the document.** The inspector shows `MARKER_REFUSED` for it on both sides. This dead letter stays also if the user loses the access to the document, so this user can see its ID and that the server still has it. If the server did not trust the key, add it to `authorization.purgeAuthorities` there and restart. **The new key also counts for the erasures of the past:** the clients offer all refused ones that it signed again at the next exchange, and the server erases these documents. So look at the `MARKER_REFUSED` letters before you add a key. If the server refused the request itself, for example because the user has no access to the document, only the client has the letter. After the user has access again, the reset of the channel at the client offers the erasure again. If several servers share the store, or for a client without that offer, request the erasure again at the server that refused it.
- **Backups are your task.** The server cannot remove a document from a backup of the database, a snapshot of the disk or a recovery of the platform. For a [Worker](worker.md#analytics-privacy-and-the-ai-gateway), the platform can take the database back to any moment of the last 30 days. The field `recoverableUntil` has the time after which no such copy is left. It is `null` until all documents of the request are purged, and always on a native server.

#### Which peers still have the data

The store keeps a record of each request under `privacy.audit`. An application reads it with `Privacy::audit`. A peer has the `id` and the name (`remote`) of its channel there. The first three entries also have the time of its last exchange, `lastExchangeAt`, and the [`state` of its connection](#find-out-why-a-peer-does-not-sync). A peer that has not come back for a long time can still be `connected`, so look at the time. The state `held` means that the peer cannot take the change.

| Entry | When it is written |
| --- | --- |
| `waiting` | The list of the peers that did not confirm is new or changed. `stage` is `delete` before the purge and `marker` after it |
| `deadline-passed` | The purge began at the end of the time limit, without these peers |
| `marker-undelivered` with `"kind": "outcome"` | The wait for the peers ended. `pending` has the ones that never confirmed the erasure, and `refused` the ones that refused it. Ask their owners to delete their copy |
| `marker-undelivered` with `"kind": "refusal"` | One peer refused the erasure. It has one such entry |
| `marker-converged` | No channel waits any more. This does not count a peer without a channel here, and one that may not read the document any more. For a second request for the same drive, look at the record of the first |
| `remotes-removed` | The channels of an erased drive are gone. The entry has the names of their peers, and none for another document |

The addresses and keys of users in these names are replaced by a keyed hash, and credentials are removed.

### An erasure that does not finish

Each document of an erasure request moves on its own. When a step fails, the reason is in `lastError` of that document and in the log, and the other documents and requests continue.

```graphql
query { erasureRequest(requestId: "<id>") { status items { documentId status lastError updatedAt } } }
```

- **The server tries again by itself.** The first delay is two times `privacy.intervalMs`, so 2 minutes by default. It doubles with each failure, up to 6 hours. It is counted from the end of the attempt.
- **A document is `purging` with an error** after a timeout or an unknown error. When a purge needs more than `privacy.purgeTimeoutMs`, the next attempt goes on where this one stopped, unless the server restarted before its first commit. A purge looks once at the receipts of all jobs of the last seven days, in pages. For 3 million receipts in SQLite, that took 27 seconds. The rest of its time depends on the document and its relationships, not on how many other documents the server has.
- **A document is `failed`** when its purge is not possible now. Its request is `failed` too. Remove the cause, and the next attempt succeeds and opens the request again. To erase a document with `PurgeTooLargeError`, raise `privacy.maxPurgeOperations`, or send a new request with `allowLarge`. The earlier request then finishes too.
- **A drive waits for the documents in it, and a group for the documents that use it.** This includes a document that failed. Peers learn through the channels of the drive that its documents are gone, and an erased drive has no channels.

Requests that failed before this version are also tried again after the upgrade. To keep such a document, do not delete it, because a request takes only deleted documents and groups that cannot be replayed.

One host at a time does this work. It renews its lease during a long purge, and the others wait.

### Repair one document of a channel

A peer that cannot apply the operations of a document stores them and reports a dead letter. Later operations of the same document wait behind them, in order. Every other document stays in sync. The server tries a waiting document again when it restarts, but not one whose model is still missing. Connect and the desktop app do the same after their window is ready, and once more when a person installs a package. So a document appears by itself when its model arrives. After a failure that can go away, such as a disk that does not answer or a write that took too long, these apps try again by themselves, with pauses of up to about four minutes. If it waits for an operation that had not arrived, or for a [closed group](#open-a-group-again), it is also tried again with each new operation. If it waits for [an answer about a signer](#an-outage-of-the-sign-in-service), the server asks again by itself. A new document that failed with `StoreFullError` waits until the [database has room](worker.md#a-database-that-is-nearly-full).

Two failures have their own rule:

- **The type is `INVALID_TIMESTAMP`.** A client received an operation whose time it cannot read. The document waits on this client, until someone repairs it. A server refuses such a push instead, and the sender gets the error.
- **The type is `UNSUPPORTED_PROTOCOL`.** The peer cannot run the protocol of the document. The sender then holds the document, and shows it as held and not as failed. It sends the document again after the peer announced a new version.

An operation whose signature does not verify is dropped, and the other operations of the page are applied. Its dead letter has the type `SIGNATURE_INVALID` and names the document, the scope and the operation. Only the peer that received the operation has this report. The report stays until the valid operation arrives or someone clears it. When the message has the code `SIGNER_UNAUTHORIZED`, the operations were not dropped. The signature is valid, but the server does not trust the signer, so the document waits as described above.

`ph-rs channels` lists the dead letters of a stopped server. On a running server an administrator can list and repair them over GraphQL. Set `server.inspectionAdmin` to `true` first, which requires administrators and a restricted policy.

```graphql
query { inspection { remotes { remoteName mailboxDepths { deadLetter } } } }
query { inspection { deadLetters(remoteName: "office") { results { id documentId errorType errorMessage } } } }
mutation { syncRequeueDeadLetter(remoteName: "office", id: "<id>") }
```

| Mutation | Effect |
| --- | --- |
| `syncRequeueDeadLetter` | Applies the waiting operations in their original order, then the later ones. Fails with the reason when the document still cannot be applied, and keeps all of them. |
| `syncClearDeadLetter` | **Drops** the operations that the dead letter counts and continues with the later ones of the document. This server never gets the dropped operations from this channel. If they create the document, its later operations cannot be applied either, and a dead letter returns with the next edit. |
| `syncResetChannel` | Tries every waiting document again and sends all documents to the peer again. The peer skips what it has. A channel lists at most 100 dead letters, and 100 more for [signers that nobody can check](#an-outage-of-the-sign-in-service). More documents can wait, and a reset lists the next ones. It also offers the erasures again that the peer refused. On a server, it also ends the notice about [an older copy](#a-server-with-an-older-copy-of-its-data). |
| `syncAcceptOlderCopy` | Ends the notices about [an older copy](#a-server-with-an-older-copy-of-its-data) for all clients of a drive or of the server. Sends nothing again. |

**When 10,000 documents of one client channel wait on the server, the channel has no room for more.** It then applies no operations until there is room:

- **Nothing is lost.** The server keeps the operations that it has stored, and answers the next push with status 503 and `SERVER_BUSY`. A Rust and a TypeScript client keep their operations after that and send them again. Each still gets the edits of others.
- **The other channels continue.** The log of the server has an error with the name of the channel.
- **To make room, remove the cause**, for example a missing model, and call `syncResetChannel` or restart the server. The channel continues with the next push or poll. The end of any waiting document makes room. If another channel brings what was missing, the server finds that out at its next attempt: after a minute at first, and at least once an hour.
- **A channel without room takes nothing, also not what its own waiting documents miss.** Another client can bring it. Otherwise, make room with `syncClearDeadLetter` for documents whose operations this server can lose.
- One group of at most 512 operations can go over the limit, so somewhat more documents can wait.
- A Rust client can meanwhile report another document as `UNCONFIRMED`, because the server confirms nothing. This report goes away by itself when the channel continues.
- The channels that this server opens at other servers do not have this limit.

When the peer refuses a document from this server, only that document stops. Its dead letter is on the sending side. The sender tries the document again by itself, soon at first and later every 10 minutes, so it continues after access is granted. A retry or a clear there sends it at once. A client also lists what a server reported about its own waiting documents. Repair those on that server. Then the client continues by itself, and its dead letter goes away.

#### A TypeScript server that stopped a document

A TypeScript server stops a document for all clients after one failure, until a person repairs it there. It tells only the client that sent the failed operation. For every other client it receives the operations and does not confirm them.

- **The other documents continue.** A client waits at most 8 seconds for a confirmation and then goes on without this document.
- **The document gets a dead letter of the type `UNCONFIRMED`** on the client. The edits stay on the client, and new edits of the document wait behind them.
- **Repair the document on the TypeScript server.** Every client then continues by itself with its next exchange, and the dead letter goes away.
- **The client does not send the operations again while the server runs**, because the server still holds them in memory. When the server restarts, it loses them, and the client sends them once more.
- **A retry or a clear of `UNCONFIRMED` drops nothing.** The client only waits for the server again.

If a failure stays, the dead letter stays too, until somebody repairs it.

### Disconnect a remote drive

An administrator ends a connection of [`addRemoteDrive`](#mcp-tools) over GraphQL. This needs `server.inspectionAdmin`, administrators and a policy other than `OPEN`, like the repair of a channel. The TypeScript server has no such request.

```graphql
mutation { syncDisconnectRemoteDrive(driveId: "<drive ID>") }
```

- The exchange stops in both directions, also after a restart. The drive and its documents stay on both servers.
- An edit that this server has not sent yet is not sent. Look at the [state of the remote](#find-out-why-a-peer-does-not-sync) first.
- To connect the drive again, call `addRemoteDrive` with the same link. Both servers then exchange what changed in the meantime. A link to another server gets `CONFLICT`, because this server already has the drive.
- After you delete the drive on this server, the link gets `CONFLICT` too. The connection would send the deletion to the other server.
- A drive in `peers` or in `node.drives` follows the settings, and the request fails with `BAD_USER_INPUT`. Remove it there and start the server again. A drive without a connection gives `NOT_FOUND`.

### Move a server to a Worker or back

`ph-rs cloud move` brings the store of a server to a new server: from a computer into a [Cloudflare Worker](worker.md), or back. The documents keep their history, signatures and permissions. Workflow runs that wait go on in the new server, and peers go on where they were. For each server that the old one follows, the first exchange of the new one compares the whole history once. **The two servers never both accept edits.** To move between two computers, use [`ph-rs backup` and `ph-rs restore`](#backup-and-recovery-drill).

**Before you start:**

1. Make the new server with the same models and settings. For a Worker, [deploy it](worker.md#deploy-it) or [run it yourself](worker.md#run-it-on-a-private-server) with a `PH_SWITCHBOARD_NAME` that has no data yet. Leave `node.drives` out until the end, because a server that made a drive is not empty.
2. Give it the two keys of the old server, `PH_RENOWN_PRIVATE_KEY` and `PH_WORKFLOWS_SECRETS_MASTER_KEY`. The command never moves a key. It only checks that both servers have the same ones.
3. Get a token of an account that administers both servers.

```sh
export TOKEN=$(ph-rs access-token --expiry 8h)
ph-rs cloud move --from https://old.example.org --to https://new.example.workers.dev \
  --from-token-env TOKEN --to-token-env TOKEN --address https://docs.example.org --check
```

`--check` only compares the servers. It names what stops the move, what is different, and what does not move. Correct that, and run the command again without `--check`.

- `--from` and `--to` are addresses. One of the two can be the data folder of a native server that does not run. Name its settings with `--switchboard-config`, if it has a file.
- `--address` is the address that people will use for the new server. The old server names it in its refusals. The default is `--to`.
- `--work` is the folder for the archive and the steps of the move, `powerhouse-move` by default. **Keep it private.** It has the [whole store](worker.md#back-up-and-move-a-store).
- `--yes` answers every question. If the new server has another key or other settings, it also needs `--accept-differences`.

**What the command does:**

| Step | The old server | The new server |
| --- | --- | --- |
| Compare the versions, models, settings, keys and the free space | Works | Works |
| Reserve the new server | Works | Waits for the archive, and does nothing else from now on |
| Show where to copy the files of the [attachments](worker.md#the-attachments-of-a-moved-store) | Works | Waits |
| Close the old store | Only reads | Waits |
| Copy the store, and compare the number of the documents, the last operation and a digest of all documents | Only reads | Waits |
| Compare the same in the new server | Only reads | Works |

**You can stop the command at any time and run it again** with the same `--work`. It asks both servers where they are, and goes on there. At the end it prints what is left for you:

1. Let the domain lead to the new server.
2. Stop the old server, and keep its data until you are sure.
3. Copy the attachments that came during the move, and add `node.drives`.

#### While the old server is closed

A closed server answers queries, downloads and `/ready` as before, also after a restart, and each server with the same store does so. It starts with changed settings too, but it stores none of them. It refuses everything that changes the store, with status 421, the code `STORE_MOVED`, and the new address in `movedTo`. Its workflows, schedules and other background work stand still. The new server finishes an edit or a new document that the old one accepted before. The client then gets an error whose text begins with `JobTimeoutError` and says so, and it must not send the request again. If one request creates documents and also puts them into another one, the text says what the client has to look for.

Plan for a short pause. On one computer, 100,000 operations with 143 MB of JSON were closed for 15 seconds, until the new server was ready. Over a network, add the time to send the compressed archive twice, from the old server to you and from you to the new one.

**A peer that syncs waits until the domain leads to the new server.** The three calls of a sync channel get status 503 instead of 421, because a TypeScript peer gives an edit up after a status below 500. With 503, TypeScript and Rust peers keep their edits and try again. No peer follows the new address by itself, because it would send its credentials to an address that another server names. If the address of the server changes, connect each peer again with the new one.

#### Give a move up

```sh
ph-rs cloud move --from https://old.example.org --to https://new.example.workers.dev \
  --from-token-env TOKEN --to-token-env TOKEN --give-up
```

The new server first refuses the archive of this move for good, also from a command that still runs on another computer. Only then the old server accepts edits again, and does the work that waited. So the command needs an answer of both servers, and it refuses if the new one has the store already.

Add `--target-is-gone` only if nobody can ever use the new server again. You need it in two cases:

- The new server does not answer.
- The new server is a folder, and the copy into it has begun. An empty folder is no proof, because the store can be in a copy of it.

A reserved server never becomes a normal empty one. Use it for the next move from the same `--work` folder, or take another `PH_SWITCHBOARD_NAME`.

If you changed the settings of the old server while it was closed, start it again after the give-up. It stored none of them.

#### What does not move

- **The tables of packages.** Their processors start again from the first operation in the new server.
- **The files of attachments and of uploaded packages.** The command says how many there are, and [where to copy them](worker.md#the-attachments-of-a-moved-store).
- **The keys and the settings.**
- **The packages of the old server.** If a document has a model from a package, put this package into the deployment or the settings of the new server before the move. Do not install it there with the package manager, because the new server must be empty.

A store of a TypeScript server first goes [into a folder](#import-the-store) with `ph-rs import-server`, and from there into a Worker with `--from <folder>`.

### Replace the server behind an address

Clients keep their channel when a server restarts with other features, gets an older copy of its data, or is replaced by another server with the same drive. They need no new registration by hand, and they send again what the server has not confirmed. A restart without a change is no news for them. After `ph-rs restore`, or a change of the version, the models, the replay rules, the limit for a request or the keys in `authorization.purgeAuthorities`, they negotiate once and offer again what the server refused. A store that went back in another way, for example with a snapshot of the disk, still has the manifest that its peers know. Move it with `ph-rs backup` and `ph-rs restore` before it runs again. Several servers with one store announce only a change of the protocols, because two versions run at once during an upgrade. **A client does not send again what the earlier server had confirmed.** Both sides [say so](#a-server-with-an-older-copy-of-its-data).

**A channel belongs to the address of the user who opened it.** The same user can continue it with a new key, and the letter case of the address does not matter. The server then checks permissions with the key of the current request. The first signed-in user who uses a channel that was opened without a sign-in becomes its owner. After that, a request without a sign-in or from another address gets `ChannelOwnerMismatchError`. This also holds on a server that lets everybody read.

**Give each device its own channel ID.** A channel has one position. Two devices of one user with the same `--channel` or peer `id` share it, and then each of them misses edits that the other one received. The server does not refuse this, because it cannot tell a second device from a new key.

#### A server with an older copy of its data

After you restore a backup or go back to a snapshot of the disk, the server lacks the edits from after the copy. Its clients still have them, but the server confirmed them, so no client sends them again by itself. At the next exchange both sides notice this and say `OlderCopyError`:

| Where | What you see |
| --- | --- |
| The log of the server and of a Rust client | One warning for each channel, with the command for the repair |
| `/operations` and the console of the server | `notice` of the channel, and the tag **Older copy**. `channelTotals.notices` counts all channels with a notice, also those that are not in the list |
| `/metrics` | The same number as `powerhouse_sync_older_copies` |
| The inspector of both sides, also in Connect | The state `error`, with the text in `lastError`. The exchanges go on, so `failureCount` stays 0 |

**To repair it, bring the edits back from the peers that have them:**

1. Look up which documents this server erased after the copy, and [erase them again](#erase-documents). Delete a document first if the copy still has it. The copy does not know a document that was created after it. Requests for such a document fail with `DOCUMENT_NOT_FOUND`, so leave it out and write its ID down for step 3.
2. On a Rust peer that has the later edits, run `ph-rs sync` with the same link and a **new** `--channel`. For a peer in the settings of another server, set a new `id` in [`peers`](#enroll-a-client-and-synchronize-a-private-drive) and restart that server. The new channel sends the whole history, and the server skips what it has. A reset of the old channel at the peer is not enough, because a channel never returns the edits that it received from this server.
3. Look for the documents that you wrote down. A peer that never heard of their erasure can have brought them back. Delete and erase them again.
4. Call `syncAcceptOlderCopy` on this server. It ends the notices of all clients of a drive, or of the whole server without `driveId`, and returns their number. Each client hears of it at its next exchange. Call it also if you decide to do without the edits. It needs `server.inspectionAdmin` and an administrator, so a server with the policy `OPEN` needs another policy for this time.

```graphql
mutation { syncAcceptOlderCopy(driveId: "<drive ID>") }
```

The clients get the edits that came back without a reset. [`syncResetChannel`](#repair-one-document-of-a-channel) also ends the notice, but only for one client, and it sends all documents to this client again. Use it only if one client still misses something.

**The server does not ask for the edits by itself.** The copy does not know which documents this server erased later, and a client that was offline since then does not know it either. That client would bring an erased document back, and nobody would notice. Only a person can decide this.

A server cannot notice everything:

- It compares its data with what each client knows. If no client exchanged operations with it after the copy was made, or if this client never returns, there is no notice. Edits that no client has are lost.
- A channel that began after the copy was made is new for the server. The client sends its own edits again there, and does not say that the server lacks edits of others.
- A TypeScript client does not say which of its edits the server confirmed. The server notices the older copy when the client received more than the copy ever sent to it, and the copy sent it something. The TypeScript client itself shows nothing.
- A TypeScript server does not say that it has an older copy, so its Rust clients cannot tell.

- A version without this notice kept no note about new channels. In a copy from such a version, the server does not notice the lost edits of a client that had sent it nothing before the copy, and does not notice lost edits for a client that it had sent nothing.

**A notice can also be false**, because an earlier version of the server or the client can lose what this one compares. This can happen while two versions use one store, after a return to an earlier version, after an upgrade of only the client, or after a drive moved to [another object](worker.md#several-objects). If the server did not go back to a copy, call `syncAcceptOlderCopy`.

### Drives from TypeScript

TypeScript's `client.drives.create` and Connect make a `powerhouse/document-drive`. Before you synchronize or import one, set `node.documentDrive` to `true` in a server configuration, or `documentDrive` in a runtime configuration. Without the setting, Rust refuses the drive with `ModelUnavailable: powerhouse/document-drive`. The setting replaces the `lab/drive` example, because both use the GraphQL name `DocumentDrive`. A `powerhouse/reactor-drive` needs no setting.

`ph-rs document import <file>` opens a file that TypeScript exported. When the last state hash in the file differs from the state that Rust computes, it stores nothing and fails with `HashMismatchError`. Rust cannot compare a protected document before it stores the file, so it logs a warning for that one. An operation that a reducer or an access rule rejected is a normal part of a history. The import keeps it with its reason, succeeds and prints the number of such operations as `rejectedOperations`.

**An import stores the whole document in one commit, or nothing.** `maxActions` and `maxJobBytes` do not count for it, so a long history also comes back. Rust first checks the signatures, the hashes, the permissions and `maxStateBytes`. If the program ends during the import, the database takes back what it wrote. SQLite does this at the next start, and PostgreSQL when the connection ends. No part of the document and no waiting job is left, and you can import the same file again. If the document is there already, the import adds only the missing operations, and later edits stay.

The whole history is in memory during an import, and nobody else can write to the store during its commit. These are measurements of a release build on an Apple computer, for a document with small edits:

| Operations | Unpacked file | Memory | Time | Commit in SQLite | Commit in PostgreSQL |
| --- | --- | --- | --- | --- | --- |
| 20,000 | 25 MB | 0.3 GB | 2 to 3 seconds | 0.5 to 0.7 seconds | 1.3 seconds |
| 100,000 | 124 MB | 1.7 GB | 11 to 15 seconds | 2.7 seconds | 7.6 seconds |

- `maxImportBytes` in [`node.limits`](#job-and-model-limits) refuses a file that needs too much memory. Allow about 14 times the unpacked size.
- An edit of another document waits for the commit, and then goes on.
- [Several servers with one store](#several-servers-with-one-store) have a lease of 5 seconds. A commit of more than about 40,000 operations can take longer. The servers then answer with status 503 until they have a lease again, after some seconds, and the import can report that the store did not answer. Import the same file again to be sure. It is better to stop the other servers during such an import. This also helps with package processors: when several servers share a store, a processor that reads the state of the document at each operation makes a long import much slower.
- A Hypercore store can have 128 MiB in one commit, also for an import. This limit is fixed. An import above it fails with `WriteRefusedError` and stores nothing.

When the state of a synchronized drive differs from the peer, Rust keeps the rows and adds a `HASH_MISMATCH` dead letter to the channel. The message names the row and both hashes. The dead letter goes away when a later row gives both peers the same state again. The usual cause is a peer with another version of the drive model. While the model of a drive is missing here, the drive is [read only](#models-that-change-or-disappear). Rust then compares nothing and keeps an earlier dead letter.

Earlier versions stored an error for some folder changes that TypeScript accepts, such as a second add of the same folder. They also did not store the times that decide between equal names. After the upgrade, stop the server and run `ph-rs --switchboard-config team.json rebuild` once. It applies the current rules to every stored drive. It skips a drive whose model is missing and logs a warning, so set `node.documentDrive` first when you have such drives.

### Execution and service settings

Set `node.workers`, `--workers` or `REACTOR_WORKERS` to size the execution pool. An omitted native limit uses available parallelism minus two, clamped to 2–8. Zero serializes execution. A positive explicit value can be at most 256. Jobs targeting the same document wait for their predecessors. `node.projectionWorker`, `--projection-worker` or `REACTOR_PROJECTION_WORKER` moves publication onto a separate task and releases the executor permit before publishing. The originating job still waits for visibility. Watch active workers, pending keys, retries and projection progress in `/operations`. Measure capacity with your real reducers and database before changing limits.

[Settings and environment variables](settings.md#environment-variables) lists every variable with its setting. Most names are the ones of the TypeScript server. Conflicting policy selectors stop the start. Run `ph-switchboard --check` with the environment of a TypeScript deployment before you reuse it.

A TypeScript setting with no Rust counterpart logs a warning at startup that names the setting and what to use instead. Read those warnings before moving traffic. `DATABASE_URL` selects the [database for the tables of packages](#store-the-tables-of-packages) if it has a PostgreSQL URL, and logs such a warning otherwise. A test holds this rule for [every name that the TypeScript server reads](../crates/ph-switchboard/src/config/typescript-environment.txt).

Some settings stop startup instead, because continuing would be unsafe:

- `RENOWN_SOURCE` with a value other than `remote`, except `self` with `node.renownDirectory`. See [the credential checks of a TypeScript server](#move-the-credential-checks-of-a-typescript-server).
- `SKIP_CREDENTIAL_VERIFICATION=true`. See [develop without a Renown service](#develop-without-a-renown-service).
- `RESOLVE_CALLER_IDENTITY=false` when the server needs to know its callers, which is every case except an `OPEN` policy.
- `PH_SECRETS_MASTER_KEY` without its new name `PH_WORKFLOWS_SECRETS_MASTER_KEY`.

**Set `DEFAULT_PROTECTION` when you move a server.** It decides who can use a document that has no permissions of its own. In TypeScript the default is `false`: every caller can read and write such a document. In Rust the default is `true`: only its creator, administrators and callers with a grant can. If `DOCUMENT_PERMISSIONS_ENABLED` or `AUTH_ENABLED` selects the document policy and `DEFAULT_PROTECTION` is not set, startup logs a warning. A later start can [change it](#change-the-access-settings).

**Limit how late an edit can be.** A late edit goes to its place in time, and the server applies the later operations of that scope again. An edit that would move more than `node.maxRewind` operations is refused. The default is 1,000, as in TypeScript, so that a mixed fleet agrees. Earlier Rust versions used 50,000. An operation that an earlier late edit moved already does not count again.

**A late edit costs about the same in a long history.** The server starts again at the last keyframe before the edit, and not at the first operation. An undo starts before the oldest edit that it changes. Only a late change of permissions, of the document itself or of the links in a drive replays everything, and so do [some kinds of undo](implementation.md#follow-a-write). The first late edit after an update of the server or of a model can do that once, too.

**An action that the server makes itself is not late.** The entry of a new document in its drive gets its time when it joins the queue of the drive, so many clients can create documents in one drive at once. The time is then also later than the last operation of the drive, if the clock of its author is up to 5 seconds ahead. An action that a client or a peer sends keeps its time, and so does every signed action.

- **A local or client edit** fails with `ExcessiveReshuffleError`, and the message names the setting.
- **An edit from a peer** waits on the server that refused it, with a dead letter of the type `EXCESSIVE_SHUFFLE`. The document of the author still has the edit and shows an error. To accept it, raise `node.maxRewind` on that server and restart it. The server then applies the waiting edits.
- **History that is already stored** is not affected. A store, a backup, an exported document and a new peer keep an order that was made with a higher limit, up to 50,000 operations for one edit.

Raise the setting only when all peers are Rust and have the same value. A TypeScript peer refuses such an edit unless you also set `MAX_SKIP_THRESHOLD` there.

### Request limits

`server.limits` in the Switchboard settings bounds what one client can ask for. An omitted setting keeps its default, which leaves room for TypeScript clients, large sync pushes and Connect:

| `server.limits` | Default | Applies to |
| --- | --- | --- |
| `platform` | None | `"vercel"` keeps requests and answers within the [limits of that platform](#run-on-a-platform-with-small-requests) |
| `maxBodyBytes` | 50 MiB, as in TypeScript | GraphQL and MCP requests. It is also the most that a package route or webhook can declare as its own `maxBodyBytes`. A route that asks for more stops startup with an error that names this setting. The highest value is 256 MiB |
| `routeBodyBytes` | None | Another body limit for one GraphQL path without the mount prefix, such as `{"/graphql/r": 104857600}` for sync pushes |
| `maxPushOperations` | 100,000 | Operations in one sync push. A TypeScript client sends everything that it wrote offline in one push. The server stores a push in parts of at most 512 operations or 4 MiB, so that other writes can run in between. A larger push gets an error that names this setting, and the client keeps it as a dead letter. A Worker has [other limits for large pushes](worker.md#large-pushes) |
| `maxMessageBytes` | 50 MiB | One WebSocket message. Before the sign-in of the client is complete, a message can have 64 KiB. A larger one closes the socket with 1009, but the server receives the whole message first, up to this limit |
| `maxParsedBytes` | 16 times the largest of the limits for a body or a message, and at least 256 MiB. That is 800 MiB with the defaults | The memory for the values of all GraphQL and MCP requests and WebSocket messages that run at the same time. The server estimates it from the text before it reads the values: the bytes, with 32 more for each value and 320 for each object. The first 64 KiB of a request do not count, so small requests never wait. In the text of a query, each name, number and sign after the first 5,000 counts 320. One caller can have half of the limit. A request that needs more than that gets status 413 with its number and the limit. Others wait in line up to 30 seconds for a place, and then get status 503 with the code `SERVER_BUSY` and a `Retry-After` header. An eighth of the limit is only for requests that need at most 1 MiB, or a 64th of the limit if that is less, so that they pass a large one that waits. On a WebSocket, the operation gets these codes as its error, and the others go on. The text of a body or message counts only when all of it has arrived. An open subscription takes no place: all subscriptions of one caller can have 8 MiB together, or half of this setting if that is less. They are counted in the same way, but only the first 4 KiB of each one are free, which is more than a usual subscription has. The next one gets the code `PAYLOAD_TOO_LARGE`. Those that have more than 64 KiB can have 64 MiB together for all callers, or this setting if that is less, and the next one of them gets `SERVER_BUSY`. What all subscriptions of all callers have above the free 4 KiB can be 256 MiB together, or this setting if that is less, and then the next one gets `SERVER_BUSY` too. The number has a limit too, over all connections and event streams: 16,384 open subscriptions for one caller, and then `PAYLOAD_TOO_LARGE`, and 65,536 for all callers, and then `SERVER_BUSY`. A refused subscription ends alone, and its connection stays open. A sync push that fits into the body limit has room with the default, because its operations need about 7 times their text. From 1 MiB to 4 GiB. A Worker has [a limit of its own](worker.md#memory) |
| `maxConnections` | 1,024 | Open connections. When all are taken, the server closes the connection that has waited longest without a request. Requests, event streams and WebSockets in progress are never closed for this. Event streams and WebSockets can take seven eighths of the places. The next one gets status 503 with the code `TOO_MANY_STREAMS` |
| `headerSeconds` | 60, as in Node | The time to send a complete request header, and the time an idle connection stays open. The clients of this repository close an idle connection after 4 seconds, as `fetch` of Node does. With 5 or more, no request of theirs arrives at a connection that just closed |
| `connectionSeconds` | None | The time that one WebSocket, or the event stream of a subscription, stays open. Set it below the longest time that a platform gives to a request, and leave 20 seconds for queries that still run. A WebSocket then ends with the code 1013 and the reason `connection-limit`, after its queries and mutations have their results, or 20 seconds later. An event stream ends without the event `complete`. The clients of the TypeScript packages and of `ph-remote` take both as a lost connection and [open it again](applications.md#follow-changes-without-a-gap). With less than 30 seconds, `ph-remote` waits before that, for up to 32 seconds if no change arrives |
| `maxSubscriptions` | 256 | Operations that run at once on one WebSocket. It is also the number of subscriptions of package subgraphs that one caller can have open, over all its connections. The next one gets a `TOO_MANY_SUBSCRIPTIONS` error. A caller is a signed-in address, or else a client IP address. Behind a proxy, [say so](#addresses-browsers-and-proxies), or all visitors without an account count as one caller. This is a decision of this project, and it can change |
| `maxPackageSubscriptions` | 1,024 | Subscriptions of package subgraphs that are open at once, for all clients together. The next one gets a `TOO_MANY_SUBSCRIPTIONS` error with this number, and the open ones continue. A closed subscription makes room when the package has cleaned up, or after 5 seconds. |
| `maxRunningQueries` | 64 | Queries, mutations and MCP calls of one caller that run at once, counted together. More wait in line. A caller is a signed-in address, or else a client IP address |
| `maxQueryCost` | 1,000,000 | The estimated work of one operation. See below |

Other limits have their own place:

| Limit | Setting or fixed value |
| --- | --- |
| Time for a response to start, and for a query or mutation on a WebSocket or event stream to finish | `server.requestSeconds`, 60. For an attachment upload the time starts again with each block, and while it waits and others get on |
| Time in which the AI provider sends nothing | `ai.providerSeconds`, 300. `server.requestSeconds` does not count while the AI gateway waits for the provider. If the provider has not started its answer after this time, the client gets status 504 with the code `upstream_timeout`. An answer that started before breaks off. A stop of the server ends these requests at once, with status 503 and the code `stopping` |
| Requests to the AI provider at a time | 16 of one account and 256 of all together, with the streams. No setting changes this. The next one gets status 429 with the code `too_many_requests`, or 503 with the code `busy` |
| Time for a WebSocket client to answer a ping, or to take one message | 12 seconds for a ping, and 10 for a message. Then the server ends the connection without a close message, and the log has `ended a WebSocket` with the reason. If the server itself is more than a second late, for example on an overloaded computer, a client gets another 12 seconds for its answer |
| Time for a client to read an answer | 60 seconds for each 250 KB. Then the server closes the connection, and its place is free. The time counts only while the server has more to send than the client takes. An event stream without events stays open. A client that reads 25 KB in a second gets the complete answer. The number is higher than the limit, because Linux reports free room only when a third of its send buffer is empty, which is up to 1.4 MB with the usual maximum of 4 MiB. With a larger `net.ipv4.tcp_wmem`, a client has to be faster. No setting of the server changes this |
| Values of one GraphQL answer | Twice what the resolvers returned and 20 MiB more. Also at most half of `maxParsedBytes`, or twice the largest value that one resolver returned and 20 MiB more if that is more, so 20 MiB are always permitted and one large document always fits. The values count as JSON, with 32 bytes more for each value and 320 for each object. Each field that runs counts 320 until its object is complete, also if the query has the same field many times. Then the field gets the error `ANSWER_TOO_LARGE`. An event of a subscription has the same limit, and the subscription ends with the error. A usual query asks for each value once and does not come near it. If a change was in the same request, the message says that it can be done already: read the document before you send it again. `jobId` and `documentIds` in its `extensions` name the job and the new documents that the store took |
| Values of all GraphQL answers together | As much as `maxParsedBytes`, in addition to the requests. One caller can have half of it. They count as in the row above, until the client has the answer. The first 4 MiB of each answer are free. One document that is larger than the half of its caller fits if the caller has no other large answer. A query without a place gets status 503 with the code `SERVER_BUSY` and a `Retry-After` header, and a client can send it again. A subscription ends with this code. A change always runs. If its answer has no place, it gets the error `ANSWER_TOO_LARGE` of the row above. Callers without an account are told apart by their address |
| Attachment size and the time to upload | See [Attachment limits](#attachment-limits) |
| Open reservations of one account for attachments | `attachments.maxOpenReservations` or `PH_ATTACHMENT_MAX_OPEN_RESERVATIONS`, 1,000. `0` turns the limit off. The next request gets status 429 until an upload finishes, is cancelled or expires. On an `OPEN` server all callers without an account count as one |
| Attachment bytes of one account | `attachments.maxAccountBytes` or `PH_ATTACHMENT_ACCOUNT_MAX_BYTES`. Off (`0`) by default, as in TypeScript. A file counts for the account that stored it first. Above the limit an upload gets status 507, and the text names the setting |
| Attachment bytes of all callers without an account together, on an `OPEN` server | `attachments.maxAnonymousBytes` or `PH_ATTACHMENT_ANONYMOUS_MAX_BYTES`, 1 GiB. `0` turns the limit off. It counts in place of `attachments.maxAccountBytes`. Above it these callers get status 507, and accounts can still upload. Raise the limit, or let the server [remove unused attachments](#remove-unused-attachments) |
| Attachment bytes of the server | `attachments.maxTotalBytes` or `PH_ATTACHMENT_TOTAL_MAX_BYTES`. Off (`0`) by default, as in TypeScript. Files from peers count too |
| Attachments without a document | `attachments.unusedDays` or `PH_ATTACHMENT_UNUSED_DAYS`. Off (`0`) by default. See [Remove unused attachments](#remove-unused-attachments) |
| Workflow webhook with its body, headers and query | `workflowLimits.inputBytes` |
| Package route without `maxBodyBytes` | 1 MiB, as in TypeScript. Routes with `body: "stream"` have no limit |
| Nested `{`, `[` and `(` in the text of a GraphQL document | 64. A deeper document gets `QUERY_TOO_COMPLEX` before it is parsed. The schema of a package has the same limit and is refused with an error. Brackets in strings and comments do not count. Send deeper values as variables |
| Actions in one MCP call | 256 |
| Filter of an MCP tool | 512 bytes, 16 nested levels, and a number of steps that grows with the size of the value. A usual filter needs few of them. A larger one gets an error that says so |
| Candidates in one `evaluateActions` query | `node.limits.maxActions`, 4,096. More get `BAD_USER_INPUT` with the limit, because no job takes so many actions either |
| Grants of one document | 1,000 accounts, 1,000 operations with grants of their own, and 1,000 accounts for each of these operations. The next one gets `BAD_USER_INPUT` until somebody revokes one. A longer list of an earlier version stays |
| Size of one job, jobs that wait and the time of a read | [`node.limits`](#job-and-model-limits) |
| Memory, time and message size of a package model | [`node.modelLimits`](#job-and-model-limits) |
| Document file for an import | 64 MiB packed, without a setting, and [`node.limits.maxImportBytes`](#job-and-model-limits) unpacked |
| Selected fields in one query, with fragments expanded | 20,000 |
| Text of one query | 1,000,000 tokens. Send large values as variables |
| Copies of large arguments in one query | 64 MiB |
| Nested selections in one query, counted through fragments | 64, and 32 levels of fields |

The server estimates the cost of an operation before it runs any field. A plain field costs 1. A field that calls a resolver costs 100. A list costs 2,000, plus the cost of one row for each row in the page. The page size comes from `paging.limit`, `limit` or `first`, and is 100 when the query does not set it or sets it to 0. `documentOperations` returns every operation when the query sets no page size, but still counts as 100 rows, because TypeScript clients ask for it that way. `peerAgreement` and `syncHolds` look at the channels of the peers and cost 20,000. About 450 small listings fit in one request, and so does one page of 10,000 documents with 90 fields each. A query over a limit gets a `QUERY_TOO_COMPLEX` error.

A request body over its limit gets status 413 and the code `PAYLOAD_TOO_LARGE`. With `authorization.requireAuthenticatedCaller`, the server checks the token before it reads the body, so a request without one gets status 401, whatever its body has. A request that takes too long gets status 504 and the code `REQUEST_TIMEOUT`. Both have a JSON body. On a WebSocket or event stream, the same code arrives as a GraphQL error.

**Put a reverse proxy in front of a public server.** These limits protect one process from a few careless or hostile clients. They do not stop many addresses at once. Let the proxy end TLS, buffer slow requests and limit the request rate per address. Behind a proxy, set `trustForwardedHeaders` so that anonymous callers are told apart by the last address in `X-Forwarded-For`. Otherwise all of them share one line. Keep the process's open-file limit well above `maxConnections`, because the store and package workers need files too.

### Job and model limits

`node.limits` bounds the work that the Reactor accepts. A runtime configuration has it as `limits`, and its messages use this name:

| `node.limits` | Default | Range | Applies to |
| --- | --- | --- | --- |
| `maxActions` | 4,096. On a Worker 2,048 | 10 to 100,000 | Actions in one job, and jobs in one batch |
| `maxJobBytes` | 64 MiB. On a Worker 4 MiB | 1 MiB to 512 MiB | The actions of one job as JSON |
| `maxImportBytes` | 256 MiB | 1 MiB to 2 GiB | The unpacked size of a document file that `ph-rs document import` or the desktop app reads. The two limits above do not count for [such an import](#drives-from-typescript), but no single operation can be larger than `maxJobBytes`. A request or a peer cannot use it |
| `maxStateBytes` | No limit. On a Worker 4 MiB | 1 MiB to 512 MiB | The `global` and `local` state of one document, as the bytes of its JSON with 32 more for each value and 320 for each object. The state and an edit of it can have half as much again together. The nodes of a `powerhouse/document-drive` do not count. An edit above the limit fails with `WriteRefusedError`. [Memory of a Worker](worker.md#memory) has more |
| `maxQueuedJobs` | 8,192 | 1 to 100,000 | Jobs that wait for one document. The next one gets `QueueFullError` |
| `maxRetries` | 3 | 0 to 10 | New attempts of a job after a [temporary failure](#temporary-failures) |
| `readSeconds` | 30 | 1 to 3,600 | How long a request waits for its job, or for a write that it wants to read |

**Large jobs use at most half of the executors at once.** Such a job can run for many seconds, and the edits of other documents go on beside it. A job is large in two cases:

- It has more than 100 actions. Operations from a peer can be 128, which is one page of a synchronization.
- Its number of actions times the size of the document is above 16 MiB. The size is that of the `global` and `local` state before the job, counted about as for `maxStateBytes`. The files and folders of a document-drive do not count, because an edit does little with each of them: to add one file to a drive with 20,000 takes 4 ms. So 100 edits of a text of 200 KB are large, and also one edit of a state of 17 MiB.

A server with one executor has no free one, so the edits wait there. The default is at least two, also with one CPU, so only `REACTOR_WORKERS` with 0 or 1 gives this. The jobs of one document keep their order in all cases. A job is one commit, so nothing divides it. If its state grows while it runs, or its history has to run again, it can turn out to be longer than expected. It then keeps its executor until its end. Many small jobs give the other clients more turns than one long job.

**Packages whose models run in Node or QuickJS leave at least one executor for the others.** The engine of such a package has one call at a time, and the other edits of its documents wait for that call. So slow packages do not hold up the documents of the built-in models. This needs at least two executors. With one, all documents wait for each call. With three or more, one slow package also leaves an executor for the other packages. For large jobs, both need twice as many executors, because such jobs can use only half of them.

`node.modelLimits` bounds the code of model packages. TypeScript runs this code inside the server and has no such limits:

| `node.modelLimits` | Variable | Default | Range | Applies to |
| --- | --- | --- | --- | --- |
| `callSeconds` | `PH_MODEL_CALL_SECONDS` | 10 in Node, 2 in QuickJS, 1 in WebAssembly | 1 to 3,600 | One call of a reducer, a validator or an upgrade. All questions to a package about one state share the time of one call. WebAssembly counts instructions, and one second stands for 100 million of them. A large state gets more, as described below. In QuickJS, [some functions can end later](packages.md#the-time-limit-in-quickjs) |
| `workerMemoryMb` | `PH_MODEL_WORKER_MEMORY_MB` | 256 in Node, 64 in QuickJS and WebAssembly | 128 to 65,536 | The heap of the model |
| `maxMessageBytes` | `PH_MODEL_MAX_MESSAGE_BYTES` | 16 MiB in Node, 8 MiB in QuickJS and WebAssembly | 1 MiB to 256 MiB | One message between the server and the model |

`packages` gives other limits to a package by its name. A limit that it does not set keeps the value for all packages:

```json
{
  "node": {
    "modelLimits": {
      "callSeconds": 20,
      "packages": {
        "@team/board": { "workerMemoryMb": 1024, "maxMessageBytes": 67108864 }
      }
    }
  }
}
```

- A value outside its range stops startup. The error of a limit names the limit, its value and the setting.
- **Large documents need a higher `maxMessageBytes`.** Each call of a model sends the state of the document once, and the answer has it too. A document of 10 MB therefore needs more than 10 MB for one message. When a server replays a history, one message to a Node process has up to 256 operations and 1 MiB of actions. If that is more than the limit, each operation goes in a message of its own. Raise `workerMemoryMb` with it.
- **A model in WebAssembly gets 3,000 more instructions for each byte of the state and the action**, up to ten times `callSeconds`. They are for reading and writing the values. With the default limits, an edit of a document with 1 MB takes about half a second, and a reducer that never ends stops after 1 to 2 seconds. In a Worker this took 6.5 seconds with 1 MB, and the object does nothing else meanwhile. The server can run an action again in another way: once more in a replay or if the memory is full, and up to three times in total for both. The shape of a document decides when it needs a higher `callSeconds` or `workerMemoryMb`: from about 350 KB on with many small objects of any shape, from about 1 MB on with many numbers or records, and from about 6 MB on with long texts. Build a package with the current version of the tools, because one of an earlier version can need five times as many instructions.
- **A call in QuickJS has a stack of 1.25 MB, and of 6 MB on Windows.** It is not a part of `workerMemoryMb`, and no setting changes it. If the thread of the server has too little left, the call gets another one of 1.75 MB, or 6.5 MB on Windows, until it ends. Each executor runs one call at a time, so eight executors need at most 14 MB, or 52 MB on Windows. An engine also runs one call at a time, and each entry in the `models` of a package has one. So the calls outside of the executors, such as the check of an action from an MCP client, never need more than one such stack for each engine. [How deep functions can call each other](packages.md#the-time-limit-in-quickjs) follows from it.
- The import of a package has 2 minutes. No setting changes this limit.

### Temporary failures

**A job runs again when its model may work the next time.** The process of the model ended, or could not start again yet: the job gets up to `node.limits.maxRetries` new attempts, after 250 ms, 1 second, 4 seconds and then every 5 seconds. A call that ran out of time gets only one, because each attempt can take the whole time. A change that the reducer refuses and a size limit are final at once.

- Later jobs of the same document wait, so that the order stays. Other documents go on.
- The log has a warning for each failed attempt. `{ inspection { queueState { pendingJobs { retryCount } } } }` on `/graphql/inspection` shows the count. A restart of the server keeps it. A start and a stop do not wait for the next attempt.
- After the last attempt the job fails, and its error lists the reason of each attempt.

**A write needs an answer from the service that knows its signer.** When that service does not answer, the request asks again for 2 seconds. One question can take up to 5 seconds. Then the request fails with status 503 and the code `TRUST_UNAVAILABLE`. The server stored nothing, so the caller can send the request again. The operations of a sync peer [wait on the server](#an-outage-of-the-sign-in-service) instead.

### Writes that the store refuses

**A write that can never be stored fails, and nothing waits for it.** The store does not take a record with more than 120 lists and objects in each other, or a key that is too long or has the character U+0000.

- **A new write is checked before it is accepted.** The request fails with `BAD_USER_INPUT` and the path of the field, such as `input.items[2].name`. The input and the context can have up to 115 levels, because the finished job needs five more. The check refuses the character U+0000, a group in a grant that is no possible document ID, and a relationship without a source, a target or a type.
- **A job can still fail later**, for example when a model nests its state deeper with each edit. The job ends as `FAILED` with the name `WriteRefusedError`, and later writes of the document continue. The error names the limit and not the data. The log has one error with the document and the job.
- **A write that the permissions of its document deny fails too**, and nothing of its job is stored. `execute` answers `FORBIDDEN`, and the job of `executeAsync` ends as `FAILED` with the name `ActionDeniedError`. The text names the account, the action and the reason. Give the account a grant, and send a new action. An operation that arrives from a peer stays in the history with its `deniedReason` and changes nothing, because all peers must have the same history.
- **An operation from a peer** that cannot be stored waits as a [dead letter](#repair-one-document-of-a-channel) of its document. The other documents of the channel go on.
- **An outage is different.** After a lost connection, a conflict, a lost lease or with a store of a newer version, accepted writes wait and run later.

**A start continues when the job of one document cannot run**, for example because its record is damaged. Later writes of this document wait, and all other documents work. The log has one error with the document and the job.

A store that an earlier version could not open for this reason opens after the update without a step by hand. The refused job is then `FAILED`, and its edit is not in the document. Repeat the edit in another form if you need it. You can also delete and erase the document.

### Attachment limits

The defaults of this server differ from the TypeScript Switchboard:

| | This server | TypeScript |
| --- | --- | --- |
| Size of one attachment | 256 MiB. Set `attachments.maxBytes` or `PH_ATTACHMENT_MAX_BYTES`. A larger file gets status 413 | No limit |
| Bytes of all callers without an account together, on an `OPEN` server | 1 GiB. Set `attachments.maxAnonymousBytes` | No limit |
| Time that a reservation stays open | 1 hour. Set `attachments.reservationTtlSeconds` | 24 hours |
| Time with direct S3 uploads | 15 minutes. Set `PH_ATTACHMENT_S3_UPLOAD_TTL_SECONDS` | The same |
| Time that a download link works | 5 minutes, also when the client asks for more. Set `attachments.downloadTtlSeconds`, at most seven days | The same |
| Who can upload | An account that can create or change a document. Everybody on an `OPEN` server without `authorization.requireAuthenticatedCaller` | Every verified account. Everybody on a server without a sign-in |

**A slow upload can take any time.** The server ends an upload when no byte arrives for `server.requestSeconds`, and it extends the reservation while bytes arrive. It cannot see an upload that goes directly to S3, so such an upload must finish before its reservation ends. With a bucket, a slow upload has a limit while others wait, as the next paragraph says.

**With a bucket, all uploads through the server share 80 MB of memory, and up to 40 MB more.** The bucket takes a file in parts of 10 MiB, and the server keeps each part until the bucket has it. A part needs its memory before it begins, so an upload can wait for others. `attachments.uploadMemoryMb` changes the 80 MB. With more of it, more uploads go on at the same time. The other 40 MB are for four parts that go on when the rest is full.

- **One account has at most 4 parts in memory, and one upload has 2 on their way.** On an `OPEN` server, callers without an account have no such number together, but they leave a place to the accounts.
- **A part has a time limit while others wait.** A client has 5 minutes for its 10 MiB, which is a line with 280 kbit/s, and 2 minutes in one of the four last places. Then the upload gets status 503 with `Retry-After`, and its memory goes to the next one. While nobody waits, it can take any time.
- **The time of an HTTP upload that waits does not count while others get on, for up to 5 minutes.** After that, `server.requestSeconds` counts again, because nobody can see whether the client is still there. A client or a proxy can have a shorter limit: Connect gives up when nothing moves for 30 seconds, and a proxy can have a limit for sending. A call from the code of a package ends after `extensionLimits.callSeconds`. If this happens often, raise `attachments.uploadMemoryMb` or use direct S3 uploads.
- **Files that this server copies from other servers have their own memory**: two at a time, with about 20 MiB each. If others wait, a server has 2 minutes for each 10 MiB. A move of a drive copies its files outside this limit, one at a time. A server that sends a file to this one ends the request after 60 seconds without progress, and tries again later.

Direct S3 uploads and files in a folder do not need this memory.

**An upload by the code of a package has a pace.** The package gets 60 seconds for each 250 KB, and then the upload ends without a file. At most 32 of these uploads are open at a time, and 4 of one account. On an `OPEN` server, callers without an account have no such number. The next one waits up to 30 seconds for a place.

A transfer between two servers ends when nothing moves for 60 seconds. If it takes longer than one exchange of operations, it continues while the operations keep syncing. The desktop app and a single `ph-rs` sync start a file again with each exchange, so a file must arrive within the time of one exchange there. For the browser see [Connect](connect.md).

**With direct S3 uploads the byte limits are less exact.** The server counts the announced sizes of the open uploads of an account. It sees the bytes only after the upload, so an upload can succeed and the server can still remove the file, when other uploads used the last bytes meanwhile.

**When the storage of the files fails,** the client gets status 500 and the text `Internal error`, and the log of the server has the cause with the name of the file. This can be a lost or cut file, or a folder without the right to write. A download that breaks off after its first bytes has status 200 already, and the log has its cause too. A full disk gives status 507 instead. The log takes 10 of these lines in a minute, and the first line of every other cause. `left_out` in a later line counts the rest. With S3, a failure of the bucket gives status 502, and the log has a warning with the kind of the failure for each request. It does not name the file.

### Who can download an attachment

A caller can download a file if a stored operation of a document names it, and the caller can read the document in its `global` scope and in the scope of this operation. This is the rule of the TypeScript server:

- **An undo does not take the file away.** The operation stays in the history, and so does the right to the file. A deletion of the document ends the downloads.
- The operation must have the file in a field with the type `AttachmentRef`. A file that is only named in a text gives no right.
- To take a file away from everybody, [erase every document](#erase-documents) that names it.

The server keeps a list of the files of each document in its store, so a download does not read the history of the document again. After an update, it fills the list from the history in small steps, and goes on after a restart. Until then, the first download of a file of an old document takes longer.

### Remove unused attachments

The server keeps every attachment by default, also when no document uses it. This is the behavior of the TypeScript server. To limit the disk, set `attachments.unusedDays` or `PH_ATTACHMENT_UNUSED_DAYS` to a number of days. **This deletes data of your users**, so make a [backup](#backup-and-recovery-drill) first.

The server looks when it starts and then every hour. It removes a file that no document has used and nobody has read for the complete number of days. The time starts when the server first sees the file without a use, so nothing is removed in the first days after you set the option. The log names every removed file with its hash, its size and the start of that time. The server writes down a download once in an hour, so the time of the last one can be an hour too early.

A document uses a file when any operation in its history names the file, in any branch and scope. The use continues after an undo and after a deletion of the document. It ends when the document is erased. Operations that still wait and stored workflow data keep a file too.

- The server cannot see references in other places, such as the database of a package. Do not set the option if a package keeps references only there.
- Servers that share a store need the same version and the same attachment settings. An earlier version does not notice that a file is on its way out.
- If the server stops during a removal, the files that it was about to remove are not available for up to 11 minutes. The next pass, also one without the option, removes them or returns them.
- A client can upload a file and add it to a document later. Choose more days than your users work offline.

### Direct S3 uploads

A deployment using the TypeScript S3 settings sets `PH_ATTACHMENT_STORAGE=s3` and provides `PH_ATTACHMENT_S3_BUCKET`, `PH_ATTACHMENT_S3_ENDPOINT`, `PH_ATTACHMENT_S3_REGION`, `PH_ATTACHMENT_S3_ACCESS_KEY_ID` and `PH_ATTACHMENT_S3_SECRET_ACCESS_KEY`. Keep credentials in a secret manager. Optional settings include `PH_ATTACHMENT_S3_FORCE_PATH_STYLE`, `S3_ATTACHMENT_PREFIX`, `PH_ATTACHMENT_S3_UPLOAD_TTL_SECONDS` and `PH_ATTACHMENT_S3_DOWNLOAD_TTL_SECONDS`. Use the normal `ph-switchboard` build with the `s3` feature and configure any required bucket CORS policy for the chosen browser origins.

The service issues a short-lived upload destination for a staging object. The signature covers the digest, the type and the size that the client announced, so the bucket refuses any other file. The service still checks the digest and size before publishing the content-addressed object. The bytes stay in the bucket: it copies the file to a name that no client can write, the service asks for the digest of this copy, and then the bucket copies it to its final place. If the provider does not tell the digest, the service reads the copy once. The credentials need the right to list (`s3:ListBucket`), read, write and delete objects below the prefix. The list finds what a server left there when it was killed in the middle of an upload or a check. A signed download is available only through an authorized reference. Configure retention for abandoned staging data, and include the same storage settings during backup and recovery. The [S3 exercise](../scripts/verify-s3.py) uses isolated local buckets and a TypeScript SDK. Repeat it against the selected provider before relying on its policy, checksum and expiry behavior.

**A Rust peer checks the address of the bucket like other addresses.** Which ones it accepts depends on the address at which it reaches your server:

| Your server has | The bucket can have |
| --- | --- |
| A public address | A public address |
| An address in a private network, such as `10.0.0.0/8` or `fc00::/7` | A public address, or one in a private network |
| An address of the same computer | Any address, also with plain HTTP on this computer |

- The check counts for the address that the name has at each connection. A peer in WebAssembly [sees only the name](threat-model.md#an-address-that-a-server-calls). A redirect of the bucket is not followed.
- **If the server has a public and a private address**, the one of the connection counts. So give the bucket a public address too, or let the peer use a name that has only the private address.
- **If the peer reaches the server through a proxy**, it sees no address of a name, and the server counts as public. The requests to a bucket do not use the proxy, unless the server is on the same computer.
- **If the bucket refuses the file or cannot be reached, the file goes through the server.** The log of the peer has a line with the reason, `the file comes through the server` or `the file goes through the server`. If an upload ends without an answer, the bucket can have the file, so the peer first asks the server at the [next attempt](#failed-file-transfers).
- **A TypeScript server with S3 takes no upload itself.** If the peer cannot use its bucket, the transfer fails at each attempt, and `reason` in the list of failed transfers names the cause.

### Analytics

A server has the `analytics` query and the `analyticsStore` of packages, as in TypeScript. `analytics` in the `--config` file or `PH_ANALYTICS_ENABLED` changes this:

| Value | Effect |
| --- | --- |
| Not set | The query and the store |
| `true` | Also one row with the metric `Count` for each document, with the dimensions `model` and `branch`. TypeScript does not have these rows. Each edit then costs a few more writes, and each query reads one record for each document |
| `false` | Neither of them. The start logs a warning for each package whose code uses `analyticsStore`. A call of the store fails with a message that says what to enable |

- With the policy `OPEN`, everybody can read and change the rows. With every other policy, the query needs a supreme administrator, as in TypeScript. In this port, so does a package that calls the store in a resolver. The processors of packages can always use it.
- A metric gets the Pascal case of the name that a package writes, by the rule of TypeScript. A query for `OpenTasks` finds the rows of `open_tasks`, and a query for `open_tasks` finds nothing. The conversion below gives existing rows these names, too. So change a query that uses another spelling.
- `start` and `end` of a query take the short ISO forms of TypeScript, such as `2024-02`, `20240201`, `2024-W05` and `2024-02-01T00:00`, in UTC. A text that is not a date is an error with the code `BAD_USER_INPUT`. TypeScript ignores it and returns another period. A time without a date, and the name of a time zone, are such errors in Rust only.
- Some other queries have [another result than in TypeScript](differences.md#analytics-that-differ).
- When a currency conversion without a `start` has no price for a period, `value` is `null` there. The other periods keep their values. TypeScript also returns `null`, with a GraphQL error for each such value. With a `start`, the periods before the first price have the value 0, as in TypeScript.
- `dimensions` lists each path with a slash at the end, as TypeScript does. Its `label`, `description` and `icon` are `null` until a package sets one of them. A label counts for all sources, and for each dimension that has the path at that time. The last label replaces the one before it.
- The store of a server that had analytics before is [converted at the first start](#storage-growth-and-cleanup).

### MCP tools

A server offers its documents to MCP clients at `/mcp`, as in TypeScript. **It admits the callers that GraphQL admits, with the same permissions.** On an `OPEN` server a client needs no token. With another policy, a client without a token can call the tools, but it gets only what GraphQL gives it. With `authorization.requireAuthenticatedCaller`, it gets status 401. A client sends its token as `Authorization: Bearer …`, and `ph-rs access-token` prints one.

`mcp` in the `--config` file controls the endpoint:

| Setting | Variable | Default | Effect |
| --- | --- | --- | --- |
| `mcp: false` | `MCP_ENABLED=false` | On | Turns MCP off. If either one says so, MCP stays off, and `MCP_ENABLED=true` then logs a warning |
| `mcp.allowWrites` | `PH_MCP_ALLOW_WRITES` | `true` if the server listens on a loopback address, otherwise `false`, as in every [Worker](worker.md#mcp-tools) | Offers the tools that change documents. The variable wins over the setting. TypeScript always offers these tools |
| `mcp.allowDelete` | None | As `allowWrites` | `false` leaves out the tools that delete. Earlier versions left them out by default |
| `mcp.allowedActionTypes` | None | Every type | The action types that `addActions` accepts |
| `mcp.allowedHosts` | None | The [names of the server](#addresses-browsers-and-proxies) | `/mcp` then answers only to these names, not even to `localhost` |

- The [host and origin rules](#addresses-browsers-and-proxies) apply to `/mcp` too.
- A proxy on the same computer reaches a loopback server from everywhere. Set `mcp.allowWrites` to `false` there if its clients must not write with tools. GraphQL still lets them write what the policy allows.
- A refused request gets a JSON-RPC error with the code `-32000` and `id: null`, as in TypeScript. This port adds a hint to the message and a name in `error.data.code`, such as `UNAUTHENTICATED`, `TRUST_UNAVAILABLE`, `ORIGIN_NOT_ALLOWED` or `HOST_NOT_ALLOWED`.

These tools change data. Without `allowWrites`, a server does not list them, and a call gets `FORBIDDEN` with the setting to change:

| Tool | Who can use it |
| --- | --- |
| `createDocument`, `addActions`, `deleteDocument`, `addDrive`, `deleteDrive` | Everybody whom the policy lets do the same over GraphQL. A new drive needs the right to create a document, and its deletion the right to write to the drive |
| `addRemoteDrive` | An administrator, but nobody on an `OPEN` server with a network address, because it would fetch addresses for everybody. Use `peers` there |
| `checkConnection`, `fireWorkflow` | See [tools for workflows](#mcp-tools-for-workflows) |

- `createDocument` with a `driveId` creates the document together with its place in the drive. If the drive refuses it, the server deletes it again.
- `addDrive` creates a `powerhouse/reactor-drive`. `deleteDrive` deletes a drive of either type and keeps its documents.
- `addRemoteDrive` connects a drive of another server by its link, such as `https://example.org/d/team`. The [rules for the address of a peer](#enroll-a-client-and-synchronize-a-private-drive) apply: HTTPS, or plain HTTP on the same computer. The server follows no redirect, and the sync address must have the origin of the link. If the other server has a [second address](#run-on-a-platform-with-small-requests), this server stays at the first one.
- The connection starts at once and uses no token. For a private drive, use `peers` in the settings. The store keeps the connection, so it continues after a restart, also when MCP is off then. A second call for the same drive changes nothing. To end it, [disconnect the drive](#disconnect-a-remote-drive).
- A link to a drive that this server already has gets `CONFLICT`. Sync goes both ways, so the link could make the server send its own drive to somebody else. Use `peers` to connect such a drive.
- Deleting a drive does not end its connection, as in TypeScript. The deletion then goes to the other server like every other change. To keep the drive there, [disconnect it](#disconnect-a-remote-drive) first.

A failed call reports a code of TypeScript in `_meta.error`. It has no `structuredContent`, because a client compares that with the output schema of the tool. The text of the call names the code too:

| Code | Meaning |
| --- | --- |
| `NOT_FOUND` | The document, type, operation or tool does not exist |
| `FORBIDDEN` | The caller has no permission, or the tool or action type is turned off. A caller who is not an administrator also gets this for a document that does not exist |
| `INVALID_ACTION` | An argument or an action is wrong. `failures` lists each rejected action of the batch |
| `REDUCER_ERROR` | The document model refused the change, or the server failed |
| `WRITE_UNCONFIRMED` | Only in Rust. The server lost its store or [its disk is full](#a-full-disk), and the change can be done already or later. Read the document before you send it again. `jobId` names the [job](#an-outage-of-the-database), and `documentIds` the new documents |
| `CONFLICT` | Another change came first, or another server refused the connection |

`addActions` checks the whole batch first. It then returns a result for each action, and `success` is false if the model or the permissions refused one. Some answers [differ from TypeScript](qualification.md#mcp-tools-that-differ).

#### MCP tools for workflows

A server that runs workflows also offers the tools with which an assistant builds them. TypeScript has the same tools in the assistant of Connect. They need a signed-in caller, also on an `OPEN` server, and give the answers of the [`workflow-runtime` graph](#who-may-use-a-workflow) with the permissions of this caller.

| Tool | Result |
| --- | --- |
| `getConnectors` | The installed pieces with their sign-in fields, actions and triggers. `query` searches for words in any order. At most 20 pieces |
| `getWorkflowPieceBlocks` | The actions and triggers of one piece, with the version to use |
| `getWorkflowBlockConfig` | The fields and ports of one block, and which connections it needs |
| `listWorkflowCoreBlocks` | The built-in blocks, the syntax of expressions and the rules for a workflow document |
| `getConnections` | The connections that the caller can read, and the names of the required values that are missing. Never a secret |
| `listWorkflowRuns` | The last runs of a workflow or a drive, 10 or up to 100, with the result of each step |
| `checkConnection` | Whether the piece accepts a connection. It needs `allowWrites`, because it [writes the result to the document](#check-a-connection) |
| `fireWorkflow` | Starts an enabled workflow. It needs `allowWrites`. The call waits for the end of the run, but not longer than the server may take for an answer |

An assistant creates and changes the document of a workflow with `createDocument` and `addActions`.

#### Connect an MCP client over stdio

A client that starts its servers as a program can use a running server through `ph-rs mcp`:

```json
{
  "mcpServers": {
    "powerhouse": {
      "command": "ph-rs",
      "args": ["mcp", "--url", "http://localhost:4001"]
    }
  }
}
```

It sends each message to `/mcp` of that server and prints the answer, so the tools and the permissions are those of the server. For a server that needs a token, add `"--token-env", "TEAM_TOKEN"` to `args` and give the variable to the client. The command reads the variable once, so the client must start it again when the token has ended. The [rules for `--url` and `--token-env`](#work-with-a-running-server) apply. `ph mcp` of TypeScript finds the server of the project, or starts one. This command never does.

For a store that no server uses, `ph-mcp` opens the store itself. `cargo run -p ph-mcp -- --data-dir .local-agent` starts it from this repository.

### Additional services

| Optional capability | Enable and verify |
| --- | --- |
| Analytics | On by default. See [analytics](#analytics). |
| Inspection | Administrative inspection requires an administrator and a restricted policy. See [graph tests](../crates/ph-switchboard/tests). |
| Pages of a drive | `driveNodes` of the main graph and the fields of `reactor-drive-nodes` have the same cursor. It names the last node of the page: when it entered the drive, and its ID. A node that somebody deletes, adds or moves between two pages does not shift the others, and no node comes twice. Treat a cursor as opaque text. One that is not valid, such as a number of an earlier version, gives `BAD_USER_INPUT`. As in TypeScript, `offset` has no effect. |
| Drive folder graph | `server.driveNodes: true` serves `reactor-drive-nodes`, which reads a drive one folder at a time. Files the caller may not read are left out. See [its schema](../crates/ph-api/src/drives.graphql). |
| Privacy | Configure `privacy`, authenticate an administrator and inject `PH_PRIVACY_DEPLOYMENT_SECRET` of at least 32 bytes. Keep it stable for the subject index. Inspect marker grace and deadline settings before enabling erasure. See [an erasure that does not finish](#an-erasure-that-does-not-finish). |
| Workflow execution | Workflows need an administrator and a policy other than `OPEN`. See [run the first workflow](#run-the-first-workflow) and [who may use a workflow](#who-may-use-a-workflow). Register `workflows` and approved `workflowAccess` permissions. Configure `workflowOauth` for the selected providers. Protect callback and webhook endpoints. See [the workflow engine](../crates/ph-workflow) and [piece integration](../crates/ph-switchboard/tests/workflow_pieces.rs). |
| MCP | On by default at `/mcp`. See [MCP tools](#mcp-tools) and [clients over stdio](#connect-an-mcp-client-over-stdio). |
| AI gateway | Configure `ai` with an approved upstream. The package routes live under `/api/@powerhousedao/switchboard/ai`. Set per-user credentials and model choices before using `/v1/chat/completions` under that path. An answer that is not streamed arrives only when the model has finished. If the provider is slower than 5 minutes, raise `ai.providerSeconds` or stream the answer. An administrator can take over a key that you give the server in the file `ai.demoKeyFile`, or in the variable that `ai.demoKeyEnv` names. The variable wins. See the [local upstream test](../crates/ph-switchboard/tests/ai.rs). |

Workflows and the AI gateway use an encrypted credential store. Provide `PH_WORKFLOWS_SECRETS_MASTER_KEY` as 64 hex characters through the deployment secret manager. A persistent SQLite host can generate a local `secrets.key` instead. Preserve this key separately. A lost key prevents the service from decrypting stored connections. To change it, read [Replace a leaked key](#replace-a-leaked-key).

### Run the first workflow

A server with the `OPEN` policy checks nobody, so every local page and program could start its workflows. The server therefore refuses to start with `workflows` until it has an administrator and another policy, also on a loopback address. A TypeScript server runs them without a sign-in. The error message lists these steps:

1. Create an identity in the data directory of the server. The first command asks for a new password and prints `account.address`. The second one lets the server accept this identity.

   ```sh
   ph-rs --data-dir data identity create
   ph-rs --data-dir data identity grant
   ```

2. Save this as `server.json`. Replace the address with your own.

   ```json
   {
     "node": { "dataDir": "data" },
     "authorization": {
       "policy": "DOCUMENT_PERMISSIONS",
       "admins": ["<account.address>"]
     },
     "workflows": [
       {
         "id": "hello",
         "definition": {
           "trigger": {
             "id": "start",
             "pieceName": "@powerhousedao/piece-core",
             "pieceVersion": "1",
             "triggerName": "manual"
           },
           "steps": [],
           "edges": []
         }
       }
     ]
   }
   ```

   The variables `PH_SWITCHBOARD_AUTH_POLICY` and `ADMINS` set the policy and the administrators without a file.

3. Start the server. Then get a token in a second terminal.

   ```sh
   ph-rs --switchboard-config server.json switchboard
   ph-rs --data-dir data access-token --expiry 1h
   ```

4. Send `Bearer` and the token in the `Authorization` header of a request to `/graphql`.

   ```graphql
   mutation { workflowRuntime { fire(workflowId: "hello") { status error } } }
   ```

A server with `--memory` does not know the identity of the data directory. To let the identity of another machine administer the server, follow [the enrollment](#enroll-a-client-and-synchronize-a-private-drive).

### Run workflow documents

Every server stores and synchronizes documents of the types `powerhouse/workflow` and `powerhouse/connection`. A server runs the workflows in these documents only after you turn it on with one of these settings:

| Where | Setting |
| --- | --- |
| The `--config` file | `"workflowDocuments": true` |
| The environment | `PH_WORKFLOWS_DOCUMENTS=true` |
| `powerhouse.config.json` | `"workflows": { "documents": true }` |

A project from `ph-rs init` has the setting. The server also needs an administrator and a policy other than `OPEN`, as for [the first workflow](#run-the-first-workflow). Without them it starts, logs a message and only stores the documents. `workflowRuntime: false` or `PH_WORKFLOWS_ENABLED=false` turns off the whole runtime.

People draw these documents in [the workflow screens of Connect](connect.md#edit-and-run-workflows), which a site has only if you turn them on.

The document decides what runs, and no change needs a restart:

- **Publish** (`PUBLISH_WORKFLOW`) takes a copy of the draft. Only this copy runs. Later edits change the draft until you publish again.
- **Enable** (`SET_WORKFLOW_STATUS` with `ENABLED`) lets the published version start. The runs of a workflow that is disabled, archived or deleted do not go on after a wait. They end as `CANCELLED` with the error `WorkflowDisabled`.
- A run keeps the version that it started with, and the access of the person who published that version. A run that did not begin yet when you publish a changed version is `CANCELLED`. The next start uses the new version.
- A trigger starts runs only for what happens after you enable the workflow and turn on the setting.
- The address of a webhook stays the same when you publish or disable the workflow. A deleted document loses it.

**Permissions.** The normal permissions of the document apply:

| Access to the document | What it allows |
| --- | --- |
| `READ` | See the runs and triggers, start and rerun the workflow, and read the address of its webhook. A payload that starts a manual workflow must fit the inputs that its trigger declares |
| `WRITE` | Also cancel a run, decide its approvals and [test the draft](#test-a-draft). The right to publish and enable is the right to execute these operations |

**A workflow acts for the person who published it.** The server takes this person from the signature of the last `PUBLISH_WORKFLOW` operation, and only if it verified the key of the account. Steps read and change documents through a connection of the type `REACTOR`, with the access that this person has at that moment. A connection with the access `read` never writes. If nobody signed the publication, or only the server did, the workflow cannot use such a connection.

**A document that a step or trigger creates belongs to the person for whom the workflow acts.** It gets signed permissions with two grants: `run-user` for the address of this person, and `run-host` for this server. Both can do everything with the document. Every server that receives it applies them, also one with `DEFAULT_PROTECTION=false`. Nobody else can read or change the document, not even an administrator, until this person adds a grant. This is also true for a file that a step adds to a drive: the other members of the drive cannot open it. If a step creates a document that already has signed permissions, they stay as they are. Documents that workflows created with an earlier version have no signed permissions, and the workflows of the settings add none.

The grant `run-host` depends on [`REACTOR_AUTH_CONDITIONS`](settings.md#reactor-and-models). It names the key of the server. With `REACTOR_AUTH_CONDITIONS=false` it names the address of the account of the server, as in TypeScript. **So [sign the server in](#keep-the-identity-in-the-store) before its workflows create documents.** Without an account, a server uses an address that comes from its key. Other servers do not accept it as an account, so what its workflows change in these documents later counts only on this server. And after a later sign-in it has another address, and its workflows can no longer change the older documents. A host of your own whose identity has no address adds no `run-host`, and cannot change such a document after it created it. The setting must have the same value on all servers that share a drive. It is on by default here and off by default in TypeScript, so turn it on there or off here.

The publisher must also be able to read every connection document that the workflow uses. Otherwise it does not start, and `reactorAccessDenial(workflowId)` and the log say why. The server checks this again after changes of permissions, and when a run starts and the last check is more than a minute old. While a workflow cannot start for this reason, the server checks it once a minute. A connection document contains only references to secrets. The values stay in the encrypted store of the server, and a synchronized document does not carry them to another server.

A document does not start in these cases, and the log names the reason:

- A workflow of the settings has the same ID. The one of the settings runs.
- The server does not have a piece or block that the published version uses. [Another version of the piece](packages.md#use-a-published-workflow-piece) is enough.
- The published version has a loop without an end, a missing connection or another mistake that no run could finish. A variable with a value that does not fit its type is one such case.

In the last two cases, and if the publisher cannot use a connection, `triggerStates` also shows the trigger of the workflow with the status `ERROR` and the reason.

If several servers share a PostgreSQL database, the server that writes also runs the workflows. The next one takes over with the same workflows and waiting runs. If a drive synchronizes between servers with separate databases, each of them that has the setting runs the workflow. Turn the setting on for only one of them.

#### Test a draft

`testStep` and `testTrigger` use the draft of a workflow document, so you can test it before you publish it. A test acts for the person who starts it, never for the publisher or for the server. This person must be able to change the workflow and to read each connection that the block uses. A step that reads or changes documents has their access.

A test calls the real service once, without the retries of the step. The server keeps the result as a run of the kind `test`, and writes the ID of this run and the time to the document as `lastTest`. The document never gets the output. `stepOutputTree` gives it to those who can read the workflow and every document that the test read. Before the first test, it gives the fields that the block declares. For a block that reads a document, or starts with an operation, these include the fields of the `documentType` and `actionType` in its settings.

A step gets the last tested outputs of the trigger and the steps that it reads. If one of them has no successful test, or changed since, the test does not start and the error names the block. A step that you turned off gives nothing, as in a run. The block gets the real values of its connection and of [secret variables](#secrets-in-workflows), but the result of a test has only the copy without them. So the test of a step that reads such a value of an earlier test fails. Test it in a run of the published workflow. A purge of a document also deletes the tests that read it, and a purge of the workflow deletes all its tests.

Some blocks have rules of their own:

- `testTrigger` of a webhook waits for a delivery to the address from `webhookEndpoint`: up to `timeoutSeconds`, at most 300 seconds, and never longer than [the server may take for an answer](#request-limits). If the published version has a webhook too, and the workflow is enabled, the delivery also starts a run of that version. Otherwise it starts no run. Without a test, the webhook of an unpublished workflow answers 404. `cancelTriggerTest` or a second test ends the wait.
- A delay, an approval and `waitForWebhook` cannot be tested, because only a run can wait.

`blockResolutions` shows for each block of the draft which installed version of its piece runs it, how this version [fits the one that the block names](packages.md#use-a-published-workflow-piece), and which version is the newest here.

#### Check a connection

`connections` also lists the connection documents that the caller can read. `checkConnection` asks the piece whether it accepts the connection, for at most 30 seconds. It needs `READ` and `WRITE` for the connection, because the server writes the result to the document: the status `OK` or `ERROR`, the time, the reason, and the name of the account if the piece gives one. For a connection to the Reactor it checks only the settings. A check does not change a connection that has the status `REVOKED` when the result arrives.

`blockOptions` works for a block that is in no published workflow. It needs `READ` for the connections that the request names, and options from the Reactor have the access of the caller. If the caller cannot read `workflowId`, or the workflow did not synchronize yet, only the list of callable workflows is missing. A request that names nothing the caller can read needs the right to create documents.

#### A workflow that is not here yet

An editor can ask this server for a workflow document that another server or a browser made a moment ago. `testStep`, `testTrigger` and `webhookEndpoint` then wait up to 10 seconds for the document, if the request has a `driveId` and the caller can read this drive. `createSecret` needs no drive and waits for the document in `documentId`. If the document does not arrive, the error has the code `WORKFLOW_SYNCING` and `retryable: true`, and the client can try again. All other requests, and those for a deleted document, get their answer at once.

#### Sign in with OAuth2

A connection document of the type `OAUTH2` needs no entry in the settings. `startOAuth` gives the address where a person signs in, and `oauthAttempt` says how the sign-in stands. `startOAuth` needs `READ` and `WRITE` for the connection, and the person must still have both when the sign-in ends. `oauthAttempt` needs `READ`.

When the provider sends the browser back, the server shows a page and stores nothing yet. The page names the connection and the address of the account that started the sign-in. **Continue** ends it: the server then gets the token and stores it, once and at most 10 minutes after `startOAuth`. Press the button soon, because many providers accept their code only for a shorter time. The editor in Connect opens this page in its window and closes it at the end. If `startOAuth` had a `returnUrl`, the browser goes there.

**Continue only if you started the sign-in yourself.** The browser has no sign-in to this server, so the page cannot check who reads it. If you continue the sign-in of somebody else, their connection uses your account at the service.

The connection names its client in one of two ways:

- A client of its own: `client_id` in the config, and a secret with the name `client_secret`.
- An app of the server: its ID as `oauth_app` in the config. List the app in `workflowOauth.apps`. A sign-in on this computer uses its `desktop` client, and any other one its `web` client or its relay. Everybody who can change a connection document can use these apps, but nobody sees their secrets. List in `tokenHosts` of the app where its secret may go, such as `"tokenHosts": ["oauth2.googleapis.com"]`, or `host:port` for another port than the usual one. The connection document chooses the piece, and some pieces take the host of the provider from the document. So without this list the server refuses the sign-in, and the error names the host. An app without a secret and a relay need no list.

Everybody who can change a connection can also send its own `client_secret` to another provider, as with every other secret of a connection.

**An app with a bad client does not stop the server.** If the file of a client is missing or not usable, or a relay has an address without HTTPS, the server starts without this client or relay. The log has a warning with the name of the app, the file and the reason, and `ph-switchboard --check` prints the same warning. The other apps work. A sign-in with this app fails with the reason. A connection document that signed in before uses its token until the token ends, and a [connection of the settings](#oauth-connections-of-the-settings) stops at once: its steps fail with `connection unavailable`, and the log has the reason. A relay without one of its three fields is still an error of the settings. Correct the file and start the server again. The earlier sign-ins then go on, if the client is still the same. If the app also has a relay, do not sign in again to a connection of the settings before you correct the web client. The new sign-in would go through the relay, and the connection would need one more when the web client is back.

`oauth_scopes` in the config replaces the scopes of the piece. After the sign-in the server writes the scopes that the provider granted to `oauth_granted_scopes`, checks the connection and records the result.

The document only has a reference to the token. The value stays in the encrypted store of this server, and each server that runs the workflow needs a sign-in of its own. The server refreshes the token at most 15 minutes before it ends. If that fails, the old token is used until its end, and then the step fails and asks for a new sign-in. A provider that no longer accepts the sign-in also gives the connection the status `ERROR`. The server refreshes only tokens that its own sign-in stored, and not one that somebody wrote with `rotateSecret`.

The addresses of the provider come from the piece and the config of the connection, so the server applies the [address rules of the pieces](#workflow-limits-and-addresses) to them. It connects to no private, loopback or link-local address unless `allowAddresses` has it, and uses plain HTTP only for the addresses in that list. A redirect is an error, and an answer may take 15 seconds and have 1 MiB. The address of a relay comes from the settings of the server, so it can also be a private one with HTTPS.

### OAuth connections of the settings

A workflow of the settings gets its OAuth connections from `workflowOauth.connections`, and an administrator signs them in with `startOAuth`. The sign-in ends with [the same page](#sign-in-with-oauth2). This connection is for the workflow `orders`:

```json
"workflowOauth": {
  "apps": [{ "id": "shops", "clients": { "web": "client.json" } }],
  "connections": [
    {
      "id": "shop",
      "name": "Team shop",
      "appId": "shops",
      "workflowId": "orders",
      "connectorId": "@acme/piece-shop",
      "authUrl": "https://{shop}.example.com/oauth/authorize",
      "tokenUrl": "https://{shop}.example.com/oauth/token",
      "config": { "shop": "acme" },
      "scopes": ["read_orders"]
    }
  ]
}
```

- `clients.web` is the JSON file of the client that the provider gives you. [In a Worker](worker.md#pieces-of-workflows) it is the name of a secret with this JSON.
- `config` has the fields of the connection. `{shop}` in an address is the field `shop`, and the piece reads it as `auth.props.shop`. Do not put a secret there. If you change a field, the connection needs a new sign-in.
- The piece also gets the whole answer of the provider as `auth.data`, such as `auth.data.team.id`. A provider can answer with any token type. The refresh token is the exception: it stays in the encrypted store, and the piece does not see it.
- The server refreshes the token at most 15 minutes before it ends. If that fails, steps use the old token until its end, and then they fail.
- `connections` shows the status `ERROR` when the provider no longer accepts the sign-in, also while the old token still works. Sign in again to repair it. `MISSING` means that there is no usable token.
- The provider must grant every scope in `scopes`. Otherwise the sign-in fails.
- An earlier version of the server did not keep the whole answer of the provider. A sign-in from then goes on, but `auth.data` has only the fields of later refreshes. If the piece needs others, sign in again.
- A piece that does not declare an OAuth2 sign-in gets only the token.

The status `ERROR` or `MISSING` and a new sign-in count for all workflows of the connection. See [share a secret or a connection](#share-a-secret-or-a-connection).

**Client credentials.** A piece whose OAuth2 sign-in has the grant type `client_credentials` cannot run here. Neither can one with an OIDC sign-in, or with fields of its own that it refreshes itself (`CUSTOM_AUTH` with `refresh`). A server does not start if a workflow of its settings uses such a piece, and the error names the piece. A workflow document that uses it does not start, and `triggerStates` has the reason.

### Share a secret or a connection

Several workflows can use one credential. After you change it once, all of them use the new value.

| Credential | Who may use it |
| --- | --- |
| Connection document | Every workflow document whose publisher can read the connection. It needs no list. A workflow of another publisher does not start |
| Connection in `workflowOauth.connections` | The workflow in `workflowId`, and those in `sharedWorkflowIds` |
| Secret that `createSecret` made | The workflow in `documentId`, and those that `workflowSecrets` lists for this secret |

```json
"workflowSecrets": { "secret://v1:...": ["returns", "reports"] }
```

A workflow that is not on the list is refused. For an OAuth connection the server does not start, and the error names the workflow. For a secret, the step fails with `connection unavailable`. Each workflow on a list must be in the settings, and one on the list of an OAuth connection must use the connection. A change of the list needs a restart, but no new sign-in. Only the workflow in `workflowId` is a part of the sign-in, so keep it when you add others. Whoever may change the secrets of the workflow in `documentId` still changes the value for all.

### Who may use a workflow

This section is about the workflows of the settings. For the others, read [workflow documents](#run-workflow-documents).

An administrator can use every workflow. Give other people access to one workflow with its ID, in `/graphql/auth`. This needs the policy `DOCUMENT_PERMISSIONS`.

```graphql
mutation {
  grantDocumentPermission(documentId: "hello", userAddress: "0x...", permission: READ) { permission }
}
```

| Access | What it allows in the `workflowRuntime` graph |
| --- | --- |
| No token | `health` and `authEnforcement`. `reactorIdentity` and `authConditions` are `null`. |
| A token | The catalog of pieces and blocks, and `host`. The lists of runs and triggers are empty. |
| `READ` | The runs, triggers and samples of the workflow, and its secrets without their values. |
| `WRITE` | Also start, rerun, cancel and test the workflow, decide its approvals, read the address of its webhook, use its connections and add secrets. |
| Administrator | Also the OAuth sign-in of `workflowOauth.connections`, options that a piece reads from the Reactor, and the `/graphql/workflows` graph. |

A grant for the operation `EXECUTE_WORKFLOW` replaces the `WRITE` grants for the actions of the second last row, and `UPDATE_SECRET` does so for secrets. Such a user also needs `READ`.

Only a grant for the ID of the workflow counts. A grant for its drive, `protectedByDefault: false` and the protection setting of the ID give no access. Do not transfer the ownership of a workflow ID: an ID with an owner belongs to a document, and then only administrators can use the workflow.

A run can have data of documents. People see it only if they can also read every document that its trigger names or that a step read. The server records these documents with the run, and passes them on to a rerun, to a called workflow and to the caller that gets its answer. The runs, samples and lists show nothing of a hidden run. If you start a workflow that uses such a document, you get only the status of the run. This rule does not cover the results of index queries, values that a piece stored, and data from outside. Runs with pieces from versions that did not record the documents are visible only to administrators.

A step always has the [access of the workflow](packages.md#use-a-published-workflow-piece) and not the access of the person who started it. A person with `WRITE` can therefore change documents through a workflow that they cannot change directly.

The graph replaces the token in the address of a webhook or a waiting run with `[REDACTED]`. Only `webhookEndpoint` shows the address of a webhook.

### Decide who approves

An `approval` step waits for a decision with `resolveWaitpoint`. Everyone with `WRITE` for the workflow can decide, unless the step has `approvers`. This is a list of addresses, or text with commas or spaces between them. An expression can give either one:

```json
{ "title": "Release", "approvers": "{{trigger.payload.reviewers}}", "reasonRequiredOn": "reject" }
```

An approver also needs `WRITE`. If the setting has a value but gives no address, for example because the expression is empty, the step fails. If such a step waits since an earlier version, nobody can decide it, so cancel the run. `reasonRequiredOn` is `none`, `reject` or `both`, and any other value counts as `none`.

An empty setting counts as not set, as in TypeScript. The title is then "Approval", and the labels are "Approve" and "Reject". An `expiresAfter` that is empty or `0` gives no end.

### Conditions, dates and loops

The `branch`, `router`, `assert` and `loop` steps give the results and errors of TypeScript:

- `EXISTS` and `DOES_NOT_EXIST` accept a value that is missing, for example `{{trigger.payload.reviewer}}` of a payload without a reviewer. With every other operator a missing value fails the step.
- A value of the wrong type fails the step. The text `"7"` is a number for the `NUMBER` operators, and `"yes"` is not true or false.
- `rejectValues` and `allowValues` of `assert` are lists, or one text. A number or `true` in the list matches the same text.

An edge leaves a step on one of the ports of its block: `next` and `error` for most blocks, `true` and `false` for `branch`, `branch_1`, `branch_2` and so on and `otherwise` for `router`, `each` and `next` for `loop`. A run never takes an edge on another port, so the steps behind it do not run, and the run can still succeed. When the run waits or ends, its `warningNotes` have a sentence for each such edge. They name at most 20 edges and give the number of the others. A step that is turned off always goes on at `next`, so an edge on that port gets no warning. Neither does an edge that the run did take, as far as the answer shows its steps.

A date with a time but without a time zone, such as `2026-03-29T09:00:00`, is a local time of the server. Set the `TZ` variable of the server, for example to `Europe/Madrid`, or write the zone into the date: `2026-03-29T09:00:00+02:00`. On Windows the server uses the time zone of the system and ignores `TZ`. A date without a time, `2026-03-29`, starts at midnight UTC. These rules apply to the `DATE` operators, the `until` setting of `delay` and a `date` input of a manual trigger.

A manual trigger can declare the inputs of its payload in `config.inputs`, in a document and in the settings. The server then checks each payload of `fire` and `fireWorkflow`. It changes a value to the declared type, for example the text `"5"` to the number 5, and adds the defaults. If a required input is missing or a value does not fit, it answers with an error that names every wrong input, and stores no run. A rerun takes the stored payload as it is.

A step can read the steps that ran before it:

| The other step | `{{steps.other.output}}` | `{{steps.other.error}}` |
| --- | --- | --- |
| Succeeded | Its output | Fails with `UnresolvedReferenceError` |
| Failed | Fails with `UnresolvedReferenceError` | The error text |
| Is on a branch that was not taken | Fails with `UnresolvedReferenceError` | Fails with `UnresolvedReferenceError` |
| Has `skip` | `null` | Fails with `UnresolvedReferenceError` |

An expression reads a list with `items[0]` or `items.0`, and the number of its entries with `items.length`. In a text, a number has the form of JavaScript, so `5.0` becomes `5`.

To accept a missing value, give another one with `{{steps.other.output || "none"}}`, or write `{{steps.other.output?}}` for `null`.

A quoted text in an expression can use `"` or `'` and can contain `}}`. A backslash takes the next character as it is: `\"` is a quote, `\\` is a backslash and `\n` is the letter `n`. For a new line, put a real line break between the quotes, which is `\n` in the JSON of the workflow. A `{{` without its end is ordinary text. These are the rules of TypeScript. In earlier versions of this port, `\n`, `\r` and `\t` in a quoted text were control characters, `}}` always ended the expression, and a mistake after a `||` was not found if an earlier value was used. Look for these before an upgrade, because a run that goes on uses the new rules, too.

A step whose expression has no value fails with an error name of TypeScript. It is in `errorName` of the step and of the run:

- `ExpressionSyntaxError`: the text of the expression has a mistake.
- `UnresolvedReferenceError`: the value does not exist. With `?` after the path it is `null` instead.
- `UnavailableValueError`: the value existed, but the history did not keep it, for example because it is a secret or too large.

`ExpressionError` remains for the limits that only Rust has, such as an input that is larger than both `inputBytes` and `outputBytes`. Before, Rust also used it for the first and the last name. Change a program that looks for it. Older runs keep the old name.

A loop runs its steps once for each item. Each item starts without the outputs of the item before. After the loop, `{{steps.loop.output.iterations}}` has the outputs of the items, and the steps after the loop can also read the steps of the last item. The list ends at 240 KiB, and then `iterationsTruncated` is `true`. The history of the run has every step.

The body of a loop has one way in, the `each` port. A connection from a step outside, or from the body back to the loop, is refused with the text of TypeScript when the server loads the workflow. The steps after the loop belong on its `next` port. Earlier versions ran such a workflow, but some of its steps ran at the wrong time or never.

A `stop` step in a loop ends the run with success. The loops around it are `SUCCEEDED`, their `iterations` have the items up to this one, and nothing after them runs. If a step fails and has no `error` branch, each loop around it fails and its error names the item, for example `Item 2: Step "send" failed after 3 attempts: 503`. The run has the same error without the item.

A loop has no fixed number of items, but the list must fit in the larger one of `inputBytes` and `outputBytes`, like every other input of a step. A run stops its loops when it reaches `maxSteps` or `journalBytes` of the [limits](#workflow-limits-and-addresses). The outermost loop then fails with the error name `RunLimitExceeded` and a text with the item where it stopped. The run goes on at the `error` branch of this loop, and fails without one. Split a longer list into several runs. An item takes the same time in a long loop as in a short one, also if it waits for a delay, a person or a webhook. In a measurement of a small workflow with 1,000 items on SQLite, the server needed about 17 ms for each item with an approval and about 22 ms for each item with a webhook, for the first 200 items and for the last 200. For this, the server keeps the history of a run that waits in a loop in its memory, with the real values of its secrets, from 64 step records on. It keeps at most 64 MiB of histories, counted as JSON, which need several times more in memory. It drops the oldest first. After a restart, or if the history is not in memory, the next item reads it from the store once. With 1,000 items, this took less than 0.1 seconds. In a rerun, the server also reads the earlier run once after each wait.

An answer of GraphQL does not have every step of a long loop. `run`, `fire`, `rerun` and `workflowRun` show the first 1,000 steps of loop bodies, and also the last step that failed. `iterationsTotal` is the number of all when there are more. The lists of runs show only the steps outside loops, the last 100 waits of each run and, in the `workflowRuntime` graph, the steps of the last item. One answer has at most 64 MiB of payloads, inputs, outputs and errors. A longer value that no longer fits is replaced with the mark that TypeScript uses for values that are too large, and an error is cut.

### Secrets in workflows

A variable of the type `SECRET` holds the reference of a secret, and never the secret. A step reads it with `{{variables.key}}`, for example in a header. Create the secret with an owner that is the ID of the workflow, and put the reference from the answer into the variable:

```graphql
mutation { workflowRuntime { createSecret(documentId: "WORKFLOW", value: "...") { ref } } }
```

```json
"variables": [
  { "key": "apiKey", "type": "SECRET", "value": "secret://v1:..." },
  { "key": "pageSize", "type": "NUMBER", "value": "50" }
]
```

This works the same in a workflow document and in the settings. The server reads the secret each time that the run starts or goes on, so a changed secret applies at once. A run fails if the secret does not exist or belongs to another workflow that does not [share it](#share-a-secret-or-a-connection), and the history has this run with the reason. If the `value` is not a reference, the server refuses the workflow, and its message does not repeat the value.

A `NUMBER`, `BOOLEAN` or `JSON` variable gets its type when the server loads the workflow, so `"50"` arrives as the number 50. With a value that does not fit, a server does not start if the workflow is in its settings. A workflow document then does not start.

**Steps get the real values, and the history does not.** The run history, the samples of tests, the answers of the graph and the log have a copy without these values:

| What is replaced | Mark in the copy |
| --- | --- |
| A field or header with a name such as `password`, `access_token`, `apiKey`, `authorization` or `cookie` | `[redacted:access_token]`, with the name in lower case |
| Credentials in the address or the query of a URL, a `Bearer`, `Basic` or `Token` value, and a text such as `password=...` | The same, with the name in the text |
| Every secret variable and every secret part of a connection that the run used, in any field or text | `[redacted:secret]` |

The rules are those of TypeScript. The user name of a `BASIC_AUTH` connection is no secret, and neither is a URL in the settings of a connection. Values shorter than four characters are not searched for. A token that a step fetched is recognized only by its name or its form. If you copy it into a field with another name, such as `value`, the history shows it. The text of an error is always the copy, also for a step that reads `{{steps.key.error}}`.

A webhook delivery for a piece trigger waits in the database until the trigger has processed it or has failed several times. A waiting delivery is sealed like the values of a run. Without a secrets key, the server stores it without encryption, so the database then has the credentials in its headers in clear text.

**A document in an output is only a reference in the history.** A step such as `document-get` returns a whole document, and the next steps can read all of it. The copies above have this in its place, as in TypeScript:

```json
{ "$documentRef": { "documentId": "...", "documentType": "...", "branch": "main", "revision": { "global": 4 } } }
```

`revision` tells which state the step read. In the editor, a block shows the fields of the document model, and its test reads the document again with the access of the person who tests. The sample that a test of a workflow in the settings leaves keeps the document, and only people who may read it see the sample. Runs of earlier versions keep the documents that they stored.

**After a pause or a restart.** While a run is not finished, the server keeps the real values that it still needs, encrypted with the [secrets key](#configuration-and-services). It deletes them when the run ends, and also with a run that `retentionDays` or a purge removes. If a step needs a value that is gone, for example because the database is a copy with another key, the step fails with `... is unavailable: the run journal holds it redacted`. No step, condition, loop or rerun gets the mark as a value. A program that uses `ph-workflow` without a vault keeps the values in memory, so its runs cannot use them after a restart.

A rerun starts from the history, so it cannot repeat what is not there:

- If the trigger payload had such a value, `rerun` is refused. Start the workflow again. Headers with credentials of a webhook are the exception. They have the value `[redacted]` for the steps too, so such a run can be repeated.
- If a step that the rerun does not repeat had such a value in its output, the rerun fails at this step.
- A step that read a document reads it again, so the rerun works with the state of now.

### Erased documents in workflow runs

When a document is [erased](#an-erasure-that-does-not-finish), the server deletes each run that has data of it, also a run that is not finished:

- Runs in which a step read or changed the document, and runs that got such data from another workflow.
- Runs whose trigger names the document as `documentId`, `driveId` or `parentId`.
- Every run of a workflow document that is erased itself.
- All reruns of these runs.

The samples of tests with data of the document go too. A step that is at work finishes its call, but its result is not stored. If a workflow waits for the answer of a deleted run, it gets an error. The delivery of a deleted run is forgotten as well, so its sender can start a new run with it. A run of an earlier version that did not record its documents is deleted when its data has the ID of the document. Other runs stay. What a piece stored itself and what a step sent to another service also stay.

### Workflow limits and addresses

`workflowLimits` in the Switchboard settings holds the limits. The TypeScript names set the same values:

| Setting | `workflowLimits` | Default |
| --- | --- | --- |
| `PH_WORKFLOWS_RUNS_IN_FLIGHT` | `maxParallel` | 16 runs at the same time, over all workflows of the store |
| `PH_WORKFLOWS_MAX_QUEUED_FIRINGS` | `maxQueuedPerWorkflow` | 100 |
| None | `refusedBytes` | 64 MiB of payloads of [refused runs](#deliveries-that-start-a-workflow), for each workflow |
| `PH_WORKFLOWS_PIECE_MAX_FILE_BYTES` | `fileBytes` | 8 MiB |
| `PH_WORKFLOWS_POLL_INTERVAL_MS` | `pollIntervalMs` | 1 minute |
| `PH_WORKFLOWS_WEBHOOK_RECONCILE_MS` | `webhookReconcileMs` | 15 minutes |
| `PH_WORKFLOWS_WEBHOOK_TIMEOUT_MS` | `webhookTimeoutMs` | 30 seconds |
| `PH_WORKFLOWS_WORKER_MEMORY_MB` | `workerMemoryMb` | [`extensionLimits.workerMemoryMb`](#limit-the-code-of-packages) |
| `PH_WORKFLOWS_WORKER_MAX_REQUESTS` | `workerMaxRequests` | 1,000 calls of a process |
| `PH_WORKFLOWS_EGRESS_ALLOW_ADDRESSES` | `allowAddresses` | None |
| None | `maxSteps` | 100,000 step records of one run. Its loops stop there |
| None | `journalBytes` | 128 MiB of step records of one run. Its loops stop there, and the steps outside loops can use as much again |
| None | `recordBytes` | 256 MiB of step records in memory, for [all running runs together](#the-memory-of-running-workflows) |
| `PH_WORKFLOWS_RUN_RETENTION_DAYS` | `retentionDays` | 30. To keep every run use `0`, or `null` in `workflowLimits` |

A process of a piece works on one call at a time, and serves the next one after it. As in TypeScript, another process replaces it after `workerMaxRequests` calls, or when it uses more than 80 % of `workerMemoryMb` after a call. So a piece that keeps something of each call does not end in the middle of one. On a Worker, an isolate is only replaced after the number of calls, because the platform does not tell its memory.

If a step returns more than `outputBytes`, 1 MiB by default, it fails with the error name `OutputLimit` and the size. The action did its work, so the server does not repeat it by itself, and only its output is lost. To go on, raise `workflowLimits.outputBytes` and start a rerun, which calls the action again. The next step can read an output of any size that this limit allows.

`maxParallel` is a limit for the whole store. Only [one server](#one-writer-for-each-store) can write to a store and execute its runs, so more servers for the same store do not execute more runs at the same time. Set a higher `maxParallel`, or give another server its own store. To limit the runs of one workflow, set `maxParallelRuns` in its policy.

Pieces, and the token requests of [connection documents](#sign-in-with-oauth2), cannot connect to private or loopback addresses. List the ones they need, as IPs or CIDR ranges, in `allowAddresses`. To open an address for one piece only, set `allowAddresses` in that piece's options instead.

As in TypeScript, a piece also cannot listen for connections, use UDP or call the resolver functions of `node:dns`, such as `resolve4`. It gets an `EgressDeniedError`. `fetch`, `node:http` and `dns.lookup` work.

A workflow webhook needs a signature or token scheme. For a sender that supports neither, set the trigger's `scheme` to `none`. The address then contains a random token and works as the credential, so share it only with the sender. Read it from the `webhookEndpoint` field of the `workflowRuntime` graph, which needs `WRITE` for the workflow. It stays the same across restarts.

### The memory of running workflows

A running run keeps in memory what its steps can still read: the last output of each step, the items of the loops that it is in, its payload and what it answered at its waits. It also keeps a short record of each step, without the input and the output. The outputs of former loop items are only in the store, so a long loop needs little memory. A rerun also has the records of the run before it.

`recordBytes`, 256 MiB by default, is the limit for all running runs together, counted as JSON. In memory, JSON with many small values needs several times more. Before each step, a run needs room for what it has and for one more output of `outputBytes`. Without room it waits until another run ends, pauses or needs less. It stays `RUNNING` and keeps its place in `maxParallel`, but it holds no process of a piece. Its deadline still counts. You can cancel it, and a stop of the server or an erasure also ends the wait. A new run also waits while an older one does, so that small runs do not hold back a large one. If all runs wait, the one that began first goes on. So one run alone can use its whole `journalBytes`, also if that is more than `recordBytes`.

If you raise `outputBytes`, raise `recordBytes` too, or fewer runs work at the same time. A [Worker](worker.md) has 128 MB for everything, so set a lower `recordBytes` there if its runs have large outputs. Runs that wait for an answer or a delay do not count here. Their histories have [a limit of their own](#conditions-dates-and-loops).

### Workflows with a schedule

A `schedule` trigger needs a `mode`. Everything that TypeScript refuses is refused with the same text, with one exception: a `cron` without a `mode` still runs, as in earlier versions, and the log has a warning.

| `mode` | Settings | Example |
| --- | --- | --- |
| `interval` | `every` and `unit` | `{ "mode": "interval", "every": 15, "unit": "minutes" }` |
| `cron` | `cron` with five fields, and `timezone` | `{ "mode": "cron", "cron": "0 9 1-7 * 1", "timezone": "Europe/Madrid" }` |

- **A day of the month and a day of the week must both match.** The example runs on the first Monday of each month. Many other cron programs, and earlier versions of this port, run on each day that matches one of them.
- `timezone` is an IANA name or an offset such as `+02:00`. An empty one is UTC.
- When the clocks go back, a time that comes twice runs once, at the first one. When they go forward, a time that does not exist runs as much later as the clocks moved.

### Deliveries that start a workflow

Each accepted delivery of a workflow webhook starts a run, also when an equal one came just before. If the sender repeats deliveries, set `dedupeField` of the trigger to the field with the ID of the event:

| `dedupeField` | Where the ID is |
| --- | --- |
| `"header:x-github-delivery"` | In a header |
| `"body:data.object.id"` | In the body, also in a nested object |
| `"id"` | In the query parameter `id`, or else at the top of the body |

`challengeField` uses the same form. A second delivery with the same ID gets status 200 with an empty body and starts no run, also if its content differs. After `dedupeTtlSeconds`, which is 300 by default, the ID can start a run again. It can also do so when `retentionDays` has removed its run. A delivery without the field starts a run.

The workflow gets all headers with names in lower case, for example `{{trigger.payload.headers.x-github-event}}`. Headers with credentials, such as `authorization`, `cookie` and the signature of the sender, have the value `[redacted]`. The headers that an identity proxy adds with its tokens are left out.

A JSON body that cannot be parsed arrives as text. The headers and the query count against `inputBytes` too. A delivery that is larger with them gets 413.

An asynchronous webhook answers with its `responseStatus`, which is 202 by default, also when the policy `SINGLETON` or `maxQueuedPerWorkflow` refuses the run or the workflow is parked. The run is then `CANCELLED` with the reason. A synchronous webhook answers 409 with this run, or 429 for a full queue. A delivery to a parked workflow does not use up its ID, so the sender can repeat it after `unparkWorkflow`. If `maxQueued` runs of all workflows, 1,024 by default, are in the line and did not start yet, the answer is 503 and the sender can repeat the delivery. Runs that wait for an approval, a webhook, a delay or their next attempt do not count.

The history has a line for each refused run until `retentionDays`, but it keeps only the latest payloads, up to `refusedBytes` for each workflow, 64 MiB by default. A payload below 1 KiB counts as 1 KiB. The oldest ones go first. A run without its payload has the size in place of the content, and no rerun. Payloads of refused runs that a version without this limit stored do not count, and stay until `retentionDays`.

**The webhook of a piece** works in another way. The server stores a delivery, answers 200 and then runs the trigger of the piece, which makes zero, one or more items from it. Each item starts a run.

- An item that is larger than `inputBytes` starts no steps. It leaves a `FAILED` run with the error name `TriggerItemTooLarge` and the size, and `onFailure` applies to it. The item itself is lost, so this run has no rerun. Raise `workflowLimits.inputBytes`, and let the service send the event again. The same applies to an item that a trigger finds when it polls, and to a document event, for example of an edit with a very long text. The other events of the document start their runs. A test of the trigger that waits for an event ends with this reason. TypeScript has no such limit.
- While the workflow is parked, its deliveries wait, and so do the items that a trigger already found. After `unparkWorkflow`, or when you publish a new version, each one starts its run in the order of arrival, with the trigger of the version that is then in use. If you disable or remove the workflow, or its new version has no trigger of a piece, the server deletes the deliveries that wait.
- If 1,024 deliveries of the workflow wait, the answer is 503. TypeScript removes the webhook when it parks the workflow, so its sender gets 404 and the event is lost.

**A polling trigger** asks its service for new items each `pollEverySeconds` and remembers its position, for example the date of the newest item. A poll moves the position, so each item that it finds must get its run. The interval is at least 1 second, as in TypeScript, and at most 100 years. Without `pollEverySeconds`, the piece or `pollIntervalMs` sets it, with the same limits.

- While the workflow cannot take another run, the trigger does not poll. This is the case for `SINGLETON` and `QUEUE` while a run is in the line, works or waits for its next attempt, and for `PARALLEL` while there are `maxParallelRuns` of them. Also a full line of the workflow or of the server holds the poll. `pollNow` then waits too. The items stay at the service, and the next poll finds them. A run that waits for an approval, a webhook or a delay does not hold the poll.
- If one poll finds more items for a `SINGLETON` workflow, they start their runs one after the other. TypeScript cancels all but the first. If you disable or remove the workflow, the items that still wait start no run.
- For a `QUEUE` workflow, all items of a poll go into the line. If one poll finds more than `maxQueuedPerWorkflow` items, the others leave a `CANCELLED` run, as in TypeScript.
- A new version of the workflow with another connection, piece version or `pollEverySeconds` keeps the position. Items that arrived before the change still start their runs. Another piece, another trigger or another field of its `config` starts from the time of the change. So does a workflow that was disabled.
- An item with a date that cannot be read, or that is more than a day in the future, does not change the position. The log has a warning. While the service still lists such an item, each poll finds it and the items after the position again, as in TypeScript. If an earlier version stored such a position, the trigger starts again from the time of its next poll.

### Upgrade a server with workflow runs

Earlier versions stored a run with all its steps in one row. This version stores each step in a row of its own, and converts a run when it next changes. Runs that ended stay as they are and can be read. A run that waits or is in the middle of its steps goes on after the upgrade, and from then on follows the rules above. A condition or a missing value can therefore have another result than before the upgrade.

If a server of an earlier version uses the same PostgreSQL database during the upgrade:

- The new server reads and continues the runs of the earlier one.
- The earlier server cannot read a run that the new one started or changed. It does not execute, change or delete such a run. Its answers that contain the run, including its lists of runs, are errors, and it may not accept decisions about other runs. Its scheduler logs a warning and tries again.
- A run that the earlier server is executing stays with it until it pauses, ends or loses its lease.

So stop the earlier servers soon. A return to the earlier version has the same effect: it cannot read the runs that this version stored.

**The list of the runs that wait.** Earlier versions kept the state of the line and each waiting run in one row. This version gives each waiting run a row of its own.

- The first look at the line after the upgrade moves them, 64 at a time. A server that stops in the middle goes on at its next start. Nothing is lost, and no run starts twice.
- After that, an earlier version cannot read the line. It starts no run, and its log has an error with `waiting`. So to go back, restore a backup from before the upgrade.
- A run that already waits for its next attempt gets its place in the workflow back. If another run of a `SINGLETON` or `QUEUE` workflow works at that moment, both exist until one of them ends.
- The positions of the polling triggers stay.

**Secrets in stored runs.** Earlier versions replaced only the values of connections, also in what the next step got, and stored everything else as it was.

- The graph now hides secrets in the runs of earlier versions too. Their rows in the database, and backups of it, still have them in clear text until `retentionDays` deletes the runs. If tokens can be in there, replace them at their providers, or set a shorter `retentionDays`.
- A run that waits goes on with the values that are stored. The next change of the run stores them without secrets. If a step needs a value that the earlier version replaced with `[REDACTED]`, it fails. Start such a workflow again.
- Do not return to an earlier version while runs wait. It would give the mark to their steps as a value.
- Expressions, texts and programs that look for `[REDACTED]` in a run must look for `[redacted:` now.
- The first start also deletes the runs with data of documents that were erased before the upgrade.
- A typed variable in the settings now has the value of its type, for example 5 and not `"5"`. A server with a value that does not fit does not start. The workflow counts as changed, so its parked state ends.

**The lists of runs.** `runs`, `runsPage` and `waitingRuns` now read a page from an index instead of every run. The filters, the order and the pages are the same as before.

- The first start adds the runs that the store already has to the index. It does this in the background, and 10,000 runs take about a second. Until it is done, a list reads every run as before.
- An index row has the ID, the time, the workflow, the drive and the kind of trigger of a run, and nothing of its data. It goes when `retentionDays` or a purge deletes the run.
- A list reads up to about two index rows for each workflow, drive and kind of trigger that has runs, and then the runs of the page. It also reads the runs in between that the caller must not see, because their data comes from a document that the caller cannot read.
- If you return to an earlier version and it starts runs, the next start of this version builds the index again. If the earlier version only deletes runs, `retentionDays` removes their index rows later.

**Loops and schedules.** Compare the workflows in your settings with these rules before the upgrade. The server does not start with a workflow that it refuses, and the error names the workflow.

- A loop is refused if a step of its body can also be reached from outside the body, or leads back to the loop. Earlier versions ran such steps at the wrong time or never. See [loops](#conditions-dates-and-loops). A published document with such a loop does not run, and the log has the reason.
- A schedule with a day of the month and a weekday now runs only on the days that match both, so on fewer days than before. `0 9 1-7 * 1` was each day from the 1st to the 7th and each Monday, and is now the first Monday of the month. For the old days, use two workflows, with `0 9 1-7 * *` and `0 9 * * 1`. Both run on a day that matches both.
- A schedule needs a `mode`. One with a `cron` and no `mode` still runs, with a warning in the log. A field that TypeScript does not take, such as `5#2`, is refused. See [schedules](#workflows-with-a-schedule).

**The texts of failed runs.** The error of a new run names its step, as in TypeScript: `Step "send" failed: 503` and not only `503`. The error of the step is the same as before, and so are the runs that ended. A program that compares the whole error of a run must use the error of the step instead. A text with a number or an object in it can also change, because `5.0` is now `5`.

### Wait for a workflow run

The server executes a run by itself. `fire`, `rerun` and `testStep` of the `workflowRuntime` graph only wait for the result, so a closed browser or a proxy timeout stops nothing. They answer when the run ends or pauses, at the latest just before `server.requestSeconds` ends. A run that is still at work then has the status `RUNNING` or `PENDING`. Read it later with `run(id)`. `cancelRun` waits in the same way, but answers at once if a step is running. The run ends after that step.

A synchronous webhook waits up to `webhookTimeoutMs`. When the server stops, the waiting requests of the graph get the current status, and a synchronous webhook can still get its answer within `server.drainSeconds`. The running steps finish, and the next start continues the runs.

### Change a workflow that has unfinished runs

A run keeps the definition that it started with, also after you edit the workflow and restart the server. An approval therefore finishes the steps that the approver saw. New runs use the new definition. The server stores a definition while an unfinished run needs it, and deletes it at a start or within an hour after that. Changed access and connections apply at once, also to earlier runs.

If you remove a workflow, its unfinished runs stop. An administrator, and everyone who still has a grant for its ID, sees them in `runs`, `run` and `waitingRuns` of the `workflowRuntime` graph. End one with `cancelRun`, which needs `WRITE`. An answer to such a run is refused. If you install the workflow again, its runs continue within a minute.

Runs from versions that did not store definitions continue only while the installed definition is the one they started with. After an edit, the log names each such run at a start and every hour. Cancel it. It does not hold up the other runs of a `QUEUE` workflow.

### Rerun a failed workflow run

A rerun uses the current definition and does not repeat a step that succeeded, unless the step changed. A step counts as changed if its piece, version, action, `config`, connection or resolved `propertySettings` differ. A new name, timeout or retry does not count. A changed value that the `config` only refers to does not count either, such as a workflow variable or the output of an earlier step. Steps that only read run again.

A loop goes over its items again. A step in it is not repeated if the item, the connections between the steps of the loop, and the step itself are the same.

### Settle a step whose outcome is unknown

When a call times out, loses its worker or returns too much data, or when the server stops during a call, nobody knows whether the call worked. The step then ends as `INDETERMINATE` and the run as `FAILED`. If the process of the piece ended, the error of the step names the package and says how it ended, such as `exit code 3`. The log of the server names the package too. The server does not make such a call again without permission: the retry and the `error` branch of the step do not apply, and `rerun` is refused. When the call fails with an answer, such as an error of the service, both apply as usual.

A step that is safe to repeat never gets this state. It fails like any other step, so its retry and `error` branch work. The first of these that says something decides:

1. `effect` of the step in the workflow. Set `"effect": "IDEMPOTENT"` if a second call does no harm, or `"EXTERNAL"` to be careful.
2. `effects` in the options of the piece, for example `"effects": { "send": "IDEMPOTENT" }`, for all steps with this action.
3. The piece itself. An action with the `classification` `READ` or `SEARCH` is safe, except one that can write to the Reactor. An action with `requireReactor: "read"` is safe, and so is `send_request` of `@activepieces/piece-http` with the method `GET` or `HEAD`.

Every other action of a piece counts as `EXTERNAL`. At a start, the log names each such step that has a retry or an `error` branch.

A piece has one Node process for each call that is at work, as in TypeScript. A call that times out ends its own process, and the other calls continue. One process of each piece waits for the next call for [`idleSeconds`](#processes-of-a-package). The others end about a minute after a busy time. Each needs its own memory, so lower `maxParallel` in `workflowLimits` if the server has little. Calls outside a run, for example for the options of a field in the editor, use at most four more processes of each piece.

To go on after an `INDETERMINATE` step, first look at the target, for example the list of payments. Then an administrator uses `/graphql/workflows`. `path` is the `path` of the step in the run, or its `stepId` if `path` is empty.

```graphql
# It worked. The rerun uses this output and does not repeat the step.
mutation { settleWorkflowStep(id: "RUN", path: "STEP", outcome: SUCCEEDED, output: { id: "42" }) }
# It did not work. The rerun repeats the step.
mutation { settleWorkflowStep(id: "RUN", path: "STEP", outcome: FAILED) }
# Repeat it without knowing. It can do its work twice.
mutation { rerunWorkflow(id: "RUN", delivery: "UNIQUE", repeatIndeterminate: true) }
```

If the workflow goes on from another port than `next`, name it with `port`. A settled run stays `FAILED`. Start its rerun with `rerun` or `rerunWorkflow`. The run keeps who settled the step, when, and the former error. This does not end the parked state of the workflow.

### Retry and timeout of a step

A failed step uses the first retry that is set: its own `retry`, then `policy.defaultRetry` of the workflow, then the `defaultRetry` of the action in the piece. A step with `"maxAttempts": 1` is not repeated. In `policy.defaultRetry`, one attempt counts as not set. `retryOn` limits a retry to errors whose name is one of its entries or whose message contains one. An empty list allows every error, and an empty entry matches none. The time for one attempt is `timeoutSeconds` of the step, then `defaultTimeoutSeconds` of the action, then `stepTimeoutMs` in `workflowLimits`. Until its next attempt, a run keeps its place in the workflow: a `SINGLETON` workflow refuses other runs, and a `QUEUE` workflow starts none. It takes none of the `maxParallel` places of the server in this time, and then goes before the runs that did not start yet. A test of one step uses only the retry of the step itself.

### Act on failed workflow runs

`policy.onFailure` applies to runs that a trigger started. A failed manual run, rerun or step test changes nothing.

| Value | After a failed run |
| --- | --- |
| `IGNORE` | Nothing. This is the default. |
| `NOTIFY` | The server log has an error with the workflow, the run and the reason. There is no other notification. |
| `PARK` | The log has the same error, and the trigger starts no more runs. Runs that it already queued, and later deliveries of a core webhook, end as `CANCELLED` with `WorkflowParked`. Deliveries to the webhook of a piece [wait](#deliveries-that-start-a-workflow). |

You can still start a parked workflow by hand or rerun a run, for example to test a fix. A restart does not end the parked state. A changed definition does. To let the trigger continue without a change, for example after an outage of another service, an administrator calls `unparkWorkflow` at `/graphql/workflows`:

```graphql
mutation { unparkWorkflow(id: "WORKFLOW") }
```

`parkedWorkflows` in the same graph lists the parked workflows. TypeScript has no such call. There you disable the workflow and enable it again.

### Workflow time limits

`policy.runTimeoutSeconds` limits the time that a run is in the queue or works. While a run waits for an approval, a webhook or a delay, the clock stops. After the wait, the run gets the full time again. The pause before the next attempt of a failed step does count. A run that is out of time ends as `CANCELLED` with `RunDeadlineExceeded`.

The limit counts before each step and each pass of a loop. A call that is at work goes on until it ends or reaches the timeout of its step, and its result is stored. If no other step follows, the run is `SUCCEEDED`. Only a step that is [safe to repeat](#settle-a-step-whose-outcome-is-unknown) ends at once when the time is over. A run that this limit ends does not park its workflow.

`policy.maxSuspensionDays` and the `expiresAfter` of a step limit a wait for an approval or a webhook. If nobody answers in time, the run ends as `CANCELLED` with `WaitpointExpired`. That is not a failure, so it does not park the workflow. A delay longer than `maxSuspensionDays` fails its step at once.

## Inspect, retry and replay processors

A processor that throws stops at the failed batch and stays stopped after a restart. Only the deletion of a drive is tried again by each new start. The log has the error, and `/operations` counts the stopped processors in `errored`. Fix the cause, then retry. The failed batch and all later operations are delivered in order.

The list has one entry for each drive and processor. An idle processor writes nothing to the store. Its times and counts have a part for the last minute and a part since the start of the server, and they end with its drive.

With the server stopped, use its own settings file. For [a running server](#maintain-a-running-server), use `--url` and `--token-env` in its place:

```sh
ph-rs --switchboard-config team.json processors list
ph-rs --switchboard-config team.json processors retry PROCESSOR
ph-rs --switchboard-config team.json processors replay PROCESSOR --from 0
```

`PROCESSOR` is a `processorId` from the list, or a `factoryId` for all processors of that factory. A stopped server begins the work when it starts again, and a running one at once. If [several servers share the store](#several-servers-with-one-store), only one of them runs the processors of a factory. While a processor works there, a command on another server fails with `SERVER_BUSY`, and so does one in the first seconds after a crash. The error has the seconds until the lease of the processor ends. Send the command to the server that runs the processor, or try again then. `replay` delivers operations that the processor already had, so use it only if the processor writes by document ID or operation ID. Without `--from`, it starts at the first operation.

On a running server with a restricted policy and `server.inspectionAdmin`, an administrator can send the same requests to `/graphql/inspection-admin`:

```graphql
mutation { inspectionRetryProcessor(processorId: "PROCESSOR") }
mutation { inspectionRerunProcessor(processorId: "PROCESSOR", fromOrdinal: 0, clear: true) }
```

`clear: true` first calls the `clear()` of the processor. It is refused if a selected processor has no `clear()`. The author of a package can also begin a [rebuild with an update](packages.md#update-or-rebuild-a-processor).

**Replay once after an upgrade.** In earlier builds, package processors on a server with the policy `ADMIN_ONLY`, or with `protectedByDefault`, did not receive the operations of protected documents. Positions stay as they were, so these operations are not delivered by themselves. Run `processors replay` for each package processor of such a server.

## Replace a leaked key

Use this guide if somebody else could have read the data directory, a backup of it, or the variables of a server. A package that was not trustworthy is one such case. A server has two keys, and each has its own command:

| Key | What a thief can do with it | Command |
| --- | --- | --- |
| Signing key: `app-key.der` or `PH_RENOWN_PRIVATE_KEY` | Act as this server on every server that trusts it, and sign operations in its name | `ph-rs identity rotate` |
| Secrets key: `secrets.key` or `PH_WORKFLOWS_SECRETS_MASTER_KEY` | Decrypt the credentials of workflows and of the AI gateway, and the secrets of unfinished workflow runs, in a copy of the database | `ph-rs workflow secrets rotate` |

**A server in a Worker keeps running.** Follow [its own steps](worker.md#change-the-keys) in place of step 2. For a native server with the secrets key in a variable, `workflow secrets rotate` also has `--url`.

Without `--url`, both commands need a stopped server, and they refuse while a server has the store open. Give them the same settings file and storage options as the server, because they look for a running server and for protected documents only in the store that you name. They refuse a store that does not exist, but they cannot see that another one is in use. The examples use `team.json` from [above](#enroll-a-client-and-synchronize-a-private-drive).

### 1. Keep access to protected documents

The creator of a protected document is an app key, and nobody can change the creator later. A new key does not get those rights. So before you replace the key, give a wallet account full access to each protected document that this server created:

```sh
ph-rs --switchboard-config team.json document access '<document ID>' set \
  '{"id":"recovery","description":"New owner","effect":"allow","principal":{"address":"<wallet address>"},"capability":{"can":"execute","scope":"*"}}'
```

Use the address of a wallet. The address of a server without a wallet comes from its key and ends with it.

`identity rotate` lists the documents that nobody else could manage, and changes nothing until each one has such a grant. To give them up, add `--abandon-documents`. No command can bring them back.

Edits that this server has not synchronized yet carry the old signature. Synchronize them first, unless the thief could have changed the data on this server.

### 2. Replace the keys

```sh
ph-rs --switchboard-config team.json identity rotate
ph-rs --switchboard-config team.json workflow secrets rotate
ph-rs --switchboard-config team.json identity login
```

- `identity rotate` writes a new `app-key.der`, signs the server out, and revokes the old key in `credentials.json`. It prints the old key as `previousAppKey`. You need it in step 3. The old wallet credential stays as `previousCredential`. It is a public proof of who signed the earlier operations, and no server starts with it. The history stays valid.
- `workflow secrets rotate` encrypts every stored credential and the secrets of unfinished workflow runs again. A server without `secrets.key` does not need it.
- `identity login` signs the server in again with its wallet. A server that uses no wallet skips it. Its account address then changes too, because the address comes from the key.
- If `revokedBindings` is not `0`, this server also accepted requests from its own key. Save the new credential with `identity credential` and approve it with `identity grant`.

If a command stops in the middle, start the server or repeat the command. Either one finishes the change or drops it. The server then has the old key or the new key, never parts of both. A repeated command that only finished the change prints `"resumed": true`. After a crash, the store stays reserved for the stopped command for up to `node.leaseMs`, 30 seconds by default.

**Keys in variables.** `identity rotate` cannot change `PH_RENOWN_PRIVATE_KEY`, and it does not list the protected documents in that case. Check them yourself. The credential in `PH_ACCOUNT_CREDENTIAL` is only valid with the old key, so replace it together with the key. While this variable is set, the command refuses to replace a key in a file too. Save the old credential as a proof for the history, create a key pair, put it into the variable, and remove the old identity:

```sh
ph-rs --switchboard-config team.json identity credential > old-credential.json
node -e 'const c=crypto.subtle;c.generateKey({name:"ECDSA",namedCurve:"P-256"},true,["sign","verify"]).then(async k=>console.log(JSON.stringify({publicKey:await c.exportKey("jwk",k.publicKey),privateKey:await c.exportKey("jwk",k.privateKey)})))'
ph-rs --switchboard-config team.json logout
ph-rs --switchboard-config team.json identity revoke '<wallet address>' '<old app DID>'
ph-rs --switchboard-config team.json identity login
```

For the secrets key, keep the current key in `PH_WORKFLOWS_SECRETS_MASTER_KEY` and put the new one into `PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY`. `openssl rand -hex 32` creates one. Run `workflow secrets rotate`, then move the new key to `PH_WORKFLOWS_SECRETS_MASTER_KEY` and delete the second variable. If the command stopped in the middle and the server refuses its key, repeat the command with both variables. It tells you whether the store has the new key. You can also start the server with both variables and run the command with [`--url`](#maintain-a-running-server). This does not work if [several servers share the store](#several-servers-with-one-store), because each of them has the key in its memory.

### 3. End the old identity on other servers

The new key does not stop the old one elsewhere. Do this on every server that trusted it, while that server runs:

1. Revoke the old key with `ph-rs --data-dir <server> identity revoke '<wallet address>' '<old app DID>'`. For a server with [its identity in the store](#keep-the-identity-in-the-store), use `--url` instead of `--data-dir`. If a Renown service manages the credentials, revoke the credential there.
2. Trust the new key. Run `identity credential` on the server with the new key, and `identity grant` with that file on the other server.
3. Remove the old credential file from `node.issuedCredentials`, add the new one, and restart the server. Do this on your own server too, if it lists its own credential. Operations that a server already stores stay valid. A new server that starts without a backup needs the old file for them. See [Add a replica after a credential ended](#add-a-replica-after-a-credential-ended).
4. Replace the old key in `authorization.purgeAuthorities`.
5. Remove the grants of the old key from the documents: `ph-rs document access '<document ID>' revoke owner`, or the ID of the grant.
6. If the new key signs in with another wallet address, give each connection of your server that signs in a new ID: `id` in `peers`, or `--channel` of `ph-rs sync`. A channel belongs to an address, so the old ID fails with `ChannelOwnerMismatchError`. The new channel synchronizes everything again and stores nothing twice. With the same address, the connections continue without a change.

**Two rights of the old key remain, as in TypeScript.** Revoking a key ends its sign-in, but operations carry their own signature, and only the signer states their time:

- The old key stays the creator of its protected documents. It can still change their access rules.
- A server that keeps revoked credentials as proof of the history still counts a new operation of the old key as one of its wallet account. That is a server with `node.renownDirectory` or `PH_RENOWN_SWITCHBOARD_URL`, or with the old file in `node.issuedCredentials`.

The thief must still deliver such an operation, through a server that accepts it without a sign-in or from another trusted caller. So set `authorization.requireAuthenticatedCaller` on servers that others can reach. If the risk stays too high, move to a new wallet account, remove the grants of the old address, copy protected content to new documents, and delete the old ones.

### 4. Replace what the keys protected

A new secrets key does not help against somebody who already copied the database. Backups and old database files also still open with the old key. So replace the API keys, tokens and OAuth connections at their providers, and store the new values. Do the same with other secrets that the thief could read, such as the database password and `wallet.json` if its password is weak. A wallet account that leaked needs a new wallet.

Then create a new backup, and delete the old ones when you no longer need them.

## Backup and recovery drill

Stop the profile's writer. Keep all configuration, model packages and credentials needed to replay its history available. Use a private directory outside version control. With `team.json` from above, create a new snapshot directory.

```sh
ph-rs --switchboard-config team.json doctor
ph-rs --switchboard-config team.json backup ./snapshot
```

The snapshot holds the store in `store.jsonl.gz` and all available attachment objects. The command streams and verifies bytes even for configured S3 or external file directories. A missing or corrupt object fails the operation. On Linux and macOS only your user can read a new snapshot folder. `restore` warns about one that every user can read. Checksums detect accidental corruption. Authenticate and protect the archive independently.

**Treat the snapshot like a password.** It has the documents, the permissions, the sessions and the accepted credentials of the server, and its secrets in encrypted form. It does not have these, so save them apart:

- the application key
- the secrets key, without which nobody can decrypt the secrets
- [the tables of packages](#back-up-the-tables-of-packages)
- the settings and the other files of the data folder

1. Prepare a new server configuration named `recovery.json`. Set a **different, empty** data directory and attachment destination. Keep the model settings, including `node.examples` if the store has example documents. When using PostgreSQL, also point to a separate empty database and check for URL overrides in the environment. Leave peer connections and external effects off.
2. To recover the original application identity, restore its private `app-key.der` using the deployment's key recovery procedure **before the first start**. Restore applicable `member.json`, `credentials.json`, keystore, historical proofs, approved packages, external databases and secret keys separately. With [the identity in the store](#keep-the-identity-in-the-store), the snapshot already has the account and the accepted credentials. With another signing key, `restore` leaves the account out, because its credential belongs to the first key. Never start two independent writers using a cloned application identity. A rehearsal can use a new key.
3. Run the recovery commands below. The CLI verifies snapshot integrity, all file digests and a replay on a temporary store before importing the database. The temporary store is in the data directory. It needs twice the space of the restored one for a while. A snapshot that is cut or changed is refused, and the store stays empty. The CLI refuses an occupied store. During a retry it revalidates any existing attachment before using it. `sameIdentity: false` means a different signing DID, and `null` that the input does not name one. Re-enroll a replacement identity before reconnecting.
4. Compare authorized reads, drive memberships, held work, file bytes and the reported head. Reconcile outboxes and pending processors before enabling external effects. The first exchange with each server that this one follows opens a new channel there and compares the whole history, so both sides also get the edits from after the backup. No later start repeats that. The old channel stays at the other server. It never confirms an erasure there, so each erasure that it still has to hear of waits until `privacy.markerGraceMs` ends, 7 days by default. **The edits that clients sent to this server after the backup do not come back by themselves**, because the server confirmed them. The server and its clients say so at the next exchange. See [how to bring them back](#a-server-with-an-older-copy-of-its-data). If a server has another key than at the time of the backup, its exchange fails with `ChannelRestoreRefusedError`. Check its address, or connect with another channel name. Old backups may contain data since purged. Apply current erasure records before restoring access.

```sh
ph-rs --switchboard-config recovery.json restore ./snapshot
ph-rs --switchboard-config recovery.json doctor
ph-switchboard --config recovery.json --check
```

Both commands read and write the store in parts, so their memory does not grow with the history. With 500,000 signed operations in 500 documents, a database of 884 MB, the backup needed 66 MB of memory and the restore 86 MB. The archive had 148 MB. The check before a restore keeps the current state of all documents in memory, so many large documents need more. [One command](qualification.md#measure-a-backup) repeats the measurement on Linux. Hypercore is an exception, because it always holds the whole store in memory. Keep database-native recovery procedures for large installations and rehearse them with the same identity and object inventory.

`restore` also reads these, besides the folder of `backup`:

| Input | Attachments |
| --- | --- |
| A folder that an earlier version of `ph-rs` wrote, with `manifest.json` and `store.json`. This needs memory for the whole store | In the folder |
| Only the file `store.jsonl.gz` | Not in it |
| The SQLite file of a [Worker](worker.md), from `cf durable-objects export`, or `reactor.sqlite3` of a stopped server. `restore` refuses the file of a Worker whose [old operations are in its bucket](worker.md#old-operations). Use `ph-rs backup --url` for that one | Not in it |
| A folder with `store.jsonl.gz` or, for the SQLite file, `store.sqlite3` | In the folder `attachments` beside it, also with [the names of a Worker](worker.md#the-attachments-of-a-moved-store) |

If the input has no attachments, `restore` looks for each file in the place that the new settings name. `missingAttachments` in its answer counts the ones that are not there. The store works without them, and only their downloads fail. Copy them from the earlier folder or bucket to the same names, `content/`, the first two characters of the digest, `/` and the digest.

### Back up a server that runs

With `--url`, `ph-rs backup` reads the store of a running server and writes one file. The server needs no stop, and the archive is the state of one moment. The account of the token must be one of `authorization.admins`.

```sh
export TOKEN=$(ph-rs access-token --expiry 1h)
ph-rs backup ./store.jsonl.gz --url https://documents.example.org --token-env TOKEN
```

The file has no attachments, and the command says how many there are and where. For a native server, copy its attachment folder, which is `attachments` in the data directory unless the settings name another, as `attachments` beside the file. Then `restore` reads the folder that has both, as it reads a snapshot. The log of the server names the account of everybody who took an archive.

- Only one archive is read at a time. Another request gets status 503 and `SERVER_BUSY`.
- With PostgreSQL, the archive keeps one transaction and one connection open until its end. The server ends it if the client reads nothing for a minute.
- `ph-rs restore --url` fills only a new [Worker](worker.md#back-up-and-move-a-store). For a native server, stop it and restore on its computer.

Behind the command is the route `/operator/archive`. `GET` gives the archive. `PUT` takes parts of one, with the query parameters `position`, the number of lines before the part, and `digest`, the digest of these lines. The answer has the same two values for the next part, and `head` after the last one. A request without a body only asks for them. **To a new Worker, the first such request already means that an archive comes**, and it then waits for one.

### Change a group

A document can give a right to all members of a group. A new member has the right at once, and a removed member loses it at once: each read and each new edit uses the present members.

A change of a group can also decide again about earlier edits. For example, a peer sends the removal of a member late, and the member edited a document after that time. These edits then no longer count. The server checks the documents that name the group in the background, after the edit of the group is done and its events are out:

- Until the check of a document is done, its state still has the edits that no longer count. This includes a grant that the removed member gave to somebody in such an edit. A new edit of the document does not wait for the check. It decides everything again itself.
- The work survives a restart. After a failure the server tries again until it succeeds, with pauses of up to one minute. A command of `ph-rs` that opens the store itself does this work before it ends.
- The check reads the history only of documents with an operation that is not older than the change. A new name of a group causes no work in other documents.
- As in TypeScript, the server then appends the first edit with another decision, and all later ones of its scope, to the history again. So the document gets a higher revision without a new edit, and every [processor of a package](packages.md#write-a-processor) receives these edits once more with the state that counts now. The document keeps its place in lists that sort by the last change. The same happens when a late change of the permissions of a document decides again about its edits.
- A workflow starts no second run for an edit that the history gets again. An edit that did not count before and counts now starts its first run. An edit from before somebody enabled the workflow never starts one.
- An update of the server alone appends nothing to the documents. `ph-rs rebuild` compares each document with its history and appends what the history lacks. Processors then receive it.
- **The cost is the history after the change.** A change with an early time appends all later edits again, in each document that names the group and where a decision changed. If somebody removes a member and adds the same member again, both with an early time, the edits are appended twice, and nothing makes the history shorter again. Each processor also receives them. In the background, the check gives way to edits for up to 0.25 seconds before each document, and rests afterwards for 0.1 seconds for each 1,000 appended operations. After each group, the log of the server has a line with the number of documents and operations. With SQLite on a laptop, the check of one document with 4,000 edits takes less than a second.
- One document can get 10,000 operations again at once, and 4 MiB of them as JSON, which is about 4,000 signed edits. The limit is for all scopes together. If more follow, the scope that is too long stays as it is in the history, and the log of the server has a warning with the document. The document itself is right, for reads, permissions and peers. But whoever follows the history does not learn the new decision:
  - A processor gets no correction, and the stored operation keeps its earlier `deniedReason`. A package that reads that field in the history, or that uses `replayState: "operations"`, still takes a refused edit as valid, or the other way round. [Replay the processors](#inspect-retry-and-replay-processors) that write `resultingState`. A replay does not repair one that uses the field.
  - An edit that did not count before and counts now starts no workflow. Start it by hand if necessary.
  - Each late edit of the document reads and replays the whole history.
  - `ph-rs doctor` names the document in a line that starts with `Note:`.

### Check a store

Stop the server and run `ph-rs doctor` with its settings, or [use `--url`](#maintain-a-running-server) while it runs. The command reads every operation, replays every document and compares the result with the stored records. It repairs nothing, and it does not create a store that is missing. A sound store gives a JSON report and exit code 0.

A line that starts with `Warning:` is not a problem of the store. It names a document with a time such as `2026-01-02T03:04:05+02:00`, which earlier versions accepted. This server reads and syncs the document, and a TypeScript server refuses it.

A line that starts with `Note:` is no problem either. One of them counts the documents whose history lacks a decision of today, and names the first five. These documents are right, but [processors do not know the new decision](#change-a-group). `ph-rs rebuild` appends it, if not too many operations follow. A store of an earlier version can have many such documents.

The report has the version of the tables in `schemaVersion`. A store of an earlier version of `ph-rs` can need migrations. The command does not run them. It prints their names, checks no document and exits with code 1:

```json
{
  "pendingMigrations": ["0005_purges_in_pages"],
  "schemaVersion": 4
}
```

[Back up the database](#backup-and-recovery-drill) with its own tools, because `ph-rs backup` opens the store and migrates it. Then start the server, which runs the migrations, stop it and run `ph-rs doctor` again. A store in Hypercore or in memory has no such version, and its report has neither field.

Add `--attachments` to read every attachment too, and to compare its contents with its hash. A server compares only the size when it sends a file, so only this option and `ph-rs backup` find a file whose bytes changed. The command prints the hash of each file that is lost or changed. In the default storage, the file is `content/ab/abcdef...` in the folder of the attachments, where `abcdef...` is its hash. This is the folder `attachments` in the data directory, or `attachments.directory`. Copy the file there from a backup. Or delete it and upload it again. If a changed file is still there, the server answers that it already has the file. A line with `could not be read` does not mean that the file is damaged. The storage gave an error, so repair that and check again. This option also reads the files of a bucket. It does not work with `--url`.

If something is wrong, the command checks the rest of the store too, prints one line for each problem and exits with code 1. A line names the document and its branch. If one operation is the cause, the line also names the scope and the index of that operation:

```text
Error: found 2 problems:
  document 5b0…, branch main, operation 1 of scope global: the operation is missing
  document 91c…, branch main, operation 4 of scope global: the saved hash of SET_GOAL is "bad", and the replay gives "Xk…="
```

* **The head, the read view, a keyframe, a link or an index differs from the replay.** The operations are sound. Run `ph-rs rebuild` and check again.
* **A record is damaged.** The line names the namespace, and the document if the record belongs to one. `ph-rs rebuild` calculates damaged heads, read views, links and indexes again from the operations. If it cannot repair a document, for example because its operations are missing too, it goes on with the others, names this one at the end and exits with code 1. A head that an earlier version wrote can have the only copy of the accounts that signed the operations. So a start never replaces a damaged head. If the head of a document was damaged and some of its signed operations have no account, `ph-rs rebuild` prints a warning with this document. If its head was from an earlier version, restore a backup. For the position of a processor, run `ph-rs processors replay ID`, which delivers all operations to it again. The next start of the server writes a damaged `runtime.checked` or `sync.manifest` again. For a record in `sync.quarantine`, the line also names the document, and says how to give up the operations that wait for it. For every other record, restore a backup of the store. If the settings in `reactor.settings` are damaged, the command ends there and checks nothing else. `ph-rs backup` copies no store with a damaged record, because the copy would lack it.
* **An operation is missing or its signature is wrong.** The document cannot be replayed. Restore a backup of the store. For a group, see [Open a group again](#open-a-group-again).
* **The saved hash of an operation is wrong.** The replay does not use this hash, so the document is correct. The same line appears for one more cause: the reducer of an application changed without a new version of its model. A restore and an import accept such a store and only log the hash.

The command compares the operations that count now. It does not compare the hash of a row that a later reorder replaced. A late operation in another scope can change the state behind rows that are stored already. These rows keep the hash of the time when they were written, and the command takes that into account. A change of a group can decide again about earlier operations of a document. If the history does not have them again, the command does not compare the hashes after such an operation. `ph-rs rebuild` then writes them to the history. It also leaves out the hashes that [the new decision about an upgrade](#storage-growth-and-cleanup) replaced.

A line that starts with `Note:` is not a failure either. It names a document that still waits for a check after [a change of a group](#change-a-group). The next start does this check.

A line that starts with `Warning:` is not a failure. The saved hash differs, but an earlier version of the reducer could have written it, for example before a `rebuild`, or in a document-drive of an early build.

### Open a group again

After an upgrade, the server can have a group that it cannot replay, because the store does not answer or a row is damaged. Nobody knows the members of such a group, so it is closed:

- A direct read or an edit of a document that names the group fails with `GroupClosedError`. Lists and subscriptions leave the document out, and so does the sync with other servers. All other documents work. A peer that has the document learns about its deletion after the group opens, and an erasure waits for that peer until its time limit.
- A read of the group itself still shows the members of the earlier version, without a sign. They have no rights. The log and `ph-rs doctor` name the group.
- Received operations of a document that names the group wait in a [dead letter](#repair-one-document-of-a-channel).

What to do, in this order:

1. **Wait a few minutes.** The server tries the group again by itself, at first after less than a second, and then at most once a minute. In a Worker, the pause between two attempts grows up to one hour. When the replay works, the log says `the group has its members again`. The documents are then in the lists again, and sync sends all of their operations.
2. **Run `ph-rs doctor`** if the group stays closed. It names the operation that is damaged or missing.
3. **Restore a backup of the store** from before the damage. The next start replays the group.
4. **If there is no such backup, erase the group.** An administrator of the server does this with [`requestErasure`](#erase-documents). The group needs no deletion first, and documents can still name it. This also erases the group on the servers that follow this one and trust its key for erasures.

After an erasure, the documents that name the group take edits again, and their other permissions count as before. Nobody has a right from the erased group, and its rules that deny something have no effect. Edits that only the group allowed no longer count. Create a new group, add its members, and change the permissions of these documents to the new group.

### Clean up keyframes

`ph-rs keyframes` removes the keyframes that the retention of `node.keyframes` does not keep. It works on a running server, which needs `server.inspectionAdmin` and a policy with administrators. Sign in as one of the administrators with `ph-rs login`, or set `PH_ACCESS_TOKEN`.

```sh
ph-rs keyframes preview --url https://docs.example.org
ph-rs keyframes clean --yes --url https://docs.example.org
ph-rs keyframes reclaim --yes --url https://docs.example.org
```

| Action | Effect |
| --- | --- |
| `preview` | Counts what `clean` would remove, and removes nothing |
| `clean` | Removes the keyframes. It needs `--yes` |
| `status` | Prints the last run |
| `cancel` | Stops the run |
| `reclaim` | Gives the free space back to the disk. It needs `--yes`, and it blocks writes for a time |

`--json` prints the answer of the API. The command exits with code 1 if a run fails or stops early. Without `--url` it uses the port of the settings file, then the one of `powerhouse.config.json`, on this computer.

### Empty a store

No command empties a store, so that nobody deletes documents by mistake. **This deletes every document. [Create a backup](#backup-and-recovery-drill) first if you can need them again.** Stop the server, and then:

- **SQLite**: delete the data folder of the server, which is `node.dataDir`. This also deletes the app key, so the server gets a new identity. To keep the identity, keep `app-key.der` and delete the rest.
- **PostgreSQL**: drop the whole database and create it again. If other programs use the database, drop only the schema of the store, for example `DROP SCHEMA public CASCADE; CREATE SCHEMA public;`, and the schemas of [packages](#store-the-tables-of-packages), whose names start with `package_`. This also deletes every other table in these schemas. Then delete `attachments` in the data folder, which has the uploaded files. The app key stays there.

Files in S3 or in another configured folder stay. Delete them in that place.

The next start of the server creates an empty store. Other servers and browsers keep their copies of the documents, and a peer sends its copy again when it syncs.

### Back up the tables of packages

`ph-rs backup` does **not** include the [tables of packages](#store-the-tables-of-packages). Back them up with the same server stopped:

- For PGlite, copy `package-databases` from `node.dataDir`.
- For PostgreSQL, dump the schemas of packages, for example `pg_dump --schema='package_*' "$DATABASE_URL"`. A dump of the whole database also has them.

Restore them before the first start of the recovered server. The snapshot has the positions of the processors, so a processor does not deliver old operations again by itself. Without a copy of the tables, run `processors replay` for each processor that writes tables. Data that a subgraph wrote itself exists only in your copy.

[In a Worker](worker.md#tables-of-packages) the tables are always in PostgreSQL. They have the position of each processor too, but only for the object that wrote it. So clear and replay the processors after each restore, and after a move of the store if the tables are not in the same database.

### Add a replica after a credential ended

With `node.requireCredentials`, a server asks for the credential of each signer when it first stores an operation. It keeps the operation after that, also when the credential expires or is revoked. A new server that synchronizes from a peer asks again. Renown's REST service (`PH_RENOWN_URL`) answers only for active credentials, so the new server refuses the old operation with `SIGNER_UNAUTHORIZED`. The document of that operation waits on the new server, also when other people edited it later, and all other documents arrive. TypeScript refuses the operation too, but it continues with the next ones of the document.

The new server cannot use the time in the operation instead. Only the signer states that time, so a revoked key could sign a new edit with an old date.

Start the new server from a backup:

1. Back up an existing server and restore it into the new server as described above. Give the new server its own application key.
2. Start the new server with its peers. A peer can send the old operations again. The server accepts the ones that it already stores, also when Renown no longer knows their signer.
3. Compare the heads and some documents of both servers.

There are two alternatives:

* Set `PH_RENOWN_SWITCHBOARD_URL` instead of `PH_RENOWN_URL`. That service also returns expired and revoked credentials, so a new server can start from its peers.
* If you still have the signed credential file, add it to `node.issuedCredentials`.

A new server that already has waiting documents tries them again when it restarts with one of these settings.

Both accept every operation of that key for that account, whenever the key signed it. TypeScript does the same with its Switchboard source. If the key was stolen, use a backup.

## Move one collection between servers

Use a quiet collection with every writer under your control. Replicate to an isolated candidate using the normal channel. Define a closed set of model versions. A minimal `scope.json` looks like this.

```json
{
  "drive": "<canonical drive ID>",
  "models": { "powerhouse/reactor-drive": [1], "lab/sprint": [1] },
  "include": [],
  "pageSize": 100
}
```

```sh
ph-cutover --profile scope.json \
  --primary "$PRIMARY_REACTOR" --candidate "$CANDIDATE_REACTOR" \
  --primary-auth-env PRIMARY_HEADER --candidate-auth-env CANDIDATE_HEADER
```

Use full GraphQL Reactor endpoints and provide complete authorization header values through the named variables. Omit the two auth options for open loopback fixtures. The CLI compares observable state, history and relationships. Its output is a checkpoint. Traffic stays where it is.

For a controlled switch, route write admission through [`ph_cutover::Gate`](../crates/ph-cutover/src/lib.rs) with a separate durable journal. Fence other writers, settle tickets, freeze the current epoch, drain both peers, pause effects and compare again. Record attachment inventories, permission evidence and purge fences independently. Rehearse reverse replay before enabling writes. The gate requires that evidence and a fresh match to switch. To roll back, freeze, replay the Rust-only tail to the original endpoint, compare again and switch at the new epoch. If any check fails, keep writes frozen. See the [two-way cutover scenario](../interop/cutover.mjs).

