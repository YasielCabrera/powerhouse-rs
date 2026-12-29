# Find the cause of a problem

Look for the message or the symptom. Each row names the cause and the next step, and links to the guide with the details.

Three commands help with most problems of a server:

```sh
ph-switchboard --config team.json --check   # test the settings, the store and the packages, without a listener
curl http://127.0.0.1:4001/ready            # what a running server is missing
RUST_LOG=debug ph-switchboard               # more details in the log
```

## The server does not start

| Message | Cause | What to do |
| --- | --- | --- |
| `could not acquire the writer lease of …` | Another process has the store. The message names the process and the seconds that are left | Stop that process. If it [crashed](operations.md#a-start-after-a-crash), wait until the lease ends. For a document command, add `--url` to [use the running server](operations.md#work-with-a-running-server). Never delete the lease. See [one writer for each store](operations.md#one-writer-for-each-store) |
| `port 4001 on 127.0.0.1 is in use`, or `Address already in use` | Another program has the port | Stop it, or select [another port](operations.md#a-port-that-is-in-use) with `--port` |
| `an OPEN server on a network address lets everybody read and write` | The server has no sign-in and listens on more than this computer | Turn on [a policy with sign-in](operations.md#choose-the-trust-boundary) |
| `… is a PGlite folder, the format of a TypeScript server` | The store belongs to the TypeScript server | Use another folder, and [import the documents](moving.md) |
| `… has the documents of a TypeScript reactor` | The same, for PostgreSQL | The same |
| ``missing field `bindings` ``, `this program is too old for the store`, or `this program cannot use the store` | A newer version already used the store | Use the newer version, or restore a backup. See [migrations](#after-an-upgrade) |
| `these settings give everyone access to documents that were protected` | A setting changed, or a settings file or `.env` is missing | Restore the file. If you want the change, read [change the access settings](operations.md#change-the-access-settings) |
| `unknown field …` | The settings file has a name that does not exist | Compare it with [the settings](settings.md#settings-file) |

## A package does not load

| Symptom | Cause | What to do |
| --- | --- | --- |
| `PackageNotApprovedError` | A server never downloads packages. An operator approves each one | Run [`ph-rs install NAME`](packages.md#install-a-package-in-a-project), or [`ph-rs package add NAME`](packages.md#add-a-published-package-to-a-server) for a server without a project, on the computer of the server. Then call `reloadPackages`, or start the server again. For a server in a Worker, use [`ph-rs install NAME --url`](packages.md#install-a-package-in-a-server-without-folders) |
| `active package pin changed` | The files of the package are not the approved ones | If you changed them, approve the package again. If not, find out who did |
| `… has no approved manifest, so this server runs without it` | A host file names a package that is not approved | Run the command in the message |
| A subgraph is missing, and the server runs | It failed to load, or it conflicts with another one | Read `omittedSubgraphs` in `/operations`. See [packages that fail at startup](operations.md#packages-that-fail-at-startup) |
| `has document models of the earlier format only` | This port runs code-first models | The author converts the models with `ph migrate --document-models` of the TypeScript CLI and publishes a new version |
| `the package … runs without its …` | A part of the package could not load when it was installed | Read [what the command leaves out](packages.md#when-a-part-of-the-package-does-not-load). Install a version in which the author repaired it |
| A document is read-only, with `ModelUnavailable` | The server has no model for its type | [Install the model](operations.md#models-that-change-or-disappear) and start again |

## Requests are refused

| Answer | Cause | What to do |
| --- | --- | --- |
| `UNAUTHENTICATED` | The token is wrong or too old, lasts too long, or is for another server | Get a new one with `ph-rs access-token`. See [which tokens a server accepts](operations.md#which-tokens-a-server-accepts) |
| `UNAUTHENTICATED` with a new token | The server cannot confirm the account | Check `PH_RENOWN_URL`. For development, [approve your own identity](operations.md#develop-without-a-renown-service) |
| `TRUST_UNAVAILABLE` with status 503 | The sign-in service does not answer, or the server has no place for its answer. So nobody can check the token, or the signer of an edit | Keep the token and try again. The log of the server names the reason. See [an outage of the sign-in service](operations.md#an-outage-of-the-sign-in-service) |
| `HOST_NOT_ALLOWED` | The request uses a name that the server does not know | Set `PH_SWITCHBOARD_PUBLIC_URL` or `PH_SWITCHBOARD_ALLOWED_HOSTS`. See [addresses, browsers and proxies](operations.md#addresses-browsers-and-proxies) |
| A document does not exist, but you know that it does | The account has no permission. The answer is the same in both cases | Ask for a grant. See [what anonymous callers can read](operations.md#what-anonymous-callers-can-read) |
| `AmbiguousIdentifierError` | The text is the ID of one document and the slug of another one from a peer | Open the other document by its own ID, and give it another slug |
| Status 503 on everything except `/health` | The server waits for its store or its database | Wait. The log names the reason |
| Documents do not arrive on another server | A peer refused them, or it is away | [Find out why a peer does not sync](operations.md#find-out-why-a-peer-does-not-sync) |

A Connect page has [its own messages](connect.md#when-the-workspace-does-not-open).

## After an upgrade

A server converts its store at the first start of a new version. It needs no command, and it continues after a crash. **An earlier version cannot open the store after that**, so [make a backup](operations.md#backup-and-recovery-drill) first. Stop every process of the earlier version before you start the new one. `ph-rs doctor` prints the version of a store and [checks its documents](operations.md#check-a-store).

`SKIP_DB_MIGRATIONS` has no effect, because an old store does not work with new code.

## A build fails

| Message | Cause | What to do |
| --- | --- | --- |
| `this build needs the Rust target wasm32-unknown-unknown` | Models and editors for the browser are WebAssembly, and `rustup` installs that target only on request | Run `rustup target add wasm32-unknown-unknown` in the folder that the message names |
| `can't find crate for core` or `std`, for `wasm32-unknown-unknown` | The same. The compiler can also come from another source than `rustup` | Run the same command. If `rustup which rustc` and `which rustc` differ, put `~/.cargo/bin` first in the `PATH` |
| A message with `npm ci --ignore-scripts` | A command needs files of the SDK that npm installs | Run the command in the folder that the message names. See [commands that need files of the SDK](install.md#commands-that-need-files-of-the-sdk) |
| `the browser app needs the Connect UI` | Rust does not build the pages of Connect | Give it [a shell of Connect](connect.md#reuse-the-connect-shell) |
