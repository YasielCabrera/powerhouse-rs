# Commands of `ph-rs`

`ph-rs` uses the command names of the TypeScript CLI. A name means the same in both, and a feature that only Rust has uses another name. The reference is `clis/ph-cli/COMMANDS.json` and `clis/ph-cmd/COMMANDS.json` of the pinned version. A test compares this page and the program with [a copy of the names](../crates/ph-cli/tests/fixtures/typescript-commands.json), and fails when a command has no row.

`ph-rs COMMAND --help` lists the options. The commands print JSON, except where this page names another output.

## Commands of TypeScript

- **Same**: the command does the same job. It can lack options of TypeScript.
- **Different**: the command has the same purpose, and the row names what differs.
- **Not yet available**: the command fails with exit code 2 and names the closest one.
- **Not applicable**: a Rust project does not have what the command manages. It fails in the same way.

An option that Rust does not have is an error. A test compares the options too, and [its list](../crates/ph-cli/src/names.rs) has a reason for each one that is missing.

| Command | Status | In Rust |
| --- | --- | --- |
| `init` | Different | `ph-rs init my-app` or `ph-rs init --name my-app` creates a Rust project in `./my-app`, with a CI workflow, a Dockerfile, a pinned compiler, lint settings and `AGENTS.md`. It writes no license, because the author chooses it. It needs a name, because it asks no questions. `--template` selects notes or the tracker, and `--sdk` a checkout of the SDK. Without it, the project depends on [the commit that `ph-rs` was installed from](install.md#what-the-project-depends-on) |
| `generate` | Different | Each command below works on a Rust project, in the folder of `--project` |
| `generate all` | Not applicable | Each command writes complete code. `ph-rs generate index` refreshes the indexes after you rename a module |
| `generate document-model` | Different | Also `generate doc`. It writes the Rust source of a model and its cases. It reads no `.phdm` file. `--type` sets the document type |
| `generate editor` | Different | It adds an editor to the native app. `ph-rs generate web-editor` adds one to Connect |
| `generate app` | Different | It writes a drive app for Connect in Rust, with Yew, that lists the documents of the drive and opens them. An app has no settings such as `--document-types` |
| `generate processor` | Different | It keeps one row for each document of a model |
| `generate subgraph` | Different | It counts the documents of a model |
| `generate piece` | Different | It writes a piece in Rust, which the server of the project installs. There is no `--auth`. See [Pieces](applications.md#add-a-piece-for-workflows) |
| `generate piece-action` | Different | `--piece` selects the piece. Set the timeout, the retries and the effect in the code |
| `generate piece-trigger` | Different | `--piece` selects the piece, and `--strategy` is `polling` or `webhook` |
| `generate migration-file` | Not applicable | A generated processor keeps its rows without a migration file |
| `generate connect-routes` | Not applicable | `ph-rs connect build` makes the routes |
| `generate desktop-shell` | Not applicable | A new project has a desktop app. `ph-rs bundle` packages it |
| `generate hosts` | Not applicable | The [apps of a project](applications.md#run-the-apps-of-a-project) need no host files |
| `vetra` | Not yet available | `ph-rs run switchboard --watch` and `ph-rs run connect --watch` run the [apps of a Rust project](applications.md#follow-the-source) and follow its source. `ph-rs dev --watch SOURCE` does the same for a TypeScript package |
| `connect` | Different | The group has `build`, and `shell`, `pack` and `inspect` of Rust alone |
| `connect studio` | Not yet available | Use `ph-rs run connect --watch`. Open pages load again after a change |
| `connect build` | Different | `ph-rs connect build PROJECT -o SITE.zip` writes one archive. The settings come from `powerhouse.config.json` and not from options. See [Ship a Connect application](connect.md) |
| `connect preview` | Not yet available | Use `ph-rs run connect`. With `--watch` it also follows the source |
| `connect config` | Not yet available | Change `connect` in `powerhouse.config.json`, and build the site again |
| `build` | Different | It compiles the models of a Rust project to WebAssembly, runs the cases in `cases/`, and writes an npm package. Connect and Switchboard of TypeScript can also load it from a registry. The package has models only. `--out-dir` is `dist/package`, because `ph-rs bundle` writes installers to `dist`. The next build replaces its own files there and keeps the ones that you added. It refuses a folder that is not a package |
| `publish` | Different | It checks the package in `dist/package`, or in the folder that you name, and gives exactly the checked files to npm. It has the options `--tag`, `--access`, `--dry-run`, `--provenance` and `--registry`, and no other option of npm. `NPM_CONFIG_OTP` has a one-time password. See [Publish a package](packages.md#publish-a-package) |
| `unpublish` | Different | It asks before it removes a version, or all versions with a bare name. `--yes` accepts this. Without a name it takes the version in `dist/package`. It fails if the registry does not have the package |
| `access-token` | Different | It prints the token on stdout and its details on stderr. The app key is in the data folder and not in `.ph`. A token cannot last longer than the [limit of a server](operations.md#which-tokens-a-server-accepts), which is 7 days |
| `registry-login` | Different | It saves a token of the account of `ph-rs login` in the npm configuration of the user. The token lasts 30 days, or `--expiry`, but not longer than the sign-in. The command prints no token |
| `inspect` | Different | Also `is`. It reads an approved package of the project, or its manifest in `node_modules`, and prints JSON |
| `keyframes` | Different | `--url` and `--token-env` select the server and the token, as for the other commands. A token on the command line works with `--token`, but other users of the computer can read it there. See [Clean up keyframes](operations.md#clean-up-keyframes) |
| `list` | Different | Also `l`. It prints JSON with the approved packages in `ph-packages/catalog.json` and the packages of `powerhouse.config.json`. `approved` tells which ones a Rust server loads, and `digest` identifies their files |
| `mcp` | Different | It connects to the running server of `--url` and starts none. See [MCP tools](operations.md#mcp-tools) |
| `migrate` | Not applicable | `ph-rs use REVISION` changes the version of the SDK, and nothing else in a project depends on it |
| `model` | Different | Each command below compiles the models of a Rust project to WebAssembly first |
| `model check` | Different | It is always the release check, so there is no `--release`. It also runs the cases in `cases/`, and builds and loads the package. It prints JSON without `--json`. A wrong model and a project that does not compile are both exit code 1. See [Check the models before a release](applications.md#check-the-models-before-a-release) |
| `model inspect` | Different | With `TYPE` or `TYPE@VERSION` it prints the definition, also of an installed model. `--sdl` prints the GraphQL schema |
| `switchboard` | Different | Also `reactor`. It serves the installed packages of the [settings](operations.md). The models of a Rust project are part of its own server, so use `ph-rs run switchboard` there |
| `login` | Different | It opens the console page of `https://www.renown.id`, or of `--renown-url` or `PH_CONNECT_RENOWN_URL`. It keeps the credential in the data folder. `--no-browser` only prints the address |
| `logout` | Same | It keeps the app key |
| `install` | Different | Also `add` and `i`. It writes the entry in `powerhouse.config.json`, and also approves the package for each start of the Rust server. It shows what the package brings and asks first. `--yes` accepts this. See [Install a package in a project](packages.md#install-a-package-in-a-project). `--url` sends the package to a running server [without folders](packages.md#install-a-package-in-a-server-without-folders) instead |
| `uninstall` | Different | Also `remove`. It removes the entry in `powerhouse.config.json` and the approval. The files stay in `ph-packages` |
| `run` | Different | It starts a `.json` export, then an app of a Rust project, then a folder in `hosts/`. See the [apps](applications.md#run-the-apps-of-a-project) and the [verbs of a host](operations.md#verbs-of-a-host). There is no `--explain` |
| `host` | Different | The group has `export`, and `import`, `inspect`, `resolve` and `protocol` of Rust alone |
| `host check` | Not yet available | Use `ph-rs run NAME --check` |
| `host export` | Different | It writes the file of `--out` or `--output`, and never prints the host |
| `use` | Different | `ph-rs use REVISION` selects a tag or a commit of the Git repository of this SDK, because nothing is published. There are no `latest` and `dev`. See [Change the version of the SDK](applications.md#change-the-version-of-the-sdk) |
| `update` | Not applicable | Name the new revision in `ph-rs use REVISION` |
| `self-update` | Not applicable | Run `cargo install` [with another commit](install.md#upgrade) |
| `setup-globals` | Not applicable | `ph-rs` works without a global project |
| `use-local` | Different | `ph-rs use-local PATH` selects a checkout of the Rust SDK. `ph-rs init --sdk PATH` does it for a new project |

## Commands of Rust alone

| Command | Purpose |
| --- | --- |
| `document` | Create, read, change, export and share documents, in a store or on a server with `--url` |
| `drive` | Folders and files of a drive |
| `sync` | Sync a drive with a server |
| `channels` | The state of each sync channel |
| `dev` | Open a host in a window, or reload a package that you edit |
| `ps` | List the running hosts and apps of a project |
| `stop` | Stop one of them |
| `bundle` | Package a native app |
| `worker` | Build the browser worker |
| `cloud` | Make, run and deploy [a server in a Cloudflare Durable Object](worker.md#deploy-it), with `init`, `dev`, `deploy`, `rollback`, `site` and [`serve`](worker.md#run-it-on-a-private-server) for a private server |
| `package` | Add, verify, archive and lock packages. `package export-npm` packages a guest that you compiled. `package bundle` writes [one archive](packages.md#the-archive-of-a-package) for a server without folders, and `package bundle --models` writes TypeScript models into [one file that runs without Node](packages.md#run-a-typescript-model-without-node) |
| `registry` | Find packages and pin releases |
| `identity` | The app key, a local wallet, grants, and a token of the app key |
| `models` | List the installed models |
| `outline` | Print the modules of a Rust project with their files, as JSON. See [the example](applications.md#list-the-modules-of-a-project) |
| `cases` | Run portable model cases |
| `bindings` | Write typed Rust access to a model |
| `doctor` | Print the schema version of a store, and check its documents. With `--attachments`, also check the stored files. It runs no migration. See [Check a store](operations.md#check-a-store) |
| `rebuild` | Calculate the documents again from their operations |
| `compact` | Make a store smaller |
| `backup` | Save a store |
| `restore` | Restore a backup |
| `processors` | Inspect and replay processors |
| `maintenance` | Show or stop the work of `doctor`, `compact` or `rebuild` [on a running server](operations.md#maintain-a-running-server) |
| `workflow` | Maintain workflow data |
| `import-desktop` | Move the documents of a TypeScript desktop app |
| `import-server` | Move the documents of a TypeScript server |
| `hypercore` | Move a Hypercore log |

There is no command that empties a store. See [Empty a store](operations.md#empty-a-store).

## Earlier names of Rust commands

These names are gone, because nothing was published with them. Each one fails with exit code 2 and names the new one.

| Earlier | Now |
| --- | --- |
| `new` | `init` |
| `serve` | `switchboard` |
| `token` | `access-token` |
| `create` | `document create` |
| `get` | `document get` |
| `apply` | `document apply` |
| `undo` | `document undo` |
| `redo` | `document redo` |
| `history` | `document history` |
| `upgrade` | `document upgrade` |
| `rename` | `document rename` |
| `duplicate` | `document duplicate` |
| `delete` | `document delete` |
| `access` | `document access` |
| `export` | `document export` |
| `import` | `document import` |
| `generate model` | `generate document-model` |
| `identity logout` | `logout` |

Some names have a new meaning, and a use of the earlier options names the new command:

- `list` listed documents. Now it is `document list`.
- `inspect` printed a model. Now it is `model inspect`, with `TYPE@VERSION` in place of `--version`.
- `build` packaged a host. Now it is `run HOST build`.
- `identity login --renown URL` is `login --renown-url URL`. `identity login` still opens a wallet file.
- `token` printed `{"token":"Bearer …"}` with a lifetime of 60 seconds, also without a sign-in. `access-token` prints only the token, lasts 7 days, and needs a sign-in. `identity token` prints one for the account of the app key.

## Decisions

The owner of the port can still change these.

- A name of TypeScript keeps its meaning. The Rust feature with that name moved, without an alias.
- The commands for documents are under `document`, so `list` and `inspect` are free for packages.
- `login`, `logout` and `access-token` work as in TypeScript. The other ways to sign in are under `identity`.
- `init` takes a name in both forms of TypeScript. `--template` and `--sdk` are options of Rust alone.
- A command that Rust lacks fails and names the closest one. It does not do a part of the job.
- `run` looks for a `.json` export, then for an app of the project, and then for a TypeScript host. No name starts the desktop app and the server together, and the headless example has no name.
- `install` runs no code before a yes, and pins the files by their digest. TypeScript installs without a question. `ph-rs package add` stays for a server without a project, and for a package that an administrator installs later.
- `install` and `package add` refuse a version whose files changed in the registry after an earlier approval.
- `publish` checks the package, packs it once, and gives this archive to npm. A file that changed after the check stops it. No script of the package runs.
- `publish` and `unpublish` take the token of `--token-env`, then the account of `ph-rs login`, then the npm configuration. A token is never in the output or in the arguments of a process.
- The package of `ph-rs build` has the files that Connect and Switchboard of TypeScript fetch from a registry. It has models only: no editors, subgraphs or processors.
- `run`, `serve` and `build` are the verbs of hosts and apps. A `defaultVerb` that Rust does not have is only a notice, and a plugin for another verb stays off.
