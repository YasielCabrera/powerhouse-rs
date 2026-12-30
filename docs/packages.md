# Use the same models in Rust and TypeScript

A code-first declaration describes data and actions. Its executable supplies the behavior. Install an implementation on each peer before synchronizing. Share signed operations over the network. Keep executable selection in local deployment configuration.

Start in the SDK checkout. The commands below use new output paths. Preserve existing releases and use a fresh path on the next run.

```sh
npm ci --ignore-scripts
rustup target add wasm32-unknown-unknown
cargo build --locked -p ph-cli -p ph-switchboard -p ph-desktop
export PATH="$PWD/target/debug:$PATH"
```

| Package author | Consumer | How it runs |
| --- | --- | --- |
| TypeScript | Rust | A trusted Node worker imports the package. A model can instead [run in QuickJS](#run-a-typescript-model-without-node), also on a server without Node. |
| Rust | TypeScript | A generated ESM package materializes the Rust declaration with `document-model` and calls the Wasm reducer. |
| Rust | Rust | Register the model directly or load a reviewed Wasm package with Wasmi. |
| Another port | Any | Supply an equivalent executable and compare the model cases and signed traces with the [shared contracts](../contracts/README.md). |

## Install a package in a project

```sh
ph-rs install @team/boards@1.2.0 --registry https://registry.example.org
ph-rs list
ph-rs uninstall @team/boards
```

Run the commands in a folder with a `powerhouse.config.json`, or name it with `--project`. `install` does two things:

1. It approves the package for each start of the Rust server of the folder, as `ph-rs package add --at-start` does in [the next section](#add-a-published-package-to-a-server). All its options and rules apply, also the ones for a private registry.
2. It writes the package to `packages` in `powerhouse.config.json`, as the TypeScript CLI does, for the tools of TypeScript. A tag such as `@dev` stays a tag there, and the Rust server keeps the exact version. The command saves the registry too if you name it with `--registry`, or if the file has none.

**Before the code of the package runs**, the command shows the name, the version, the integrity, what the package says about itself, its entry points, and how many other packages come with it. Then it asks. An answer other than `y` or `yes` changes nothing. A script needs `--yes`. A package from TypeScript runs with the rights of the server, so install only what you trust.

`ph-rs list` prints the version and the digest of each approved package. Restart the server after `install` and after `uninstall`. Without a package, the documents of its models stay in the store, and the server only reads them.

`uninstall` removes the approval and the entry, and keeps the files in `ph-packages`. For a package that an administrator installed with `installPackage`, first call `uninstallPackage`. A server does not start without the approval of a package that is installed in it.

### Install a package in a server without folders

[A server in a Worker](worker.md#install-a-package) has no folders. `--url` bundles the package on your computer, uploads it to the running server and installs it there, without a deployment or a restart:

```sh
export SERVER_TOKEN=...
ph-rs install @team/boards@1.2.0 --url https://docs.example.org --server-token-env SERVER_TOKEN
```

- The variable has the token of an administrator of the server. `ph-rs access-token` prints one for your account. The token goes only to the server, and `--token-env` stays the one of the registry. The command checks the rights before it downloads anything.
- It shows the package and asks first, as above. Your project does not change.
- An update is the same command with the new version. The old one runs until the new one is ready.
- After an error or a lost connection, run the command again.
- A package with a part that needs Node is refused with the reason, unless the server has [a companion](worker.md#code-that-needs-node). To install the other parts, name them in a [recipe](#mount-a-package-with-several-roles) with `--recipe`. This one has the models and one subgraph: `{"models":[{"export":""}],"extensions":[{"kind":"subgraph","export":"Boards"}]}`. With `--url`, a recipe must name all parts.
- To uninstall it, call `uninstallPackage` on the server. `ph-rs uninstall` is for the packages of a project.

A server with folders takes no packages over the network, because package code has the rights of the server there. Run the command on its computer, without `--url`.

### A published version with other files

**A published version must not change.** If the registry has other files for a version that you approved before, `install` and `package add` refuse it and print both integrities. Ask the publisher. To accept the new files, uninstall the package and delete its folder in `ph-packages`.

### When a part of the package does not load

TypeScript loads the models, subgraphs, processors and pieces of a package separately, and logs each kind that fails. `install` and `package add` decide this once, before the approval:

- **A subgraph, a processor or a piece that does not load** is left out, and the rest is installed. The command names the part with its reason, `ph-rs list` shows it under `missing`, and the server logs it at each start. A part that you select with `--piece`, `--plugin` or `--recipe` must load.
- **Models that do not load** stop the installation.
- **Models of the earlier format**, with a specification in JSON, are not supported. If a package has only such models, the command stops and lists them. If it also has code-first models, it installs these and names the others.
- **An import that the package does not declare** in its `package.json` counts as a part that does not load. In a TypeScript project another dependency can bring that module by chance. The command does not guess a version.
- **Peer dependencies that conflict** stop npm, but pnpm only warns about them. The command first installs as usual. If npm reports a conflict, it prints the conflict, and then installs with `--force`. npm still checks the integrity of every file.

A package can import itself by its name. As in Node, its `exports` decide which file that is, and a bundle has each file once.

## Add a published package to a server

For a project, use [`ph-rs install`](#install-a-package-in-a-project). `ph-rs package add` also works for a server without `powerhouse.config.json`, does not ask, and by default leaves the installation to an administrator.

A running server never downloads code. An operator approves each package on the machine of the server, with one command in the project folder:

```sh
ph-rs package add @team/boards@1.2.0 --registry https://registry.example.org
```

The command locks the version, downloads the package and its dependencies, checks their integrity, and builds the files that the server runs. Before it approves them, it prints the name, the exact version, the integrity and the digest. Then it adds the package to `ph-packages/catalog.json`. The server of that folder reads this file. Without a version the command takes the tag `latest`.

Start the server, or let a running server read the file again. Both mutations need an administrator:

```graphql
mutation { Packages { reloadPackages { name version digest installed } } }
mutation { Packages { installPackage(name: "@team/boards") { package { name version } } } }
```

- **An update** works in the same way: add the new version, reload and install. The server replaces the package and keeps its documents. If the new version does not start, the old one keeps running. Its processors go on after their last operation, unless the author [asks for a rebuild](#update-or-rebuild-a-processor).
- **`installPackage` for a name that is not approved** fails, and the error names the command. `reloadPackages` alone installs nothing.
- **If the store gives no answer to `installPackage` or `uninstallPackage`**, the server looks whether the change is there, and then answers as usual. If the store stays away, the answer has the code `STORE_UNAVAILABLE`. When the store is back, the server follows what it has, without a restart.
- **`--at-start`** approves the package for each start of the server, without `installPackage`.
- **A package with a workflow piece or a lifecycle plugin** starts only with the server, because running workflows and requests use them. ([A server in a Worker](worker.md#pieces-of-workflows) takes a piece while it runs.) The command approves it for the next start and says so. `installPackage` and `uninstallPackage` answer that such a package needs a restart. A server refuses to start with a piece that it cannot load, so test an update before you deploy it. The command finds pieces that the package lists in `./pieces`. Name other exports with `--piece EXPORT` and `--plugin EXPORT`.
- **`--switchboard-config FILE`** adds the package to `node.catalog` or `node.packages` of that settings file instead. The files go to `ph-packages` beside it. You can copy both to another machine with the same operating system and architecture. A server reads the settings file and the project folder, so the command refuses a package that is already in the other one.
- **A failed or stopped command** leaves the approved packages as they were. The files of earlier versions stay in `ph-packages`, because a server can still use them. Delete them when no server does.
- **No lifecycle script** of the package or of its dependencies runs. The command does load the code of the package once, to read its models and exports, so add only packages that you trust.
- **A private registry** needs a token. The command takes it from the npm configuration, which is `.npmrc` in the folder or in your home directory, with `//registry.example.org/:_authToken=${TEAM_REGISTRY_TOKEN}`. The file in the folder wins, as in npm. Or name a variable with `--token-env` together with `--registry`. The token is never in the output or in a file that the command writes.
- **Dependencies** come from the registries of your npm configuration, and packages of the same scope from the same registry. A dependency from Git or a URL is refused. The server provides `document-model` and the `@powerhousedao` packages in its own versions.

The command needs Node, npm and an SDK checkout with its npm dependencies. Editors are not included, because a server does not use them. [A test](../crates/ph-cli/tests/package_add.rs) runs the command against a local registry. The next sections do the same steps by hand.

## Reload a package while you edit it

```sh
ph-rs dev --watch .
```

This starts the server of the current folder with the package in it, and replaces the package a few seconds after you save a file. The documents stay. Give the folder of the package after `--watch`. It needs its npm dependencies, and the conventional folders `document-models`, `subgraphs`, `processors` or `pieces`. The source is used, not a build in `dist`.

- **A mistake** leaves the previous version running. The terminal shows the error with its file and line. The types are not checked, so run `tsc` for that.
- **Many saved files** cause one build.
- **A workflow piece or a lifecycle plugin** cannot be replaced in a running server. Then the server restarts at the same address, and the terminal says so. It also restarts for a model that stored documents need, for example after you rename its type. If the new version does not start as well as the old one, the old one starts again. With `--memory` a restart loses the documents.
- **Only a loopback address** is possible. The command refuses another `server.host`, because it serves code that nobody approved.
- Changes in `node_modules`, `target`, `ph-packages`, the data folder and names that start with a dot are ignored. Restart the command after you install dependencies.
- The package must not also be an approved package of the same server.
- An open editor in Connect does not reload.

`ph-rs dev HOST --watch SOURCE` does the same for a [host](desktop.md#open-connect-in-a-desktop-window) with a window, which stays open.

## Locate and pin a published package

`ph-rs registry` resolves a project registry, `PH_REGISTRY_URL` or an explicit `--registry URL`. The following example uses a project-specific release stream. Replace the example origin and package names before running it. For a public registry omit `--token-env`. The flag takes the name of a variable that contains a registry token.

```sh
export PH_REGISTRY_URL=https://registry.example.org
ph-rs registry --token-env TEAM_REGISTRY_TOKEN search planning --facets
ph-rs registry --token-env TEAM_REGISTRY_TOKEN lookup team/board
ph-rs registry --token-env TEAM_REGISTRY_TOKEN info @team/boards
ph-rs registry --token-env TEAM_REGISTRY_TOKEN lock @team/boards@1.2.0 -o board.lock.json
ph-rs registry --token-env TEAM_REGISTRY_TOKEN fetch board.lock.json target/board-source
ph-rs registry --token-env TEAM_REGISTRY_TOKEN outdated board.lock.json
```

A plain npm registry such as `https://registry.npmjs.org` has no catalogue of Powerhouse packages. There, `info` answers with the versions and tags that npm knows, and with `manifest: null`. `search`, `lookup` and the commands for pieces need a Powerhouse registry.

The registry client can also query `whoami`, `pieces`, `piece` and `piece-versions`. Add `--piece` to `lock` for a workflow piece release. Review the origin, version, tarball and integrity in the generated lock. An additional public asset prefix needs `--asset-base URL` and never receives the registry token. For a local tarball use `fetch LOCK DIRECTORY --offline CACHE.tgz`. The [registry test](../interop/registry.mjs) uses a local authenticated registry, a real npm archive, an offline installation and tamper controls.

A successful fetch verifies and extracts the files. It neither installs package dependencies nor runs lifecycle scripts. Review the artifact and prepare its locked dependencies before using it as an import source. The second lock created by `ph-rs package import` describes the compiled model and extension artifacts that the host may actually execute.

## Import a TypeScript model

```sh
ph-rs package exports ./interop/sprint.ts
ph-rs package models ./interop/sprint.ts --export Sprint
ph-rs package import ./interop/sprint.ts target/team-sprint --name @team/sprint
ph-rs package verify target/team-sprint/powerhouse.json
ph-rs --no-examples --package target/team-sprint/powerhouse.json cases contracts/models/sprint.json
```

The native examples include `lab/sprint`, so disable them to exercise the imported implementation. A passing case report here means the TypeScript reducer ran in the Rust host. Start the model on both desktop and server with the same `--package` flag and different data directories.

The importer accepts a source file, directory or installed npm name. For example, substitute a previously installed `@company/project` for the source argument. It understands conditional exports and the standard `./document-models` entry. Use `--select` to narrow discovery. A factory needing arguments can be selected in a recipe. An imported family must expose its historical members and upgrade manifest.

By default the bundler compiles local imports and reports external dependencies. Keep the output under a project that can resolve those dependencies at runtime. Preserve the package manager lockfile and the actual installed dependency tree. The default manifest covers listed artifacts. An unlisted dependency is outside that digest. Review and deploy the complete tree read-only.

### Convert models of the earlier format

This port loads only code-first models, which a package makes with `defineDocumentModel`. A package that has only models of the earlier format, with generated code and a JSON file for each model, does not load. The import then stops with `Package has no code-first document-model exports`.

Convert such a package with the TypeScript CLI in its own project, and import the result:

```sh
ph migrate --document-models
```

The command keeps the definition, the reducers and the exported names of each model. It names each model that it cannot convert, for example one that was written by hand. Without the source of a package, ask its author for a converted version.

Documents that exist keep their protocol. If they have an earlier one, [copy them](operations.md#copy-documents-of-an-earlier-protocol) too.

## Move a package to another machine

Use `--standalone` to build a directory that includes the npm dependencies needed by the approved model and server extensions. Start with a reviewed `package.json` and `package-lock.json` and populate the local npm cache with `npm ci --ignore-scripts` in that project. Run from the SDK checkout for this example.

```sh
ph-rs package import ./interop/sprint.ts target/sprint-release \
  --name @team/sprint --standalone
ph-rs package verify target/sprint-release/powerhouse.json
ph-rs --no-examples --package target/sprint-release/powerhouse.json cases contracts/models/sprint.json
```

Copy **the entire directory**, including hidden files inside `node_modules`, to the same OS and CPU architecture. The receiving host needs a compatible Node runtime and Rust binaries. The project checkout, npm cache and build tools can stay on the build machine. Compare the reported `digest` with the one you recorded independently at release time. You can also pin this value in the runtime's `catalog`. Keep package and manifest files immutable while in use.

The importer detects static bare imports and adds model host dependencies. It invokes npm offline with scripts and bin links disabled. Use `--node-project DIR` to choose a separate runtime dependency project and repeat `--with-dependency NAME` for dynamically loaded dependencies. For example, an extension using the analytics service may need `@powerhousedao/analytics-engine-core` and `luxon`. The attachment client uses `@powerhousedao/reactor-attachments`. A database-backed extension may also need `kysely`, `@powerhousedao/reactor` and `pg` or `@electric-sql/pglite`.

Standalone builds use a registry-only npm lockfile version 2 or 3. Workspace links, lifecycle build steps, unpinned downloads and dynamic dependencies absent from the chosen lockfile require a different build or a prepared application project. Avoid including private registry information in a public artifact. Inspect the output and licenses before redistributing it. Source code runs with the privileges of the Node account.

Format 2 pins the npm metadata and the full installed dependency tree. The host checks paths and file hashes, refuses links and blocks falling back to a parent project's modules through the host loader. Additional files can change Node resolution and also fail verification. This check detects deployment drift. It cannot sandbox a trusted plugin. The [relocation test](../interop/import.mjs) removes the source package, loads the release on a fresh path and checks that changes block startup.

### The archive of a package

[A server in a Worker](worker.md#install-a-package) has no folders. It takes a package as one archive over HTTP. A native server does not have this route, because package code runs there with the rights of the server.

The archive is a tar file in the `ustar` format, without compression. **There is exactly one correct archive for a digest**, so the server refuses every other byte:

1. The first entry is `powerhouse.json`, in the canonical JSON of [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785). It has `artifacts`, `requires`, `models` and `extensions`, also if they are empty, and each extension has `options`. Its SHA-256 is the digest of the package, which the address of the upload has.
2. The files of `artifacts` follow in the order of the manifest. Their digests are in the manifest. No other file is allowed.
3. Each header has the mode `0000644`, and zero for the user, the group and the time. A path longer than 100 bytes begins in the field `prefix`, up to the first `/` after which the rest fits. The checksum has six digits, a zero byte and a space. The fields for names, links and devices are empty.
4. Each file is filled with zero bytes up to 512, and two empty blocks end the archive.

`ph-rs package bundle` makes the archive of a JavaScript or TypeScript package, or of a package that already has a `powerhouse.json`:

```sh
ph-rs package bundle . --output boards.tar
```

The first argument is the folder of a package, an installed npm package or a source file. [`ph-rs install --url`](#install-a-package-in-a-server-without-folders) does the same for a published package, and also sends it.

- The models become [one file for QuickJS](#run-a-typescript-model-without-node). If they cannot run there, for example because they import `node:fs`, they become one file for Node, and the command says why. A Worker runs this file only with [a companion](worker.md#models-that-need-node). The subgraphs, processors and jobs become bundles, with the [libraries that they share with the server](worker.md#code-of-packages). The parts that a server cannot use, such as editors, are left out.
- The command loads the models in Node and in QuickJS, compares their definitions, and runs the suites in the folder `cases` in QuickJS, and each `--case FILE`. If anything differs, it writes no file. The cases of models for Node run in Node. It does not start the other code in an isolate.
- It prints the `digest` for the address of the upload. The same files, dependencies and SDK give the same digest, in each folder. The code in the archive is minified, and has no paths of your computer.
- `needsNode` in the answer lists the parts that a server without Node refuses, with the reason. To leave a part out, name the others in a [recipe](#mount-a-package-with-several-roles) with `--recipe`.
- `missing` lists the parts that did not load, [as for an import](#when-a-part-of-the-package-does-not-load).
- The code of the package runs on your computer, so bundle only packages that you trust.

A manifest with `nodeTree` is refused, because the server does not look for imports in a folder `node_modules`. So every entry must be a bundle with all that it imports. The optional field `bundles` of the manifest tells what the bundler found out about each file:

```json
{ "bundles": { "mail.js": { "runs": "node", "node": ["child_process"] } } }
```

`runs` is `isolate` for code that can also run in a Worker, and `node` for code that cannot. `node` lists the modules of Node that the file imports. A server without Node refuses a package if the file of one of its `extensions` has `"runs": "node"`, unless it has [a companion](worker.md#code-that-needs-node).

## Generate Rust bindings

```sh
ph-rs --no-examples --package target/team-sprint/powerhouse.json \
  bindings lab/sprint --version 1 --output target/sprint.rs
ph-rs --no-examples --package target/team-sprint/powerhouse.json \
  bindings lab/sprint --version 1 --output target/sprint.rs --check
```

In an application, emit the file to `src/sprint.rs` and add `pub mod sprint;`. The generated code expects `ph-sdk`, `serde` with `derive` and `serde_json`. Open a runtime with the same approved package. The following code takes a `&ph_sdk::Client` from that runtime.

```rust
let doc = sprint::Handle::create(client, ph_sdk::Creation {
    name: "Launch".into(),
    ..Default::default()
}).await?;
let updated = doc.send(sprint::Command::SetGoal(sprint::input::SetGoalInput {
    goal: "Ship the desktop editor".into()
})).await?;
assert_eq!(updated.global.goal, "Ship the desktop editor");
```

The generated module contains a state type for each scope, typed inputs and a command enum. `Field::Missing` omits a nullable input, `Field::Null` explicitly clears it, and `Field::Value(x)` supplies a value. A required input with a default uses `Option` so the default can be applied. Numeric `Int` fields use `serde_json::Number`. Custom scalar predicates still run in the active model. Unknown representations use JSON values.

A union becomes an enum with one variant for each member. An interface becomes an enum with one variant for each object that implements it, and a match on `Shape::Circle(circle)` reads `circle.radius`. `__typename` in the stored value selects the variant, such as `Circle` or its GraphQL name `Drawing_Circle`. Another name is an error. For a value without it, a field that only one of the types has selects the variant, as in TypeScript. When no such field is there, or fields of several types are, the read is an error that names the types. TypeScript takes the first type then. Write `__typename` in the reducer to prevent this error. A binding from an earlier version needs `__typename` in each value until you generate it again. An interface that no object implements stays a struct with its own fields. Before this version, every interface was such a struct. When you generate a binding again, change the code that reads those values. A generated file that you keep works as before.

A binding checks the document type, version and digest of its particular specification. A later family member does not invalidate an unchanged older specification. The Reactor checks the bound version again when executing the queued command. Reopen the upgraded document with its new binding. Use `submit` for a durable handle or `dispatch` to examine individual model rejections. See the [complete typed client](../interop/typed-client/main.rs) and [its build test](../interop/bindings.mjs).

## Export an npm package

**In a project, run `ph-rs build`.** It compiles the models, checks the cases in `cases/`, and writes the package to `dist/package`. The rest of this section packages a guest that you compiled yourself. This versioned example includes migrations, a custom scalar, nested records, enum defaults, a union, local state and child signals.

**Build a package with a Rust model again if an earlier version of this port built it.** Its model could change the last digit of a decimal number, such as `0.9999999999999999`, so its state differed from the one of a TypeScript peer or a native model. Give all servers and browsers that share documents the new package.

**Change a Rust model that reads `ctx.document`, and build its package again before you update the server.** `ReducerContext` no longer has this field. A package that is built already gets `null` there, so its reducer can compute another state than the one that is stored. Put what the reducer needs into the input of the operation. A package that does not read the field works as before.

```sh
cargo build --locked -p ph-sprint-example --example board_model \
  --features ph-model/guest --release --target wasm32-unknown-unknown
ph-rs package export-npm target/wasm32-unknown-unknown/release/examples/board_model.wasm \
  target/team-board --name @team/board --version 1.2.0
ph-rs package verify target/team-board/powerhouse.json
npm pack ./target/team-board --pack-destination target
```

`ph-rs package export-npm` takes a self-describing guest created with `ph_model::export_model!` or `export_models!`. The guest exports its functions only with the feature `guest` of `ph-model`. `ph-rs build` sets it. Add `--case FILE` for each checked behavior suite to ship. An invalid case prevents the export. The package version identifies this npm release. The model versions are independent and remain embedded in the guest. [`ph-rs publish`](#publish-a-package) uploads it.

In the consuming npm project, install the archive with the declared runtime peers. The reference build uses `document-model@6.3.0-dev.30` and `zod@4.6.7`. Provide both model sources and upgrade manifests when building the Reactor.

```ts
import { documentModels, upgradeManifests } from "@team/board/reactor";
import { BoardV2 } from "@team/board/document-models";

builder.withDocumentModelSources([...documentModels]);
builder.withUpgradeManifests(upgradeManifests);
const edit = BoardV2.actions.renameBoard({ title: "Release" });
```

**A new build replaces the old package only when it is complete.** It keeps the files that you added to the folder, such as a README or an `.npmrc`. After a failure, the old package is still there. If it cannot go back to its folder, the error names the place where it is. When a build was killed at that moment, the next one puts the old package back.

**The package has models only.** It has no editors, subgraphs or processors. Its `powerhouse.manifest.json` has the name, the version, the models, and a description and a publisher if they are known. `ph-rs build` takes them from `description`, the first of `authors` and `homepage` in `Cargo.toml`. It writes `repository` to `package.json`. `export-npm` has `--description`, `--publisher`, `--publisher-url` and `--repository`. Without a description or a publisher, the first model supplies them.

**From a registry, the hosts of TypeScript fetch fixed paths** of a package, and the package has them:

| File | Who loads it |
| --- | --- |
| `browser/index.js` | The page of Connect |
| `browser/document-models/index.js` | The worker of Connect |
| `node/document-models/index.mjs` | Switchboard |

A package from an earlier version of the command does not have these files. Build and publish a new version. [A test](../interop/npm-registry.mjs) publishes a package to a registry on the same computer and loads it with the loaders of TypeScript.

The package root also supplies `manifest` and `editors`. The `./document-models` entry exports individual `BoardV1` and `BoardV2` modules. Each named export has typed state and action creators. The [npm integration test](../interop/npm.mjs) packs the output, installs it offline, checks consumer types including intentional compile errors, calls the actual TypeScript package loader and exchanges a signed edit.

Browser bundles include the guest bytes. They do not fetch an executable from a peer. The browser must permit WebAssembly compilation. Native consumers can use `--package target/team-board/powerhouse.json` directly. The Wasmi host uses per-call fuel and memory limits. Node and browser WebAssembly rely on trusted input and their host's resource controls.

## Publish a package

```sh
ph-rs login
ph-rs build
ph-rs publish --registry https://registry.example.org --dry-run
ph-rs publish --registry https://registry.example.org
ph-rs registry --registry https://registry.example.org info @team/board
```

`publish` takes the package in `dist/package` of the project, or in a folder that you name. It compares each file with `powerhouse.json` and packs the package once. It checks the archive again, and npm uploads this archive. If a file changed after the build or after the check, nothing is published. No script of the package runs. The command publishes a package of `ph-rs build` or `ph-rs package export-npm`. For a TypeScript package, use the TypeScript CLI.

- **The registry** is `--registry`, `PH_REGISTRY_URL`, or `packageRegistryUrl` in `powerhouse.config.json`.
- **A prerelease** such as `1.3.0-dev.1` needs `--tag dev`, so that it does not become `latest`. On a terminal, the command proposes a tag.
- **`--access public`** is for a scoped package on the public registry of npm. If your account there needs a one-time password, set `NPM_CONFIG_OTP` to the code.
- **`--provenance`** needs a build system that npm supports, and `repository` in `Cargo.toml` or `package export-npm --repository`.
- **A version** cannot have build metadata such as `+build.5`, because npm drops it.
- **The token** comes from the variable that `--token-env` names, then from the account of `ph-rs login`, then from the npm configuration, for example after `npm login`. The command makes the token of an account for one registry, and it lasts five minutes. A registry that does not know Renown needs one of the other two. If you are signed in, name it with `--token-env`, or run `ph-rs logout` first.
- **For npm itself**, `ph-rs registry-login` saves a token of the account in the `.npmrc` of your home folder. The token lasts 30 days, but not longer than the sign-in. Anybody who can read the file can use the token.

`ph-rs unpublish @team/board@1.2.0` removes a version. A name without a version removes all of them. The command asks first, and `--yes` accepts this. An installed copy stays where it is.

[Tests](../crates/ph-cli/tests/publish.rs) run these commands with a registry on the same computer.

## Mount a package with several roles

Use `ph-rs package import` with the roles your host will use. This example loads a separate graph, processor and callable function alongside the sprint model.

```sh
ph-rs package import ./interop/extensions.ts target/team-graphs \
  --name @team/graphs --no-models --subgraph Planning \
  --processor countActions --function add
ph-rs package call target/team-graphs/powerhouse.json add '[2,5]'
ph-switchboard --memory --no-examples --check \
  --package target/team-sprint/powerhouse.json \
  --package target/team-graphs/powerhouse.json
```

The callable returns `7`. Omit `--check` to serve the package. Replace `--memory` with `--data-dir PATH` for persistent storage. A single package can also provide all the entries through separate exports. See [the installed-package test](../interop/import.mjs).

| Role | Host behavior | Example |
| --- | --- | --- |
| Model | Validation, one-row reduction, errors, upgrades and ordered dispatches in the original code | [Family](../crates/ph-model-js/tests/fixtures/family.ts) |
| Subgraph | Resolver calls carry the authenticated request, scoped Reactor operations, cancellation and a deadline | [Graph and services](../interop/extensions.ts) |
| Scalars | GraphQL scalars with their checks, for the subgraphs of every package. [See below](#export-a-scalar) | [Scalars](../interop/package-answers/scalars.ts) |
| Processor | Registered factory, filters, committed events, correction and recovery | [Processor](../interop/processor.ts) |
| Host plugin | Ordered transforms, contributions, lifecycle hooks, HTTP handlers and late graphs | [Plugin](../interop/plugin.ts) |
| Browser package | Connect models, editors, drive apps, tools and opt-in processor factories | [Field Notes](../examples/field-notes) |
| Job | Supervised host task with shutdown handling | [Worker](../crates/ph-extensions/extension.mjs) |
| Workflow piece | Approved metadata, inputs, connection and per-piece Reactor permissions | [Piece bridge](../crates/ph-extensions/piece.mjs) |
| Editor | Bundle a React editor and use the selected document through the desktop bridge | [Sprint editor](../crates/ph-desktop/tests/editor.tsx) |
| Function | Select an explicitly approved named export with serializable arguments and result | [Package CLI](../crates/ph-cli/src/packages.rs) |

Use `--recipe recipe.json` for multiple files or additional options. For example, this recipe builds only an editor. Relative paths resolve under the selected source package.

```json
{
  "models": [],
  "extensions": [{
    "kind": "editor",
    "entry": "editor.tsx",
    "export": "SprintEditor",
    "options": { "documentTypes": ["lab/sprint"], "readDrive": true }
  }]
}
```

For a model factory use a `models` entry such as `{"entry":"src/index.ts","export":"create","args":[]}`. A piece can use `{"kind":"piece","entry":"pieces/reactor/index.ts","export":"reactor","options":{"name":"@powerhousedao/piece-reactor","version":"6.3.0-dev.30"}}`. A role grants access to its documented host interface. A plugin that reaches into private application objects needs an adapter.

### Discover conventional exports

`--discover` opts into importing conventional subgraphs, scalars, processor factories, editor arrays and other declared extensions. `--connect` additionally prepares browser entries. The following imports [Field Notes](../examples/field-notes) with its TypeScript model, two editors, browser processor and assistant tool declarations. It leaves dependencies in the SDK checkout.

```sh
ph-rs package import ./examples/field-notes target/journal-web --discover --connect
ph-rs package verify target/journal-web/powerhouse.json
```

Use a receiving Connect project without a duplicate `lab/sprint` registration. Register `lab/files` there too for the Files editor. Supply `--package target/journal-web/powerhouse.json` before `connect build`. Browser-only exports use the package's browser branch. The server loads its Node or source export. For an explicit subset select `--editor Editor=team/board`, `--web-editor Editor=team/board`, `--web-tools tools` or `--web-processor processorFactory` with the corresponding export names. Browser processors cannot dispatch by default. Review any explicit permission to issue new actions.

The Node host implements the shared read, write, job, drive and change-subscription operations through its scoped client. The [client comparisons](../interop/clients.mjs) call the same [cases](../interop/client-cases.mjs) through a real TypeScript Reactor, the Rust Node bridge and the browser RPC client. Check each operation a package needs, including the shape of errors and its token-bounded reads. Native JS methods cannot synchronously return Rust service objects.

### What package code can use

Package code runs in a Node process of its package, so it does not share objects with the server as in TypeScript. The subgraphs, processors and jobs of a package [share this process](operations.md#processes-of-a-package) and the variables of its modules. The process ends when nobody uses it for some time, so do not keep data only in variables. The host supplies the members below. If a member is not supported, its first use throws an error with its name, for example `graphqlManager is not supported by this host`. A base class can copy such a member, because only its use fails. [A test](../crates/ph-switchboard/tests/package_contract.rs) checks this.

A server [in a Durable Object](worker.md#code-of-packages) runs each part of a package in an isolate instead. The guide lists what does not work there.

A processor has [its own table](#write-a-processor). Jobs and functions receive only their arguments.

A job runs again `intervalMs` after its last run, one minute by default. The first run comes with the first start that has the job. **A restart does not run it again**: the store keeps the next time under the name of the job, also when the package is replaced or installed again. A job with less than 10 seconds between its runs has no stored time, so it also runs at each start. A job that fails, or that the server ended in the middle of its work, runs again soon.

| Member | Support |
| --- | --- |
| **Subgraph arguments, also the fields of `BaseSubgraph`** | |
| `reactorClient`, `readClient` | The operations of the TypeScript client, with the rights of the caller. Writes need a mutation |
| `authorizationService` | All members, for the [caller of the current request](#decide-who-can-read-your-data) |
| `readableDocuments` | `filterFor`, and with it `readableFilter`, `applyReadableFilter`, `isDocumentListed` and `defineIndexSubgraph` |
| `documentPermissionService` | Permissions, protection and operation permissions of documents, by the rules of the `auth` subgraph. As in TypeScript, only with the policy `DOCUMENT_PERMISSIONS`. Other members are not supported |
| `relationalDb` | [Tables of this package only](#store-tables), which all its subgraphs, processors and plugins share |
| `analyticsStore` | The [analytics store of the host](operations.md#analytics). Writes need a mutation. Unless the policy is `OPEN`, the caller must be a supreme administrator. It can [watch a source](#watch-an-analytics-source) |
| `attachments` | The attachment service, if the host has one |
| `http` | Routes below the prefix of the package |
| `path` | The `path` option of the package, or an empty string |
| `graphqlManager`, `syncManager`, `syncServingGate`, `inspection`, `credentials` | Not supported |
| **Context of a resolver** | |
| `user`, `clients` | The caller, and the clients with its rights. `clients.write` needs a mutation. [All fields of the operation](#write-a-resolver) count, also those below a field of `Mutation` |
| `headers` | [The headers of the request](#read-the-headers-of-a-request), without the credentials of the caller |
| `driveId` | The `Drive-Id` header of the request, if this server has the drive. Otherwise `undefined`, and always for a WebSocket, as in TypeScript |
| `db`, `document` | Not supported. `document` is `undefined` and gives no error, as in TypeScript, where no request sets it |
| **Context of a host plugin** | |
| `contributions`, `serverPort`, `logger` | As in TypeScript. See [logs](#environment-logs-and-limits) |
| `options` | `port`, `enableDocumentModelSubgraphs`, `mcp`, `inspection`, `metrics`, `analytics`, `packages` and `configFile`. A plugin cannot change the last two. Other members are not supported |
| `config` | `features` only. Other members are not supported |
| `client`, `read`, `write`, `reactorClientModule`, `lateSubgraphs` | From `onReactorReady`. `reactorClientModule` has only `client`, `read` and `write` |
| `relationalDb`, `analyticsStore`, `attachments`, `http` | From `onReactorReady`, as for a subgraph. TypeScript does not have them here |
| `graphqlManager` | `registerSubgraph` and `registerSubgraphInstance`, until the end of `onSubgraphsRegistering`. The server has one graph: omit the graph name or use `"graphql"`. Another name and a core subgraph are errors. Other members are not supported |
| `api` | From `onHttpMounting`, with the members below. Other members are not supported |
| `api.app`, `api.http` | Routes of the package |
| `api.graphqlManager`, `api.relationalDb` | As `graphqlManager` and `relationalDb` above |
| `api.requireAuthenticatedCaller` | `true` if the server refuses a request without a verified caller |
| `api.authorizationService`, `api.readableDocuments` | As for a subgraph. In a hook, only `authorizationService.config` works, because a hook has no caller |
| `api.authService` | Always set, because the server verifies every bearer. The use of a member is an error. Read `user` in the context of a resolver |
| `api.readiness` | `isReady()`, which is `true` when the `onDrivesReady` hook of the plugin has ended. Other members are not supported |
| `renown` | Not supported |
| `attachmentService`, `privacyConfig`, `privacy`, `workflows`, `workflowsOrchestration`, `workflowsRetry` | Not supported |

#### Decide who can read your data

The host decides every check for the caller of the request that asks, with the permissions of that moment. `assertCanRead`, `assertCanWrite` and `isListedAdmin` of `BaseSubgraph` work as in TypeScript, and a refusal has the code `FORBIDDEN`.

- Ask only about `ctx.user`. A question about another address is an error.
- Ask only during the request. `onSetup`, timers and code that continues after the answer have no caller, so a check there is an error. Only `authorizationService.config` also works in `onSetup`.
- Create a filter with `readableFilter(ctx)` in each request. A filter of another request is an error.
- If the host cannot answer, the check throws. It never returns an empty list instead.

The host computes the readable documents again for each query that uses a filter, so the cost grows with the number of documents. If the list is larger than a message to the package can be, the query fails. The [access tests](../crates/ph-switchboard/tests/package_access.rs) show these rules.

#### Watch an analytics source

`analyticsStore.subscribeToSource(path, listener)` calls the listener after each change of the source or of a source below it, whichever package made the change. A segment `*` stands for any other. The host tells a package only about the paths that it watches. As in TypeScript, the listener gets the path that changed, and the function that `subscribeToSource` returns ends it. The [server test](../crates/ph-switchboard/tests/package_analytics.rs) uses two packages.

- **In the process of the writer**, the listeners start before the write returns, as in TypeScript. If one throws at once, the write rejects with a `NotificationError`, although the rows are stored.
- **In every other process**, they start a moment later. An error in one goes to the log of its package, and not to the writer. A processor and a subgraph of one package have a process each.
- **Nobody waits** for a listener that returns a promise or starts other work. It can use the services for as long as its process runs. An error there goes to the log.
- **The rights** of a listener are the ones of the setup, not of the writer. A processor can read every document and all analytics. A subgraph or a plugin has the rights of a caller who is not signed in. With a policy other than `OPEN`, it cannot read the analytics there, so let it read them in the next request.
- **If more than 256 changes wait** for a busy process, its listeners get the paths that they watch instead of the changes that they missed. A process that ended has no listeners until the package subscribes again.

#### Read the headers of a request

`ctx.headers` has the headers of an HTTP request or an event stream, such as `ctx.headers["x-tenant"]`. Names are in lower case, and the values of a repeated header are joined with a comma.

- **For a WebSocket** these are the headers of the request that opened the connection. TypeScript gives the `connectionParams` of the client here instead. A browser cannot set headers for a WebSocket, so send such a value as an argument.
- **`authorization` and `cookie` are never there**, nor other headers with these words in their names. The same applies to the tokens that identity proxies add, such as `x-forwarded-access-token` and `x-amzn-oidc-data`, and to every name with `jwt`, `assertion`, `access-token` or `id-token`. If your proxy adds a secret with another name, remove it there. TypeScript passes all headers. Use `ctx.user` for the caller.
- Routes of a package get the same headers. Only a route with `auth: "custom"` and a webhook also get `authorization`, `cookie` and other credentials of the caller, because they authenticate the caller themselves. They do not get the tokens of known identity proxies.
- A client can send any value. Do not decide rights by a header, unless a proxy in front of the server sets it.

#### Name the path of a route

A path of `ctx.http` or `http` has these parts. Each one is a complete segment between two `/`, except in the second row:

| Path | Matches | `params` |
| --- | --- | --- |
| `items/:id` | `items/7` | `{ id: "7" }` |
| `docs/v:major` | `docs/v2` | `{ major: "2" }`. Not in the first segment, as in TypeScript |
| `items/:id?` | `items` and `items/7` | `{}` and `{ id: "7" }` |
| `files/*path` | `files/a/b` | `{ path: "a/b" }` |

A path can have four optional parameters. If one of several has no value, the first ones get the values. Text after a parameter, such as `:name.json`, two parameters in one segment, or an optional parameter directly before `*path` are not possible, so check the end of the text in the handler. For such a path, the subgraph or the plugin is refused, and the error names the route.

#### Receive webhooks once

With `dedupe`, a webhook gets an event once, and a repeated delivery gets status 200. The host forgets the event if `onRequest` returns `unprocessed: true`, if the process of the package ends, or if the call takes too long. The sender gets an error then, and its retry reaches the package. A retry that arrives while the first call still works gets status 200, as in TypeScript, even if that call fails later. So answer fast, before the sender gives up. After a call that took too long, the work can therefore happen twice. An `onRequest` that throws keeps the event, as in TypeScript, so return `unprocessed: true` if a retry can help. A sender that hangs up does not stop the call.

#### Store tables

`relationalDb` is a Kysely database, as in TypeScript, and needs no setting. A server that stores documents in PostgreSQL also has the tables there. Another server has a PGlite directory for each package. [The operator can choose a database](operations.md#store-the-tables-of-packages).

- **Packages do not share tables.** In TypeScript all packages use one database, so two packages can use the same namespace to exchange data. Here each package has its own. To read the data of another package, use its subgraph.
- Use `createNamespace` and `queryNamespace` for the names of schemas. In PostgreSQL the host adds the name of the package to them, so `hashNamespace` alone does not give the name for a raw query. A table without a namespace is also separate for each package.
- The package needs `kysely` and `@powerhousedao/shared` among its npm modules, and `@electric-sql/pglite` or `pg` for the kind of database. All of them come with `@powerhousedao/reactor`. If one is missing, the package loads, and only the use of `relationalDb` fails.
- PGlite and PostgreSQL differ as in TypeScript. For example, PGlite returns a `count` as a number and PostgreSQL returns a string. Write an array to a `jsonb` column with `JSON.stringify`, which works in both.
- PGlite runs one transaction at a time. Inside a transaction use only its own handle, because a query of `relationalDb` would wait for the transaction. The host rolls back a transaction that sends nothing for a minute.
- `streamQuery` is not supported.
- [In a Worker](worker.md#transactions-of-a-package), a transaction has 30 seconds, and all statements of one delivery to a processor are one transaction.
- The package option `database: "memory"` gives each export its own database, which ends with its process. It is for tests.

#### Environment, logs and limits

These parts differ without an error, because JavaScript gives no way to refuse them.

| Part | Support |
| --- | --- |
| `process.env` | `PATH`, and the variables that the operator [lists for the package](operations.md#give-variables-to-a-package). Other variables of the server are `undefined`, where TypeScript shows all of them |
| `console` and `ctx.logger` | [In the log of the server](operations.md#read-the-output-of-packages), with the name of the package. The logger of `document-model` reads its level from `LOG_LEVEL`, which the operator can list for the package |
| Limits | A call, the heap of a process and the size of a message have [limits that the operator can set](operations.md#limit-the-code-of-packages). A request may call the services of the host 4,096 times, where authorization checks do not count |
| Subscriptions | All subscriptions of a subgraph run in its one process, as in TypeScript. The operator [limits their number](operations.md#request-limits). [See below](#write-a-subscription) |
| Errors | The message and the `extensions` of the error that a resolver throws, on every transport. [See below](#throw-an-error-from-a-resolver) |
| Failures at startup | A subgraph that fails is [left out by name](operations.md#packages-that-fail-at-startup), and the others run. A model, processor, job or plugin that fails stops the server |

#### Write a resolver

A resolver gets `parent`, the arguments, `ctx` and `info`, as in TypeScript. [The tests](../crates/ph-extensions/tests/resolvers.rs) show each of these rules.

- **All fields of one operation share `ctx`.** So a DataLoader or a cache that one resolver puts there is also there in the next one. Another request gets a new `ctx`. All events of a subscription have the same one. In a Worker, the platform can end the isolate between two fields, and the next field then gets a new `ctx`.
- **A result does not need to be JSON.** A field can be a promise, a getter or a method, and a list can be a `Set` or anything else that iterates. A method gets the arguments, `ctx` and `info`. An error of such a value belongs to the field whose resolver returned the object. In TypeScript, only the smaller field is an error.
- **`parent` is JSON.** It has the fields that the object itself had, and the values of promises, but no methods and no getters of a class. Return what a resolver of a field below needs as a plain field.
- **Enums and scalars** of the package, such as `{ Size: { SMALL: 1 } }` or a `GraphQLScalarType`, change the values of arguments and results. The server calls `parseValue` also for a value in the text of the query, and never `parseLiteral`.
- **`info`** has `fieldName`, `fieldNodes`, `path`, `returnType`, `parentType`, `variableValues`, `fragments` and `operation` with its kind and its name. The nodes have the parts of fragments and the values of variables already, so `fragments` is empty. A type is an object with a name, and `String(info.returnType)` gives a text such as `[Pet!]!`. The use of `info.schema`, of other members of `info.operation`, and of `variableValues` with more than 16 KiB of JSON is an error.
- **Use `await` for each call of a service.** If a resolver returns before a call ends, the client still gets the result, after that call has ended. The log has a warning. Work that begins later can use no service.
- **A field with a resolver costs a message to the package for each object of a list**, with a copy of the object. For long lists, return the value with the object instead.

#### Write a subscription

The subscriptions and queries of all callers share the process and the memory of a subgraph:

- **Rights.** Use `ctx.clients` and `ctx` of the subscription. They keep the rights of its caller, also in a callback of `ctx.clients.read.subscribe` and in `next()` of a page. A callback does not need to wait for the calls that it starts with them. Services that belong to the subgraph, such as `this.reactorClient`, use the rights of the request that is running. That can be another caller inside a callback that the code of all callers shares.
- **Slow clients.** The server asks for the next event when the client has taken the one before. Until then a document listener receives nothing, and the server keeps its changes. A client that is too far behind gets an error and its subscription ends.
- **Lost clients.** The server asks a silent WebSocket for an answer every 12 seconds, as TypeScript does, and closes it if none arrives. The cleanup of the generator then runs. A generator that waits for something else than its next event must listen to `ctx.signal`, because JavaScript runs its cleanup only after that.
- **Events.** An event such as `{ tick: 3 }` has the value of its field. If the value is `null`, the client gets `null`. The server sends an event without the field as it is, where TypeScript sends `null`.
- **Failures.** An error ends one subscription. Code that blocks the process or ends it also ends the other subscriptions of the subgraph. Their clients get an error, and the next request starts the process again.

#### Throw an error from a resolver

Throw a `GraphQLError` to give the client a code and more fields. The client receives its message and its `extensions` unchanged, as in TypeScript, with these limits:

- An error without a code gets `INTERNAL_SERVER_ERROR`. Words in its message change nothing. A subgraph in Rust returns a `ph_sdk::Fault`, such as `Fault::FORBIDDEN.because("…")`, to select a code. An error of a service of the server, such as `ctx.clients`, keeps the code of the server.
- Codes with which the server itself reports something become `INTERNAL_SERVER_ERROR`, because clients and peers decide with them. Examples are `TIMEOUT`, `TOO_MANY_SUBSCRIPTIONS`, `SUBGRAPH_RETIRED`, `DRIVE_MOVING`, `STORE_MOVED` and `MALFORMED_STORED_OPERATION`. `FORBIDDEN` and `UNAUTHENTICATED` are allowed.
- `extensions` with more than 16,384 characters of JSON, or that are not JSON, are left out except for the code. The log of the package has the reason. A message is cut after 2,048 characters.
- The values of the variables of the package are replaced by their names, also in `extensions`.

#### Types that packages share

A package schema can name the types that TypeScript adds to every subgraph, without defining them:

- the scalars, such as `DateTime` and `JSONObject`, and the scalars that [installed packages export](#export-a-scalar)
- `IDocument`, `GqlDocument`, `DriveDocument`, `Operation` and the types of its signer
- for each installed model, the document type and the state types, for example `Sprint` and `Sprint_SprintState`

The server adds only the types that a schema names. [A comparison](../interop/model-schema.mjs) checks the names and definitions against TypeScript. As in TypeScript, `JSONObject` refuses everything that is not an object, and the other shared scalars accept each value. So check an `EthereumAddress`, a `URL` or a `DateTime` in the resolver. Two packages may define the same type [if the definitions are equal](operations.md#packages-that-fail-at-startup).

A value of an interface or union needs a type. The server asks the resolver `__resolveType` of the interface or union, which `schema.resolveType(...)` also makes. Without one, it reads `__typename` from the value, and then asks `__isTypeOf` of the possible types. This works for a single value, in a list and at each depth of a result.

The server refuses these subgraphs, and the error names the subgraph and the type:

- The schema names a type that neither the package nor an installed model or package defines. For the same reason, a package cannot be uninstalled while another package uses its types or scalars.
- The schema defines one of these types itself. It may repeat a scalar.
- The package has a resolver for a field of one of these types. Use `extend type` to add a field.
- The schema extends an enum, an input, an interface or a union of another subgraph. It can extend its own types of every kind.

#### Export a scalar

The entry `./scalars` of a package exports scalars. Each one has the name of its export:

```ts
import { defineScalar } from "document-model/scalars";
import { z } from "zod";

export const Sku = defineScalar({
  name: "Sku",
  description: "Two letters and a number",
  schema: z.string().trim().toUpperCase().regex(/^[A-Z]{2}-\d+$/),
});
```

Each subgraph of the server can then name the scalar without a definition, also one of another package. As in TypeScript:

- The server checks every value of a request before a resolver runs, also in a list or an input object. One wrong value refuses the whole request.
- A resolver receives the value that the schema returned, here `AB-1` for `" ab-1 "`. The schema must return it unchanged if it gets it again.
- The server does not check what a resolver returns, nor a default in the text of the schema.
- A subgraph with a resolver for the scalar uses its own code, and only for its own fields.
- A scalar with the name of a shared one is not used, and the log says so.

`install` and `package add` find the entry. In a [recipe](#mount-a-package-with-several-roles) it is `{"kind":"scalars","entry":"scalars/index.ts","export":"*"}`. If two packages export the same name, the package whose name comes first in the alphabet has it, on every server.

#### GraphQL federation

An external federation gateway is not supported. Each subgraph answers `_service` with its schema, but the server has no `_entities` field, so a gateway cannot resolve an entity.

For this reason, a package with a subgraph that declares `schema.entity(...)` is refused:

- `ph-rs package import` stops, and the error names the subgraph and its entities. It checks each exported class. A server checks a subgraph that a factory or a plugin makes when it loads the package.
- A server that already has such a package starts without this subgraph. The log and `omittedSubgraphs` in `/operations` have the reason.

Remove `schema.entity(...)` and use a normal type with a query field. A schema in the GraphQL language can still have a `@key` directive. The server keeps the directive in the text of `_service` and does nothing else with it.

### Write a processor

The host runs the exported factory once for each drive, and each processor that it returns keeps its own position. **A processor receives every committed operation of the server that matches its filter**, as in TypeScript: of its drive, of all other drives and of documents in no drive. Package code is trusted, so a processor reads every document, whatever the access policy is. Do not show its data to callers without a check of your own. The [delivery tests](../crates/ph-extensions/tests/delivery.rs) show the rules below.

- **Several drives.** With three drives, three processors receive each operation. So write by document ID or operation ID, or keep only the documents of the drive that the factory received. `read.getOutgoingRelationshipEdges` tells which documents that are.
- **At the same time.** Each processor receives its operations in order, and never two batches at once. The processors of different drives do not wait for each other: up to 4 of a factory work at the same time, and 2 in a [Worker](worker.md). In the browser, they work one after the other. If all places are taken, new operations wait until one of these processors is done or over its time. So do not keep the state of one batch in a variable that all drives share. A processor that takes longer continues by itself, and the others go on without it. If the factory returns the same processor object for several drives, these drives take turns. [PGlite](#store-tables) runs one transaction at a time, so keep transactions short. A processor there that is over its time while others work gets its batch once more without them, and stops only if it is too late again. So one that hangs in the native server stops the other drives of its package for one more deadline.
- **Start.** A processor of a new drive first receives the whole history of the server as a replay. With `startFrom: "current"` it begins with the creation of its drive, or with the installation of the package if the drive is older.
- **Filter.** Name the document types that you need. Each operation that matches arrives with the complete state of its document in `resultingState`, and a processor without a filter gets the complete drive again for each file that somebody adds. For a drive of the type `powerhouse/document-drive` with many files, this is most of the work. A [replay](operations.md#inspect-retry-and-replay-processors) with `replayState: "operations"` reads no states.
- **Batches.** `onOperations` receives the waiting operations in order, up to 500 at a time. The same operations can arrive again after a crash, so write by document ID or operation ID.
- **Corrections.** An operation arrives again when something before it changed: a late edit of a peer, or [a change of a group or of the permissions](operations.md#change-a-group) that decides again about it. `operation.deniedReason` says that it does not count now. Write what `resultingState` has, and do not add up what the operations say.
- **Errors.** A processor that throws stops with the status `errored`. Its later operations wait, and all other processors and drives continue. A restart retries only the deletion of a drive. [Retry it](operations.md#inspect-retry-and-replay-processors) after you fix the cause. If the server cannot run the processor at the moment, for example because the database of the Reactor is not reachable, the server tries again itself. If a process of the package ends while several processors work in it, each of them receives its batch again, and only one that ends the process again stops.
- **Missing models.** An operation of a document whose model is not installed arrives without `resultingState`.
- **Deletions.** A processor receives the `DELETE_DOCUMENT` operation of a document if its filter includes the `document` scope. The deletion of its own drive always arrives, as the last operation before `onDisconnect`. A purge arrives as a `PURGE_DOCUMENT` operation in the same way, at the matching processors of every drive. Call `deletedDocumentId(operation)` from `@powerhousedao/shared/processors` to recognize both and to remove your rows. If the processor throws, the server keeps the deletion until a retry delivers it.

The factory receives this host object:

| Member | Support |
| --- | --- |
| `read` | All read operations of the TypeScript client, for every document |
| `client` | The deprecated TypeScript client, for reads. Use `dispatch` to write |
| `dispatch` | `execute`, `createInDrive` and `deleteDocument`, only inside `onOperations` and only with the package option `allowDispatch: true`. They return when the job is accepted. To wait for the result, call `read.waitForJob(id)`. On a server that protects a document, the same checks as for an anonymous caller apply to the write |
| `host` | `key`, `address` and `requiresPerson`. `requiresPerson` is `true` unless the policy is `OPEN` |
| `processorApp` | `switchboard` on a server, `connect` in the browser |
| `config` | The `config` object of the package options, as a `Map` |
| `relationalDb` | [Tables of this package](#store-tables) |
| `analyticsStore` | The [analytics store of the host](operations.md#analytics), for reads and writes with every policy. It can [watch a source](#watch-an-analytics-source) |
| `attachments` | The attachment service, if the host has one |
| `http` | Routes of the package, on a server only |
| `getReadModel` | `document-view` only. Instead of `document-indexer`, call `read.getOutgoingRelationshipEdges` and `read.getIncomingRelationshipEdges`. Give other read models their own table in `relationalDb` |

A processor can also define `onPurge(documentId)`. Only Rust hosts call it, so prefer `deletedDocumentId`.

### Update or rebuild a processor

**A processor of a new version goes on after the last operation of the version before**, as in TypeScript. The position changes its owner in the commit that installs the version. If the new code does not load, the old version goes on from its position.

If the new version needs its data in another form, ask for a rebuild. Add a `revision` to the options of the processor, or change it:

```json
{"kind":"processor","export":"processorFactory","options":{"revision":"2"}}
```

After the installation the server then does this:

1. It calls `clear()` of each processor of the new version that has one. **Your rows are yours: the server deletes none of them itself.** So write a `clear()` that empties your tables, or creates them again. A processor without it gets the operations on top of the old rows.
2. It delivers every operation from the first one, as a replay. A processor with `startFrom: "current"` begins where it began before.

If `clear()` throws or its process ends, nothing is delivered. The server calls it again after a pause, and the log has the error. So `clear()` must also work when a part of it was done already. A rebuild also waits while the factory throws for a drive, or while a drive cannot be read. The log then names the drive.

- **The same `revision`** goes on without a rebuild. A version without a `revision` never begins one.
- **The first `revision` counts as a change too.** The version before had none.
- **A processor with the status `errored`** stays stopped after an update that goes on. [Retry it](operations.md#inspect-retry-and-replay-processors). A rebuild starts it again.
- **An operation that is delivered during the installation** ends first. The server waits up to `server.drainSeconds` for it. If it takes longer, the server ends the process of the old version, and the new version gets these operations again.
- **With several servers on one database**, no server begins a delivery with the old code after the installation.
- **A package that the servers load at their start** has no such moment. The server that gets the work of the processor uses its own files. So give all servers the same files, and do not leave some with the old ones. If their `revision` differs, each change of the server begins a rebuild.
- **Without a new version**, an administrator can [replay a processor](operations.md#inspect-retry-and-replay-processors) with `clear: true`.

### Use a published workflow piece

Activepieces packages run without changes. Run one command in the project folder, and restart the server:

```sh
ph-rs package add @activepieces/piece-http@0.13.8 --registry https://registry.npmjs.org --piece http
```

`--piece` is the name of the export. [Add a published package to a server](#add-a-published-package-to-a-server) describes the command and its options.

**A server never downloads a piece on its own.** An operator approves each one with this command. A TypeScript server downloads a piece when a workflow names it. This difference is permanent, because a piece runs with the credentials of your connections. `searchPieces` and the piece picker in the editor therefore list only installed pieces. To look for others, use the [list of Activepieces](https://www.activepieces.com/pieces).

A step selects the piece with `pieceName`, `pieceVersion` and `actionName`. **If the server has another version, it runs the closest one**, with the rules of TypeScript:

| `match` | Which installed version runs |
| --- | --- |
| `exact` | The one that the step names |
| `compatible` | The newest one above it without a breaking change. For 0.13.7 this is 0.13.8, but not 0.14.0. For 1.2.0 it is also 1.3.0 |
| `fallback` | Without a compatible one, the newest older one of the same line. Without that, the newest of all. It can behave differently, so the log has a warning and the run counts it in `warnings` |
| `installed` | The one that belongs to the server, for `@powerhousedao/piece-core` and `@powerhousedao/piece-reactor` |
| `missing` | None. The workflow does not start. If only the trigger of a workflow in the settings is missing, the workflow can still be started by hand, and `triggerStates` has the status `ERROR` |

A version without the action or trigger is skipped. `pieceVersion` must be a complete version, not a range. [`blockResolutions`](operations.md#test-a-draft) shows the match and the reason for each block before you publish. The steps of a run and `triggerStates` have them as `versionMatch` and `versionNote`. When you add another version of a piece, it replaces the one before it, and the workflows go on with the new one. A trigger registers again with the new version (`isRepublish`) and keeps its place, so it finds no item twice.

Some actions have fields that depend on other fields, such as the body of an HTTP request. Put the resolved fields in the step's `propertySettings`. The engine uses them to refuse a missing required field and to open the files of a form upload. The [engine tests](../crates/ph-workflow/tests/activepieces.rs) and [server test](../crates/ph-switchboard/tests/workflow_pieces.rs) run five published packages. [Workflow limits and addresses](operations.md#workflow-limits-and-addresses) covers network access.

#### Change documents from a piece

A block with `requireReactor: "write"` gets `ctx.reactor` with the access of the person for whom the workflow runs. The rules and the names of the errors are those of TypeScript, so that code can compare `error.name` and a step can list a name in `retryOn`:

| `error.name` | Reason |
| --- | --- |
| `ReactorActionsFailedError` | The document did not accept an action. The text has the type of each such action and its reason, and `error.rejected` has their outcomes |
| `ReactorAccessDeniedError` | The person may not make this change. The text ends with the places of the actions, such as `denied action indexes: [0,2]`, which `deniedActionIndexes(error)` reads |
| `ReactorJobFailedError` | The job failed |
| `ReactorJobPendingError` | The server accepted the write, but cannot say how it ends or read the document after it. For example, its store failed for a moment or moved to another server, or the document is too large for one message. The change can exist, so the step is not tried again. The step is [`INDETERMINATE`](operations.md#settle-a-step-whose-outcome-is-unknown) |
| `ReactorRequestClosedError` | The code used `ctx.reactor` after its step ended |
| `DocumentModelUnavailableError` | The server does not have the model of the document |

- **`execute`, `executeAsync` and the other writes of `ctx.reactor` fail if any action was not applied.** The actions before it stay. If a new document exists and its place in the drive or its parent does not, the text of every error begins with `Document <id> was created, but:`. Look for that document before you try again. Those of `ctx.reactor.write` give the outcome of each action in `job.result.actions` instead.
- **A piece cannot delete a document with `"cascade"`**, run an action of the lifecycle such as `DELETE_DOCUMENT` or `UPGRADE_DOCUMENT` with `execute`, or pass on an action with a signer. It gets a `ReactorAccessDeniedError`. To delete one document, use `deleteDocument(id)`. The server refuses every other call that `ctx.reactor` does not have in the same way.

#### Pieces in a Worker

[A server in a Worker](worker.md#pieces-of-workflows) runs a piece in an isolate and not in Node. `ph-rs package bundle` makes one file of the piece and its libraries, and its output says in `needsNode` if the file uses a part of Node that an isolate does not have. Such a piece runs only with [a companion](worker.md#code-that-needs-node). These were the ten most used pieces of npm that talk to a service, by their downloads in the 30 days before 26 December 2026. A [script](../interop/pieces.mjs) bundles each one, installs it into a Worker, and calls one action that reads from a stand-in for its service:

| Piece | Downloads in a month | Archive | Action | Runs in | Result |
| --- | --- | --- | --- | --- | --- |
| `@activepieces/piece-slack` 0.24.8 | 1,049,300 | 1.3 MB | `slack-find-user-by-email` | Isolate | works |
| `@activepieces/piece-http` 0.13.8 | 753,930 | 1.3 MB | `send_request` | Isolate | works |
| `@activepieces/piece-gmail` 0.19.13 | 341,923 | 2.7 MB | `gmail_get_profile` | Isolate | works |
| `@activepieces/piece-google-sheets` 0.21.11 | 309,520 | 1.4 MB | `sheets_get_spreadsheet` | Isolate | works |
| `@activepieces/piece-linear` 0.9.7 | 306,383 | 2.6 MB | `linear_viewer_get` | Isolate | works |
| `@activepieces/piece-microsoft-outlook` 0.9.2 | 282,551 | 1.0 MB | `outlook_get_my_profile` | Isolate | works |
| `@activepieces/piece-notion` 0.10.2 | 251,163 | 1.9 MB | `notion_list_users` | Isolate | works |
| `@activepieces/piece-google-drive` 0.14.10 | 224,783 | 1.5 MB | `drive_get_file` | Isolate | works |
| `@activepieces/piece-salesforce` 0.11.2 | 180,010 | 1.1 MB | `get_current_user` | Isolate | works |
| `@activepieces/piece-google-calendar` 0.15.5 | 124,971 | 1.3 MB | `google_calendar_list_calendars` | Isolate | works |

A real provider can still behave differently than its stand-in. The script needs the network, so run it yourself after an update of a piece: `node interop/pieces.mjs`, or with the names of other pieces.

### Mount a lifecycle plugin

A plugin runs in the folder of its package. `ctx.options.configFile` is the path of `powerhouse.config.json` in the working directory of the server, also if the file does not exist. Use its folder to find the project. The [plugin tests](../crates/ph-switchboard/tests/package_plugin.rs) register a subgraph and read the authorization settings, and a [check with the official Portle plugin](../interop/portle.mjs) does so with the published source.

For a trusted plugin with a `default` export, use `ph-rs package import SOURCE OUTPUT --no-models --plugin default` or choose a named export and configuration in a recipe. Use `hostPlugins` in Switchboard settings to select registered modules and override their configuration. An empty list disables package plugins. If the list is absent, the host activates the statically approved plugin exports. [A server in a Worker](worker.md#host-plugins) runs plugins in its companion, and their hooks can run many times there.

```json
{
  "models": [],
  "extensions": [{
    "kind": "plugin",
    "entry": "src/inbox.ts",
    "export": "default",
    "options": {
      "module": "@team/inbox",
      "config": { "title": "Team inbox" }
    }
  }]
}
```

The [plugin adapter](../crates/ph-extensions/plugin.mjs) composes contributions and handles `transformServerOptions`, `onReadModelsRegistering`, `onHttpMounting`, `onReactorReady`, `onSubgraphsRegistering`, `onDrivesReady` and `onShutdown`. A transform can select public fields such as port, model subgraphs, inspection, metrics, MCP and analytics. Unsupported changes fail startup. Register Fetch handlers under the package prefix, use the supplied clients for authorized operations and register late graphs through the graph manager. See [the real host-core comparison](../interop/plugins.mjs) and the [Rust trait](../crates/ph-switchboard/src/plugins.rs).

### Trust the packages that you install

**A package can do everything that the system user of the server can do.** Its Node process can read the signing key, the credentials, the secrets key and the database, and it can use the network. This is the same in TypeScript, where a package runs inside the server. There is no restricted mode. The separate process, its limits and the [list of variables](#environment-logs-and-limits) protect the server from mistakes in a package, not from an author with bad intentions.

As an operator:

- **Install only packages of authors that you trust**, and review an update like a new package. The manifest pins the files, so the code cannot change after your review.
- **Give each server a system user of its own**, without other files or rights. A package can then only reach what belongs to that server.
- **Or run the server in a container**, with only its own data mounted. See the [deployment guide](deployment.md).
- Keep wallets and the keys of other services away from that user.
- If a package was not trustworthy, stop the server and [replace its keys](operations.md#replace-a-leaked-key).

Do not enable automatic installation from a peer. Code that needs an Express application, an internal TypeScript database handle, native add-ons or an undeclared service needs an appropriate host or adapter. Running a package's CLI is a separate capability from hosting every extension in that package.

## Other JavaScript entry points

```sh
ph-rs package invoke graphql isType '[null]'
ph-rs package run typescript --bin tsc -- --version
```

Use `invoke` for a trusted exported function with JSON-compatible inputs and output. Use `run` for a program or installed npm bin with its own terminal, environment and process exit status. The CLI uses `tsx` for TypeScript entry points when it is installed. No package name from synchronized data can launch a process. Direct invocation and inspection execute code. `ph-rs package verify` checks the artifact files without executing them.

## Run a TypeScript model without Node

`ph-rs package bundle --models` writes the models of a package into one JavaScript file. The file runs in QuickJS, which is a part of the server. A server without Node needs it, for example [a Worker](worker.md#models-of-packages). Without `--models` the command makes [an archive of the whole package](#the-archive-of-a-package), with this file in it. Building the file still needs Node, and `esbuild` in the project.

```sh
ph-rs package bundle ./interop/sprint.ts --models --select Sprint --case contracts/models/sprint.json --output target/sprint.quick.js
ph-rs package lock @team/sprint-embedded quickjs sprint.quick.js --root target --output embedded.json
ph-rs --no-examples --package target/embedded.json cases contracts/models/sprint.json
```

The first argument is a file or an installed npm package. Without `--select` the file has all its models. The command loads the models in Node and in QuickJS, compares their definitions, and runs the cases in both. It takes the suites in the folder `cases` of the project, and each `--case FILE`. With `--select`, it leaves out the ones in the folder that open another model. If anything differs, it writes no file. **It can only compare what a case does**, so add cases for all your reducers.

**The command and the lock run the code of the package.** Bundle only packages that you trust.

A model in QuickJS has what a reducer needs, and nothing of the server:

| A model uses | In QuickJS |
| --- | --- |
| `createHash` and `hash` of `node:crypto` | SHA-1, SHA-256, SHA-384 and SHA-512, but not MD5 |
| `randomUUID`, `randomBytes` and `getRandomValues` | Work, but a reducer with random numbers gives another state on each peer |
| `Buffer` | Text to bytes and back in all encodings of Node, and the functions to search, compare, copy, join and fill. The ones for numbers, such as `readUInt32BE`, are missing |
| `TextEncoder`, `TextDecoder` | `encode` and `decode`, only for UTF-8 |
| `structuredClone` | Only for plain objects and lists, and not for a `Date` or a `Map` |
| `Date` | The clock stands at the time of the action. While the module loads, it stands at 1970. When the server checks an input before there is an action, it is the present time. In Node it is always the present time |
| Hours and days of a `Date` in the local time zone | A Worker has UTC, and another server its own time zone, as in Node. Use `getUTCHours` and the like |
| `localeCompare`, `toLocaleString` | Know no languages, so they sort and write differently than Node. Compare with `<` instead |
| `Intl`, `URL`, `fetch`, timers, `process` and an exported `async` function | Missing. A model must be synchronous |
| Another module of Node | The command with `--models` refuses the package, and names the file and the module. Without it, the models become [a file for Node](#the-archive-of-a-package) |
| Another function of `node:crypto` or `Buffer` | The command refuses it if the import names it, also as `import * as crypto`. With `import crypto from "node:crypto"` it cannot see this. Then the job fails and stores nothing |

Such a model can still run in the [Node host](../crates/ph-model-js/README.md) of a server.

### The time limit in QuickJS

A call that reaches [`callSeconds`](operations.md#job-and-model-limits) ends, and the job fails. The engine looks at the clock after 10,000 calls or loops, after about 3,000 new blocks of memory or 0.5 MB in large ones, and in many functions that read a long text or list. From then on it starts no other function, so code that catches errors ends too. In a list with more empty places than fit into the memory, each place counts as a call. So does each step of an iterator in `drop`, `includes`, `join` and the methods of a set that get an object other than a plain set, and each value in `JSON.stringify` with a list of more than 128 names. A back reference in a regular expression counts more steps in a long text. `includes`, `indexOf`, `lastIndexOf`, `split`, `replace`, `replaceAll` and `normalize` need a time that grows with the length of the texts, and not with the length of the text times the one of the pattern. With a very long pattern, a search needs memory for copies of its size, and three times as much if the texts have characters outside of Latin-1.

Check the length of an input before you give it to any other function, such as `JSON.parse`, `Number` or a regular expression, and before you compare it with a `BigInt` by `==`. The engine looks at the clock only after such a step. A reducer that does this gives the same result on each computer.

`JSON.stringify` writes at most 500 lists and objects in each other, on each computer. With more it throws the `RangeError` of a full stack. A [state](differences.md) can have 117 levels.

A small function can call itself 1,000 times on each system, and 250 times through `forEach`, `map` or `reduce`. Through other functions of the engine there can be fewer calls, for example about 130 through `replace` with a pattern and a function. A function with many variables or arguments also has fewer. The highest number is not the same on each system, so a model that needs more can work on one computer and fail on another. Use a loop with a list instead of deeper calls. How deep a text `JSON.parse` reads also depends on the system. It reads 1,000 levels on each one.

`Error.stackTraceLimit` counts as 0 if you set it to an object.

In a Worker, the engine [counts its work](worker.md#limits-of-a-model) inside of all these functions.

A bundle contains a part of this SDK, so build it again after an update. A process boundary, a content digest and a declaration each serve a different purpose. None makes unknown npm code safe to execute.
