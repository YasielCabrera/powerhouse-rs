# The original interoperability proof

A working experiment with **code-first document models only**. A Rust application can run a TypeScript model, a TypeScript reactor can run a Rust model, and both can exchange signed operations over the existing Powerhouse GraphQL API.

The lab executable handles **one document on `main` per checkpoint**. It owns local storage, offline edits, signing, verification, replay and the request side of sync. A real TypeScript reactor hosts the collection and manages its membership. The lab uses disposable keys, open authorization and loopback HTTP. Use test data only.

## Run the proof

Use Node 24.2 or newer, npm, stable Rust with rustup, and a C compiler for QuickJS. Tested on Apple silicon with Node 24.14.0, npm 11.9.0 and Rust 1.100.1.

```sh
rustup target add wasm32-unknown-unknown
npm ci --ignore-scripts
npm run demo
```

The first run builds the Rust CLI, the ledger Wasm and the embedded JavaScript bundle. The demo starts disposable Powerhouse reactors on this machine, performs real reads and writes, checks convergence and shuts them down. No Powerhouse checkout, account or external service is required after installing the dependencies.

Look for these lines among the 12 checks.

```text
PASS  Rust → TypeScript    offline +5 survived restart, total 8, hash A9tzMesNrr8T2r4btQuGQOS9W6A=
PASS  Rust → hub → Rust    two offline writers converged at 13 points
PASS  Connect → hub → Rust all three agree, hash sXub9Fyaa7dGFct+cCBF2m4AwIo=
```

## Make the replicas disagree

```sh
npm run lab
```

At the `lab>` prompt try the commands below. Each side keeps its own copy until you run `sync`.

```text
ts add 3 Design
rs add 5 Build
sync
rs title First
ts title Second
sync
undo
sync
redo
sync
show
```

The first sync takes both copies to 8 points. The next one delivers the earlier Rust edit last. Both titles settle on `Second`. Undo reveals `First` and redo restores `Second`. Each sync prints the pending count and compares state hashes.

Use `info` for copyable commands to join from a **second Rust process**. Use `quit` to shut down the server and delete the temporary journals. Run `help` for all commands.

## Choose an integration

| Goal | Implementation | Try it after the build |
| --- | --- | --- |
| Write a model in Rust | [Typed state, actions and reducer](../crates/ledger/src/lib.rs) | `cargo run --locked -p ledger --example native` |
| Load a code-first contract in a native Rust app | [Rust replica with a native reducer](../examples/replica.rs) | `cargo run --locked --example replica` |
| Use the Rust model in TypeScript | [Wasm adapter](../interop/wasm-model.ts) calls `defineDocumentModel` and `materialize` | `npm run lab` |
| Run a TypeScript model from Rust | [Node worker](../interop/worker.ts) imports a trusted file or installed package | `cargo run --locked --example mount` |
| Ship the TypeScript reducer inside a Rust process | [QuickJS host](../src/embedded.rs) loads a prebuilt bundle | `cargo run --locked --features embedded --example mount -- target/model.js` |

The [TypeScript sprint](../interop/sprint.ts) is a normal project with no Rust imports. Both modes of the [mount example](../examples/mount.rs) rename it, set a goal, add a task and complete it. The embedded runtime needs Node only at build time. The [Rust ledger](../crates/ledger/src/lib.rs) compiles into a native library and a Wasm module with zero host imports. Both use the same reducer.

`npm run build` also writes `target/ledger.definition.json` and `target/sprint.definition.json`. These are the structured Powerhouse definitions for the two models. A definition describes the contract. The application still supplies the executable reducer.

## Try a code-first project

From the repo root, use one journal with both TypeScript hosts.

```sh
peer=./target/debug/powerhouse-rs
file="$(mktemp -d)/sprint.json"
"$peer" --module ./interop/sprint.ts --export Sprint "$file" create offline
"$peer" --module ./interop/sprint.ts --export Sprint "$file" edit ADD_TASK '{"id":"1","title":"Try Rust"}'
"$peer" --bundle target/model.js "$file" edit COMPLETE_TASK '{"id":"1"}'
"$peer" --module ./interop/sprint.ts --export Sprint "$file" show
```

For another project, pass a trusted package specifier or a Node-loadable file and its named, materialized export. Use compiled ESM if the project's TypeScript needs a build step. Repeat the host arguments on every invocation. The journal never chooses a path to execute.

To run another model inside QuickJS, pass the module, export name and an output name to [the bundler](../interop/bundle.ts). This example writes `target/my-sprint.js` and replays the journal above.

```sh
npm run bundle -- ./interop/sprint.ts Sprint my-sprint
"$peer" --bundle target/my-sprint.js "$file" show
```

Use a fresh checkpoint when switching to another model. The automatic build reserves `target/model.js` for the sprint demo.

Use a single model version with object state and synchronous global operations. Every participating reactor must register the same model and version. The standard demo registers only its fixtures. [The source run](../interop/from-checkout.mjs) shows how to add another project.

## Verify

```sh
npm run check
npm test
```

The checks cover Rust formatting and Clippy, TypeScript types, Prettier, offline protocol fixtures, signed checkpoints, both host modes, Wasm and live sync. For the original Rust-only tests without a Node installation, use `cargo test --locked -p powerhouse-rs -p ledger`.

To run the live checks against Powerhouse source, point this optional command at an installed and built monorepo matching [the tested revision](https://github.com/powerhouse-inc/powerhouse/tree/9d50bea2271f1350df2ad9ae87afeef76e9be629).

```sh
npm run demo:source -- /path/to/powerhouse
```

This adds a thirteenth check that runs an unmodified code-first project from the checkout in both Node and QuickJS. The default demo pins the npm artifacts to `6.3.0-dev.30`.

See [the original findings](../docs/interop.md) for the protocol and tradeoffs. The [main workspace](../README.md) has since grown into a multi-document Reactor and Switchboard.
