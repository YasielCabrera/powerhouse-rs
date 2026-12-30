# JavaScript model hosting

A single persistent Node process hosts each trusted package. `ph_model_js::load(specifier, export)` returns the executable models in document type and version order. An empty export discovers structured, code-first modules, families, version tokens and conventional arrays. A named export can also be a factory. `NodeOptions::load_with` passes explicit positional JSON arguments and supports factories returning promises. `inspect` lists entrypoint exports without mounting them.

Use Node 24.2 or later with the project's `document-model` dependency installed. An npm root can publish a `./document-models` entrypoint. Local paths, ESM, CommonJS and TypeScript sources are supported. The source loader resolves relative `.js` imports to `.ts` siblings when needed. JSX and TSX transformation also requires `esbuild`. Node 26 only removes types, so a TypeScript source with syntax such as `enum` or parameter properties needs Node 24 there, or a build to JavaScript. Package imports still follow Node resolution. Browser DOM plugins and services requiring a private application object need a compatible host.

```rust,ignore
let host = ph_model_js::NodeOptions {
    project_root: project.into(),
    timeout: std::time::Duration::from_secs(3),
    ..Default::default()
};
registry.register_all(host.load("@team/documents", "")?)?;
```

The worker validates the structured definition using the actual TypeScript inspector, binds each family member's executable version and calls the base-reducer 3 one-row primitive. The package's input validation, transforms, signature tuple conversion, typed errors and upgrade reducers run in JavaScript. Global and local projections remain separate.

Requests and responses default to 16 MiB. The default deadline is two minutes for the import of a module and ten seconds for each later exchange, and the V8 old-space limit is 256 MiB. Console output is separated from RPC and goes to the log of the host, with limits. Only `PATH`, `SystemRoot` on Windows, and explicitly approved environment entries reach the worker by default. A trusted Node worker still has operating-system privileges, including file access and networking. For deployments use [digest-pinned packages](../ph-packages/README.md) and isolate credentials at the OS level.

## Failures and restarts

[`runtime.mjs`](runtime.mjs) decides which failures belong to a reducer, and [`host.rs`](src/host.rs) reads that decision for the Node, QuickJS and browser hosts.

| Failure | Result |
| --- | --- |
| The reducer throws any value, or its input is invalid | The operation is stored with the error text that TypeScript stores. The state does not change. |
| The state or a dispatched signal cannot be stored: it holds a `BigInt`, a cycle or an unpaired surrogate | The job fails and nothing is stored. The worker stays in use. |
| The call times out, the process exits, a frame cannot be read, or QuickJS reaches its heap limit | The job fails. The next call starts a new worker. A failed start also fails the job and is never stored on the operation. |

A state is stored as `JSON.stringify` writes it: a member that is `undefined` disappears, and `NaN` becomes `null`. The state is not checked against the model's schema, because TypeScript does not check it either.

Every restart logs one line with the model and the cause. A call that finds a process that ended while it was idle restarts it and succeeds. A restarted process must list the same definitions, and an approved package must still match its digests. After a failed restart the host waits 1 second, then twice as long each time, up to 60 seconds. A process that ends in the middle of a [batch](#batches) keeps the answers before that. After three failed restarts `Model::unavailable` returns the reason and a server's `/ready` answers 503. That check also makes the next attempt when it is due.

## Batches

A replay asks `Model::reduce_batch` for many operations at once. The Node host sends the states and the actions in one message, and [chain.mjs](chain.mjs) answers each action with only what it changed. The states, hashes and errors are the same as with one call for each operation. A message ends after 100 ms or 4 MiB of answers, and the next one has the rest. So an edit of another document does not wait for a long replay. It also ends before a state could pass `maxMessageBytes`, so the limit is the same as for single calls. A single edit and QuickJS use one call for each operation. [WebAssembly](../ph-model-wasm/README.md#mount-a-model) has batches of its own. The [remote host](src/remote.rs) has the same program on its other side.

## Optional QuickJS bundles

Enable the `quickjs` Cargo feature for synchronous packages. [The guide](../../docs/packages.md#run-a-typescript-model-without-node) has the command for a package author, and what a model can use there. `bundle` is the same bundler as a function. It gives an error with the reason if a model needs Node. From the repository root after installing the Node dependencies, run

```sh
node crates/ph-model-js/bundle.mjs ./interop/sprint.ts Sprint target/sprint.quick.js
cargo test -p ph-model-js --features quickjs
```

`ph_model_js::load_bundle(&source)` runs the self-contained IIFE in process. QuickJS gets a time budget, stack and heap limits, basic browser primitives and no Node module loader. Its clock stands at the time of the action. A program for WebAssembly cannot contain the engine, because that is C code. It starts [`ph-quickjs`](../ph-quickjs) as a module of its own, and gives it as `QuickJsOptions::module`. That engine counts its work instead of the time. It supports synchronous exports and reducers. The bundle is executable code and requires approval. The bundler and Node worker share the same [runtime bridge](runtime.mjs). A bundle contains that bridge, so build it again after an update of this crate.

To exercise the upstream code-first ledger and invoice fixtures without installing or building their monorepo, set `PH_TS_SOURCE` to the separate TypeScript checkout and run

```sh
cargo test -p ph-model-js --test all -- --ignored checkout::
```
