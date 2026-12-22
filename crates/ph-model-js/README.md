# JavaScript model hosting

A single persistent Node process hosts each trusted package. `ph_model_js::load(specifier, export)` returns the executable models in document type and version order. An empty export discovers structured, code-first modules, families, version tokens and conventional arrays. A named export can also be a factory. `NodeOptions::load_with` passes explicit positional JSON arguments and supports factories returning promises. `inspect` lists entrypoint exports without mounting them.

Use Node 24.2 or later with the project's `document-model` dependency installed. An npm root can publish a `./document-models` entrypoint. Local paths, ESM, CommonJS and TypeScript sources are supported. The source loader resolves relative `.js` imports to `.ts` siblings when needed. JSX and TSX transformation also requires `esbuild`. Package imports still follow Node resolution. Browser DOM plugins and services requiring a private application object need a compatible host.

```rust,ignore
let host = ph_model_js::NodeOptions {
    project_root: project.into(),
    timeout: std::time::Duration::from_secs(3),
    ..Default::default()
};
registry.register_all(host.load("@team/documents", "")?)?;
```

The worker validates the structured definition using the actual TypeScript inspector, binds each family member's executable version and calls the base-reducer 3 one-row primitive. The package's input validation, transforms, signature tuple conversion, typed errors and upgrade reducers run in JavaScript. Global and local projections remain separate.

Requests and responses default to 16 MiB. The default deadline is ten seconds per exchange and the V8 old-space limit is 256 MiB. Transport failures kill and reap the worker. A stale handle remains failed until the application reloads the approved package. Console output is separated from RPC. Only `PATH` and explicitly approved environment entries reach the worker by default. A trusted Node worker still has operating-system privileges, including file access and networking. For deployments use [digest-pinned packages](../ph-packages/README.md) and isolate credentials at the OS level.

## Optional QuickJS bundles

Enable the `quickjs` Cargo feature for browser-compatible synchronous packages. From the repository root after installing the Node dependencies, run

```sh
node crates/ph-model-js/bundle.mjs ./interop/sprint.ts Sprint target/sprint.quick.js
cargo test -p ph-model-js --features quickjs
```

`ph_model_js::load_bundle(&source)` runs the self-contained IIFE in process. QuickJS gets a time budget, stack and heap limits, basic browser primitives and no Node module loader. It supports synchronous exports and reducers. The bundle is executable code and requires approval. The bundler and Node worker share the same [runtime bridge](runtime.mjs).

To exercise the upstream code-first ledger and invoice fixtures without installing or building their monorepo, set `PH_TS_SOURCE` to the separate TypeScript checkout and run

```sh
cargo test -p ph-model-js --test checkout -- --ignored
```
