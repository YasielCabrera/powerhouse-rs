# WebAssembly model hosting

An import-free model can run in the Rust Wasmi interpreter or as a regular TypeScript document model. The [Sprint guest](../ph-sprint-example/src/lib.rs) exports one version. The [Board guest](../ph-sprint-example/examples/board.rs) exports an ordered family.

## Build and verify

Use a Cargo library with `crate-type = ["rlib", "cdylib"]`. Call `ph_model::export_model!(model)` for a constructor returning `ph_model::Result<ph_model::Model>` or `ph_model::export_models!(models)` for a constructor returning a vector of models. The exports exist only on wasm32 with the feature `guest` of `ph-model`. `ph-rs build` sets it. Without it, several models can be linked into one program.

From the repository root, with the npm dependencies installed, run

```sh
rustup target add wasm32-unknown-unknown
cargo build -p ph-sprint-example --lib --example board_model --features ph-model/guest --release --target wasm32-unknown-unknown --target-dir target
node --test crates/ph-model-wasm/js/*.test.mjs
cargo test -p ph-model-wasm --test all -- --ignored native_and_wasm
cargo test -p ph-model-wasm --test all -- --ignored a_versioned_guest
```

The complete artifact test also checks the original ledger ABI and its separately materialized Powerhouse definition. Build those using the repository's existing proof commands before running `cargo test -p ph-model-wasm --test all -- --ignored`. Set `PH_GUEST_TARGET` or `PH_LEDGER_TARGET` for Rust artifact directories outside `target`.

## Mount a model

Use `ph_model_wasm::load_embedded(&bytes)` to load one executable and `load_all(&bytes)` for an entire package. `load(&bytes, approved_definition)` additionally checks a separate definition and supports the proof ledger's required-field JSON Schema. `WasmOptions` configures the limits. A compiled module is shared across calls. Each call receives a new instance, a fuel budget and a bounded memory and table allocation. The instance starts with a copy of the memory of one that built the models already, so a call does not build them again. Build a guest again with this SDK to get this. An earlier one still works, and builds all models of its package in each call. Imports are refused.

The browser-compatible [ES module](js/model.mjs) requires `document-model`, `document-model/scalars` and `zod`. Supply bytes from an approved artifact.

```js
import { loadRustModels } from "./crates/ph-model-wasm/js/model.mjs";
const { documentModels, upgradeManifests } = loadRustModels(bytes);
```

The adapter builds real code-first declarations and refuses mismatched structured definitions. Domain logic and package-defined scalar predicates execute in the Rust guest. JavaScript's WebAssembly API has no fuel limit. Use trusted bytes and a dedicated worker for applications needing hard timeouts.

## ABI 1

The guest owns its memory and a request buffer. Call `prepare(len)` and copy UTF-8 JSON to the returned unsigned wasm32 offset. Call `run()` for the response length, then copy that many bytes from `output()`. Refresh the memory view after each guest call. A guest can also export `warm()`, which builds its models. Call it in one instance and write the bytes that it changed into the memory of each new instance, before `prepare`. An export with this name and another type is ignored. Export it only if all globals and tables have their first values again after a call, as in a Rust guest. The response contains either `value` or a structured `error` with `kind`, `message` and a domain `code` where applicable.

| Method | Request fields | Result |
| --- | --- | --- |
| `describe` | None | `abi` and ordered `models` with `version`, `definition` and optional upgrade source `from` |
| `reduce` | `index`, scoped `state`, `action` | Scoped `state` and ordered `dispatches` |
| `upgrade` | `index`, `document`, `action` | One migrated full document |
| `validateState` | `index`, `scope`, `state` | `true` or a validation error |
| `validateInput` | `index`, `scope`, `actionType`, `input` | `true` or a validation error |
| `scalar` | `index`, `name`, `value` | Whether the declared scalar accepts the value |
| `validateScalars` | `index`, `checks` as `[name, value]` pairs | Whether every value in a scope matches its package-defined scalar |

The runtime ABI is independent of network protocol versions. A successful model load establishes the locally approved definition and execution surface. It does not prove full Reactor compatibility.
