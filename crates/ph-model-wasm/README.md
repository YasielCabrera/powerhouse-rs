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

A replay reduces many operations at once. The host sends the states only once then, and each action gives what it changed. The result is the same as with one call for each action, with these rules:

- Each action runs in a new instance, with a copy of the memory that has the states. So a reducer never sees the static variables of an earlier action.
- Each action has fuel of its own. A batch ends before a state or an action could reach a limit of a single call, and single calls go on from there. So a batch refuses the same actions.
- The memory with the states and its copy share the limit of one call.
- The answers of one batch have about 4 MB at most, and those of the last action.
- An action that changes most of the state gains nothing from a batch, and the replay soon uses single calls. So let an action change only what it has to. For example, do not give all elements of a list new numbers.
- A guest whose memory has more than 16 MB before its first call gets one call for each action.
- A guest of an earlier SDK gets one call for each action. Build it again to make the replay of a large document faster.

The browser-compatible [ES module](js/model.mjs) requires `document-model`, `document-model/scalars` and `zod`. Supply bytes from an approved artifact.

```js
import { loadRustModels } from "./crates/ph-model-wasm/js/model.mjs";
const { documentModels, upgradeManifests } = loadRustModels(bytes);
```

The adapter builds real code-first declarations and refuses mismatched structured definitions. Domain logic and package-defined scalar predicates execute in the Rust guest. JavaScript's WebAssembly API has no fuel limit. Use trusted bytes and a dedicated worker for applications needing hard timeouts.

## ABI 1

The guest owns its memory and a request buffer. Call `prepare(len)` and copy UTF-8 JSON to the returned unsigned wasm32 offset. Call `run()` for the response length, then copy that many bytes from `output()`. Refresh the memory view after each guest call. A guest can also export `warm()`, which builds its models. Call it in one instance and write the bytes that it changed into the memory of each new instance, before `prepare`. An export with this name and another type is ignored. Export it only if all globals and tables have their first values again after a call, as in a Rust guest. The same counts for `chain()`, which is [below](#many-actions). The response contains either `value` or a structured `error` with `kind`, `message` and a domain `code` where applicable.

| Method | Request fields | Result |
| --- | --- | --- |
| `describe` | None | `abi` and ordered `models` with `version`, `definition` and optional upgrade source `from` |
| `reduce` | `index`, scoped `state`, `action` | Scoped `state` and ordered `dispatches` |
| `upgrade` | `index`, `document`, `action` | One migrated full document |
| `validateState` | `index`, `scope`, `state` | `true` or a validation error |
| `validateInput` | `index`, `scope`, `actionType`, `input` | `true` or a validation error |
| `scalar` | `index`, `name`, `value` | Whether the declared scalar accepts the value |
| `validateScalars` | `index`, `checks` as `[name, value]` pairs | Whether every value in a scope matches its package-defined scalar. If it is `false` and one of the values is in a union, ask `validateState`, because the state can fit another member |

The runtime ABI is independent of network protocol versions. A successful model load establishes the locally approved definition and execution surface. It does not prove full Reactor compatibility.

### Many actions

A guest that exports `warm()` can also export `chain()`. It works like `run()`, but the guest keeps the states between two requests:

| Method | Request fields | Result |
| --- | --- | --- |
| `states` | `index`, `states` by scope | `true`. The guest keeps these states |
| `check` | None | `true` or a validation error. It does the work of a single call with the whole states, and forgets them: it checks and copies them two times, and writes them once |
| `reduce` | `action` | `change` and ordered `dispatches`. The guest keeps the old state |
| `apply` | `scope`, `change` | `true` or a validation error. The state of this scope has the change now, and the guest copied, wrote and checked the new values |

Call `states` in one instance, and `check` in a copy of it. The fuel of both is what a single call needs in addition to `reduce`. Three times the fuel of each `apply`, without the part that an empty change needs too, is more than what a single call needs for the new values. For each action, copy the memory of this instance into a new one and call `reduce` there. Then call `apply` in the first instance. So the first instance never runs code of the model. If the package has scalars of its own, `reduce` checks both states, and `check` and `apply` do not. An answer with an unknown field is an error. `change` is absent or `null` if the state stays the same. [change.rs](../ph-model/src/change.rs) describes its form. An error of `reduce` changes nothing, and the next action can follow.
