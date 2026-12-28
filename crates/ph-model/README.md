# Code-first Powerhouse models

`ph-model` turns Rust records into format-1 Powerhouse definitions and binds each operation to a typed reducer. The same source runs in a Rust process and in a `wasm32-unknown-unknown` guest. Native authoring needs Rust, Serde and this crate.

## A complete model

```rust
use ph_model::{DomainError, Model, ModelBuilder, ModelType, Result, json};
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Quota {
    available: i32,
}

#[derive(Serialize, Deserialize, ModelType)]
struct Spend {
    minutes: i32,
}

fn model() -> Result<Model> {
    ModelBuilder::new("example/quota", "Quota", 1, Quota { available: 90 })
        .author("Example team")
        .global::<Spend>("time", "spendMinutes", |quota, input, _| {
            if input.minutes <= 0 || input.minutes > quota.available {
                return Err(DomainError::new("OUT_OF_RANGE", "OutOfRange"));
            }
            quota.available -= input.minutes;
            Ok(())
        })
        .error("spendMinutes", "OutOfRange", "OUT_OF_RANGE")
        .build()
}

let m = model()?;
let action = m.action("spendMinutes", Spend { minutes: 30 },
                      "row-1", "2026-01-01T12:00:00.000Z")?;
let next = m.reduce(m.initial("global"), &action, &json!({}))?;
assert_eq!(next.state, json!({"available":60}));
assert_eq!(m.initial("global"), &json!({"available":90}));
assert_eq!(m.definition()["formatVersion"], 1);
# Ok::<(), ph_model::ModelError>(())
```

`Model::action` accepts an operation's creator key or wire type and adds the declared scope. The caller supplies the action ID and timestamp. Signing and persistence belong to the Reactor.

## Shapes and metadata

- Derive `ModelType` for concrete named structs and unit enums. Field and enum names honor Serde's `rename` and `rename_all`. Choose GraphQL-compatible wire names.
- `Option<T>` marks a nullable field, `Vec<T>` declares a list and `Box<T>` can break recursive Rust types. Use `Empty {}` for an empty input. Each state object needs at least one field. Omitting `local_state` declares the null local schema with `{}` as its initial value.
- The model name determines `NameState` and `NameLocalState`. A nested record can override its type name with `#[ph(name = "Task")]`. Input records acquire an `Input` suffix automatically. For state unions use one object per variant with `#[serde(tag = "__typename")]` or `#[serde(untagged)]`. Tagged variants must agree with their object type names. Declare shared fields with `#[ph(interface)]` and implement them using `#[ph(implements(Named))]`.
- `#[ph(scalar = "PHID")]` and other catalog annotations apply to the element type through nullable and list wrappers. The default mappings are `String`, `Boolean`, `Int`, `Float` and `Unknown`. Rust numeric fields also enforce their own deserialization ranges. Use values representable by every participating runtime.
- Add `#[ph(description = "...")]` to a record, field, enum or enum value. Fields and enum values also accept `#[ph(deprecated = "...")]`. A required input field can only be deprecated when a default exists.
- Use `#[ph(default = 5)]` for the default of an input field. Any expression that Serde can serialize works, such as a constant, an enum value, a list like `["new", "open"]`, a struct or `json!({"days": 3})`. `ModelBuilder::build` refuses a value that the type of the field does not accept.
- Use `#[ph(equals = "yes")]` for a field that accepts only one text. It is the `equals` of TypeScript, which writes `@equals(value: "yes")` into the schema and checks the regular expression `/^yes$/`. So put a `\` before each character that has a meaning there, as in `#[ph(equals = r"v1\.0")]`. It needs a field with a text, such as a `String` or a `PHID`, and not a list. `ModelBuilder::build` refuses any other pattern. A TypeScript model can have one, and its own package checks it. Inputs, defaults and the initial state are checked, but not what a reducer writes, as in TypeScript.
- A default is always in the GraphQL schema. When an operation runs without the field, only a string, boolean, number or enum default applies, and only to the typed input. The signed action does not change. A missing list or object stays missing, as in TypeScript, so a required one is refused.
- List types that no field uses with `#[ph(auxiliary(Audit, Priority))]` on a state record. They are the `auxiliaryTypes` of TypeScript, and the schema of the state has them.
- Register a custom predicate with `.scalar(Scalar::new("ItemTitle", Representation::String, |v| ...))` and use its name in the field annotation. The portable definition records the scalar's JSON representation. The executable supplies the predicate.
- Add `.description`, `.author`, `.website`, `.extension`, `.change`, `.module_description`, `.operation_info`, `.state_example`, declared errors and `.error_template` where appropriate. The default author is `Anonymous`. Example keys and module, operation and error keys are stable inputs to derived IDs. Keep them in Unicode NFC and avoid `/` within a key.

## Execution and evolution

A reducer gets the state of its scope, its typed input and a `ReducerContext`, as in TypeScript. `ReducerContext::action` is the signed action, with its ID, timestamp and signer. A reducer cannot read the rest of the document, such as its header or another scope, so it gives the same state on a server, in Connect and in an npm package. Put what a reducer needs into the input of the operation. `Model::reduce` also takes the scopes of the document, because the host of a JavaScript model needs them. A Rust reducer never gets them. Keep reducers independent of clocks, randomness, service calls and mutable process globals.

A successful transition owns its state and any emitted signals. Use `ctx.signal(Signal::CreateChildDocument { ... })` for typed child operations. Only the live executor should apply effects. Discard them during replay. A rejected transition never publishes a draft or signals. Typed records retain unrecognized state fields across unchanged projections. Keep a stable string `id` on list records whose extra fields must follow a reorder.

`ModelError::Domain` carries the operation code and message. `Invalid` indicates a malformed declaration, action or state. `Host` and `Unavailable` describe failed execution or missing behavior. Hosts should stop and retain a retryable operation on infrastructure failure.

Build one model per version. `ModelBuilder::upgrade_from` converts both initial and current scopes. `Model::with_upgrade` accepts a full-document callback for specialized migrations. `family([v1, v2])` checks ordered consecutive versions, shared metadata and upgrade links, then gives every executable the complete definition. `Registry::register_all` stages a batch atomically. A Reactor should select a document's pinned version with `Registry::get`. `migrate_document` runs the upgrade path, guards identity and authorization, and stamps the current state. Snapshot authorization and explicit snapshot replacement remain Reactor responsibilities.

**A migration must accept its own result.** Two people can upgrade a document before their peers sync, and then the migration runs twice. If the second run fails, or gives a state that the new version refuses, the document stops with `invalid state after upgrade` or `before migration`. A migration that renames a field therefore keeps the new field if it is there. With `upgrade_from`, the old type must also read the new state, so give a field that disappears `#[serde(default)]`, or use `with_upgrade`.

The [Sprint model](../ph-sprint-example/src/lib.rs) mirrors the TypeScript fixture. The [Board family](../ph-sprint-example/examples/board.rs) shows two versions, nested inputs, catalog and custom scalars, examples, local state, dispatch, and migration. See [JavaScript hosting](../ph-model-js/README.md), [Wasm hosting](../ph-model-wasm/README.md) and [deployment manifests](../ph-packages/README.md).
