# Approved model packages

A deployment manifest records trusted local artifacts and the model identities the application expects. Its location and contents come from the deployment operator. Never accept a manifest path or executable from a remote document or sync handshake.

## Capture a candidate

The `lock` example executes a trusted local build to collect its model definitions. Run it in the deployment directory. Review the JSON before approving it. Protect the approved file and the installed dependency tree against edits.

```sh
cargo run -q -p ph-packages --example lock -- lab/sprint node interop/sprint.ts Sprint package-lock.json > sprint.ph.json
cargo run -q -p ph-packages --example lock -- lab/sprint wasm target/wasm32-unknown-unknown/release/ph_sprint_example.wasm > sprint-wasm.ph.json
```

The arguments are the package name, runtime, relative entrypoint, optional export or separate Wasm definition path, and any additional pinned files. Use `-` for an absent selector before extra files. For a named Node factory, place `--args '[2,{"mode":"public"}]'` after the export name to store positional arguments in the manifest. Keep secrets out of this file. For a QuickJS bundle enable `--features quickjs` and use runtime `quickjs`. The [Wasm instructions](../ph-model-wasm/README.md) build the second example.

`formatVersion` and `hostApi` are both `1`. The loader checks SHA-256 over each artifact's exact bytes. `provides` contains one `id`, `version` and `definitionSha256` per executable. The definition digest covers canonical JSON for the entire inspected definition, including its version family. Two implementations may have different executable digests and identical definition digests. Run behavioral conformance checks separately before promoting an update.

The package may include additional `requires` model pins. Those versions and definitions must already be present. Native Rust applications can bind an explicit factory name using `PackageLoader::register_native` and a `Binding::Native` entry instead of opening dynamic libraries.

## Install and inspect

```rust,ignore
let mut registry = ph_model::Registry::new();
let package = ph_packages::verify(std::path::Path::new("sprint.ph.json"))?;
let loader = ph_packages::PackageLoader::default();
let installed = loader.install_verified(&mut registry, &package)?;
```

`verify` checks paths, artifact sizes, digests, host versions and the manifest's shape without executing code. Use `install(&mut registry, path)` for default hosting or retain a `PackageLoader` to register native factories and disable individual hosts. A failed model binding, missing dependency, conflicting version, changed digest or incomplete upgrade chain leaves the prior registry intact.

The optional `extensions` array can point to separately hosted subgraphs, processors, editors or other trusted entrypoints. Each entry contains `kind`, relative `path`, `export` and optional JSON `options`. Register the path in `artifacts`. `verify` returns resolved absolute paths as `package.extensions`. Call `package.recheck()` before handing them to the relevant host. Model installation does not run extension exports.

## Trust boundary

All manifest paths are relative to the manifest's directory. Use regular files and normalized path segments without symlinks or traversal. Local source imports in the Node worker require pins. The installed npm dependency tree and Node binary remain trusted application dependencies. Pin the package manager lockfile and deploy immutable dependencies. The Node import check detects accidental undeclared sources and does not confine arbitrary JavaScript or stop a privileged actor racing file replacement. Wasm and QuickJS load the verified bytes directly. Resource limits and host policy are local settings.

## Cross-runtime verification

After building the Sprint guest with the [Wasm instructions](../ph-model-wasm/README.md), run the four-host test from the workspace root.

```sh
cargo test -p ph-packages --features quickjs --test all -- --ignored portability::
```

The test approves independent artifacts against the same canonical definition, installs each in a fresh registry and takes one action from each of native Rust, Node, Wasm and QuickJS. Every host replays every action. It compares the state after each row and checks that all four reject the same duplicate.
