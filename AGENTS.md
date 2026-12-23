# Powerhouse in Rust

This repository is an experimental, unofficial **Rust port of [Powerhouse](https://github.com/powerhouse-inc/powerhouse)**, which is written in TypeScript. Powerhouse is a local-first stack for versioned document models: a Reactor keeps signed operation history, Switchboard serves it over GraphQL, and Connect edits it.

The upstream repository is the reference. This one reimplements its observable behavior in Rust, so that Rust and TypeScript peers can sync the same documents. It is not a fork. The main exception is Connect: `ph-connect` can serve upstream's own browser UI on top of a Rust worker.

- **Pinned reference:** npm packages at `6.3.0-dev.30` and upstream commit [`9d50bea`](https://github.com/powerhouse-inc/powerhouse/tree/9d50bea2271f1350df2ad9ae87afeef76e9be629). Compare against this commit, not upstream `main`, which moves ahead of the port.
- **In scope:** structured, code-first document models only. Do not port upstream's older document model formats.

## Rules for port work

1. **Read upstream before you change ported behavior.** Get the source as shown below and find the matching file in the table. Your memory of Powerhouse may describe another version.
2. **Match what a peer or client can observe:** wire format, canonical bytes, hashes, signatures, operation order, GraphQL schema, errors and permissions. Database layout, scheduling, crate structure and trait names are local choices, so write idiomatic Rust there.
3. **Treat a difference from upstream as a bug in this port** until upstream source or a test shows that it is intentional. [Differences from TypeScript](docs/differences.md) lists the known ones. Change its row in the same commit when you add or remove a difference.
4. **Never change an expected value to make a test pass.** Files in `contracts/` are shared evidence that other ports use, and released cases are immutable. If a released case itself disagrees with the pinned upstream, stop and report it. See [contracts/README.md](contracts/README.md).
5. **Keep the upstream checkout read-only.** All changes and generated files belong in this repository.
6. **Do not move the pinned version as a side effect.** It appears in `package.json`, `contracts/catalog.json`, Rust source, tests and docs. An upgrade is its own task.

## Get the upstream source

Reuse the checkout in `PH_TS_SOURCE` if it is set and at the pinned commit. Otherwise fetch that commit to a directory outside this repository. This is enough to read the source. The test profiles that use `PH_TS_SOURCE` need a built checkout.

```sh
git init ../powerhouse-reference
git -C ../powerhouse-reference fetch --depth 1 https://github.com/powerhouse-inc/powerhouse 9d50bea2271f1350df2ad9ae87afeef76e9be629
git -C ../powerhouse-reference checkout FETCH_HEAD
```

## Where upstream code lives here

| Upstream (TypeScript) | This repository |
| --- | --- |
| `packages/shared/document-model`: models, reducers, action IDs, signatures | `ph-model`, `ph-model-derive`, `ph-wire`, `ph-signing` |
| `packages/shared/document-model/auth-v1.ts`: permission rules | `ph-policy` |
| `packages/reactor/src/derivation`, `packages/reactor/src/decision`: replay, reordering, retractions | `ph-history` |
| `packages/reactor/src/sync`: peer channels | `ph-sync`, `ph-sync-graphql` |
| `packages/reactor/src/storage`: persistence | `ph-store` and the `ph-store-*` adapters |
| `packages/reactor/src`, the rest: queue, executor, read models, client | `ph-reactor`, `ph-sdk` |
| `packages/reactor/src/processors`, `packages/shared/processors` | `ph-processors` |
| `packages/reactor-api`, `apps/switchboard` | `ph-api`, `ph-switchboard`, `ph-extensions` |
| `packages/reactor-browser`, `packages/connect-core`, `apps/connect` | `ph-connect`, `ph-connect-worker`, `ph-store-browser` |
| `packages/reactor-drive`, `packages/reactor-group` | `ph-drive`, `ph-system-models` |
| `packages/reactor-{attachments,hypercore,mcp,privacy,router}` | `ph-attachment*`, `ph-store-hypercore`, `ph-mcp`, `ph-privacy`, `ph-router` |
| `packages/reactor-workflow`, `packages/workflow` | `ph-workflow`, `ph-secrets` |
| `packages/renown`, `packages/registry`, `packages/analytics-engine` | `ph-identity`, `ph-registry` with `ph-packages`, `ph-analytics` |
| `packages/host-core`, `packages/desktop`, `clis/` | `ph-host`, `ph-desktop` with `ph-window`, `ph-cli` |

The mapping is approximate and omits crates without a direct counterpart. The [workspace map](docs/implementation.md#workspace-map) describes every crate, and some crates have a README with their own rules.

## Layout

- `crates/`: the implementation. New work almost always goes here.
- `src/`, `tests/`, `examples/*.rs`: the original single-document proof, kept as a demo. It has its own sync code. Fix the Reactor, sync or Switchboard in `crates/`, and change this only when the task names the proof.
- `interop/`: scripts that run Rust against the real TypeScript packages.
- `contracts/`: language-neutral cases and the drivers for each port.
- `docs/architecture/`: design proposals. They may not match the code. For current behavior, use the other files in `docs/` and the source.

## Commands

Use rustup, which reads the pinned version from `rust-toolchain.toml`, and Node 24. Run everything from the repository root.

```sh
cargo test --locked -p ph-reactor    # test the crate you changed
npm ci --ignore-scripts              # once, before any npm command
npm run format                       # Prettier and rustfmt
npm run check                        # tsc, Prettier, rustfmt, Clippy with -D warnings
npm test                             # same as `npm run verify -- core`; slow
npm run verify -- core interop       # core plus live Rust and TypeScript peers
```

- **`cargo test` without `-p` tests only the root proof package.** It passes without touching `crates/`. Name the crates you changed.
- Some tests are `#[ignore]`d because they need PostgreSQL, npm packages or an upstream checkout. A green `cargo test` does not cover them. The `scripts/verify.mjs` profiles run them.
- The `source` and `browser` profiles need `PH_TS_SOURCE` set to a built upstream checkout at the pinned commit. [Reproduce the checks](docs/qualification.md#reproduce-the-checks) lists the setup for each profile.

Before you finish, test each changed crate and run `npm run check`. For changes to the wire format, sync, signing, policy, replay or GraphQL, also run `npm run verify -- core interop`. Report every check that you could not run.

When behavior or a public API changes, update the matching guide in `docs/` in the same commit.
