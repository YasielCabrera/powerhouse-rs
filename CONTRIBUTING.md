# Contributing

This repository is an unofficial Rust port of [Powerhouse](https://github.com/powerhouse-inc/powerhouse). The TypeScript source is the reference. [AGENTS.md](AGENTS.md) has the rules for port work, the pinned reference commit and a map from upstream packages to crates. They apply to every contributor. Contributions are licensed under the [AGPL-3.0](LICENSE).

## Set up

1. Install [rustup](https://rustup.rs) and Node 24. rustup reads `rust-toolchain.toml` and installs the right compiler, Clippy, rustfmt and the Wasm target on first use.
2. Install the [system libraries](docs/desktop.md#platform-requirements) for your platform. The workspace includes native windows.
3. Run `npm ci --ignore-scripts`.

## Make a change

1. Create a branch from `main`.
2. Add a test that fails without your change. First look for a test that you can extend, and do not check the same behavior twice. The files in `tests/` of a crate are modules of one program. Name a new file in `tests/all.rs`.
3. Test the crates you changed with `cargo test --locked -p <crate>`. For the tests of one file add `--test all <file>::`. A plain `cargo test` covers only the root demo package.
4. Run `npm run format` and `npm run check`.
5. If you changed the wire format, sync, signing, policy, replay or GraphQL, also run `npm run verify -- core interop`.
6. Update the guide in `docs/` when behavior, a setting or a public API changes. The [settings reference](docs/settings.md) comes from the doc comments in the source, and a test fails until you generate it again. The page names the command.
7. Open a pull request against `main`. Say why the change is needed, what users will notice and how you tested it. Do not edit `CHANGELOG.md`. It is written from the merged pull requests.

## Checks on a pull request

Every push to a pull request starts the [CI workflow](.github/workflows/ci.yml). The `required` job passes only when all of these jobs passed, and a pull request needs it to merge. The last two run only for the changes in their row, and `required` accepts that they were left out.

| Job | Run the same check locally |
| --- | --- |
| Format, types and Clippy | `npm run check` and `npm run docs` |
| Licenses and sources of dependencies | `npm run dependencies -- policy` |
| Rust tests (servers) | `npm run verify -- servers`, for `ph-cli` and `ph-switchboard` |
| Rust tests (apps crates) | `npm run verify -- apps crates`, for all other crates |
| Model hosts and contracts | `npm run verify -- hosts` |
| Switchboard in a Durable Object (alone, native programs) | `npm run verify -- cell` for both, or `cell-alone` and `cell-native`, each on its own machine |
| Size and adapters of the Worker | `npm run verify -- bundle adapters` |
| Build and test on Windows x64 | `npm run verify -- ph-cli`, `ph-switchboard`, `apps` and `crates`, each on its own machine |
| TypeScript peers, for a change of the wire format, models, drives, sync, signatures, identity, policy, history, the Reactor, the API, `contracts/` or `interop/` | `npm run verify -- peers` |
| PostgreSQL (stores), for a change of `ph-store`, `ph-store-pg` or `ph-runtime` | `npm run verify -- stores` |
| PostgreSQL (databases), for the same crates, `ph-extensions`, `ph-switchboard`, `ph-policy`, `ph-api`, `ph-secrets`, `ph-packages` and `ph-processors` | `npm run verify -- databases` |
| PostgreSQL (instances), the tests with several servers, for a change of only `ph-identity`, `ph-reactor` or `ph-workflow`. `databases` has them too | `npm run verify -- instances` |

Every pull request has some real TypeScript peers: a Switchboard, a Connect Reactor and the online client exchange documents with the native server in the job for the model hosts, and with the Worker in the job for the Durable Object. A change of the workflow, of `scripts/verify.mjs`, or of the `Cargo.toml` or a lockfile in the root folder starts all jobs.

A pull request that changes the container image also starts the [container workflow](.github/workflows/container.yml). It is not part of `required`. Run `node scripts/container.mjs` for the same check. It needs Docker.

After the merge, the workflow also builds the workspace on macOS arm64. A pull request does not wait for this, because GitHub has too few free Macs. If you use another system, start the nightly workflow for a change that could break macOS.

`npm test` runs the Rust tests and the model hosts together. The log of a test job contains the full output of every step, and names the failed ones.

The [nightly workflow](.github/workflows/nightly.yml) runs the profiles that are too slow for each push: all scripts with TypeScript peers, the reference source, all tests with PostgreSQL, the previous release, generated projects, browsers, [released Safari](docs/qualification.md#checks-with-released-browsers), desktop windows, the container image, the [installation from Git](docs/install.md) on a new computer, the advisories of the dependencies, and the core profile on macOS. It builds the TypeScript reference at the commit in `contracts/catalog.json`. A maintainer can also start it by hand from the Actions tab or with `gh workflow run nightly.yml --ref <branch>`. Do this for a change that only these profiles cover. The [installers workflow](.github/workflows/installers.yml) builds the desktop installers and [installs, uses and removes them](docs/qualification.md#installers) on Windows, Linux and an Intel Mac. Start it for a change of the packaging.

## API documentation

`ph-model`, `ph-model-derive`, `ph-sdk`, `ph-remote` and `ph-router` are the crates that an application or client calls directly. Each public item in them needs a doc comment. `npm run docs` builds their pages in `target/doc` and fails for a missing comment or a broken link. The other crates are internal and have no such rule.

## Check the dependencies

```sh
npm run dependencies
```

The command checks `Cargo.lock`, the lock file of the desktop shell in `crates/ph-cli/templates` and both npm lock files. It uses [cargo-deny](https://embarkstudios.github.io/cargo-deny/) and `npm audit`. The first run builds cargo-deny in `target/tools`.

- **Licenses.** The project is AGPL-3.0-only, so a dependency needs a license that is compatible with it. [deny.toml](deny.toml) lists the accepted ones.
- **Sources.** Only crates.io and the npm registry are accepted, not Git repositories.
- **One crypto library.** The programs use `ring`. The command fails when a feature of a dependency adds `aws-lc-rs`. The clients in the tests can have it. Call `ph_http::use_ring()` before you build a client of `reqwest` or of a library that uses it. Otherwise the client panics in the programs, but not in the tests.
- **Advisories.** The command reports each known weakness and each crate that nobody maintains.

A pull request runs all of them except the advisories, with `-- policy`. The nightly workflow runs `-- advisories`, because a new advisory must not stop unrelated work.

When a check fails, update or replace the dependency. If this is not possible, add an exception with its reason. Exceptions for crates are in `deny.toml`, and exceptions for npm licenses in [scripts/dependencies.mjs](scripts/dependencies.mjs). `npm audit` has no exceptions now. The command also fails when an exception is no longer needed. These are the largest accepted exceptions:

- `crypto-bigint` 0.5 can leak secrets through its timing. The signing crates need this version until `jwt-compact` supports the next one.
- `chrono` and `chrono-tz` have no maintainer. No weakness is known.
- Five `@apollo` packages have the Elastic License 2.0. They are part of the TypeScript Switchboard, which commands and tests load from `node_modules`. No program or image of this project contains them.

## Update the toolchain

Change `channel` in `rust-toolchain.toml` in its own pull request, and fix the new Clippy findings there. Workflow actions are pinned by commit. Keep the version comment next to each commit correct when you update one.

## Prepare a release

Users [install from the Git repository](docs/install.md). Nothing else is published, and no workflow publishes. A maintainer can start the [workflow of the contract kit](contracts/README.md#publish-the-kit), which adds the archive to a draft release. To prepare a version:

1. Start the nightly workflow, the installers workflow and the [release build](docs/qualification.md#release-build) on the release commit. Every job must pass.
2. Run the [release rehearsals](docs/qualification.md#release-rehearsals) for each platform.
3. In a pull request, move the entries under "Unreleased" in `CHANGELOG.md` to the new version and date. Add an entry for each merged pull request that users can notice. Name the TypeScript version that the release was compared with.
4. In the same pull request, set the version in `Cargo.toml` for the workspace and the root package, and update `Cargo.lock`. Then write the [Worker template](examples/cloud) again with `PH_WRITE_TEMPLATE=1 cargo test --locked -p ph-cli --bin ph-rs template`.
