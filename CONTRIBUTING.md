# Contributing

This repository is an unofficial Rust port of [Powerhouse](https://github.com/powerhouse-inc/powerhouse). The TypeScript source is the reference. [AGENTS.md](AGENTS.md) has the rules for port work, the pinned reference commit and a map from upstream packages to crates. They apply to every contributor. Contributions are licensed under the [AGPL-3.0](LICENSE).

## Set up

1. Install [rustup](https://rustup.rs) and Node 24. rustup reads `rust-toolchain.toml` and installs the right compiler, Clippy, rustfmt and the Wasm target on first use.
2. Install the [system libraries](docs/desktop.md#platform-requirements) for your platform. The workspace includes native windows.
3. Run `npm ci --ignore-scripts`.

## Make a change

1. Create a branch from `main`.
2. Add a test that fails without your change.
3. Test the crates you changed with `cargo test --locked -p <crate>`. A plain `cargo test` covers only the root demo package.
4. Run `npm run format` and `npm run check`.
5. If you changed the wire format, sync, signing, policy, replay or GraphQL, also run `npm run verify -- core interop`.
6. Update the guide in `docs/` when behavior, a setting or a public API changes. The [settings reference](docs/settings.md) comes from the doc comments in the source, and a test fails until you generate it again. The page names the command.
7. Open a pull request against `main`. Say why the change is needed, what users will notice and how you tested it. Do not edit `CHANGELOG.md`. It is written from the merged pull requests.

## Checks on a pull request

Every push to a pull request starts the [CI workflow](.github/workflows/ci.yml). The `required` job passes only when all of these jobs passed, and a pull request needs it to merge.

| Job | Run the same check locally |
| --- | --- |
| Format, types and Clippy | `npm run check` and `npm run docs` |
| Rust tests | `npm run verify -- rust` |
| Model hosts and contracts | `npm run verify -- hosts` |
| Build on macOS arm64 | `cargo build --locked --workspace --all-features --bins --examples` |
| Build and test on Windows x64 | The same command and `npm run verify -- rust` on Windows |

A pull request that changes the container image also starts the [container workflow](.github/workflows/container.yml). It is not part of `required`. Run `node scripts/container.mjs` for the same check. It needs Docker.

`npm test` runs the Rust tests and the model hosts together. The log of a test job contains the full output of every step, and names the failed ones.

The [nightly workflow](.github/workflows/nightly.yml) runs the profiles that are too slow for each push: live TypeScript peers, the reference source, PostgreSQL, the previous release, generated projects, browsers, desktop windows, the container image, the [installation from Git](docs/install.md) on a new computer, and the core profile on macOS. It builds the TypeScript reference at the commit in `contracts/catalog.json`. A maintainer can also start it by hand from the Actions tab or with `gh workflow run nightly.yml --ref <branch>`. Do this for a change that only these profiles cover.

## API documentation

`ph-model`, `ph-model-derive`, `ph-sdk`, `ph-remote` and `ph-router` are the crates that an application or client calls directly. Each public item in them needs a doc comment. `npm run docs` builds their pages in `target/doc` and fails for a missing comment or a broken link. The other crates are internal and have no such rule.

## Update the toolchain

Change `channel` in `rust-toolchain.toml` in its own pull request, and fix the new Clippy findings there. Workflow actions are pinned by commit. Keep the version comment next to each commit correct when you update one.

## Prepare a release

Users [install from the Git repository](docs/install.md). Nothing else is published, and no workflow publishes. To prepare a version:

1. Start the nightly workflow on the release commit. Every job must pass.
2. Run the [release rehearsals](docs/qualification.md#release-rehearsals) for each platform.
3. In a pull request, move the entries under "Unreleased" in `CHANGELOG.md` to the new version and date. Add an entry for each merged pull request that users can notice. Name the TypeScript version that the release was compared with.
4. In the same pull request, set the version in `Cargo.toml` for the workspace and the root package, and update `Cargo.lock`.
