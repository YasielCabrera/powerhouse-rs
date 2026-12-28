# Powerhouse in Rust

> [!WARNING]
> This is an experimental, unofficial Rust port of [Powerhouse](https://github.com/powerhouse-inc/powerhouse).

Build local-first desktop applications, write code-first document models and run a Switchboard with Rust. Each Reactor keeps its own signed history. Peers can exchange edits across Rust and TypeScript over the Powerhouse GraphQL sync API.

**Development release.** The workspace targets the code-first API in `6.3.0-dev.30`. Read the [differences from TypeScript](docs/differences.md) and the [compatibility and test matrix](docs/qualification.md) before selecting a package, client or store. The examples use private local data directories and open loopback servers.

## Run a desktop app

Use [rustup](https://rustup.rs) and your operating system's development tools. Run from the repository root. `rust-toolchain.toml` selects the Rust version. The native examples do not require Node or the TypeScript monorepo.

```sh
cargo run --locked -p ph-tracker -- --demo
```

Create a card, move it to another column and quit. Run the command again to reopen the SQLite database in `.tracker`. For the general document workspace, run `cargo run --locked -p ph-desktop -- --demo`.

To try two independent devices, start the example service in one terminal.

```sh
cargo run --locked -p ph-tracker --bin service -- --data-dir .server --starter
```

Run the join command it prints in a second terminal. Append `--data-dir .second` to the same join command in another terminal for a second client. Move a card offline, reconnect, then open [GraphiQL](http://127.0.0.1:4001/graphql) and query the server's search projection.

```graphql
query Release {
  searchCards(text: "release") {
    total
    results { board card { title owner stage } }
  }
}
```

## Start your own project

Without a checkout, [install `ph-rs` from Git](docs/install.md). In this checkout:

```sh
cargo build --locked -p ph-cli
export PATH="$PWD/target/debug:$PATH"
ph-rs init ../team-notes
cd ../team-notes
cargo test --all-features
cargo run -- "First draft"
ph-rs run desktop
```

Add to the project later with `ph-rs generate document-model`, `editor`, `web-editor`, `app`, `subgraph`, `processor` or `piece`. Use a new directory name. The generated project has an independent Cargo workspace. It takes the SDK from this checkout, or from the [commit that `ph-rs` was installed from](docs/install.md#what-the-project-depends-on). Run `ph-rs run switchboard` in that project to serve the same model, or `ph-rs run connect` for the browser app. For a full board editor, search index and server, start with `ph-rs init --template tracker ../team-planner` instead.

## Choose an integration

| Goal | Starting point |
| --- | --- |
| Learn the words of Powerhouse | [Powerhouse in five minutes](docs/concepts.md) |
| Install the command line tool and the server | [Install guide](docs/install.md) |
| Move from the TypeScript CLI and servers | [Moving guide](docs/moving.md) |
| Find what differs from TypeScript, and what is not tested | [Differences](docs/differences.md) |
| Build a Rust model, editor, processor and subgraph | [Application guide](docs/applications.md) and [runnable tracker](crates/ph-tracker) |
| Ship a desktop application or embed Switchboard | [Desktop guide](docs/desktop.md) and [native workspace](crates/ph-desktop) |
| Find a command of the TypeScript CLI | [Command map](docs/commands.md) |
| Serve Connect with an offline Rust worker and Yew editors | [Connect guide](docs/connect.md) and [browser tracker](crates/ph-tracker/web) |
| Mount a trusted TypeScript model, package or editor | [Package guide](docs/packages.md) and [tested import](interop/import.mjs) |
| Consume a TypeScript model through typed Rust commands | [Rust bindings](docs/packages.md#generate-rust-bindings) and [typed client](interop/typed-client/main.rs) |
| Ship a Rust model to Node and browsers | [Export an npm package](docs/packages.md#export-an-npm-package) and [consumer test](interop/npm.mjs) |
| Host GraphQL, replicate a drive, back up or restore | [Operations guide](docs/operations.md) and [Switchboard](crates/ph-switchboard) |
| Know what is protected before you give others access | [Threat model](docs/threat-model.md) and [security policy](SECURITY.md) |
| Find a setting or an environment variable | [Settings](docs/settings.md) |
| Find the cause of a problem | [Troubleshooting](docs/troubleshooting.md) |
| Run a server in a container | [Deployment guide](docs/deployment.md) and [compose file](docker/compose.yml) |
| Choose where a server runs, or start one in a Cloudflare Worker | [Hosts of a server](docs/serverless.md) and [Worker guide](docs/worker.md) |
| Add a runtime or database | [Implementation map](docs/implementation.md) and [portable contracts](contracts/README.md) |
| Run the compatibility suite | [Qualification guide](docs/qualification.md) and [runner](scripts/verify.mjs) |

## Try a TypeScript model

From this checkout use Node 24, npm and Rust. The TypeScript runtime executes the original trusted code. Registration and storage remain in the Rust host.

```sh
npm ci --ignore-scripts
cargo build --locked -p ph-cli
export PATH="$PWD/target/debug:$PATH"
ph-rs package import ./interop/sprint.ts target/team-sprint --name @team/sprint
ph-rs --no-examples --package target/team-sprint/powerhouse.json cases contracts/models/sprint.json
ph-rs --no-examples --package target/team-sprint/powerhouse.json bindings lab/sprint
```

Review installed code and pin dependencies before use. A Node process can use the operating system privileges of its account. Never install a package on the strength of a document or remote advertisement.

## Architecture proposal

The [Rust architecture plan](docs/architecture/README.md) describes a full Reactor, Switchboard, Connect options and a shared specification for other ports. Read the [illustrated PDF](docs/architecture/powerhouse-rust.pdf) or review the [first compatibility test](docs/architecture/contract-pilot.md). These are proposals for discussion. The commands below run the existing proof.

## Run the original proof

```sh
npm ci --ignore-scripts
npm run demo
```

The [original lab](docs/proof.md) remains available as the root `powerhouse-rs` executable. Its single-document checkpoint format is separate from the workspace Reactor. Use `npm test` to run the core suite, or `npm run verify -- core interop projects` for network and project tests too.

## License

Powerhouse in Rust is licensed under the GNU Affero General Public License, version 3 only (`AGPL-3.0-only`). The [LICENSE](LICENSE) file has the full text. The TypeScript reference, [Powerhouse](https://github.com/powerhouse-inc/powerhouse), has the same license.

An app that you make with this SDK contains AGPL-3.0-only code in these parts:

| Part | AGPL-3.0-only code in it |
| --- | --- |
| Files that `ph-rs init` and `ph-rs generate` write | The templates and the tracker example of this repository. They have no separate license |
| Desktop app, server and other native programs | The `ph-*` crates that they link |
| Wasm model or web editor, and the package of `ph-rs package export-npm` | `ph-model` or `ph-web`, and the JavaScript adapter |
| Connect ZIP | The Connect UI and other TypeScript packages of Powerhouse, and the Rust worker |
| Installer | The native programs, and the Connect ZIP if it has one. With `--tauri`, also the Powerhouse desktop shell |

A generated project has no `license` field. This page does not explain what the AGPL requires for an app that contains these parts. Read the [license text](LICENSE).

An installer and a Connect ZIP contain the AGPL text and `THIRD-PARTY-LICENSES.txt`. The build creates [this list](docs/desktop.md#license-notices) from the locked dependencies.

## Contribute

Read the [contribution guide](CONTRIBUTING.md) for the setup, the checks on a pull request and how a release is prepared. The [changelog](CHANGELOG.md) lists what users can notice.
