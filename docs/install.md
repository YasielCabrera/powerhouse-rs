# Install the command line tool and the server

You need no checkout of this repository. Cargo gets the source from Git, compiles it, and installs two programs:

- `ph-rs`, the command line tool that creates, runs and packages projects
- `ph-switchboard`, the server

**There are no prebuilt binaries yet**, and no crate or image is published. The first build takes 10 to 20 minutes and needs about 8 GB of memory. On a smaller machine, set `CARGO_BUILD_JOBS=2`.

## Install

1. Install [rustup](https://rustup.rs), and the tools that compile C and C++. On macOS these are the Xcode command line tools, and on Windows the Visual Studio C++ build tools. On Debian and Ubuntu:

   <!-- debian -->

```sh
sudo apt-get update
sudo apt-get install -y cmake g++ make perl pkg-config
```

2. Choose a commit in the [list of commits](https://github.com/YasielCabrera/powerhouse-rs/commits/main), and put it in place of `REVISION`:

   <!-- install -->

```sh
LIBSQLITE3_FLAGS=-DSQLITE_DEFAULT_MEMSTATUS=0 cargo install --locked --git https://github.com/YasielCabrera/powerhouse-rs --rev REVISION ph-cli ph-switchboard
```

   The variable builds SQLite without its count of the used memory, so that many reads at the same time do not wait for each other. The repository sets it in `.cargo/config.toml`, which `cargo install --git` does not read. In PowerShell, run `$env:LIBSQLITE3_FLAGS = "-DSQLITE_DEFAULT_MEMSTATUS=0"` first, and then the command from `cargo` on.

3. Create a project and test it:

   <!-- project -->

```sh
ph-rs init team-notes
cd team-notes
cargo test --all-features
```

Then continue with [the apps of the project](applications.md#run-the-apps-of-a-project). For a server without a project, see [Operate a Rust Reactor](operations.md).

## What the project depends on

`Cargo.toml` of the new project names the repository and the commit that `ph-rs` was installed from. So the project also builds on another computer and in CI. Its compiler is the one that this commit is tested with.

| How you got `ph-rs` | A new project takes the SDK from |
| --- | --- |
| `cargo install --git` | The same repository and commit |
| A build in a checkout, with `cargo build` or `cargo install --path` | The folder of the checkout, which exists only on that computer |
| Either, with `ph-rs init --sdk PATH` | The folder that you name |

`ph-rs use REVISION` and `ph-rs use-local PATH` [change it later](applications.md#change-the-version-of-the-sdk).

## Commands that need files of the SDK

Some commands run JavaScript of the SDK or compile more of its crates:

- `ph-rs run connect`, `ph-rs connect build` and `ph-rs connect shell`
- `ph-rs worker`, and `ph-rs dev` and `ph-rs run HOST build` for a host with a window
- `ph-rs install`, `ph-rs package import`, `ph-rs package bundle` and `ph-rs package add`
- `ph-rs import-server`, `ph-rs import-desktop`, and stores with `--hypercore`

They find the files in the checkout that Cargo made for the installation. They also need Node 24, and the npm packages of the SDK. If those are not there, the error names the folder in which you run `npm ci --ignore-scripts`.

Cargo can remove its checkout after some months without use. The error then has the commands for a clone. You can also use a clone from the start:

```sh
git clone https://github.com/YasielCabrera/powerhouse-rs
cd powerhouse-rs
git checkout REVISION
npm ci --ignore-scripts
```

Then add `--sdk /path/to/powerhouse-rs` to the command. A Hypercore store has the variable `PH_HYPERCORE_ROOT` instead. Use the commit that `ph-rs` was installed from.

## Upgrade

Run `cargo install` again with another commit. In each project, run `ph-rs use REVISION` with the same commit. Read the [changelog](../CHANGELOG.md) and [make a backup](operations.md#backup-and-recovery-drill) of a server before that.

## Decisions

The owner of the port can still change these.

- The first form of a release is the public Git repository. Binaries, crates on crates.io and an image can follow. No workflow publishes anything by itself.
- A project of an installed `ph-rs` depends on a commit, and not on a branch, because a branch moves.
