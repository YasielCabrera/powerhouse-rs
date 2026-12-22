# Changelog

This file lists the changes that users of the SDK, the command line tools and the servers can notice. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

No version has been released yet. The version in `Cargo.toml` stays at `0.1.0` until then. The entries are written from the merged pull requests when a release is prepared, as the [contribution guide](CONTRIBUTING.md#prepare-a-release) describes.

## Unreleased

Compared with Powerhouse `6.3.0-dev.30`.

### Added

- The code-first Powerhouse stack in Rust: document models, Reactor, peer sync, Switchboard, Connect worker, desktop applications and the `ph` command line tool. The [compatibility guide](docs/qualification.md) lists what is covered and the known limits.
- Automated checks for each pull request, and a nightly run against the pinned TypeScript reference.
- A pinned Rust toolchain in `rust-toolchain.toml`.
