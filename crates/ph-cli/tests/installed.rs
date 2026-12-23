//! Where a program that `cargo install --git` built came from.
#[allow(dead_code)]
#[path = "../build.rs"]
mod build;

use std::{fs, path::Path};

const COMMIT: &str = "97648049ebe0fe8669586f8d2ed9576b7ebd8660";

fn write(path: &Path, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

#[test]
fn the_checkout_of_cargo_tells_the_repository_and_the_commit() {
    let folder = tempfile::tempdir().unwrap();
    let git = folder.path().join("git");
    let checkout = git.join("checkouts/sdk-0123/9764804");
    let found = git.join("db/sdk-0123/FETCH_HEAD");
    // How Git writes a commit and a branch.
    let fetched = |url: &str| write(&found, &format!("{COMMIT}\t\t'{COMMIT}' of {url}\n"));
    fetched("https://example.org/team/sdk");
    write(&checkout.join(".git/HEAD"), "ref: refs/heads/master\n");
    write(
        &checkout.join(".git/refs/heads/master"),
        &format!("{COMMIT}\n"),
    );
    // A clone of a developer does not have the file of Cargo.
    assert_eq!(build::source(&checkout), None);
    write(&checkout.join(".cargo-ok"), "");
    let source = |url: &str| Some((url.to_owned(), COMMIT.to_owned()));
    assert_eq!(
        build::source(&checkout),
        source("https://example.org/team/sdk")
    );
    for (url, expected) in [
        (
            "https://user:token@example.org/team/sdk",
            "https://example.org/team/sdk",
        ),
        (
            "ssh://git:token@example.org/team/sdk",
            "ssh://git@example.org/team/sdk",
        ),
        ("file:///srv/sdk", "file:///srv/sdk"),
    ] {
        fetched(url);
        assert_eq!(build::source(&checkout), source(expected), "{url}");
    }
    write(&checkout.join(".git/HEAD"), COMMIT);
    write(
        &found,
        &format!("{COMMIT}\tnot-for-merge\tbranch 'main' of https://example.org/of sdk\n"),
    );
    assert_eq!(
        build::source(&checkout),
        source("https://example.org/of sdk")
    );
    // An installation without --rev, --tag or --branch.
    write(&found, &format!("{COMMIT}\t\thttps://example.org/sdk\n"));
    assert_eq!(build::source(&checkout), source("https://example.org/sdk"));
}

#[test]
fn a_command_names_what_is_missing_in_the_sdk() {
    let folder = tempfile::tempdir().unwrap();
    let sdk = folder.path().join("sdk");
    let run = || {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_ph-rs"));
        command.current_dir(folder.path());
        command.args(["worker", "entry.mjs", "--output", "out", "--sdk", "sdk"]);
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        String::from_utf8(output.stderr).unwrap()
    };
    let error = run();
    assert!(error.contains("is not a checkout"), "{error}");
    write(&sdk.join("crates/ph-model/Cargo.toml"), "");
    let error = run();
    assert!(error.contains("npm ci --ignore-scripts"), "{error}");
}
