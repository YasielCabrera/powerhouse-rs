//! `ph-rs use` and `ph-rs use-local` with an SDK in a Git repository on this
//! computer. Its crates are empty, so that nothing comes from the network.
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn write(path: &Path, text: &str) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn git(folder: &Path, args: &[&str]) -> String {
    let mut command = Command::new("git");
    command.current_dir(folder).args([
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.org",
        "-c",
        "commit.gpgsign=false",
        "-c",
        "tag.gpgsign=false",
        "-c",
        "core.autocrlf=false",
    ]);
    let output = command.args(args).output().expect("git");
    assert!(output.status.success(), "{args:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap().trim().into()
}

/// The compiler that runs this test, so that rustup has nothing to install.
fn channel() -> String {
    let file = include_str!("../../../rust-toolchain.toml");
    let line = file.lines().find_map(|l| l.strip_prefix("channel = "));
    line.unwrap().trim_matches('"').into()
}

fn sdk(folder: &Path) {
    write(
        &folder.join("Cargo.toml"),
        "[workspace]\nmembers = [\"crates/*\"]\nresolver = \"3\"\n",
    );
    let compiler = format!("[toolchain]\nchannel = \"{}\"\n", channel());
    write(&folder.join("rust-toolchain.toml"), &compiler);
    for name in ["ph-model", "ph-sdk", "ph-web"] {
        let crate_folder = folder.join("crates").join(name);
        let manifest = format!(
            "[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[features]\nextra = []\n"
        );
        write(&crate_folder.join("Cargo.toml"), &manifest);
        write(&crate_folder.join("src/lib.rs"), "");
    }
}

fn run(project: &Path, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ph-rs"));
    // Cargo sets the compiler for the tests, and a project selects its own.
    command.env_remove("RUSTUP_TOOLCHAIN");
    // Cargo keeps a copy of each repository in its home.
    let mut folders = project.ancestors();
    let folder = folders.find(|folder| folder.join("sdk").is_dir());
    command.env("CARGO_HOME", folder.unwrap().join("cargo"));
    command.current_dir(project).args(args).output().unwrap()
}
fn select(project: &Path, args: &[&str]) -> Value {
    let output = run(project, args);
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{error}");
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn a_project_moves_between_a_checkout_and_revisions_of_the_sdk() {
    let folder = tempfile::tempdir().unwrap();
    let folder = dunce::canonicalize(folder.path()).unwrap();
    let checkout = folder.join("sdk");
    sdk(&checkout);
    git(&checkout, &["init", "--quiet"]);
    git(&checkout, &["add", "."]);
    git(&checkout, &["commit", "--quiet", "-m", "First"]);
    git(&checkout, &["tag", "v1"]);
    let first = git(&checkout, &["rev-parse", "HEAD"]);
    write(
        &checkout.join("crates/ph-sdk/src/lib.rs"),
        "pub fn new() {}",
    );
    git(&checkout, &["commit", "--quiet", "-am", "Second"]);
    let second = git(&checkout, &["rev-parse", "HEAD"]);

    let project = folder.join("app");
    let old = checkout.join("crates").display().to_string();
    let old = old.replace('\\', "/");
    let root = format!(
        r#"[package]
name = "app"
version = "0.1.0"
edition = "2024"

[package.metadata.powerhouse.switchboard]
binary = "app"

[workspace]
members = ["web"]

# The SDK
[dependencies]
ph-model = {{ path = "{old}/ph-model" }}
ph-sdk = {{ path = "{old}/ph-sdk", optional = true, features = ["extra"] }}
"#
    );
    let web = format!(
        "[package]\nname = \"app-web\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\napp = {{ path = \"..\" }}\nph-web = {{ path = \"{old}/ph-web\" }}\n"
    );
    write(&project.join("Cargo.toml"), &root);
    write(&project.join("web/Cargo.toml"), &web);
    write(&project.join("web/src/lib.rs"), "");
    write(&project.join("src/lib.rs"), "");
    let compiler = "# Ours\n[toolchain]\nchannel = \"1.99.0\"\nprofile = \"minimal\"\n";
    let toolchain = project.join("rust-toolchain.toml");
    let read = |file: &str| fs::read_to_string(project.join(file)).unwrap();

    // Cargo must run with a compiler that is here, so this only edits.
    write(&toolchain, compiler);
    let url = url::Url::from_directory_path(&checkout).unwrap();
    let url = url.as_str().trim_end_matches('/');
    let named = ["--repository", url];
    let short = &first[..9];
    let report = select(
        &project,
        &[&["use", short, "--skip-install"], &named[..]].concat(),
    );
    assert_eq!(report["rust"], json!(null));
    assert_eq!(report["sdk"], json!({"git":url,"rev":short}));
    assert!(!project.join("Cargo.lock").exists());
    let report = select(&project, &["use-local", "../sdk", "--skip-install"]);
    assert_eq!(report["rust"], channel().as_str());
    assert_eq!(
        read("rust-toolchain.toml"),
        compiler.replace("1.99.0", &channel())
    );
    assert_eq!(
        (read("Cargo.toml"), read("web/Cargo.toml")),
        (root.clone(), web.clone())
    );

    // From a folder inside the project, with Cargo.
    let report = select(&project.join("web"), &[&["use", "v1"], &named[..]].concat());
    assert_eq!(
        report["dependencies"],
        json!([
            {"file":"Cargo.toml","name":"ph-model"},
            {"file":"Cargo.toml","name":"ph-sdk"},
            {"file":"web/Cargo.toml","name":"ph-web"}
        ])
    );
    let source = |name: &str, rest: &str| (format!("path = \"{old}/{name}\""), rest.to_owned());
    let git_source = format!("git = \"{url}\", tag = \"v1\"");
    let expected = ["ph-model", "ph-sdk"]
        .iter()
        .fold(root.clone(), |text, name| {
            let (path, git) = source(name, &git_source);
            text.replace(&path, &git)
        });
    assert_eq!(read("Cargo.toml"), expected);
    assert!(read("web/Cargo.toml").contains(&git_source));
    assert!(read("Cargo.lock").contains(&first));

    select(&project, &[&["use", &second], &named[..]].concat());
    assert!(read("Cargo.lock").contains(&second));
    assert!(!read("Cargo.lock").contains(&first));

    // A revision that does not exist changes nothing.
    let files = [
        "Cargo.toml",
        "web/Cargo.toml",
        "Cargo.lock",
        "rust-toolchain.toml",
    ];
    let before = files.map(read);
    let output = run(&project, &[&["use", "v9"], &named[..]].concat());
    let error = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{error}");
    assert!(error.contains("the project did not change"), "{error}");
    assert!(error.contains("v9"), "{error}");
    assert_eq!(files.map(read), before);

    select(&project, &["use-local", "../sdk"]);
    assert_eq!((read("Cargo.toml"), read("web/Cargo.toml")), (root, web));
    let output = run(&project, &["use-local", "."]);
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("is not a checkout"), "{error}");
}
