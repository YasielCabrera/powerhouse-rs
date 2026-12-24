use crate::sdk::Source;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::Path,
    process::{Command, Stdio},
};

/// The generated binaries start the same servers as this workspace.
const STACK: &str = include_str!("../../../.cargo/config.toml");

/// The compiler of the SDK, which its crates are tested with.
const TOOLCHAIN: &str = include_str!("../../../rust-toolchain.toml");

/// What Clippy checks beyond its default lints. Each package has the table,
/// because Cargo warns about crates of the SDK that do not inherit one.
const LINTS: &str = "\n[lints.clippy]\ndbg_macro = \"warn\"\ntodo = \"warn\"\nundocumented_unsafe_blocks = \"warn\"\n";

/// Build output, and the data directories that a command of the project can
/// create. Those hold signing keys.
const IGNORED: &str = include_str!("../templates/gitignore.in");

/// The files that each project gets, whatever its template is.
const COMMON: &[(&str, &str)] = &[
    (".cargo/config.toml", STACK),
    (".gitignore", IGNORED),
    ("rust-toolchain.toml", TOOLCHAIN),
    ("AGENTS.md", include_str!("../templates/AGENTS.md.in")),
    (
        ".github/workflows/ci.yml",
        include_str!("../templates/ci.yml.in"),
    ),
    ("Dockerfile", include_str!("../templates/Dockerfile.in")),
    (
        ".dockerignore",
        include_str!("../templates/dockerignore.in"),
    ),
];

const TEMPLATES: &[(&str, &str)] = &[
    ("Cargo.toml", include_str!("../templates/Cargo.toml.in")),
    ("README.md", include_str!("../templates/README.md.in")),
    ("cases/note.json", include_str!("../templates/note.json.in")),
    ("src/lib.rs", include_str!("../templates/lib.rs.in")),
    (
        "web/Cargo.toml",
        include_str!("../templates/web.Cargo.toml.in"),
    ),
    (
        "web/src/lib.rs",
        "//! The document editors this project offers in Connect.\nmod editors;\n",
    ),
    (
        "web/src/editors/note.rs",
        include_str!("../templates/web.rs.in"),
    ),
    ("web/style.css", include_str!("../templates/web.css.in")),
    (
        "powerhouse.config.json",
        include_str!("../templates/connect.json.in"),
    ),
    (
        "src/models/note.rs",
        include_str!("../templates/note.rs.in"),
    ),
    (
        "src/subgraphs/notes.rs",
        include_str!("../templates/notes.rs.in"),
    ),
    (
        "src/editors/note.rs",
        include_str!("../templates/editor.rs.in"),
    ),
    (
        "src/bin/example.rs",
        include_str!("../templates/example.rs.in"),
    ),
    (
        "src/bin/desktop.rs",
        include_str!("../templates/desktop.rs.in"),
    ),
    (
        "src/bin/switchboard.rs",
        include_str!("../templates/switchboard.rs.in"),
    ),
];
#[derive(Clone, Copy, clap::ValueEnum)]
pub enum Template {
    Notes,
    Tracker,
}

macro_rules! source {
    ($path:literal) => {
        ($path, include_str!(concat!("../../ph-tracker/", $path)))
    };
}
// Embed the application that is exercised by native and cross-host tests.
const TRACKER: &[(&str, &str)] = &[
    source!("Cargo.toml"),
    source!("cases/board.json"),
    source!("web/Cargo.toml"),
    source!("web/src/lib.rs"),
    source!("web/src/dialog.rs"),
    source!("web/src/board.rs"),
    source!("web/style.css"),
    source!("powerhouse.config.json"),
    source!("src/lib.rs"),
    source!("src/service.rs"),
    source!("src/search.graphql"),
    source!("src/desktop/mod.rs"),
    source!("src/desktop/board.rs"),
    source!("src/desktop/dialogs.rs"),
    source!("src/desktop/journey.rs"),
    source!("src/bin/tracker.rs"),
    source!("src/bin/service.rs"),
    ("README.md", include_str!("../templates/tracker.md.in")),
];

const KEYWORDS: &str = "as async await break const continue crate dyn else enum extern false fn for gen if impl in let loop match mod move mut pub ref return self static struct super trait true type unsafe use where while abstract become box do final macro override priv try typeof unsized virtual yield";
const RESERVED_CRATES: &str = "std core alloc test anyhow serde tokio example desktop switchboard ph_api ph_web yew wasm_bindgen web_sys ph_model ph_runtime ph_sdk ph_desktop ph_switchboard serde_json uuid clap";

/// A name becomes a file, a Rust module and part of an identifier.
pub fn check_name(name: &str) -> Result<()> {
    ensure!(
        (1..=60).contains(&name.len())
            && name.as_bytes()[0].is_ascii_lowercase()
            && name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && !name.ends_with('-')
            && !name.contains("--"),
        "use a lowercase name with letters, digits and hyphens"
    );
    ensure!(
        !KEYWORDS
            .split_whitespace()
            .any(|k| k == name.replace('-', "_")),
        "{name} is a reserved name"
    );
    Ok(())
}
pub fn capitalize(word: &str) -> String {
    format!("{}{}", word[..1].to_ascii_uppercase(), &word[1..])
}

/// Names change where lines wrap, so format the rendered source. A project
/// is still usable when the toolchain has no rustfmt.
pub fn format(source: String) -> String {
    let run = || -> Option<String> {
        let mut child = Command::new("rustfmt")
            .args(["--edition", "2024"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;
        // rustfmt reads all of its input before it writes any output.
        child.stdin.take()?.write_all(source.as_bytes()).ok()?;
        let output = child.wait_with_output().ok()?;
        let text = String::from_utf8(output.stdout).ok()?;
        (output.status.success() && !text.is_empty()).then_some(text)
    };
    run().unwrap_or(source)
}

pub fn create(destination: &Path, sdk: &Source, template: Template) -> Result<Value> {
    let name = destination
        .file_name()
        .and_then(|p| p.to_str())
        .context("missing project name")?;
    check_name(name)?;
    let crate_name = name.replace('-', "_");
    ensure!(
        !RESERVED_CRATES.split_whitespace().any(|k| k == crate_name),
        "reserved project name"
    );
    let title = name
        .split('-')
        .map(capitalize)
        .collect::<Vec<_>>()
        .join(" ");
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    fs::create_dir(destination).with_context(|| {
        format!(
            "cannot create {} (destination must be new)",
            destination.display()
        )
    })?;
    let files = match template {
        Template::Notes => TEMPLATES,
        Template::Tracker => TRACKER,
    };
    let server = match template {
        Template::Notes => "switchboard".into(),
        Template::Tracker => format!("{name}-service"),
    };
    for &(file, body) in COMMON.iter().chain(files) {
        let mut source = body.to_owned();
        if matches!(template, Template::Tracker) {
            source = source
                .replace("studio/project-board", "@PROJECT@/project-board")
                .replace("use ph_tracker::", "use @CRATE@::")
                .replace(
                    "cargo run -p ph-tracker --bin tracker --",
                    "ph-rs run desktop",
                )
                // The author of the project decides about its license.
                .replace("license = \"AGPL-3.0-only\"\n", "");
            if file == "powerhouse.config.json" || file == "web/src/lib.rs" {
                source = source.replace("\"project-tracker\"", "\"@PROJECT@\"");
            }
            if file == "web/Cargo.toml" {
                source = source
                    .replace("ph-tracker", "@PROJECT@")
                    .replace("\"../../ph-web", "\"@SDK@/ph-web");
            }
            if file == "Cargo.toml" {
                source = source
                    .replace("name = \"ph-tracker\"", "name = \"@PROJECT@\"")
                    .replace("dev.powerhouse.project-tracker", "dev.powerhouse.@PROJECT@")
                    .replace(
                        "productName = \"Project Tracker\"",
                        "productName = \"@TITLE@\"",
                    )
                    .replace("= \"tracker\"", "= \"@PROJECT@\"")
                    .replace("= \"service\"", "= \"@PROJECT@-service\"")
                    .replace("path=\"../ph-", "path = \"@SDK@/ph-");
                source.push_str("\n[workspace]\nresolver = \"3\"\nmembers = [\"web\"]\ndefault-members = [\".\"]\n\n[profile.dev]\ndebug = 0\nincremental = false\n\n# Unoptimized, these interpreters are slow and can use up their stack.\n[profile.dev.package.rquickjs-sys]\nopt-level = 2\n\n[profile.dev.package.wasmi]\nopt-level = 2\n\n[profile.release]\nopt-level = \"s\"\nlto = \"thin\"\nstrip = \"symbols\"\n\n[profile.release.package.\"@PROJECT@-web\"]\nstrip = \"debuginfo\"\n");
            }
        }
        if file.ends_with("Cargo.toml") {
            source.push_str(LINTS);
        }
        let mut rendered = source
            .replace("@SERVER@", &server)
            .replace("@PROJECT@", name)
            .replace("@TITLE@", &title)
            .replace("@CRATE@", &crate_name);
        rendered = sdk.fill(&rendered)?;
        if file.ends_with(".rs") {
            rendered = format(rendered);
        }
        let path = destination.join(file);
        fs::create_dir_all(path.parent().context("no parent folder")?)?;
        fs::write(path, rendered)?;
    }
    if matches!(template, Template::Tracker) {
        return Ok(
            json!({"project":destination,"sdk":sdk.report(),"model":format!("{name}/project-board"),"start":["cargo test --all-features","ph-rs run desktop --demo","ph-rs run switchboard --starter","ph-rs run connect"]}),
        );
    }
    crate::generate::initialize(destination)?;
    Ok(
        json!({"project":destination,"sdk":sdk.report(),"model":format!("{name}/note"),"start":["cargo test --all-features","cargo run","ph-rs run desktop","ph-rs run switchboard","ph-rs run connect"]}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn avoids_overwrites_and_reserved_names() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let output = dir.path().join("team-notes");
        let sdk = &Source::of_project(None)?;
        create(&output, sdk, Template::Notes)?;
        assert!(create(&output, sdk, Template::Notes).is_err());
        assert!(create(&dir.path().join("self"), sdk, Template::Tracker).is_err());
        for &(path, _) in COMMON.iter().chain(TEMPLATES) {
            assert!(!fs::read_to_string(output.join(path))?.contains("@PROJECT@"));
        }
        // The program in an installer has a name of its own.
        let text = fs::read_to_string(output.join("Cargo.toml"))?;
        let cargo: toml_edit::DocumentMut = text.parse()?;
        let desktop = &cargo["package"]["metadata"]["powerhouse"]["desktop"];
        assert_eq!(desktop["binary"].as_str(), Some("team-notes-desktop"));
        let programs = cargo["bin"].as_array_of_tables().unwrap();
        let mut names = programs.iter().filter_map(|bin| bin["name"].as_str());
        assert!(names.any(|name| name == "team-notes-desktop"));
        let app = dir.path().join("team-tracker");
        let response = create(&app, sdk, Template::Tracker)?;
        assert_eq!(response["model"], "team-tracker/project-board");
        for &(file, _) in COMMON.iter().chain(TRACKER) {
            let text = fs::read_to_string(app.join(file))?;
            assert!(
                !text.contains("@SDK@")
                    && !text.contains("ph_tracker::")
                    && !text.contains("studio/project-board")
            );
        }
        Ok(())
    }

    #[test]
    fn a_project_of_an_installed_program_has_no_path_of_this_computer() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let revision = "97648049ebe0fe8669586f8d2ed9576b7ebd8660";
        let sdk = Source::git("https://example.org/sdk", revision)?;
        let own = format!("git = \"https://example.org/sdk\", rev = \"{revision}\"");
        for (name, template) in [
            ("team-notes", Template::Notes),
            ("team-tracker", Template::Tracker),
        ] {
            let project = dir.path().join(name);
            let report = create(&project, &sdk, template)?;
            assert_eq!(report["sdk"]["rev"], revision);
            for file in ["Cargo.toml", "web/Cargo.toml"] {
                let text = fs::read_to_string(project.join(file))?;
                text.parse::<toml_edit::DocumentMut>()?;
                for line in text.lines().filter(|line| line.starts_with("ph-")) {
                    assert!(line.contains(&own), "{line}");
                }
                assert!(text.contains(&own) && !text.contains("../../"), "{text}");
            }
        }
        Ok(())
    }
}
