use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::Path,
    process::{Command, Output, Stdio},
};
fn git(dir: &Path, args: &[&str]) -> Output {
    Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .unwrap()
}
#[test]
fn git_ignores_the_signing_key_of_a_new_project() {
    let root = tempfile::tempdir().unwrap();
    for template in ["notes", "tracker"] {
        let name = format!("team-{template}");
        let run = |dir: &Path, args: &[&str]| {
            let out = command(dir, args);
            let error = String::from_utf8_lossy(&out.stderr);
            assert!(out.status.success(), "{args:?}: {error}");
        };
        run(root.path(), &["init", "--template", template, &name]);
        let project = root.path().join(&name);
        assert!(git(&project, &["init", "-q"]).status.success());
        // The template alone protects the key, before a command creates it.
        for key in [
            ".powerhouse/app-key.der",
            ".powerhouse-desktop/app-key.der",
            ".ph/run/host.json",
        ] {
            let ignored = git(&project, &["check-ignore", key]).status.success();
            assert!(ignored, "{template}: {key}");
        }
        run(&project, &["identity", "status"]);
        assert!(project.join(".powerhouse/app-key.der").is_file());
        // `cargo test` creates the lock file. A project commits it.
        fs::write(project.join("Cargo.lock"), "").unwrap();
        let status = git(
            &project,
            &["status", "--porcelain", "--untracked-files=all"],
        );
        let status = String::from_utf8(status.stdout).unwrap();
        assert!(!status.contains(".powerhouse/"), "{status}");
        for file in [
            ".cargo/config.toml",
            ".gitignore",
            "Cargo.lock",
            "powerhouse.config.json",
        ] {
            assert!(status.contains(&format!("?? {file}\n")), "{file}: {status}");
        }
    }
}
#[test]
fn a_project_takes_its_name_in_both_forms_of_typescript() {
    let root = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        let output = command(root.path(), args);
        (
            output.status.code(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    };
    // Both work with a path, and with the same name they write the same files.
    assert_eq!(run(&["init", "one/team-app"]), (Some(0), String::new()));
    assert_eq!(run(&["init", "--name", "two/team-app"]).0, Some(0));
    let project = |parent: &str| {
        let folder = root.path().join(parent).join("team-app");
        let mut files = Vec::new();
        let mut folders = vec![folder.clone()];
        while let Some(next) = folders.pop() {
            for entry in fs::read_dir(next).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    folders.push(path);
                } else {
                    let name = path.strip_prefix(&folder).unwrap().to_owned();
                    files.push((name, fs::read(path).unwrap()));
                }
            }
        }
        files.sort();
        files
    };
    let first = project("one");
    assert!(
        first
            .iter()
            .any(|(name, _)| name == Path::new("Cargo.toml"))
    );
    assert!(first == project("two"));
    let (code, error) = run(&["init", "one/team-app"]);
    assert!(code == Some(1) && error.contains("team-app"), "{error}");
    for args in [&["init"][..], &["init", "a", "--name", "b"]] {
        assert_eq!(run(args).0, Some(2), "{args:?}");
    }
    let (code, error) = run(&["new", "third-app"]);
    assert_eq!(code, Some(2));
    assert!(error.contains("`ph-rs new` is now `ph-rs init`"), "{error}");
    assert!(!root.path().join("third-app").exists());

    // Its models are only in its own server, so this one says so. The unknown
    // site stops it before it opens a port.
    let args = ["switchboard", "--connect", "missing.zip"];
    let notice = |folder: &str| {
        let output = command(&root.path().join(folder), &args);
        assert!(!output.status.success());
        String::from_utf8_lossy(&output.stderr).contains("`ph-rs run switchboard` starts")
    };
    assert!(notice("one/team-app/src"));
    assert!(!notice("."));
}
fn command(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ph-rs"))
        .current_dir(dir)
        .args(args)
        .env_remove("PH_DATA_DIR")
        .output()
        .unwrap()
}
fn invoke(dir: &Path, args: &[&str]) -> Output {
    let options = ["--data-dir", dir.to_str().unwrap()];
    command(Path::new("."), &[&options, args].concat())
}
fn ph(dir: &Path, args: &[&str]) -> Value {
    let out = invoke(dir, args);
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}
/// The program before the archive wrote this folder.
#[test]
fn a_backup_of_an_earlier_version_restores() {
    let root = tempfile::tempdir().unwrap();
    let path = "tests/fixtures/backup-1";
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
    let data = root.path().join("data");
    let report = ph(&data, &["restore", folder.to_str().unwrap()]);
    assert_eq!(
        (&report["head"], &report["attachments"]),
        (&json!(11), &json!(1))
    );
    let documents = ph(&data, &["document", "list"]);
    let documents = documents.as_array().unwrap();
    assert_eq!(documents.len(), 2);
    let plan = documents
        .iter()
        .find(|document| document["name"] == "Roadmap")
        .unwrap();
    let plan = ph(&data, &["document", "get", plan["id"].as_str().unwrap()]);
    assert_eq!(plan["state"]["global"]["goal"], "Ship");

    // The same store as an archive.
    let backup = root.path().join("backup");
    let backup = backup.to_str().unwrap();
    assert_eq!(ph(&data, &["backup", backup])["attachments"], 1);
    let again = root.path().join("again");
    assert_eq!(ph(&again, &["restore", backup])["head"], 11);
    assert_eq!(ph(&again, &["document", "list"]), json!(documents));

    // A changed file is found without a look at its size.
    let report = ph(&data, &["doctor", "--attachments"]);
    assert_eq!(report["verifiedAttachments"], 1);
    let content = data.join("attachments/content");
    let folder = fs::read_dir(content).unwrap().next().unwrap().unwrap();
    let file = fs::read_dir(folder.path()).unwrap().next().unwrap();
    let file = file.unwrap().path();
    let mut bytes = fs::read(&file).unwrap();
    bytes[0] ^= 1;
    fs::write(&file, bytes).unwrap();
    ph(&data, &["doctor"]);
    let out = invoke(&data, &["doctor", "--attachments"]);
    let error = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{error}");
    let line = format!(
        "{}: attachment checksum mismatch",
        file.file_name().unwrap().display()
    );
    assert!(error.contains(&line), "{error}");

    // The archive alone has no attachments.
    let archive = Path::new(backup).join("store.jsonl.gz");
    let archive = archive.to_str().unwrap();
    let alone = root.path().join("alone");
    let out = invoke(&alone, &["restore", archive]);
    let warning = String::from_utf8_lossy(&out.stderr);
    assert!(warning.contains("1 attachments"), "{warning}");
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        (&report["attachments"], &report["missingAttachments"]),
        (&json!(0), &json!(1))
    );
    // It finds the ones that somebody copied to the new place.
    let copied = root.path().join("copied");
    let folder = copied.join("attachments");
    fs::create_dir_all(&copied).unwrap();
    fs::rename(Path::new(backup).join("attachments"), &folder).unwrap();
    let report = ph(&copied, &["restore", archive]);
    assert_eq!(
        (&report["attachments"], &report["missingAttachments"]),
        (&json!(1), &json!(0))
    );
}

#[test]
fn restart_apply_restore_and_verify() {
    let root = tempfile::tempdir().unwrap();
    let db = root.path().join("source");
    let dest = root.path().join("destination");
    let backup = root.path().join("backup");
    let path = backup.to_str().unwrap();
    let parent = ph(&db, &["drive", "create", "Workspace"]);
    let drive = parent["header"]["id"].as_str().unwrap();
    let doc = ph(
        &db,
        &[
            "document",
            "create",
            "lab/sprint",
            "Roadmap",
            "--drive",
            drive,
        ],
    );
    let id = doc["header"]["id"].as_str().unwrap();
    let doc = ph(
        &db,
        &["document", "apply", id, "SET_GOAL", r#"{"goal":"Ship"}"#],
    );
    assert_eq!(doc["state"]["global"]["goal"], "Ship");
    assert_eq!(doc["header"]["revision"]["global"], 1);
    assert_eq!(
        ph(&db, &["document", "undo", id])["state"]["global"]["goal"],
        ""
    );
    assert_eq!(
        ph(&db, &["document", "redo", id])["state"]["global"]["goal"],
        "Ship"
    );
    let edits = r#"[{"type":"ADD_TASK","input":{"id":"task","title":"Review"}},{"type":"COMPLETE_TASK","input":{"id":"task"}}]"#;
    let doc = ph(
        &db,
        &["document", "apply", id, "--actions", edits, "--group"],
    );
    assert_eq!(doc["state"]["global"]["tasks"][0]["done"], true);
    assert!(
        ph(&db, &["document", "undo", id])["state"]["global"]["tasks"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    ph(&db, &["document", "redo", id]);
    assert_eq!(ph(&db, &["drive", "list", drive])[0]["id"], id);
    let report = ph(&db, &["doctor"]);
    assert_eq!(report["verifiedDocuments"], 2);
    let info = ph(&db, &["backup", path]);
    assert_eq!(info["head"], report["head"]);
    assert!(!backup.join("app-key.der").exists());
    assert!(!invoke(&db, &["restore", path]).status.success());
    assert!(!invoke(&db, &["backup", path]).status.success());
    let archive = backup.join("store.jsonl.gz");
    let source = fs::read(&archive).unwrap();
    let mut changed = source.clone();
    changed[source.len() / 2] ^= 1;
    for wrong in [&b"{}"[..], &source[..source.len() / 2], &changed] {
        fs::write(&archive, wrong).unwrap();
        assert!(!invoke(&dest, &["restore", path]).status.success());
    }
    fs::write(&archive, source).unwrap();
    // The refused ones left an empty store.
    let report = ph(&dest, &["restore", path]);
    for (name, file) in [
        ("file", &archive),
        ("database", &db.join("reactor.sqlite3")),
    ] {
        let dest = root.path().join(name);
        let report = ph(&dest, &["restore", file.to_str().unwrap()]);
        assert_eq!(report["head"], info["head"]);
        // A database file does not name the key of its server.
        let same = json!((name == "file").then_some(false));
        assert_eq!(report["sameIdentity"], same);
        assert_eq!(ph(&dest, &["document", "get", id])["state"], doc["state"]);
        // The trial leaves nothing.
        let mut left = fs::read_dir(&dest)
            .unwrap()
            .map(|entry| entry.unwrap().file_name());
        assert!(left.all(|name| !name.to_string_lossy().starts_with(".tmp")));
    }
    assert_eq!(report["sameIdentity"], false);
    assert_eq!(fs::read(dest.join(".gitignore")).unwrap(), b"*\n");
    assert_eq!(ph(&dest, &["doctor"])["head"], info["head"]);
    assert_eq!(ph(&dest, &["document", "get", id])["state"], doc["state"]);
    let archive = root.path().join("sprint.phzip");
    let export = archive.to_str().unwrap();
    ph(&db, &["document", "export", id, export]);
    assert!(
        !invoke(&db, &["document", "export", id, export])
            .status
            .success()
    );
    let recovered = ph(&root.path().join("import"), &["document", "import", export]);
    assert_eq!(recovered["state"]["global"], doc["state"]["global"]);
    assert_eq!(recovered["rejectedOperations"], 0);
}

#[test]
fn an_archive_with_a_rejected_operation_imports_and_counts_it() {
    let root = tempfile::tempdir().unwrap();
    let db = root.path().join("source");
    let sprint = ph(&db, &["document", "create", "lab/sprint", "Plan"]);
    let id = sprint["header"]["id"].as_str().unwrap();
    ph(
        &db,
        &["document", "apply", id, "SET_GOAL", r#"{"goal":"Kept"}"#],
    );
    // The operation stays in the history, although the command reports it.
    invoke(
        &db,
        &[
            "document",
            "apply",
            id,
            "COMPLETE_TASK",
            r#"{"id":"missing"}"#,
        ],
    );
    let archive = root.path().join("sprint.phd");
    let archive = archive.to_str().unwrap();
    ph(&db, &["document", "export", id, archive]);
    let imported = ph(
        &root.path().join("target"),
        &["document", "import", archive],
    );
    assert_eq!(imported["header"]["id"], id);
    assert_eq!(imported["state"]["global"]["goal"], "Kept");
    assert_eq!(imported["rejectedOperations"], 1);
}

#[test]
fn signed_access_and_group_management_survive_independent_processes() {
    let temp = tempfile::tempdir().unwrap();
    let db = temp.path();
    let root = ph(db, &["drive", "create", "Team", "--protected"]);
    let drive = root["header"]["id"].as_str().unwrap();
    let team = ph(
        db,
        &[
            "document",
            "create",
            "powerhouse/reactor-group",
            "Reviewers",
            "--protected",
        ],
    );
    let group = team["header"]["id"].as_str().unwrap();
    let file = ph(
        db,
        &[
            "document",
            "create",
            "lab/sprint",
            "Plan",
            "--drive",
            drive,
            "--protected",
        ],
    );
    let id = file["header"]["id"].as_str().unwrap();
    let owner = &root["state"]["auth"]["creator"];
    assert!(owner.as_str().unwrap().starts_with("did:key:"));
    assert_eq!(file["state"]["auth"]["creator"], *owner);
    ph(db, &["document", "access", group, "add-member", "0xAB"]);
    assert_eq!(ph(db, &["document", "access", group, "members"])[0], "0xAB");
    assert!(
        !invoke(
            db,
            &[
                "document", "access", id, "allow", "review", "--anyone", "--group", group
            ]
        )
        .status
        .success()
    );
    assert!(
        !invoke(db, &["document", "access", id, "allow", "review"])
            .status
            .success()
    );
    ph(
        db,
        &[
            "document",
            "access",
            id,
            "allow",
            "review",
            "--group",
            group,
            "--role",
            "editor",
            "--operation",
            "SET_GOAL",
        ],
    );
    ph(db, &["document", "access", id, "move", "review", "0"]);
    let rules = ph(db, &["document", "access", id, "show"]);
    let grant = &rules["policy"]["grants"][0];
    assert_eq!(
        grant["capability"],
        json!({"can":"execute","scope":"global","operation":["SET_GOAL"]})
    );
    assert_eq!(grant["principal"]["group"], group);
    ph(db, &["document", "access", id, "revoke", "review"]);
    ph(db, &["document", "access", group, "remove-member", "0xab"]);
    assert_eq!(ph(db, &["document", "access", group, "members"]), json!([]));
    ph(db, &["document", "access", id, "revoke", "owner"]);
    assert!(!invoke(db, &["document", "get", id]).status.success());
    ph(db, &["document", "access", id, "restore-owner"]);
    assert_eq!(
        ph(db, &["document", "get", id])["state"]["auth"],
        file["state"]["auth"]
    );
}
#[test]
fn usage_and_new_projects_name_the_installed_command() {
    let root = tempfile::tempdir().unwrap();
    let version = command(root.path(), &["--version"]);
    assert!(String::from_utf8_lossy(&version.stdout).starts_with("ph-rs "));
    let program = format!("Usage: ph-rs{}", std::env::consts::EXE_SUFFIX);
    let help = command(root.path(), &["--help"]);
    assert!(String::from_utf8_lossy(&help.stdout).contains(&program));
    for args in [&["drive", "create"][..], &["generate", "document-model"]] {
        let error = command(root.path(), args);
        assert!(!error.status.success());
        let usage = format!("{program} {}", args.join(" "));
        let stderr = String::from_utf8_lossy(&error.stderr);
        assert!(stderr.contains(&usage), "{stderr}");
    }
    for template in ["notes", "tracker"] {
        let project = root.path().join(template);
        let path = project.to_str().unwrap();
        let out = command(root.path(), &["init", "--template", template, path]);
        let report: Value = serde_json::from_slice(&out.stdout).unwrap();
        let next = report["start"].to_string();
        assert!(!next.contains("\"ph "), "{next}");
        let mut pending = vec![project];
        while let Some(path) = pending.pop() {
            if path.is_dir() {
                pending.extend(fs::read_dir(path).unwrap().map(|e| e.unwrap().path()));
                continue;
            }
            let text = String::from_utf8_lossy(&fs::read(&path).unwrap()).replace("#[ph(", "");
            let name = |c: char| c.is_ascii_alphanumeric() || "-_./".contains(c);
            assert!(
                !text
                    .split(|c| !name(c))
                    .any(|word| word == "ph" || word.ends_with("/ph")),
                "{} names another command",
                path.display()
            );
        }
    }
}
#[test]
fn a_command_refuses_the_runtime_options_it_does_not_use() {
    let root = tempfile::tempdir().unwrap();
    for (args, option) in [
        (
            &["init", "demo", "--postgres-env", "NOPE"][..],
            "--postgres-env",
        ),
        (&["--data-dir", "store", "init", "demo"], "--data-dir"),
        (&["ps", "--config", "missing.json"], "--config"),
        (&["--branch", "draft", "ps"], "--branch"),
    ] {
        let out = command(root.path(), args);
        let error = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(error.contains(option), "{args:?}: {error}");
    }
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
    let help = command(root.path(), &["init", "--help"]);
    let help = String::from_utf8_lossy(&help.stdout);
    assert!(help.contains("--template"));
    assert!(
        !help.contains("--data-dir") && !help.contains("Runtime"),
        "{help}"
    );
}
#[test]
fn processors_are_listed_and_named_before_a_change() {
    let root = tempfile::tempdir().unwrap();
    let db = root.path().join("server");
    let list = ph(&db, &["processors", "list"]);
    assert_eq!(list["processors"], json!([]));
    for args in [
        &["processors", "retry", "goals"][..],
        &["processors", "replay", "goals", "--from", "0"],
    ] {
        let out = invoke(&db, args);
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success());
        assert!(error.contains("ProcessorNotFoundError"), "{error}");
    }
}

#[tokio::test]
async fn doctor_names_every_damaged_document() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let source = root.path().join("source");
    let create = |name: &str| {
        let id = ph(&source, &["document", "create", "lab/sprint", name])["header"]["id"].clone();
        let id = id.as_str().unwrap().to_owned();
        ph(
            &source,
            &["document", "apply", &id, "SET_GOAL", r#"{"goal":"Ship"}"#],
        );
        id
    };
    let [input, hash, sound] = ["input", "hash", "sound"].map(create);
    let report = ph(&source, &["doctor"]);
    let fields: Vec<_> = report.as_object().unwrap().keys().collect();
    let expected = [
        "address",
        "channels",
        "drives",
        "featureFlags",
        "head",
        "held",
        "key",
        "models",
        "pendingMigrations",
        "replayFingerprint",
        "schemaVersion",
        "verifiedDocuments",
    ];
    assert_eq!(fields, expected);
    assert_eq!(report["pendingMigrations"], json!([]));
    assert_eq!(report["verifiedDocuments"], 3);

    let store = ph_runtime::Config::at(&source).database().await?;
    let mut image = store.export().await?;
    store.close().await?;
    for event in &mut image.events {
        if event.stream.scope == "global" && event.stream.document_id == input {
            event.payload["operation"]["action"]["input"]["goal"] = "Other".into();
        }
        if event.stream.scope == "global" && event.stream.document_id == hash {
            event.payload["operation"]["hash"] = "bad".into();
        }
    }
    let damaged = root.path().join("damaged");
    let store = ph_runtime::Config::at(&damaged).database().await?;
    store.restore(image).await?;
    store.close().await?;
    let out = invoke(&damaged, &["doctor"]);
    let error = String::from_utf8(out.stderr)?;
    assert_eq!(out.status.code(), Some(1), "{error}");
    for id in [&input, &hash] {
        let place = format!("document {id}, branch main, operation 0 of scope global: ");
        assert!(error.contains(&place), "{error}");
    }
    assert!(error.contains("found 2 problems"), "{error}");
    assert!(!error.contains(&sound), "{error}");
    Ok(())
}

#[test]
fn doctor_reports_pending_migrations_and_runs_none() {
    let root = tempfile::tempdir().unwrap();
    let absent = root.path().join("absent");
    let out = invoke(&absent, &["doctor"]);
    let error = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(1), "{error}");
    assert!(error.contains("does not exist"), "{error}");
    assert!(!absent.exists());

    // SQLite reads an empty file as a database without tables.
    let database = root.path().join("reactor.sqlite3");
    fs::write(&database, "").unwrap();
    let out = invoke(root.path(), &["doctor"]);
    let error = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(1), "{error}");
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["schemaVersion"], 0);
    let pending = report["pendingMigrations"].as_array().unwrap();
    assert_eq!(pending[0], "0001_store");
    let count = format!("needs {} migrations", pending.len());
    assert!(error.contains(&count), "{error}");
    assert_eq!(fs::metadata(&database).unwrap().len(), 0);

    ph(root.path(), &["document", "list"]);
    let report = ph(root.path(), &["doctor"]);
    assert_eq!(report["schemaVersion"], pending.len());
    assert_eq!(report["pendingMigrations"], json!([]));
}

#[tokio::test]
async fn compact_makes_a_store_of_an_earlier_version_smaller() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let fixture = include_str!("../../ph-reactor/tests/fixtures/earlier-store.json");
    let mut fixture: Value = serde_json::from_str(fixture)?;
    let store = ph_runtime::Config::at(root.path()).database().await?;
    store
        .restore(serde_json::from_value(fixture["store"].take())?)
        .await?;
    drop(store);
    let done = ph(root.path(), &["compact"]);
    // The start already wrote the fifth one again, because it is a group.
    assert_eq!(done["documents"], 4);
    let size = |name: &str| done["bytes"][name].as_u64().unwrap();
    assert!(size("after") < size("before"), "{done}");
    let again = ph(root.path(), &["compact"]);
    assert_eq!(
        (&again["documents"], &again["keyframesRewritten"]),
        (&0.into(), &0.into())
    );
    Ok(())
}
#[test]
fn a_new_signing_key_keeps_the_history_of_the_old_one() {
    let temp = tempfile::tempdir().unwrap();
    let db = temp.path();
    let missing = invoke(db, &["identity", "rotate"]);
    let error = String::from_utf8_lossy(&missing.stderr).into_owned();
    assert!(error.contains("there is no signing key"), "{error}");

    let document = ph(db, &["document", "create", "lab/sprint", "Plan"]);
    let id = document["header"]["id"].as_str().unwrap();
    let before = ph(db, &["identity", "status"])["account"]["appKey"].clone();
    let result = ph(db, &["identity", "rotate"]);
    let after = &result["account"]["appKey"];
    assert_eq!(result["rotated"]["previousAppKey"], before);
    assert_eq!(result["rotated"]["appKey"], *after);
    assert_ne!(before, *after);
    ph(db, &["document", "rename", id, "Later"]);
    ph(db, &["doctor"]);
    let history = ph(db, &["document", "history", id]).to_string();
    for key in [&before, after] {
        assert!(history.contains(key.as_str().unwrap()), "{key}: {history}");
    }

    // The account of a server without a wallet ends with its key.
    let protected = ph(
        db,
        &["document", "create", "lab/sprint", "Secret", "--protected"],
    );
    let protected = protected["header"]["id"].as_str().unwrap();
    let grant = json!({
        "id":"self", "description":"This server", "effect":"allow",
        "principal":{"address":result["account"]["address"]},
        "capability":{"can":"execute","scope":"*"}
    });
    ph(
        db,
        &["document", "access", protected, "set", &grant.to_string()],
    );
    let out = invoke(db, &["identity", "rotate"]);
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && error.contains(protected),
        "{error}"
    );

    // The operator has to replace a key that the environment holds.
    let out = Command::new(env!("CARGO_BIN_EXE_ph-rs"))
        .args(["--data-dir", db.to_str().unwrap(), "identity", "rotate"])
        .env("PH_RENOWN_PRIVATE_KEY", "{}")
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(error.contains("PH_RENOWN_PRIVATE_KEY holds"), "{error}");
    let status = ph(db, &["identity", "status"]);
    assert_eq!(status["account"]["appKey"], *after);
}
#[test]
fn a_secrets_key_from_the_environment_changes_with_the_store() {
    let temp = tempfile::tempdir().unwrap();
    let db = temp.path().to_str().unwrap();
    let rotate = |variables: &[(&str, &str)]| {
        Command::new(env!("CARGO_BIN_EXE_ph-rs"))
            .args(["workflow", "secrets", "rotate", "--data-dir", db])
            .env_remove("PH_WORKFLOWS_SECRETS_MASTER_KEY")
            .env_remove("PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY")
            .envs(variables.iter().copied())
            .output()
            .unwrap()
    };
    let refused = |variables: &[(&str, &str)], reason: &str| {
        let out = rotate(variables);
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && error.contains(reason), "{error}");
    };
    let done = |variables: &[(&str, &str)]| -> Value {
        let out = rotate(variables);
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{error}");
        serde_json::from_slice::<Value>(&out.stdout).unwrap()["rotated"]["resumed"].clone()
    };
    let (old, new) = ("a".repeat(64), "b".repeat(64));
    let current = ("PH_WORKFLOWS_SECRETS_MASTER_KEY", old.as_str());
    let next = ("PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY", new.as_str());
    // The store of the server is somewhere else.
    refused(&[current, next], "does not exist");
    assert!(!temp.path().join("reactor.sqlite3").exists());
    ph(temp.path(), &["document", "create", "lab/sprint", "Plan"]);
    refused(&[], "there is no workflow master key");
    refused(&[current], "Set PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY");
    assert_eq!(done(&[current, next]), false);
    // The operator can repeat the command after a crash.
    assert_eq!(done(&[current, next]), true);
    let third = "c".repeat(64);
    refused(&[current, (next.0, &third)], "does not match this store");
    assert_eq!(done(&[(current.0, &new), (next.0, &third)]), false);
}
#[test]
fn a_protected_document_survives_the_key_that_created_it() {
    let temp = tempfile::tempdir().unwrap();
    let db = temp.path();
    let wallet = |command: &str| -> Value {
        let mut child = Command::new(env!("CARGO_BIN_EXE_ph-rs"))
            .args(["--data-dir", db.to_str().unwrap()])
            .args(["identity", command, "--password-stdin"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(b"secret\n").unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
        serde_json::from_slice(&out.stdout).unwrap()
    };
    let address = wallet("create")["account"]["address"].clone();
    let document = ph(
        db,
        &["document", "create", "lab/sprint", "Plan", "--protected"],
    );
    let id = document["header"]["id"].as_str().unwrap();
    let key = ph(db, &["identity", "status"])["account"]["appKey"].clone();

    // Only the current key can manage it, so nothing changes.
    let out = invoke(db, &["identity", "rotate"]);
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && error.contains(id), "{error}");
    let status = ph(db, &["identity", "status"]);
    assert_eq!(status["account"]["appKey"], key);

    let grant = json!({
        "id":"recovery", "description":"New owner", "effect":"allow",
        "principal":{"address":address}, "capability":{"can":"execute","scope":"*"}
    });
    ph(db, &["document", "access", id, "set", &grant.to_string()]);
    let result = ph(db, &["identity", "rotate"]);
    assert_eq!(result["rotated"]["abandonedDocuments"], json!([]));
    assert_ne!(result["account"]["address"], address);
    assert!(!invoke(db, &["document", "get", id]).status.success());
    assert_eq!(wallet("login")["account"]["address"], address);
    ph(db, &["document", "access", id, "revoke", "owner"]);
    ph(db, &["document", "rename", id, "Later"]);

    ph(
        db,
        &["document", "create", "lab/sprint", "Lost", "--protected"],
    );
    let result = ph(db, &["identity", "rotate", "--abandon-documents"]);
    let lost = result["rotated"]["abandonedDocuments"].as_array().unwrap();
    assert_eq!(lost.len(), 1);
}

/// One commit has the whole document, so a crash in the middle leaves nothing.
#[tokio::test]
async fn an_import_that_ends_in_the_middle_stores_nothing() -> anyhow::Result<()> {
    use ph_sdk::{Action, Client, Reactor};
    use sqlx::{ConnectOptions, Connection, sqlite::SqliteConnectOptions};
    // SQLite only writes to its log before the end of a commit when the rows
    // have more bytes than its cache.
    let source = Client::new(Reactor::memory(ph_examples::registry()?)?);
    let plan = source.create_named(ph_examples::SPRINT, "Plan").await?;
    let goal = |n: usize| {
        Action::new(
            "SET_GOAL",
            json!({"goal": format!("{n} {}", "x".repeat(20_000))}),
        )
    };
    let goals: Vec<_> = (0..300).map(goal).collect();
    let id = plan.header.id.as_str();
    source.reactor().execute(&plan.key(), goals).await?;
    let state = source.read().require(&plan.key()).await?.state;
    let root = tempfile::tempdir()?;
    let file = root.path().join("plan.phd");
    fs::write(&file, source.export(&plan.key()).await?.encode()?)?;
    let import = ["document", "import", file.to_str().unwrap()];

    let db = root.path().join("data");
    ph(&db, &["document", "create", "lab/sprint", "Other"]);
    let before = ph(&db, &["doctor"]);

    // The insert of this row never ends, so the commit cannot be over before
    // the kill, on any computer.
    let store = SqliteConnectOptions::new().filename(db.join("reactor.sqlite3"));
    let trigger = "CREATE TRIGGER halfway AFTER INSERT ON ph_store_events
        WHEN NEW.scope = 'global' AND NEW.stream_index = 200
        BEGIN
            SELECT count(*) FROM (
                WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n)
                SELECT i FROM n
            );
        END";
    let mut raw = store.connect().await?;
    sqlx::raw_sql(trigger).execute(&mut raw).await?;
    raw.close().await?;
    let mut child = Command::new(env!("CARGO_BIN_EXE_ph-rs"))
        .args(["--data-dir", db.to_str().unwrap()])
        .args(import)
        .stdout(Stdio::null())
        .spawn()?;
    // The log has rows of a commit that did not end.
    let log = db.join("reactor.sqlite3-wal");
    let started = std::time::Instant::now();
    while fs::metadata(&log).map_or(0, |log| log.len()) < 1 << 20 {
        assert!(child.try_wait()?.is_none(), "the import ended");
        if started.elapsed().as_secs() > 90 {
            child.kill()?;
            panic!("the import wrote nothing");
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    child.kill()?;
    child.wait()?;
    let mut raw = store.connect().await?;
    sqlx::raw_sql("DROP TRIGGER halfway")
        .execute(&mut raw)
        .await?;
    raw.close().await?;
    assert!(!invoke(&db, &["document", "get", id]).status.success());
    assert_eq!(ph(&db, &["doctor"]), before);
    let imported = ph(&db, &import);
    assert_eq!(imported["header"]["id"], id);
    assert_eq!(imported["state"]["global"], state["global"]);
    Ok(())
}
