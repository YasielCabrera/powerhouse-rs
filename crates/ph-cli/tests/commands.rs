use serde_json::Value;
use std::{
    fs,
    path::Path,
    process::{Command, Output},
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
        run(root.path(), &["new", "--template", template, &name]);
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
#[test]
fn restart_apply_restore_and_verify() {
    let root = tempfile::tempdir().unwrap();
    let db = root.path().join("source");
    let dest = root.path().join("destination");
    let backup = root.path().join("backup");
    let path = backup.to_str().unwrap();
    let parent = ph(&db, &["drive", "create", "Workspace"]);
    let drive = parent["header"]["id"].as_str().unwrap();
    let doc = ph(&db, &["create", "lab/sprint", "Roadmap", "--drive", drive]);
    let id = doc["header"]["id"].as_str().unwrap();
    let doc = ph(&db, &["apply", id, "SET_GOAL", r#"{"goal":"Ship"}"#]);
    assert_eq!(doc["state"]["global"]["goal"], "Ship");
    assert_eq!(doc["header"]["revision"]["global"], 1);
    assert_eq!(ph(&db, &["undo", id])["state"]["global"]["goal"], "");
    assert_eq!(ph(&db, &["redo", id])["state"]["global"]["goal"], "Ship");
    let edits = r#"[{"type":"ADD_TASK","input":{"id":"task","title":"Review"}},{"type":"COMPLETE_TASK","input":{"id":"task"}}]"#;
    let doc = ph(&db, &["apply", id, "--actions", edits, "--group"]);
    assert_eq!(doc["state"]["global"]["tasks"][0]["done"], true);
    assert!(
        ph(&db, &["undo", id])["state"]["global"]["tasks"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    ph(&db, &["redo", id]);
    assert_eq!(ph(&db, &["drive", "list", drive])[0]["id"], id);
    let report = ph(&db, &["doctor"]);
    assert_eq!(report["verifiedDocuments"], 2);
    let info = ph(&db, &["backup", path]);
    assert_eq!(info["head"], report["head"]);
    assert!(!backup.join("app-key.der").exists());
    assert!(!invoke(&db, &["restore", path]).status.success());
    assert!(!invoke(&db, &["backup", path]).status.success());
    let source = fs::read(backup.join("store.json")).unwrap();
    fs::write(backup.join("store.json"), b"{}").unwrap();
    assert!(!invoke(&dest, &["restore", path]).status.success());
    fs::write(backup.join("store.json"), source).unwrap();
    let report = ph(&dest, &["restore", path]);
    assert_eq!(report["sameIdentity"], false);
    assert_eq!(fs::read(dest.join(".gitignore")).unwrap(), b"*\n");
    assert_eq!(ph(&dest, &["doctor"])["head"], info["head"]);
    assert_eq!(ph(&dest, &["get", id])["state"], doc["state"]);
    let archive = root.path().join("sprint.phzip");
    let export = archive.to_str().unwrap();
    ph(&db, &["export", id, export]);
    assert!(!invoke(&db, &["export", id, export]).status.success());
    let recovered = ph(&root.path().join("import"), &["import", export]);
    assert_eq!(recovered["state"]["global"], doc["state"]["global"]);
    assert_eq!(recovered["rejectedOperations"], 0);
}

#[test]
fn an_archive_with_a_rejected_operation_imports_and_counts_it() {
    let root = tempfile::tempdir().unwrap();
    let db = root.path().join("source");
    let sprint = ph(&db, &["create", "lab/sprint", "Plan"]);
    let id = sprint["header"]["id"].as_str().unwrap();
    ph(&db, &["apply", id, "SET_GOAL", r#"{"goal":"Kept"}"#]);
    // The operation stays in the history, although the command reports it.
    invoke(&db, &["apply", id, "COMPLETE_TASK", r#"{"id":"missing"}"#]);
    let archive = root.path().join("sprint.phd");
    let archive = archive.to_str().unwrap();
    ph(&db, &["export", id, archive]);
    let imported = ph(&root.path().join("target"), &["import", archive]);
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
    ph(db, &["access", group, "add-member", "0xAB"]);
    assert_eq!(ph(db, &["access", group, "members"])[0], "0xAB");
    assert!(
        !invoke(
            db,
            &[
                "access", id, "allow", "review", "--anyone", "--group", group
            ]
        )
        .status
        .success()
    );
    assert!(
        !invoke(db, &["access", id, "allow", "review"])
            .status
            .success()
    );
    ph(
        db,
        &[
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
    ph(db, &["access", id, "move", "review", "0"]);
    let rules = ph(db, &["access", id, "show"]);
    let grant = &rules["policy"]["grants"][0];
    assert_eq!(
        grant["capability"],
        serde_json::json!({"can":"execute","scope":"global","operation":["SET_GOAL"]})
    );
    assert_eq!(grant["principal"]["group"], group);
    ph(db, &["access", id, "revoke", "review"]);
    ph(db, &["access", group, "remove-member", "0xab"]);
    assert_eq!(ph(db, &["access", group, "members"]), serde_json::json!([]));
    ph(db, &["access", id, "revoke", "owner"]);
    assert!(!invoke(db, &["get", id]).status.success());
    ph(db, &["access", id, "restore-owner"]);
    assert_eq!(ph(db, &["get", id])["state"]["auth"], file["state"]["auth"]);
}
#[test]
fn usage_and_new_projects_name_the_installed_command() {
    let root = tempfile::tempdir().unwrap();
    let version = command(root.path(), &["--version"]);
    assert!(String::from_utf8_lossy(&version.stdout).starts_with("ph-rs "));
    let program = format!("Usage: ph-rs{}", std::env::consts::EXE_SUFFIX);
    let help = command(root.path(), &["--help"]);
    assert!(String::from_utf8_lossy(&help.stdout).contains(&program));
    for args in [&["drive", "create"][..], &["generate", "model"]] {
        let error = command(root.path(), args);
        assert!(!error.status.success());
        let usage = format!("{program} {}", args.join(" "));
        let stderr = String::from_utf8_lossy(&error.stderr);
        assert!(stderr.contains(&usage), "{stderr}");
    }
    for template in ["notes", "tracker"] {
        let project = root.path().join(template);
        let path = project.to_str().unwrap();
        let out = command(root.path(), &["new", "--template", template, path]);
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
            &["new", "demo", "--postgres-env", "NOPE"][..],
            "--postgres-env",
        ),
        (&["--data-dir", "store", "new", "demo"], "--data-dir"),
        (&["ps", "--config", "missing.json"], "--config"),
        (&["--branch", "draft", "ps"], "--branch"),
    ] {
        let out = command(root.path(), args);
        let error = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{args:?}");
        assert!(error.contains(option), "{args:?}: {error}");
    }
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
    let help = command(root.path(), &["new", "--help"]);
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
    assert_eq!(list["processors"], serde_json::json!([]));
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
        let id = ph(&source, &["create", "lab/sprint", name])["header"]["id"].clone();
        let id = id.as_str().unwrap().to_owned();
        ph(&source, &["apply", &id, "SET_GOAL", r#"{"goal":"Ship"}"#]);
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
        "replayFingerprint",
        "verifiedDocuments",
    ];
    assert_eq!(fields, expected);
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
    assert_eq!(done["documents"], 5);
    let size = |name: &str| done["bytes"][name].as_u64().unwrap();
    assert!(size("after") < size("before"), "{done}");
    let again = ph(root.path(), &["compact"]);
    assert_eq!(
        (&again["documents"], &again["keyframesRewritten"]),
        (&0.into(), &0.into())
    );
    Ok(())
}
