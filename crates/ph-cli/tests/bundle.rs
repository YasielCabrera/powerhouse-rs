//! `ph-rs package bundle --models` writes a file that runs without Node, and
//! only after both engines gave the same results.
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn bundle(folder: &Path, module: &Path, args: &[&str]) -> Result<Output> {
    let output = Command::new(env!("CARGO_BIN_EXE_ph-rs"))
        .current_dir(folder)
        .args(["package", "bundle", "--models", "--output", "models.js"])
        .arg(module)
        .args(args)
        .output()?;
    Ok(output)
}

#[test]
fn a_model_becomes_one_file_after_its_cases_pass_in_both_engines() -> Result<()> {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = dunce::canonicalize(here.join("../.."))?;
    // The folder of the project has the npm packages.
    let folder = tempfile::tempdir_in(here.join("tests"))?;
    let project = folder.path();
    let module = project.join("sprint.ts");
    fs::copy(root.join("interop/sprint.ts"), &module)?;
    fs::create_dir(project.join("cases"))?;
    let case = project.join("cases/sprint.json");
    let released = fs::read_to_string(root.join("contracts/models/sprint.json"))?;
    fs::write(&case, &released)?;

    // Another model of the same package can have cases too.
    let other = project.join("cases/ledger.json");
    fs::copy(root.join("contracts/models/ledger.json"), &other)?;

    let output = bundle(project, &module, &["--select", "Sprint"])?;
    let errors = String::from_utf8_lossy(&output.stderr);
    ensure!(output.status.success(), "{errors}");
    ensure!(
        errors.contains("ledger.json is for other models"),
        "{errors}"
    );
    fs::remove_file(&other)?;
    let report: Value = serde_json::from_slice(&output.stdout)?;
    ensure!(report["cases"][0]["status"] == "PASS", "{report}");
    ensure!(report["models"][0]["type"] == "lab/sprint", "{report}");
    let written = fs::read_to_string(project.join("models.js"))?;
    ensure!(report["bytes"] == written.len(), "{report}");
    ensure!(ph_model_js::load_bundle(&written)?.len() == 1);

    // A result that differs from the case leaves the old file.
    let mut wrong: Value = serde_json::from_str(&released)?;
    let steps = wrong["steps"].as_array_mut().context("no steps")?;
    steps.last_mut().context("no step")?["expect"] = "another".into();
    fs::write(&case, wrong.to_string())?;
    fs::write(project.join("models.js"), "before")?;
    let output = bundle(project, &module, &[])?;
    let errors = String::from_utf8_lossy(&output.stderr);
    ensure!(
        !output.status.success() && errors.contains("in Node"),
        "{errors}"
    );
    ensure!(fs::read_to_string(project.join("models.js"))? == "before");

    fs::remove_file(&case)?;
    let source = fs::read_to_string(&module)?;
    let import = "import { readFileSync } from 'node:fs';\nglobalThis.read = readFileSync;\n";
    fs::write(&module, format!("{import}{source}"))?;
    let output = bundle(project, &module, &[])?;
    let errors = String::from_utf8_lossy(&output.stderr);
    let reason = "sprint.ts uses node:fs";
    ensure!(
        !output.status.success() && errors.contains(reason),
        "{errors}"
    );
    Ok(())
}
