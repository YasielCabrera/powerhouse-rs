//! `ph-rs package bundle` writes a file that needs no folder node_modules: the
//! archive of a package, or with `--models` only its models.
use anyhow::{Context, Result, ensure};
use ph_packages::bundle::{Part, Reader};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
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

const PROCESSORS: &str = r#"
import { box } from "@team/own/box";
import { GraphQLError } from "graphql";
export const processorFactory = () => () => [];
processorFactory.error = [box, GraphQLError];
"#;
const SUBGRAPHS: &str = r#"
import { BaseSubgraph } from "@powerhousedao/reactor-api";
import { gql } from "graphql-tag";
export class Notes extends BaseSubgraph {
  name = "notes";
  typeDefs = gql`type Query { note: String }`;
  resolvers = { Query: { note: () => "first" } };
}
"#;

/// The files of an archive, which a server reads in the same way.
fn unpack(digest: &str, archive: &[u8]) -> Result<BTreeMap<String, String>> {
    let mut reader = Reader::new(digest)?;
    let mut files = BTreeMap::new();
    let mut rest = archive;
    while let Some(part) = reader.read(&mut rest)? {
        if let Part::File { path, bytes, .. } = part {
            files.insert(path, String::from_utf8(bytes)?);
        }
    }
    reader.finish()?;
    Ok(files)
}

#[test]
fn a_package_becomes_an_archive_that_needs_no_folder() -> Result<()> {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = dunce::canonicalize(here.join("../.."))?;
    let folder = tempfile::tempdir_in(here.join("tests"))?;
    let project = &folder.path().join("own");
    let meta = json!({"name": "@team/own", "version": "1.2.0", "type": "module",
        "exports": {"./box": "./box.js"}});
    let model = fs::read_to_string(root.join("interop/sprint.ts"))?;
    for (path, text) in [
        ("package.json", meta.to_string().as_str()),
        ("box.js", "export const box = {};"),
        ("document-models/index.ts", &model),
        ("processors/index.ts", PROCESSORS),
        ("subgraphs/index.ts", SUBGRAPHS),
        // The server does not need these.
        ("editors/index.tsx", "throw new Error('an editor')"),
    ] {
        fs::create_dir_all(project.join(path).parent().context("folder")?)?;
        fs::write(project.join(path), text)?;
    }
    let run = |project: &Path| -> Result<Value> {
        let output = Command::new(env!("CARGO_BIN_EXE_ph-rs"))
            .current_dir(project)
            .args(["package", "bundle", ".", "--output", "own.tar"])
            .output()?;
        let errors = String::from_utf8_lossy(&output.stderr);
        ensure!(output.status.success(), "{errors}");
        Ok(serde_json::from_slice(&output.stdout)?)
    };
    let report = run(project)?;
    assert_eq!(
        (&report["name"], &report["version"], &report["needsNode"]),
        (&json!("@team/own"), &json!("1.2.0"), &json!([]))
    );
    assert_eq!(report["models"], json!([{"id":"lab/sprint","version":1}]));
    let kinds = json!([{"kind":"subgraph","export":"Notes"},
        {"kind":"processor","export":"processorFactory"}]);
    assert_eq!(report["extensions"], kinds);
    let archive = fs::read(project.join("own.tar"))?;
    assert_eq!(report["bytes"], archive.len());
    let files = unpack(report["digest"].as_str().context("digest")?, &archive)?;
    // The server prints the type definitions with it.
    ensure!(files["library/graphql.js"].contains("as print,"));
    let code = report["bundles"].as_object().context("bundles")?;
    ensure!(code.len() == 2 && code.values().all(|code| code["runs"] == "isolate"));
    // It leaves nothing else, and has no local path: in another folder the
    // digest is the same.
    assert_eq!(fs::read_dir(project)?.count(), 7);
    let other = &folder.path().join("in/another/folder");
    fs::create_dir_all(other.parent().context("folder")?)?;
    fs::rename(project, other)?;
    assert_eq!(run(other)?["digest"], report["digest"]);

    // A process of Node can still run this one.
    let start = "import { spawn } from 'node:child_process';\nglobalThis.spawn = spawn;\n";
    fs::write(
        other.join("processors/index.ts"),
        format!("{start}{PROCESSORS}"),
    )?;
    let report = run(other)?;
    let code = report["bundles"].as_object().context("bundles")?;
    let mut code = code.values().filter(|code| code["runs"] == "node");
    let node = code.next().context("it needs Node")?;
    ensure!(node["node"].to_string().contains("child_process"), "{node}");
    ensure!(code.next().is_none(), "only one part needs Node");
    let reason = report["needsNode"][0].as_str().context("a reason")?;
    ensure!(
        reason.starts_with("the processor processorFactory"),
        "{reason}"
    );

    // The same for the models.
    let start = "import { spawn } from 'node:child_process';\nglobalThis.spawn = spawn;\n";
    let own = format!("{start}{model}");
    fs::write(other.join("document-models/index.ts"), own)?;
    let report = run(other)?;
    let reason = report["needsNode"][0].as_str().context("a reason")?;
    ensure!(reason.starts_with("the models in models-"), "{reason}");
    let archive = fs::read(other.join("own.tar"))?;
    let files = unpack(report["digest"].as_str().context("digest")?, &archive)?;
    // Nothing but Node is outside of the file.
    let moved = tempfile::tempdir()?;
    for (path, text) in &files {
        fs::create_dir_all(moved.path().join(path).parent().context("folder")?)?;
        fs::write(moved.path().join(path), text)?;
    }
    let digest = report["digest"].as_str().context("digest")?;
    let Some(Part::Manifest(own)) = Reader::new(digest)?.read(&mut &archive[..])? else {
        anyhow::bail!("the first part");
    };
    let mut registry = ph_model::Registry::new();
    let manifest = moved.path().join("powerhouse.json");
    fs::write(&manifest, own.canonical()?)?;
    ph_packages::PackageLoader::default().install(&mut registry, &manifest)?;
    ensure!(registry.latest("lab/sprint").is_some());
    Ok(())
}
