//! List the modules of a Rust project with their files. It reads the source
//! and does not build it, so an error in the project is no obstacle.
use crate::{
    generate::{PIECES, modules, source_file},
    project,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Map, Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
};

/// The key of the report, the directory of `ph-rs generate`, and the code that
/// makes such a module elsewhere. An app of a drive is a web editor too.
const KINDS: [(&str, &str, &[&str]); 5] = [
    ("documentModels", "src/models", &["ModelBuilder::new("]),
    ("editors", "src/editors", &["impl Editor for "]),
    ("webEditors", "web/src/editors", &["export_editors!("]),
    ("subgraphs", "src/subgraphs", &["impl Subgraph for "]),
    (
        "processors",
        "src/processors",
        &["Projection::new(", "impl Processor for "],
    ),
];

#[derive(clap::Args)]
pub struct Options {
    /// The project, or a folder in it.
    #[arg(long, default_value = ".")]
    pub project: PathBuf,
}

impl Options {
    pub fn run(&self) -> Result<Value> {
        let folder = dunce::canonicalize(&self.project).context("missing project directory")?;
        let root = project::enclosing(&folder).unwrap_or(&folder);
        ensure!(
            root.join("Cargo.toml").is_file(),
            "{} is not in a Rust project. For a TypeScript project, use `ph-rs list` and `ph-rs inspect`",
            folder.display()
        );
        let name = project::name(root)?;
        let mut report = Map::new();
        report.insert("project".into(), json!(root));
        report.insert("name".into(), json!(name));
        let mut apps = Vec::new();
        for (kind, directory, code) in KINDS {
            let mut found = Vec::new();
            for file in files(root, directory, code)? {
                let source = fs::read_to_string(&file)?;
                let mut entry = entry(root, &name, &file);
                match kind {
                    "documentModels" => {
                        put(&mut entry, "type", constant(&source, "TYPE"));
                        let cases = cases(root, &entry["type"])?;
                        put(&mut entry, "cases", cases);
                    }
                    "webEditors" => {
                        put(&mut entry, "id", constant(&source, "ID"));
                        put(&mut entry, "title", constant(&source, "NAME"));
                        if value(&source, "TYPE").is_some_and(|value| value.ends_with("DRIVE")) {
                            apps.push(entry);
                            continue;
                        }
                    }
                    _ => {}
                }
                found.push(entry);
            }
            report.insert(kind.into(), json!(found));
        }
        report.insert("apps".into(), json!(apps));
        report.insert("pieces".into(), json!(pieces(root, &name)?));
        Ok(report.into())
    }
}

fn pieces(root: &Path, project: &str) -> Result<Vec<Value>> {
    let mut found = Vec::new();
    let code = ["impl Action for ", "impl PieceTrigger for "];
    for file in files(root, PIECES, &code)? {
        let source = fs::read_to_string(&file)?;
        let mut piece = entry(root, project, &file);
        if !file.starts_with(root.join(PIECES)) {
            // Only the server knows how it registers these blocks.
            found.push(piece);
            continue;
        }
        put(&mut piece, "id", constant(&source, "NAME"));
        put(&mut piece, "version", constant(&source, "VERSION"));
        for kind in ["actions", "triggers"] {
            let mut blocks = Vec::new();
            for file in members(&file.with_file_name(kind))? {
                let source = fs::read_to_string(&file)?;
                let mut block = entry(root, project, &file);
                put(&mut block, "id", constant(&source, "NAME"));
                blocks.push(block);
            }
            piece[kind] = json!(blocks);
        }
        found.push(piece);
    }
    Ok(found)
}

/// The modules of a directory of `ph-rs generate`.
fn members(directory: &Path) -> Result<Vec<PathBuf>> {
    let names = modules(directory)?;
    Ok(names
        .iter()
        .map(|name| source_file(directory, name))
        .collect())
}

/// The members of the directory, and other files of the same crate that have
/// the code of such a module.
fn files(root: &Path, directory: &str, code: &[&str]) -> Result<Vec<PathBuf>> {
    let mut found = members(&root.join(directory))?;
    let (crate_folder, _) = directory.rsplit_once('/').context("no source folder")?;
    let mut pending = vec![root.join(crate_folder)];
    let mut others = Vec::new();
    while let Some(folder) = pending.pop() {
        // The generated index of a directory says what is in it.
        if folder == root.join(directory) || !folder.is_dir() {
            continue;
        }
        for entry in fs::read_dir(&folder)? {
            let path = entry?.path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|end| end == "rs") {
                let source = fs::read_to_string(&path)?;
                // The tests of a module make modules of their own.
                let tests = |line: &&str| line.starts_with("mod test") && line.ends_with('{');
                let lines = source.lines().take_while(|line| !tests(line));
                let mut lines = lines.map(str::trim_start);
                if lines.any(|line| {
                    !line.starts_with("//") && code.iter().any(|code| line.contains(code))
                }) {
                    others.push(path);
                }
            }
        }
    }
    others.sort();
    found.extend(others);
    Ok(found)
}

fn entry(root: &Path, project: &str, file: &Path) -> Value {
    let stem = |path: &Path| {
        let stem = path.file_stem().unwrap_or_default();
        stem.to_string_lossy().into_owned()
    };
    let name = match stem(file).as_str() {
        "lib" | "main" => project.to_owned(),
        "mod" => file.parent().map(stem).unwrap_or_default(),
        name => name.to_owned(),
    };
    json!({"name": name, "path": project::shown(root, file)})
}

fn put(entry: &mut Value, key: &str, value: Option<String>) {
    if let Some(value) = value {
        entry[key] = value.into();
    }
}

/// The value of a constant in the source, as it is written there.
fn value<'a>(source: &'a str, name: &str) -> Option<&'a str> {
    let start = format!("const {name}: &str =");
    let (_, rest) = source.split_once(&start)?;
    Some(rest.split_once(';')?.0.trim())
}

/// The text of a constant. A constant that names another one has none here.
fn constant(source: &str, name: &str) -> Option<String> {
    // A Rust text without special escapes is a JSON text too.
    serde_json::from_str(value(source, name)?).ok()
}

/// The file with the behavior cases of a document type.
fn cases(root: &Path, document_type: &Value) -> Result<Option<String>> {
    let folder = root.join("cases");
    if document_type.is_null() || !folder.is_dir() {
        return Ok(None);
    }
    let mut found = Vec::new();
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        // A file that is not finished yet has no cases of a model.
        let cases: Value =
            serde_json::from_slice(&fs::read(entry.path()).unwrap_or_default()).unwrap_or_default();
        let steps = cases["steps"].as_array().into_iter().flatten();
        let mut types = steps.map(|step| &step["send"]["documentType"]);
        if types.any(|kind| kind == document_type) {
            found.push(format!("cases/{}", entry.file_name().to_string_lossy()));
        }
    }
    found.sort();
    Ok(found.into_iter().next())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scaffold::{self, Template};
    use clap::Parser;

    /// What `ph-rs outline` prints for a folder.
    fn outline(project: &Path) -> Result<Value> {
        let project = project.to_path_buf();
        Options { project }.run()
    }

    #[test]
    fn prints_every_module_of_a_generated_project() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let project = dir.path().join("team-notes");
        scaffold::create(
            &project,
            &crate::sdk::Source::of_project(None)?,
            Template::Notes,
        )?;
        #[derive(Parser)]
        struct Line {
            #[command(flatten)]
            generate: crate::generate::Generate,
        }
        let mut created = Vec::new();
        for line in [
            "document-model task",
            "editor task-list --model task",
            "web-editor task --model task",
            "app overview",
            "subgraph task-stats --model task",
            "processor task-index --model task",
            "piece help-desk",
            "piece-action send",
            "piece-trigger answered",
        ] {
            let folder = project.to_str().context("the path is not UTF-8")?;
            let words = ["generate"].into_iter().chain(line.split(' '));
            let words = words.chain(["--project", folder]);
            let made = Line::try_parse_from(words)?.generate.run()?;
            created.push(made["created"][0].clone());
        }
        // A module that is not finished, and one that is made elsewhere.
        fs::write(project.join("src/editors/draft.rs"), "pub fn editor(")?;
        let own = "// impl Subgraph for Nobody
impl Subgraph for Own {}
";
        fs::write(project.join("src/own.rs"), own)?;
        let step = "#[cfg(test)]\nmod checks;\nimpl Action for Step {}\n\n#[cfg(test)]\nmod tests {\n    impl Subgraph for Fake {}\n}\n";
        fs::write(project.join("src/step.rs"), step)?;
        let report = outline(&project.join("src"))?;
        assert_eq!(report["project"], json!(dunce::canonicalize(&project)?));
        let expected = json!({
            "project": report["project"],
            "name": "team-notes",
            "documentModels": [
                {"name": "note", "path": "src/models/note.rs", "type": "team-notes/note", "cases": "cases/note.json"},
                {"name": "task", "path": "src/models/task.rs", "type": "team-notes/task", "cases": "cases/task.json"},
            ],
            "editors": [
                {"name": "draft", "path": "src/editors/draft.rs"},
                {"name": "note", "path": "src/editors/note.rs"},
                {"name": "task_list", "path": "src/editors/task_list.rs"},
            ],
            "webEditors": [
                {"name": "note", "path": "web/src/editors/note.rs", "id": "team-notes-editor", "title": "Note"},
                {"name": "task", "path": "web/src/editors/task.rs", "id": "team-notes-task", "title": "Task"},
            ],
            "apps": [
                {"name": "overview", "path": "web/src/editors/overview.rs", "id": "team-notes-overview", "title": "Overview"},
            ],
            "subgraphs": [
                {"name": "notes", "path": "src/subgraphs/notes.rs"},
                {"name": "task_stats", "path": "src/subgraphs/task_stats.rs"},
                {"name": "own", "path": "src/own.rs"},
            ],
            "processors": [{"name": "task_index", "path": "src/processors/task_index.rs"}],
            "pieces": [{
                "name": "help_desk", "path": "src/pieces/help_desk/mod.rs",
                "id": "@team-notes/piece-help-desk", "version": "0.1.0",
                "actions": [{"name": "send", "path": "src/pieces/help_desk/actions/send.rs", "id": "send"}],
                "triggers": [{"name": "answered", "path": "src/pieces/help_desk/triggers/answered.rs", "id": "answered"}],
            }, {"name": "step", "path": "src/step.rs"}],
        });
        assert_eq!(report, expected);
        // Both commands name a file with the same text.
        let text = report.to_string();
        for path in created {
            assert!(text.contains(&format!("\"path\":{path}")), "{path}");
        }
        Ok(())
    }

    #[test]
    fn finds_the_modules_of_a_tracker() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let project = dir.path().join("team-board");
        scaffold::create(
            &project,
            &crate::sdk::Source::of_project(None)?,
            Template::Tracker,
        )?;
        let report = outline(&project)?;
        let model = json!([{"name": "team-board", "path": "src/lib.rs",
            "type": "team-board/project-board", "cases": "cases/board.json"}]);
        assert_eq!(report["documentModels"], model);
        let service = json!([{"name": "service", "path": "src/service.rs"}]);
        assert_eq!(report["subgraphs"], service);
        assert_eq!(report["processors"], service);
        assert_eq!(report["webEditors"][0]["path"], "web/src/lib.rs");
        // Another folder is not a Rust project.
        let refused = outline(dir.path()).unwrap_err().to_string();
        assert!(refused.contains("not in a Rust project"), "{refused}");
        Ok(())
    }
}
