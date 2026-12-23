//! Add modules to an existing Rust project. Each kind has one directory.
//! Its `mod.rs` is an index derived from the files beside it, so adding,
//! removing or renaming a module needs only `ph-rs generate index`.
use crate::{names::Name, project, scaffold};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

const MARKER: &str = "// Index of this directory. Maintained by `ph-rs generate`.\n";

#[derive(clap::Args)]
pub struct Generate {
    #[command(subcommand)]
    kind: Kind,
    /// The Cargo project to change.
    #[arg(long, default_value = ".", global = true)]
    project: PathBuf,
}
#[derive(clap::Subcommand)]
enum Kind {
    /// Add a document model with its portable behavior cases.
    #[command(visible_alias = "doc")]
    DocumentModel {
        #[command(flatten)]
        name: Name,
        /// Defaults to PROJECT/NAME.
        #[arg(long = "type")]
        document_type: Option<String>,
    },
    /// Add a native editor for one of the project's models.
    Editor(Target),
    /// Add an editor for Connect, as a Yew component.
    WebEditor(Target),
    /// Add a GraphQL subgraph that reads one of the project's models.
    Subgraph(Target),
    /// Add a processor that keeps one row per document of a model.
    Processor(Target),
    /// Refresh the indexes after removing or renaming a module by hand.
    Index,
}
#[derive(clap::Args)]
struct Target {
    #[command(flatten)]
    name: Name,
    /// The module in src/models. Optional in a project with one model.
    #[arg(long)]
    model: Option<String>,
}

/// Names whose type would collide with one the generated modules import.
const IMPORTED: [&str; 14] = [
    "async-trait",
    "document",
    "domain-error",
    "editor",
    "field-request",
    "model",
    "model-builder",
    "model-type",
    "projection",
    "request-context",
    "result",
    "set-title",
    "subgraph",
    "value",
];

impl Directory {
    fn module(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or(self.path)
    }
    /// The crate root that declares the module.
    fn library(&self, root: &Path) -> PathBuf {
        root.join(self.path).with_file_name("lib.rs")
    }
}
struct Directory {
    path: &'static str,
    render: fn(&[String]) -> String,
}
const DIRECTORIES: [Directory; 5] = [
    Directory {
        path: "src/models",
        render: |modules| {
            let models = list(modules, |m| format!("{m}::model()?"));
            format!(
                "pub fn all() -> ph_model::Result<Vec<ph_model::Model>> {{\n    Ok(vec![{models}])\n}}\n"
            )
        },
    },
    Directory {
        path: "src/editors",
        render: |modules| {
            let calls = calls(modules, |m| format!("        .editor({m}::editor)"));
            format!(
                "pub fn install(desktop: ph_desktop::Desktop) -> ph_desktop::Desktop {{\n    desktop{calls}\n}}\n"
            )
        },
    },
    Directory {
        path: "web/src/editors",
        render: |modules| {
            if modules.is_empty() {
                return String::new();
            }
            let editors = calls(modules, |m| {
                format!("    ({m}::Editor, {m}::TYPE, {m}::ID, {m}::NAME),")
            });
            format!("ph_web::export_editors!({editors}\n);\n")
        },
    },
    Directory {
        path: "src/subgraphs",
        render: |modules| {
            let calls = calls(modules, |m| format!("        .graph({m}::graph())"));
            format!(
                "pub fn install(builder: ph_switchboard::Builder) -> ph_switchboard::Builder {{\n    builder{calls}\n}}\n"
            )
        },
    },
    Directory {
        path: "src/processors",
        render: |modules| {
            let signature =
                "pub fn install(builder: ph_switchboard::Builder) -> ph_switchboard::Builder {\n";
            if modules.is_empty() {
                return format!("{signature}    builder\n}}\n");
            }
            let calls = modules
                .iter()
                .map(|m| format!("        services.processor({m}::processor(runtime)?);\n"))
                .collect::<String>();
            format!(
                "{signature}    builder.setup(|runtime, services| {{\n{calls}        Ok(())\n    }})\n}}\n"
            )
        },
    },
];
fn list(modules: &[String], item: impl Fn(&str) -> String) -> String {
    modules
        .iter()
        .map(|m| item(m))
        .collect::<Vec<_>>()
        .join(", ")
}
fn calls(modules: &[String], item: impl Fn(&str) -> String) -> String {
    modules.iter().map(|m| format!("\n{}", item(m))).collect()
}

impl Generate {
    pub fn run(&self) -> Result<Value> {
        let root = dunce::canonicalize(&self.project).context("missing project directory")?;
        let (package, _) = project::package(&root, false)?;
        let package = package["name"].as_str().context("missing package name")?;
        let target = |directory, target: &Target, source| {
            let model = select(&root, target.model.as_deref())?;
            let vars = [("@MODEL@", model)];
            files(&root, package, directory, target.name.get(), source, &vars)
        };
        let created = match &self.kind {
            Kind::DocumentModel {
                name,
                document_type,
            } => {
                let name = name.get();
                let document_type = document_type
                    .clone()
                    .unwrap_or_else(|| format!("{package}/{name}"));
                ensure!(
                    document_type.split('/').count() == 2
                        && document_type
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"-_./".contains(&b))
                        && document_type.split('/').all(|part| !part.is_empty()),
                    "use a document type such as team/task"
                );
                let mut created = files(
                    &root,
                    package,
                    "src/models",
                    name,
                    include_str!("../templates/generate/model.rs.in"),
                    &[("@TYPE@", document_type.clone())],
                )?;
                let cases = include_str!("../templates/generate/cases.json.in")
                    .replace("@PROJECT@", package)
                    .replace("@FILE@", name)
                    .replace("@TYPE@", &document_type);
                created.push((root.join(format!("cases/{name}.json")), cases));
                created
            }
            Kind::Editor(input) => target(
                "src/editors",
                input,
                include_str!("../templates/generate/editor.rs.in"),
            )?,
            Kind::WebEditor(input) => target(
                "web/src/editors",
                input,
                include_str!("../templates/generate/web-editor.rs.in"),
            )?,
            Kind::Subgraph(input) => target(
                "src/subgraphs",
                input,
                include_str!("../templates/generate/subgraph.rs.in"),
            )?,
            Kind::Processor(input) => target(
                "src/processors",
                input,
                include_str!("../templates/generate/processor.rs.in"),
            )?,
            Kind::Index => Vec::new(),
        };
        // Check every destination first, so a refusal leaves no partial module.
        for (path, _) in &created {
            ensure!(!path.try_exists()?, "{} already exists", path.display());
        }
        let mut pending = Vec::new();
        for directory in &DIRECTORIES {
            let dir = root.join(directory.path);
            let used = created.iter().any(|(path, _)| path.starts_with(&dir));
            if dir.is_dir() || used {
                check(&dir.join("mod.rs"))?;
                let library = directory.library(&root);
                let shown = library.strip_prefix(&root).unwrap_or(&library).display();
                let source = fs::read_to_string(&library)
                    .with_context(|| format!("ph-rs generate needs a library in {shown}"))?;
                // A crate can export its editors only once.
                ensure!(
                    !source.contains("export_editors!"),
                    "{shown} exports its editors itself. Add the component there"
                );
                let declared = declares(&source, directory.module());
                let hint = (!declared).then(|| {
                    let install = match directory.path {
                        "web/src/editors" => "",
                        _ => " and install its index in your binaries",
                    };
                    format!("add `pub mod {};` to {shown}{install}", directory.module())
                });
                pending.push((directory, hint));
            }
        }
        for (path, source) in &created {
            fs::create_dir_all(path.parent().context("no parent folder")?)?;
            fs::File::create_new(path)?.write_all(source.as_bytes())?;
        }
        let mut next = Vec::new();
        for (directory, hint) in pending {
            index(&root, directory)?;
            next.extend(hint);
        }
        if !created.is_empty() {
            next.push("cargo test --all-features".into());
        }
        let created = created
            .iter()
            .map(|(path, _)| path.strip_prefix(&root).unwrap_or(path))
            .collect::<Vec<_>>();
        Ok(json!({"project":root,"created":created,"next":next}))
    }
}

/// Write the first index of a new project.
pub fn initialize(root: &Path) -> Result<()> {
    for directory in &DIRECTORIES {
        fs::create_dir_all(root.join(directory.path))?;
        index(root, directory)?;
    }
    Ok(())
}

fn files(
    root: &Path,
    package: &str,
    directory: &str,
    name: &str,
    source: &str,
    vars: &[(&str, String)],
) -> Result<Vec<(PathBuf, String)>> {
    scaffold::check_name(name)?;
    ensure!(
        !["all", "install", "mod", "test"].contains(&name) && !IMPORTED.contains(&name),
        "{name} is a reserved module name"
    );
    let words = name.split('-').map(scaffold::capitalize);
    let pascal = words.clone().collect::<String>();
    let title = words.collect::<Vec<_>>().join(" ");
    let field = format!("{}{}", pascal[..1].to_ascii_lowercase(), &pascal[1..]);
    let mut source = source
        .replace("@PROJECT@", package)
        .replace("@CRATE@", &package.replace('-', "_"))
        .replace("@FILE@", name)
        .replace("@NAME@", &pascal)
        .replace("@TITLE@", &title)
        .replace("@FIELD@", &field);
    for (key, value) in vars {
        source = source.replace(key, value);
    }
    let path = root.join(directory).join(name.replace('-', "_") + ".rs");
    Ok(vec![(path, scaffold::format(source))])
}

/// Module names in an index directory, in a stable order.
fn modules(dir: &Path) -> Result<Vec<String>> {
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut names = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let file = path.extension().is_some_and(|e| e == "rs");
        if !file && !path.join("mod.rs").is_file() {
            continue;
        }
        let name = path.file_stem().and_then(|n| n.to_str());
        let name = name.context("module names must be UTF-8")?;
        if name != "mod" {
            names.push(name.to_owned());
        }
    }
    names.sort();
    Ok(names)
}

fn select(root: &Path, requested: Option<&str>) -> Result<String> {
    let models = modules(&root.join("src/models"))?;
    let requested = requested.map(|name| name.replace('-', "_"));
    match (requested, models.as_slice()) {
        (Some(name), _) if models.contains(&name) => Ok(name),
        (None, [only]) => Ok(only.clone()),
        (_, []) => bail!("add a model first with `ph-rs generate document-model NAME`"),
        _ => bail!("choose --model from {}", models.join(", ")),
    }
}

/// An index someone wrote by hand is theirs. Leave it alone.
fn check(path: &Path) -> Result<()> {
    if path.try_exists()? {
        ensure!(
            fs::read_to_string(path)?.starts_with(MARKER),
            "{} has no ph-rs generate marker. Register the module there yourself",
            path.display()
        );
    }
    Ok(())
}

fn index(root: &Path, directory: &Directory) -> Result<()> {
    let dir = root.join(directory.path);
    let modules = modules(&dir)?;
    let mut source = MARKER.to_owned();
    for name in &modules {
        source.push_str(&format!("pub mod {name};\n"));
    }
    source.push('\n');
    source.push_str(&(directory.render)(&modules));
    fs::write(dir.join("mod.rs"), scaffold::format(source))?;
    Ok(())
}

fn declares(library: &str, module: &str) -> bool {
    let wanted = format!("mod {module};");
    library.lines().any(|line| {
        let line = line.trim();
        line == wanted || line.strip_prefix("pub ") == Some(wanted.as_str())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scaffold::Template;

    fn run(project: &Path, kind: Kind) -> Result<Value> {
        Generate {
            kind,
            project: project.into(),
        }
        .run()
    }
    fn target(name: &str, model: Option<&str>) -> Target {
        Target {
            name: name.into(),
            model: model.map(Into::into),
        }
    }
    fn model(name: &str) -> Kind {
        Kind::DocumentModel {
            name: name.into(),
            document_type: None,
        }
    }

    #[test]
    fn indexes_follow_the_directory() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let project = dir.path().join("team-notes");
        scaffold::create(&project, None, Template::Notes)?;
        run(&project, model("sprint-report"))?;
        let models = project.join("src/models");
        let index = || fs::read_to_string(models.join("mod.rs"));
        assert!(index()?.contains("vec![note::model()?, sprint_report::model()?]"));
        assert!(
            fs::read_to_string(models.join("sprint_report.rs"))?
                .contains("\"team-notes/sprint-report\"")
        );
        // Two models make the choice explicit.
        assert!(run(&project, Kind::Subgraph(target("reports", None))).is_err());
        assert!(run(&project, Kind::Subgraph(target("reports", Some("absent")))).is_err());
        assert!(!project.join("src/subgraphs/reports.rs").exists());
        run(
            &project,
            Kind::Subgraph(target("reports", Some("sprint-report"))),
        )?;
        fs::remove_file(models.join("sprint_report.rs"))?;
        run(&project, Kind::Index)?;
        assert!(!index()?.contains("sprint_report"));
        Ok(())
    }

    #[test]
    fn web_editors_share_one_export() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let project = dir.path().join("team-notes");
        scaffold::create(&project, None, Template::Notes)?;
        run(&project, Kind::WebEditor(target("reader", None)))?;
        let web = project.join("web/src/editors");
        let index = fs::read_to_string(web.join("mod.rs"))?;
        assert!(index.contains("note::ID") && index.contains("reader::ID"));
        let reader = fs::read_to_string(web.join("reader.rs"))?;
        assert!(reader.contains("team_notes::models::note::TYPE"));
        // The tracker exports its editor from lib.rs.
        let tracker = dir.path().join("team-board");
        scaffold::create(&tracker, None, Template::Tracker)?;
        fs::create_dir_all(tracker.join("src/models"))?;
        fs::write(tracker.join("src/models/board.rs"), "")?;
        let refused = run(&tracker, Kind::WebEditor(target("reader", None)));
        assert!(
            refused
                .unwrap_err()
                .to_string()
                .contains("exports its editors itself")
        );
        assert!(!tracker.join("web/src/editors").exists());
        Ok(())
    }

    #[test]
    fn refuses_existing_files_and_foreign_indexes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let project = dir.path().join("team-notes");
        scaffold::create(&project, None, Template::Notes)?;
        let note = project.join("src/models/note.rs");
        let before = fs::read_to_string(&note)?;
        assert!(run(&project, model("note")).is_err());
        assert_eq!(fs::read_to_string(&note)?, before);
        for name in ["self", "result", "all", "Mod", "a_b", "../escape", ""] {
            assert!(run(&project, model(name)).is_err(), "{name}");
        }
        fs::write(project.join("src/models/mod.rs"), "pub mod note;\n")?;
        assert!(run(&project, model("task")).is_err());
        assert!(!project.join("src/models/task.rs").exists());
        assert!(!project.join("cases/task.json").exists());
        Ok(())
    }

    #[test]
    fn reports_directories_the_library_does_not_declare() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let project = dir.path().join("team-board");
        scaffold::create(&project, None, Template::Tracker)?;
        let reply = run(&project, model("task"))?;
        assert!(
            reply["next"][0]
                .as_str()
                .unwrap()
                .contains("pub mod models;")
        );
        Ok(())
    }
}
