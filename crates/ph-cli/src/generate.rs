//! Add modules to an existing Rust project. Each kind has one directory.
//! Its `mod.rs` is an index derived from the files beside it, so adding,
//! removing or renaming a module needs only `ph-rs generate index`.
use crate::{names::Name, project, scaffold};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    borrow::Cow,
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
    /// Add an app for a drive in Connect, as a Yew component.
    App {
        #[command(flatten)]
        name: Name,
    },
    /// Add a GraphQL subgraph that reads one of the project's models.
    Subgraph(Target),
    /// Add a processor that keeps one row per document of a model.
    Processor(Target),
    /// Add a piece: actions and triggers for the workflows of the server.
    Piece {
        #[command(flatten)]
        name: Name,
        /// What a workflow calls the piece. Defaults to @PROJECT/piece-NAME.
        #[arg(long)]
        id: Option<String>,
        /// One line about the service that the piece connects to.
        #[arg(long, default_value = "")]
        description: String,
    },
    /// Add an action to a piece.
    PieceAction(Part),
    /// Add a trigger to a piece.
    PieceTrigger {
        #[command(flatten)]
        part: Part,
        /// Ask for news, or get requests from the service.
        #[arg(long, value_enum, default_value_t)]
        strategy: Strategy,
    },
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

#[derive(clap::Args)]
struct Part {
    #[command(flatten)]
    name: Name,
    /// The module in src/pieces. Optional in a project with one piece.
    #[arg(short, long)]
    piece: Option<String>,
}
#[derive(Clone, Copy, Default, clap::ValueEnum)]
enum Strategy {
    #[default]
    Polling,
    Webhook,
}

/// Names whose type or module would collide with one that the generated modules
/// and their indexes use.
const IMPORTED: [&str; 18] = [
    "async-trait",
    "document",
    "domain-error",
    "editor",
    "field-request",
    "model",
    "model-builder",
    "model-type",
    "ph-desktop",
    "ph-model",
    "ph-switchboard",
    "ph-web",
    "projection",
    "request-context",
    "result",
    "set-title",
    "subgraph",
    "value",
];

impl Directory {
    fn module(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or(&self.path)
    }
    /// The file that declares the module: a crate root, or the one of a piece.
    fn library(&self, root: &Path) -> PathBuf {
        let name = match self.path.starts_with(PIECES) && self.path != PIECES {
            true => "mod.rs",
            false => "lib.rs",
        };
        root.join(&*self.path).with_file_name(name)
    }
}
struct Directory {
    path: Cow<'static, str>,
    render: Render,
}
/// Writes the body of an index from the names of its modules.
type Render = fn(&[String]) -> String;
pub const PIECES: &str = "src/pieces";
const fn at(path: &'static str) -> Cow<'static, str> {
    Cow::Borrowed(path)
}
const DIRECTORIES: [Directory; 6] = [
    Directory {
        path: at("src/models"),
        render: |modules| {
            let models = list(modules, |m| format!("{m}::model()?"));
            format!(
                "pub fn all() -> ph_model::Result<Vec<ph_model::Model>> {{\n    Ok(vec![{models}])\n}}\n"
            )
        },
    },
    Directory {
        path: at("src/editors"),
        render: |modules| {
            let calls = calls(modules, |m| format!("        .editor({m}::editor)"));
            format!(
                "pub fn install(desktop: ph_desktop::Desktop) -> ph_desktop::Desktop {{\n    desktop{calls}\n}}\n"
            )
        },
    },
    Directory {
        path: at("web/src/editors"),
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
        path: at("src/subgraphs"),
        render: |modules| {
            let calls = calls(modules, |m| format!("        .graph({m}::graph())"));
            format!(
                "pub fn install(builder: ph_switchboard::Builder) -> ph_switchboard::Builder {{\n    builder{calls}\n}}\n"
            )
        },
    },
    Directory {
        path: at("src/processors"),
        render: |modules| {
            let signature =
                "pub fn install(builder: ph_switchboard::Builder) -> ph_switchboard::Builder {\n";
            if modules.is_empty() {
                return format!("{signature}    builder\n}}\n");
            }
            let calls = lines(modules, |m| {
                format!("        services.processor({m}::processor(runtime)?);\n")
            });
            format!(
                "{signature}    builder.setup(|runtime, services| {{\n{calls}        Ok(())\n    }})\n}}\n"
            )
        },
    },
    Directory {
        path: at(PIECES),
        render: |modules| {
            let signature =
                "pub fn install(builder: ph_switchboard::Builder) -> ph_switchboard::Builder {\n";
            if modules.is_empty() {
                return format!("{signature}    builder\n}}\n");
            }
            let calls = lines(modules, |m| {
                format!("        let setup = {m}::install(setup)?;\n")
            });
            format!(
                "/// A builder has one set of workflow blocks. To add others, call\n/// `workflows` yourself and install each piece there.\n{signature}    builder.workflows(|setup, _| {{\n{calls}        Ok(setup)\n    }})\n}}\n"
            )
        },
    },
];
/// The blocks of one piece, in the two directories beside its own file.
fn blocks(modules: &[String], method: &str) -> String {
    let names = if modules.is_empty() {
        ""
    } else {
        "use super::{NAME, VERSION};\n"
    };
    let calls = lines(modules, |m| {
        format!("    let setup = setup.{method}(NAME, VERSION, {m}::NAME, {m}::Block)?;\n")
    });
    format!(
        "{names}use ph_switchboard::workflow::{{Builder, Result}};\n\npub fn install(setup: Builder) -> Result<Builder> {{\n{calls}    Ok(setup)\n}}\n"
    )
}
/// Every directory of a project that can have an index, also one that is not
/// there yet. `new` is a piece that comes next.
fn directories(root: &Path, new: Option<&str>) -> Result<Vec<Directory>> {
    let mut all = Vec::from(DIRECTORIES);
    let mut pieces = modules(&root.join(PIECES))?;
    pieces.extend(new.map(str::to_owned));
    for piece in pieces {
        let blocks: [(&str, Render); 2] = [
            ("actions", |modules| blocks(modules, "action")),
            ("triggers", |modules| blocks(modules, "trigger")),
        ];
        for (kind, render) in blocks {
            all.push(Directory {
                path: format!("{PIECES}/{piece}/{kind}").into(),
                render,
            });
        }
    }
    Ok(all)
}
fn lines(modules: &[String], item: impl Fn(&str) -> String) -> String {
    modules.iter().map(|m| item(m)).collect()
}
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
            let model = select(&root, &MODEL, target.model.as_deref())?;
            let vars = [("@MODEL@", model)];
            files(&root, package, directory, target.name.get(), source, &vars)
        };
        let block = |part: &Part, kind: &str, source: &str| {
            let piece = select(&root, &PIECE, part.piece.as_deref())?;
            let directory = format!("{PIECES}/{piece}/{kind}");
            files(&root, package, &directory, part.name.get(), source, &[])
        };
        let mut piece = None;
        let mut next = Vec::new();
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
            Kind::App { name } => files(
                &root,
                package,
                "web/src/editors",
                name.get(),
                include_str!("../templates/generate/app.rs.in"),
                &[],
            )?,
            Kind::Piece {
                name,
                id,
                description,
            } => {
                let name = name.get();
                let id = id.clone();
                let id = id.unwrap_or_else(|| format!("@{package}/piece-{name}"));
                ensure!(
                    id.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"@/-_.".contains(&b))
                        && id.bytes().any(|b| b.is_ascii_alphanumeric()),
                    "use a piece id such as @team/piece-crm"
                );
                ensure!(
                    id != ph_switchboard::workflow::CORE,
                    "{id} is the piece of the server. Use an id of your own"
                );
                let module = name.replace('-', "_");
                let mut created = files(
                    &root,
                    package,
                    PIECES,
                    name,
                    include_str!("../templates/generate/piece.rs.in"),
                    &[
                        ("@PIECE@", id),
                        ("@DESCRIPTION@", format!("{description:?}")),
                    ],
                )?;
                ensure!(
                    !created[0].0.try_exists()?,
                    "{} already exists",
                    project::shown(&root, &created[0].0)
                );
                created[0].0 = root.join(PIECES).join(&module).join("mod.rs");
                next.push(format!(
                    "ph-rs generate piece-action NAME --piece {name}, or piece-trigger"
                ));
                next.push(
                    "name an administrator in the settings of the server, because workflows need one".into(),
                );
                piece = Some(module);
                created
            }
            Kind::PieceAction(part) => block(
                part,
                "actions",
                include_str!("../templates/generate/piece-action.rs.in"),
            )?,
            Kind::PieceTrigger { part, strategy } => {
                let source = match strategy {
                    Strategy::Polling => include_str!("../templates/generate/piece-polling.rs.in"),
                    Strategy::Webhook => include_str!("../templates/generate/piece-webhook.rs.in"),
                };
                if matches!(strategy, Strategy::Webhook) {
                    next.push("set server.publicUrl, or PH_SWITCHBOARD_PUBLIC_URL, to the address that the service can reach. Without it, the trigger does not start".into());
                }
                let test = include_str!("../templates/generate/piece-trigger-test.rs.in");
                block(part, "triggers", &source.replace("@TEST@\n", test))?
            }
            Kind::Index => Vec::new(),
        };
        // Check every destination first, so a refusal leaves no partial module.
        for (path, _) in &created {
            let shown = project::shown(&root, path);
            ensure!(!path.try_exists()?, "{shown} already exists");
        }
        let mut pending = Vec::new();
        for directory in directories(&root, piece.as_deref())? {
            let dir = root.join(&*directory.path);
            let used = created.iter().any(|(path, _)| path.starts_with(&dir));
            let library = directory.library(&root);
            // The file of a new piece declares both of its directories.
            let new = created.iter().any(|(path, _)| *path == library);
            // A piece of an earlier version can declare one that is missing.
            let missing = || {
                !dir.with_extension("rs").is_file()
                    && fs::read_to_string(&library)
                        .is_ok_and(|source| declares(&source, directory.module()))
            };
            if dir.is_dir() || used || new || missing() {
                check(&root, &dir.join("mod.rs"))?;
                if new {
                    pending.push((directory, None));
                    continue;
                }
                let shown = project::shown(&root, &library);
                let source = fs::read_to_string(&library)
                    .with_context(|| format!("ph-rs generate needs a library in {shown}"))?;
                // A crate can export its editors only once.
                ensure!(
                    !source.contains("export_editors!"),
                    "{shown} exports its editors itself. Add the component there"
                );
                let declared = declares(&source, directory.module());
                let hint = (!declared).then(|| {
                    let install = match &*directory.path {
                        "web/src/editors" => "",
                        PIECES => {
                            " and install its index in your server: `pieces::install(builder)`"
                        }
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
        for (directory, hint) in pending {
            index(&root, &directory)?;
            next.extend(hint);
        }
        if !created.is_empty() {
            next.push("cargo test --all-features".into());
        }
        let created = created
            .iter()
            .map(|(path, _)| project::shown(&root, path))
            .collect::<Vec<_>>();
        Ok(json!({"project":root,"created":created,"next":next}))
    }
}

/// Write the first index of a new project.
pub fn initialize(root: &Path) -> Result<()> {
    for directory in &DIRECTORIES {
        fs::create_dir_all(root.join(&*directory.path))?;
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
pub fn modules(dir: &Path) -> Result<Vec<String>> {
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

/// The file of a module that `modules` found.
pub fn source_file(dir: &Path, module: &str) -> PathBuf {
    let file = dir.join(module).with_extension("rs");
    if file.is_file() {
        return file;
    }
    dir.join(module).join("mod.rs")
}

/// What a new module belongs to: the directory, the option and the command.
struct Owner(&'static str, &'static str, &'static str);
const MODEL: Owner = Owner("src/models", "model", "document-model");
const PIECE: Owner = Owner(PIECES, "piece", "piece");

fn select(root: &Path, owner: &Owner, requested: Option<&str>) -> Result<String> {
    let Owner(directory, option, command) = owner;
    let known = modules(&root.join(directory))?;
    let requested = requested.map(|name| name.replace('-', "_"));
    match (requested, known.as_slice()) {
        (Some(name), _) if known.contains(&name) => Ok(name),
        (None, [only]) => Ok(only.clone()),
        (_, []) => bail!("add a {option} first with `ph-rs generate {command} NAME`"),
        _ => bail!("choose --{option} from {}", known.join(", ")),
    }
}

/// An index someone wrote by hand is theirs. Leave it alone.
fn check(root: &Path, path: &Path) -> Result<()> {
    if path.try_exists()? {
        ensure!(
            fs::read_to_string(path)?.starts_with(MARKER),
            "{} has no ph-rs generate marker. Register the module there yourself",
            project::shown(root, path)
        );
    }
    Ok(())
}

fn index(root: &Path, directory: &Directory) -> Result<()> {
    let dir = root.join(&*directory.path);
    let modules = modules(&dir)?;
    let mut source = MARKER.to_owned();
    for name in &modules {
        source.push_str(&format!("pub mod {name};\n"));
    }
    source.push('\n');
    source.push_str(&(directory.render)(&modules));
    fs::create_dir_all(&dir)?;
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
        scaffold::create(
            &project,
            &crate::sdk::Source::of_project(None)?,
            Template::Notes,
        )?;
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
        scaffold::create(
            &project,
            &crate::sdk::Source::of_project(None)?,
            Template::Notes,
        )?;
        run(&project, Kind::WebEditor(target("reader", None)))?;
        let web = project.join("web/src/editors");
        let index = fs::read_to_string(web.join("mod.rs"))?;
        assert!(index.contains("note::ID") && index.contains("reader::ID"));
        let reader = fs::read_to_string(web.join("reader.rs"))?;
        assert!(reader.contains("team_notes::models::note::TYPE"));
        // An app opens drives, and needs no model.
        run(
            &project,
            Kind::App {
                name: "overview".into(),
            },
        )?;
        let index = fs::read_to_string(web.join("mod.rs"))?;
        assert!(index.contains("overview::TYPE"));
        assert!(fs::read_to_string(web.join("overview.rs"))?.contains("ph_web::DRIVE"));
        // The tracker exports its editor from lib.rs.
        let tracker = dir.path().join("team-board");
        scaffold::create(
            &tracker,
            &crate::sdk::Source::of_project(None)?,
            Template::Tracker,
        )?;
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
    fn a_piece_installs_its_blocks() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let project = dir.path().join("team-notes");
        scaffold::create(
            &project,
            &crate::sdk::Source::of_project(None)?,
            Template::Notes,
        )?;
        let read = |path: &str| fs::read_to_string(project.join("src/pieces").join(path));
        assert!(read("mod.rs")?.contains("    builder\n"));
        let part = |name: &str, piece: Option<&str>| Part {
            name: name.into(),
            piece: piece.map(Into::into),
        };
        let action = |name, piece| Kind::PieceAction(part(name, piece));
        let refused = run(&project, action("send", None)).unwrap_err();
        assert!(refused.to_string().contains("ph-rs generate piece NAME"));
        let piece = |name: &str, id: Option<&str>| Kind::Piece {
            name: name.into(),
            id: id.map(Into::into),
            description: "The \"old\" desk".into(),
        };
        run(&project, piece("help-desk", None))?;
        let source = read("help_desk/mod.rs")?;
        assert!(source.contains("\"@team-notes/piece-help-desk\""));
        assert!(source.contains(r#""The \"old\" desk""#));
        assert!(read("mod.rs")?.contains("help_desk::install(setup)?"));
        run(&project, action("send", None))?;
        let trigger = Kind::PieceTrigger {
            part: part("answered", Some("help-desk")),
            strategy: Strategy::Webhook,
        };
        run(&project, trigger)?;
        assert!(read("help_desk/triggers/answered.rs")?.contains("\"WEBHOOK\""));
        let index = read("help_desk/actions/mod.rs")?;
        assert!(index.contains("send::NAME, send::Block"), "{index}");
        // Its own file is not an index, so the generator leaves it alone.
        fs::write(
            project.join("src/pieces/help_desk/mod.rs"),
            source.clone() + "// mine\n",
        )?;
        assert!(run(&project, piece("help-desk", None)).is_err());
        for id in ["bad \"id", ph_switchboard::workflow::CORE] {
            assert!(run(&project, piece("mail", Some(id))).is_err(), "{id}");
        }
        assert!(run(&project, piece("ph-switchboard", None)).is_err());
        run(&project, piece("mail", Some("@acme/piece-mail")))?;
        assert!(read("mail/mod.rs")?.contains("\"@acme/piece-mail\""));
        assert!(read("help_desk/mod.rs")?.ends_with("// mine\n"));
        let refused = run(&project, action("sent", None)).unwrap_err();
        assert!(refused.to_string().contains("--piece from help_desk, mail"));
        fs::remove_file(project.join("src/pieces/help_desk/actions/send.rs"))?;
        run(&project, Kind::Index)?;
        assert!(!read("help_desk/actions/mod.rs")?.contains("send"));
        Ok(())
    }

    #[test]
    fn a_piece_with_one_block_has_both_indexes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let project = dir.path().join("team-notes");
        scaffold::create(
            &project,
            &crate::sdk::Source::of_project(None)?,
            Template::Notes,
        )?;
        let piece = |name: &str| Kind::Piece {
            name: name.into(),
            id: None,
            description: String::new(),
        };
        let part = |name: &str, piece: &str| Part {
            name: name.into(),
            piece: Some(piece.into()),
        };
        let index = |piece: &str, kind: &str| {
            let file = format!("src/pieces/{piece}/{kind}/mod.rs");
            fs::read_to_string(project.join(file))
        };
        run(&project, piece("desk"))?;
        assert!(index("desk", "actions")?.contains("Ok(setup)"));
        assert!(index("desk", "triggers")?.contains("Ok(setup)"));
        run(&project, Kind::PieceAction(part("send", "desk")))?;
        assert!(index("desk", "actions")?.contains("send::NAME, send::Block"));
        assert!(!index("desk", "triggers")?.contains("NAME"));

        run(&project, piece("mail"))?;
        let trigger = |name: &str| Kind::PieceTrigger {
            part: part(name, "mail"),
            strategy: Strategy::Polling,
        };
        run(&project, trigger("answered"))?;
        assert!(index("mail", "triggers")?.contains("answered::NAME, answered::Block"));
        assert!(!index("mail", "actions")?.contains("NAME"));
        // An earlier version left this index out.
        fs::remove_dir_all(project.join("src/pieces/mail/actions"))?;
        run(&project, Kind::Index)?;
        assert!(index("mail", "actions")?.contains("Ok(setup)"));
        Ok(())
    }

    #[test]
    fn refuses_existing_files_and_foreign_indexes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let project = dir.path().join("team-notes");
        scaffold::create(
            &project,
            &crate::sdk::Source::of_project(None)?,
            Template::Notes,
        )?;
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
        scaffold::create(
            &project,
            &crate::sdk::Source::of_project(None)?,
            Template::Tracker,
        )?;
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
