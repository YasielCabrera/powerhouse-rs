//! `docs/settings.md` lists every setting and every environment variable. Its
//! tables of settings are written from the settings types, with their doc
//! comments as the text. After a change of a setting, run:
//!
//! ```sh
//! PH_WRITE_REFERENCE=1 cargo test --locked -p ph-switchboard --lib reference
//! ```
use super::{
    Attachments, Config, Options,
    environment::IGNORED,
    worker::{Mark, mark, marked},
};
use clap::CommandFactory;
use serde_json::{Value, json};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashMap},
    path::{Path, PathBuf},
    rc::Rc,
};
use syn::{Attribute, Expr, Fields, GenericArgument, Item, Lit, Meta, PathArguments, Type};

/// The types that another guide describes, with the text for their value.
const OPAQUE: [(&str, &str); 5] = [
    ("Companion", "`true`, `false` or `\"always\"`"),
    ("Workflow", "object"),
    ("ProjectHash", "object"),
    ("RemoteDrive", "object"),
    ("Value", "JSON"),
];

const BOOLEAN: &str = "`true` or `false`";

/// Where to read more about a part of the settings.
const GUIDES: [(&str, &str); 22] = [
    (
        "node",
        "[storage, network and packages](operations.md#storage-network-and-packages), [several servers with one store](operations.md#several-servers-with-one-store), [job and model limits](operations.md#job-and-model-limits), [keyframes](operations.md#clean-up-keyframes) and [credential checks](operations.md#move-the-credential-checks-of-a-typescript-server)",
    ),
    (
        "server",
        "[addresses, browsers and proxies](operations.md#addresses-browsers-and-proxies), [request limits](operations.md#request-limits) and [the settings of a Connect site](connect.md#change-the-settings-of-one-deployment)",
    ),
    (
        "authorization",
        "[choose the trust boundary](operations.md#choose-the-trust-boundary)",
    ),
    (
        "attachments",
        "[attachment limits](operations.md#attachment-limits) and [direct S3 uploads](operations.md#direct-s3-uploads)",
    ),
    (
        "privacy",
        "[an erasure that does not finish](operations.md#an-erasure-that-does-not-finish)",
    ),
    ("mcp", "[MCP tools](operations.md#mcp-tools)"),
    ("analytics", "[analytics](operations.md#analytics)"),
    (
        "ai",
        "[additional services](operations.md#additional-services)",
    ),
    (
        "telemetry",
        "[metrics, traces and error reports](operations.md#metrics-traces-and-error-reports)",
    ),
    (
        "errorReports",
        "[metrics, traces and error reports](operations.md#metrics-traces-and-error-reports)",
    ),
    (
        "hostPlugins",
        "[lifecycle plugins](packages.md#mount-a-lifecycle-plugin)",
    ),
    (
        "extensionDatabase",
        "[the tables of packages](operations.md#store-the-tables-of-packages)",
    ),
    (
        "extensionEnvironment",
        "[variables for a package](operations.md#give-variables-to-a-package)",
    ),
    (
        "extensionNetwork",
        "[the network of a package](operations.md#limit-the-network-of-a-package)",
    ),
    (
        "extensions",
        "[code that needs Node](operations.md#run-code-that-needs-node-beside-a-worker)",
    ),
    (
        "extensionLimits",
        "[limits of package code](operations.md#limit-the-code-of-packages)",
    ),
    (
        "workflows",
        "[the first workflow](operations.md#run-the-first-workflow)",
    ),
    (
        "workflowOauth",
        "[the sign-in of a connection document](operations.md#sign-in-with-oauth2)",
    ),
    (
        "workflowSecrets",
        "[share a secret or a connection](operations.md#share-a-secret-or-a-connection)",
    ),
    (
        "workflowAccess",
        "[pieces of packages](packages.md#use-a-published-workflow-piece)",
    ),
    (
        "workflowLimits",
        "[workflow limits](operations.md#workflow-limits-and-addresses)",
    ),
    (
        "peers",
        "[synchronize with a server that keeps running](operations.md#synchronize-with-a-server-that-keeps-running)",
    ),
];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn sources(folder: &Path, end: &str, found: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(folder) else {
        return;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, end, found);
        } else if path.to_string_lossy().ends_with(end) {
            found.push(path);
        }
    }
}

enum Shape {
    Struct(syn::ItemStruct),
    Enum(syn::ItemEnum),
}
struct Found {
    /// Such as `ph_runtime`.
    package: String,
    file: PathBuf,
    /// Names that the file imports, with their crate and their own name.
    imports: Rc<HashMap<String, (String, String)>>,
    shape: Shape,
}

fn imports(tree: &syn::UseTree, package: &str, found: &mut HashMap<String, (String, String)>) {
    use syn::UseTree::*;
    match tree {
        Path(path) => {
            let package = match package.is_empty() {
                true => path.ident.to_string(),
                false => package.to_owned(),
            };
            imports(&path.tree, &package, found);
        }
        Name(name) => {
            let name = name.ident.to_string();
            found.insert(name.clone(), (package.into(), name));
        }
        Rename(name) => {
            let own = (package.into(), name.ident.to_string());
            found.insert(name.rename.to_string(), own);
        }
        Group(group) => group
            .items
            .iter()
            .for_each(|tree| imports(tree, package, found)),
        Glob(_) => {}
    }
}

/// The arguments of `#[serde(...)]`, such as `rename = "x"` and `skip`.
fn serde_options(attributes: &[Attribute]) -> BTreeMap<String, String> {
    let mut options = BTreeMap::new();
    for attribute in attributes.iter().filter(|a| a.path().is_ident("serde")) {
        attribute
            .parse_nested_meta(|meta| {
                let name = meta.path.get_ident().unwrap().to_string();
                let value = match meta.input.peek(syn::Token![=]) {
                    true => meta.value()?.parse::<syn::LitStr>()?.value(),
                    false => String::new(),
                };
                options.insert(name, value);
                Ok(())
            })
            .unwrap();
    }
    options
}

/// The first paragraph of a doc comment, without links to code.
fn doc(attributes: &[Attribute]) -> String {
    let lines = attributes.iter().filter_map(|a| match &a.meta {
        Meta::NameValue(pair) if pair.path.is_ident("doc") => match &pair.value {
            Expr::Lit(text) => match &text.lit {
                Lit::Str(text) => Some(text.value().trim().to_owned()),
                _ => None,
            },
            _ => None,
        },
        _ => None,
    });
    let lines: Vec<_> = lines.take_while(|line| !line.is_empty()).collect();
    let text = lines.join(" ").replace("[`", "`").replace("`]", "`");
    // A setting has its name in Rust there.
    let camel = "camelCase".to_owned();
    let words = text.split('`').enumerate().map(|(at, word)| {
        let snake = word.contains('_') && word.chars().all(|c| c.is_lowercase() || c == '_');
        match at % 2 == 1 && snake {
            true => cased(word, Some(&camel)),
            false => word.to_owned(),
        }
    });
    words.collect::<Vec<_>>().join("`")
}

fn cased(name: &str, rule: Option<&String>) -> String {
    let words: Vec<String> = match name.contains('_') || name == name.to_lowercase() {
        true => name.split('_').map(str::to_owned).collect(),
        // A variant, such as `AdminOnly`.
        false => {
            let mut words = Vec::<String>::new();
            for c in name.chars() {
                if c.is_uppercase() {
                    words.push(String::new());
                }
                words.last_mut().unwrap().push(c.to_ascii_lowercase());
            }
            words
        }
    };
    match rule.map(String::as_str) {
        None => name.into(),
        Some("lowercase") => words.concat(),
        Some("kebab-case") => words.join("-"),
        Some("snake_case") => words.join("_"),
        Some("SCREAMING_SNAKE_CASE") => words.join("_").to_uppercase(),
        Some("camelCase") => {
            let rest = words[1..].iter().map(|w| w[..1].to_uppercase() + &w[1..]);
            words[0].clone() + &rest.collect::<String>()
        }
        Some(other) => panic!("add the case {other}"),
    }
}

struct Settings {
    types: HashMap<String, Vec<Rc<Found>>>,
    defaults: Value,
    problems: Vec<String>,
    names: BTreeSet<String>,
}
struct Row {
    name: String,
    value: String,
    default: String,
    purpose: String,
}

impl Settings {
    fn read() -> Self {
        let mut files = vec![];
        sources(&root().join("crates"), ".rs", &mut files);
        let mut types = HashMap::<String, Vec<Rc<Found>>>::new();
        for path in files {
            let below = path.strip_prefix(root().join("crates")).unwrap();
            let mut parts = below.components().map(|c| c.as_os_str().to_str().unwrap());
            let package = parts.next().unwrap().replace('-', "_");
            let text = std::fs::read_to_string(&path).unwrap();
            if parts.next() != Some("src") || !text.contains("Deserialize") {
                continue;
            }
            let file = syn::parse_file(&text).unwrap();
            let mut names = HashMap::new();
            for item in &file.items {
                if let Item::Use(item) = item {
                    imports(&item.tree, "", &mut names);
                }
            }
            for name in names.values_mut() {
                // The rest are modules of this crate, or have no settings.
                if !name.0.starts_with("ph_") {
                    name.0 = package.clone();
                }
            }
            let names = Rc::new(names);
            for item in file.items {
                let (name, shape) = match item {
                    Item::Struct(item) => (item.ident.to_string(), Shape::Struct(item)),
                    Item::Enum(item) => (item.ident.to_string(), Shape::Enum(item)),
                    _ => continue,
                };
                let attributes = match &shape {
                    Shape::Struct(item) => &item.attrs,
                    Shape::Enum(item) => &item.attrs,
                };
                let derives = attributes.iter().filter(|a| a.path().is_ident("derive"));
                let derives = |name: &str| {
                    derives.clone().any(|a| match &a.meta {
                        Meta::List(list) => list.tokens.to_string().contains(name),
                        _ => false,
                    })
                };
                if derives("Deserialize") {
                    types.entry(name).or_default().push(Rc::new(Found {
                        package: package.clone(),
                        file: below.to_owned(),
                        imports: names.clone(),
                        shape,
                    }));
                }
            }
        }
        // The defaults of the parts that are off without their setting.
        let config = Config {
            node: ph_runtime::Config {
                drives: vec![ph_sdk::seed::DriveDeclaration::new("")],
                catalog: vec![ph_runtime::Approved::local("")],
                renown: Some(ph_runtime::Renown::new(ph_runtime::RenownSource::Rest, "")),
                ..Config::default().node
            },
            privacy: Some(Default::default()),
            ai: Some(Default::default()),
            telemetry: Some(Default::default()),
            error_reports: Some(Default::default()),
            peers: vec![ph_runtime::Peer::new("", "", "")],
            attachments: Attachments {
                s3: serde_json::from_value(json!({"endpoint": "", "region": ""})).unwrap(),
                ..Default::default()
            },
            ..Default::default()
        };
        Self {
            types,
            defaults: serde_json::to_value(config).unwrap(),
            problems: vec![],
            names: BTreeSet::new(),
        }
    }

    fn find(&self, path: &syn::Path, from: &Found) -> Option<Rc<Found>> {
        let last = path.segments.last()?.ident.to_string();
        let first = path.segments.first()?.ident.to_string();
        let (package, name) = match path.segments.len() {
            1 => {
                let known = from.imports.get(&last).cloned();
                known.unwrap_or((from.package.clone(), last))
            }
            _ if first.starts_with("ph_") => (first, last),
            _ => (from.package.clone(), last),
        };
        let all = self.types.get(&name)?;
        let mut own: Vec<_> = all.iter().filter(|f| f.package == package).collect();
        if own.len() > 1 {
            let module = path.segments.iter().rev().nth(1)?.ident.to_string();
            own.retain(|f| f.file.with_extension("").ends_with(&module));
        }
        // Another crate can export the type of a third one.
        match (&own[..], &all[..]) {
            ([one], _) => Some((*one).clone()),
            ([], [one]) => Some(one.clone()),
            _ => panic!("{package}::{name} is not one type"),
        }
    }

    fn rows(&mut self, of: &Found, prefix: &str, pointer: &str, rows: &mut Vec<Row>) {
        let Shape::Struct(item) = &of.shape else {
            panic!("{prefix} is no struct")
        };
        let container = serde_options(&item.attrs);
        let Fields::Named(fields) = &item.fields else {
            panic!("{prefix} has no fields")
        };
        for field in &fields.named {
            let options = serde_options(&field.attrs);
            if options.contains_key("skip") {
                continue;
            }
            let own = field.ident.as_ref().unwrap().to_string();
            let key = cased(&own, container.get("rename_all"));
            let key = options.get("rename").unwrap_or(&key);
            let name = format!("{prefix}{key}");
            let pointer = format!("{pointer}/{key}");
            let purpose = doc(&field.attrs).replace('|', "\\|");
            if purpose.is_empty() {
                let found = format!("{name}: {} in {}", item.ident, of.package);
                self.problems.push(found);
            }
            let (kind, inner) = self.kind(&field.ty, of);
            let optional = matches!(&field.ty, Type::Path(p) if p.path.segments.last().unwrap().ident == "Option");
            let required =
                !container.contains_key("default") && !options.contains_key("default") && !optional;
            let default = match self.defaults.pointer(&pointer) {
                _ if required => "Required".into(),
                None if kind == BOOLEAN && !optional => "`false`".into(),
                None | Some(Value::Null) => String::new(),
                Some(Value::String(text)) if text.is_empty() => String::new(),
                Some(Value::Array(list)) if list.is_empty() || inner.is_some() => String::new(),
                Some(Value::Object(_)) => String::new(),
                Some(value) => format!("`{value}`"),
            };
            self.names.insert(name.clone());
            rows.push(Row {
                name: name.clone(),
                value: kind,
                default,
                purpose,
            });
            if let Some((inner, step, index)) = inner {
                self.rows(
                    &inner,
                    &format!("{name}{step}."),
                    &format!("{pointer}{index}"),
                    rows,
                );
            }
        }
    }

    /// The words for a value, and the type with its fields. `step` stands
    /// between the name and the fields, and `index` is the first item.
    #[allow(clippy::type_complexity)]
    fn kind(
        &self,
        of: &Type,
        from: &Found,
    ) -> (String, Option<(Rc<Found>, &'static str, &'static str)>) {
        let Type::Path(of) = of else {
            panic!("a type without a name")
        };
        let last = of.path.segments.last().unwrap();
        let arguments: Vec<&Type> = match &last.arguments {
            PathArguments::AngleBracketed(list) => list
                .args
                .iter()
                .filter_map(|a| match a {
                    GenericArgument::Type(t) => Some(t),
                    _ => None,
                })
                .collect(),
            _ => vec![],
        };
        let name = last.ident.to_string();
        if let Some((_, text)) = OPAQUE.iter().find(|(opaque, _)| *opaque == name) {
            return ((*text).into(), None);
        }
        let plain = |text: &str| (text.to_owned(), None);
        match name.as_str() {
            "Option" => self.kind(arguments[0], from),
            "Vec" | "BTreeSet" => {
                let (kind, inner) = self.kind(arguments[0], from);
                let inner = inner.map(|(found, ..)| (found, "[]", "/0"));
                (format!("list of {kind}"), inner)
            }
            "BTreeMap" => {
                let (kind, inner) = self.kind(arguments[1], from);
                let inner = inner.map(|(found, ..)| (found, ".NAME", "/NAME"));
                (format!("{kind} by name"), inner)
            }
            "Map" => plain("object"),
            "bool" => plain(BOOLEAN),
            "u16" | "u32" | "u64" | "usize" | "f64" | "Duration" => plain("number"),
            "String" => plain("text"),
            "PathBuf" => plain("path"),
            "IpAddr" => plain("IP address"),
            "SocketAddr" => plain("IP address with port"),
            _ => {
                let found = self.find(&of.path, from);
                let found = found.unwrap_or_else(|| panic!("add the type {name}"));
                let Shape::Enum(item) = &found.shape else {
                    return ("object".into(), Some((found, "", "")));
                };
                let rule = serde_options(&item.attrs);
                let names = item.variants.iter().map(|v| {
                    let own = serde_options(&v.attrs);
                    let name = cased(&v.ident.to_string(), rule.get("rename_all"));
                    format!("`{}`", own.get("rename").unwrap_or(&name))
                });
                (names.collect::<Vec<_>>().join(", "), None)
            }
        }
    }
}

/// What a setting does in a Worker, for a row.
fn worker(name: &str) -> String {
    match mark(name) {
        None => "Works".into(),
        Some(Mark::NoMeaning(why)) => format!("No meaning: {why}"),
        Some(Mark::OtherForm(why)) => format!("Refused: {why}"),
    }
}

fn settings(names: &mut BTreeSet<String>) -> String {
    let mut settings = Settings::read();
    let of = settings.types["Config"].clone();
    let of = of.iter().find(|f| f.package == "ph_switchboard").unwrap();
    let mut rows = vec![];
    settings.rows(of, "", "", &mut rows);
    assert!(
        settings.problems.is_empty(),
        "write a doc comment for these settings:\n{}",
        settings.problems.join("\n")
    );
    let mut text = String::new();
    let mut part = String::new();
    for row in rows {
        let top = row.name.split(['.', '[']).next().unwrap().to_owned();
        if top != part {
            text += &format!("\n### `{top}`\n\n{}", row.purpose);
            if !row.value.starts_with("object") {
                text += &format!(" Value: {}.", row.value);
            }
            if !row.default.is_empty() {
                text += &format!(" Default: {}.", row.default);
            }
            if let Some((_, guide)) = GUIDES.iter().find(|(name, _)| *name == top) {
                text += &format!(" See {guide}.");
            }
            match worker(&row.name).as_str() {
                "Works" => {}
                mark => text += &format!(" In a Worker: {mark}."),
            }
            text += "\n";
            part = top;
            continue;
        }
        if !text.ends_with("|\n") {
            text += "\n| Setting | Value | Default | In a Worker | Purpose |\n| --- | --- | --- | --- | --- |\n";
        }
        let Row {
            name,
            value,
            default,
            purpose,
        } = row;
        let worker = worker(&name);
        text += &format!("| `{name}` | {value} | {default} | {worker} | {purpose} |\n");
    }
    for name in marked() {
        assert!(settings.names.contains(name), "{name} is not a setting");
    }
    *names = settings.names;
    text
}

fn options() -> String {
    let mut text = "\n| Option | Variable | Purpose |\n| --- | --- | --- |\n".to_owned();
    let command = Options::command();
    for argument in command.get_arguments() {
        let name = argument.get_long().unwrap();
        let variable = argument.get_env().map(|v| format!("`{}`", v.display()));
        let purpose = argument.get_help().map(ToString::to_string);
        let purpose = purpose.unwrap_or_else(|| panic!("write a doc comment for --{name}"));
        let variable = variable.unwrap_or_default();
        text += &format!(
            "| `--{name}` | {variable} | {} |\n",
            purpose.replace('\n', " ")
        );
    }
    text
}

fn ignored() -> String {
    let mut text = "\n| Variable | Reason |\n| --- | --- |\n".to_owned();
    for (names, reason) in IGNORED {
        let names: Vec<_> = names.iter().map(|name| format!("`{name}`")).collect();
        let reason = reason[..1].to_uppercase() + &reason[1..];
        text += &format!("| {} | {reason} |\n", names.join(", "));
    }
    text
}

/// Replace the text between the marks of a generated part.
fn replaced(page: &str, part: &str, text: &str) -> String {
    let (start, end) = (format!("<!-- {part} -->\n"), format!("<!-- /{part} -->"));
    let (before, rest) = page.split_once(&start).expect("the start of a part");
    let (_, after) = rest.split_once(&end).expect("the end of a part");
    format!("{before}{start}{text}\n{end}{after}")
}

const PAGE: &str = "docs/settings.md";

#[test]
fn the_reference_has_the_current_settings() {
    let path = root().join(PAGE);
    let page = std::fs::read_to_string(&path)
        .unwrap()
        .replace("\r\n", "\n");
    let mut names = BTreeSet::new();
    let mut expected = replaced(&page, "settings", &settings(&mut names));
    expected = replaced(&expected, "options", &options());
    expected = replaced(&expected, "ignored", &ignored());
    if std::env::var_os("PH_WRITE_REFERENCE").is_some() {
        std::fs::write(&path, &expected).unwrap();
    }
    let current = std::fs::read_to_string(&path)
        .unwrap()
        .replace("\r\n", "\n");
    let change = current.lines().zip(expected.lines()).find(|(a, b)| a != b);
    assert!(
        current == expected,
        "{PAGE} is not current. Run PH_WRITE_REFERENCE=1 cargo test --locked -p ph-switchboard --lib reference\n{change:#?}"
    );
    // The tables of variables name existing settings.
    let (_, variables) = page.split_once("## Environment variables").unwrap();
    let (variables, _) = variables.split_once("<!-- ignored -->").unwrap();
    for row in variables.lines().filter(|line| line.starts_with("| `")) {
        let setting = row.split('|').nth(2).unwrap();
        for name in setting.split('`').skip(1).step_by(2) {
            assert!(names.contains(name), "{name} is not a setting: {row}");
        }
    }
}

/// Text of a program with the shape of a variable name.
fn literals(text: &str) -> impl Iterator<Item = &str> {
    text.split('"').filter(|word| variable(word))
}
fn variable(word: &str) -> bool {
    let known = |c: char| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_';
    word.len() > 1 && word.starts_with(|c: char| c.is_ascii_uppercase()) && word.chars().all(known)
}

/// The text before a module with tests. `mod tests;` is another file.
fn without_tests(text: &str) -> &str {
    let mut found = text.match_indices("#[cfg(test)]\nmod ");
    let end = found.find(|(at, _)| text[*at..].lines().nth(1).unwrap().ends_with('{'));
    end.map_or(text, |(at, _)| &text[..at])
}

/// Names that the parts of this repository give to each other, and names in
/// checks. A user does not set them.
const INTERNAL: [&str; 29] = [
    // Set by Cargo, or while Cargo builds.
    "CARGO_CFG_TARGET_ARCH",
    "CARGO_CFG_TARGET_OS",
    "CARGO_MANIFEST_DIR",
    "PH_DESKTOP_BUNDLE",
    "PH_GIT_HASH",
    "PH_GIT_URL",
    "PH_SCHEMA_RULES",
    "PH_SDK_REPOSITORY",
    "PH_SDK_REVISION",
    // Text that a script replaces, and not a variable.
    "PH_SHELL_",
    "PH_SHELL_CACHE",
    // The entry that a Worker gives the isolate of a package.
    "PH_TABLES",
    "PH_VERSION",
    // One program of this repository gives them to another one.
    "NODE_OPTIONS",
    "NODE_TLS_REJECT_UNAUTHORIZED",
    "PH_CONNECT_SHELL_DIRECTORY",
    "PH_EXTENSION_DATABASE_URL",
    "PH_LICENSE_INPUTS",
    "PH_NPM_TOKEN",
    "PH_SIGN_APP",
    "PH_SIGN_PROGRAM",
    "PH_STARTED_AGAIN",
    "PH_STOP_ON_STDIN",
    "PH_TAURI_TARGET_DIR",
    "PH_WIN_CONNECT_PORT",
    // Only for the checks of this repository.
    "PH_CASE_STORE",
    "PH_DEBUG_BROWSER",
    // Set by a TypeScript shell, which shows its own notice.
    "PH_MEMORY_TELEMETRY",
    "PH_WORKFLOWS_RUN_CONCURRENCY",
];

/// Text in the shape of a variable that is something else.
const WORDS: [&str; 23] = [
    "ADMIN_ONLY",
    "BASE_URL",
    "DOCUMENT_PERMISSIONS",
    "E404",
    "ELOCKED",
    "ENABLED",
    "EOTP",
    "EXPORT",
    "FILE",
    "FOLDER",
    "FORBIDDEN",
    "GRAPHQL_VALIDATION_FAILED",
    "GET",
    "ID",
    "NAME",
    "PACKAGE",
    "PAYLOAD_TOO_LARGE",
    "PG_VERSION",
    "PUT",
    "REPLACE",
    "REQUEST_TIMEOUT",
    "TIME",
    "UNAUTHENTICATED",
];
/// Folders and names that the system or Cargo sets.
const SYSTEM: [&str; 14] = [
    "APPDATA",
    "CARGO_HOME",
    "CARGO_PROFILE_DEV_DEBUG",
    "CARGO_TARGET_DIR",
    "COMPUTERNAME",
    "HOME",
    "HOSTNAME",
    "LOCALAPPDATA",
    "PATH",
    "RUSTUP_HOME",
    "TEMP",
    "TMP",
    "TMPDIR",
    "USERPROFILE",
];

#[test]
fn the_reference_has_every_variable() {
    let page = std::fs::read_to_string(root().join(PAGE)).unwrap();
    let listed: BTreeSet<&str> = page
        .lines()
        .filter(|line| line.starts_with("| "))
        .filter_map(|line| line.split('|').nth(1))
        .flat_map(|names| names.split('`').skip(1).step_by(2))
        .filter(|word| variable(word))
        .collect();
    let mut read = BTreeMap::<String, PathBuf>::new();
    let mut files = vec![];
    sources(&root().join("crates"), ".rs", &mut files);
    sources(&root().join("crates"), "js", &mut files);
    for path in files {
        let place = path.strip_prefix(root()).unwrap().to_owned();
        let folders: Vec<_> = place.iter().map(|part| part.to_str().unwrap()).collect();
        let program = ["src", "js"].contains(&folders[2]) || folders.len() == 3;
        let test = place.to_string_lossy().contains("test");
        if !program
            || test
            || folders.contains(&"reference.rs")
            || folders.contains(&"node_modules")
        {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let text = text.replace("\r\n", "\n");
        let text = without_tests(&text);
        // A name that is not next to the call, such as one of a list.
        let elsewhere = ["env::var(", "env::var_os("].iter().any(|call| {
            let mut calls = text.split(call).skip(1);
            calls.any(|rest| !rest.trim_start().starts_with('"'))
        }) || ["env::var)", "env::var_os)"]
            .iter()
            .any(|s| text.contains(s));
        // The conditions of a workflow. The user chooses the variables there.
        let conditions = place.ends_with("ph-workflow/src/blocks.rs");
        let settings = place.ends_with("environment.rs") || place.ends_with("protocol.rs");
        if text.contains("EnvFilter::try_from_default_env") {
            read.insert("RUST_LOG".into(), place.clone());
        }
        for name in literals(text) {
            let call = |start: &str| text.contains(&format!("{start}\"{name}\""));
            if settings
                || elsewhere && !conditions && !WORDS.contains(&name)
                || name.starts_with("PH_")
                || ["read(", "var(", "var_os(", "env = ", "_env: "]
                    .iter()
                    .any(|s| call(s))
            {
                read.insert(name.into(), place.clone());
            }
        }
        let scripts = place.extension().is_some_and(|kind| kind != "rs");
        for name in text.split("env.").skip(1).filter(|_| scripts) {
            let end = name.find(|c: char| !c.is_ascii_alphanumeric() && c != '_');
            let name = &name[..end.unwrap_or(name.len())];
            if variable(name) && !WORDS.contains(&name) {
                read.insert(name.into(), place.clone());
            }
        }
    }
    assert!(read.len() > 150, "{}", read.len());
    let known =
        |name: &str| listed.contains(name) || INTERNAL.contains(&name) || SYSTEM.contains(&name);
    let missing: Vec<_> = read.iter().filter(|(name, _)| !known(name)).collect();
    assert!(missing.is_empty(), "add these to {PAGE}: {missing:#?}");
    let gone = listed
        .iter()
        .chain(&INTERNAL)
        .filter(|name| !read.contains_key(**name));
    let gone: Vec<_> = gone.collect();
    assert!(gone.is_empty(), "no program reads these: {gone:?}");
}

#[test]
fn the_reference_tells_which_variables_a_worker_reads() {
    let page = std::fs::read_to_string(root().join(PAGE)).unwrap();
    let (_, table) = page
        .split_once("| Variables that a Worker reads |")
        .unwrap();
    let listed: BTreeSet<&str> = table
        .lines()
        .skip(1)
        .take_while(|line| line.starts_with('|'))
        .filter_map(|line| line.split('|').nth(1))
        .flat_map(|names| names.split('`').skip(1).step_by(2))
        .collect();
    // With both parts in the settings, the server asks for all their variables.
    // It reads the keys and secrets elsewhere, so this does not find those.
    let settings = json!({
        "server": {"publicUrl": "https://docs.example.org"},
        "telemetry": {"endpoint": "https://collector.example.org"},
        "errorReports": {"dsn": "https://key@errors.example.org/1"},
    });
    let asked = RefCell::new(BTreeSet::new());
    Config::for_worker(&settings.to_string(), |name| {
        asked.borrow_mut().insert(name.to_owned());
        None
    })
    .unwrap();
    let asked = asked.into_inner();
    assert!(asked.contains("SENTRY_RELEASE"), "{asked:?}");
    let missing: Vec<_> = asked
        .iter()
        .filter(|name| !listed.contains(name.as_str()))
        .collect();
    assert!(missing.is_empty(), "add these to {PAGE}: {missing:?}");
}
