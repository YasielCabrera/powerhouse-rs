//! The names that `ph-rs` does not have: commands of the TypeScript CLI that are
//! missing here, and names of an earlier `ph-rs`. Each one fails and says what to
//! use. `docs/commands.md` is the whole map, and the tests compare all of them.
use clap::{Arg, Command, Error, error::ErrorKind};
use std::ffi::OsString;

/// The name of a new project or module, in both forms of the TypeScript CLI.
#[derive(clap::Args)]
#[group(required = true, multiple = false)]
pub struct Name {
    /// The name. For a new project, it can be a path that ends with the name.
    #[arg(value_name = "NAME")]
    word: Option<String>,
    /// The same as NAME.
    #[arg(short, long = "name", value_name = "NAME")]
    named: Option<String>,
}
impl Name {
    pub fn get(&self) -> &str {
        let name = self.word.as_ref().or(self.named.as_ref());
        name.expect("clap requires one of them")
    }
}

#[cfg(test)]
impl From<&str> for Name {
    fn from(name: &str) -> Self {
        Self {
            word: Some(name.into()),
            named: None,
        }
    }
}

#[derive(Clone, Copy)]
enum Reason {
    /// A later version can add it.
    NotYet,
    /// It manages something that a Rust project does not have.
    NotHere,
}
use Reason::{NotHere, NotYet};
/// The command, its other names, why it is missing, and what to use.
struct Missing(&'static str, &'static [&'static str], Reason, &'static str);

const PIECES: &str = "A Rust server runs the pieces of npm packages. `ph-rs registry pieces` finds them. Write a piece with the TypeScript tools";
const SDK: &str = "The SDK crates in Cargo.toml decide the version of a project";
/// Commands of the TypeScript CLI.
const TYPESCRIPT: [Missing; 26] = [
    Missing(
        "generate all",
        &[],
        NotHere,
        "Each `ph-rs generate` command writes complete code. After you rename or delete a module, run `ph-rs generate index`",
    ),
    Missing(
        "generate app",
        &[],
        NotYet,
        "`ph-rs generate editor` adds an editor to the native app, and `ph-rs generate web-editor` adds one to Connect",
    ),
    Missing("generate piece", &[], NotYet, PIECES),
    Missing("generate piece-action", &[], NotYet, PIECES),
    Missing("generate piece-trigger", &[], NotYet, PIECES),
    Missing(
        "generate migration-file",
        &[],
        NotHere,
        "A processor from `ph-rs generate processor` keeps its rows without a migration file",
    ),
    Missing(
        "generate connect-routes",
        &[],
        NotHere,
        "`ph-rs connect build` makes the routes of a site",
    ),
    Missing(
        "generate desktop-shell",
        &[],
        NotHere,
        "A project of `ph-rs init` has a desktop app. `ph-rs run desktop` starts it, and `ph-rs bundle` packages it",
    ),
    Missing(
        "generate hosts",
        &[],
        NotHere,
        "The apps of a Rust project need no host files. `ph-rs run` lists the apps",
    ),
    Missing(
        "vetra",
        &[],
        NotYet,
        "`ph-rs run switchboard --watch` and `ph-rs run connect --watch` run the apps of a Rust project and follow its source. `ph-rs dev --watch SOURCE` does the same for a TypeScript package",
    ),
    Missing(
        "connect studio",
        &[],
        NotYet,
        "`ph-rs run connect --watch` serves the browser app of a project, and loads open pages again after a change",
    ),
    Missing(
        "connect preview",
        &[],
        NotYet,
        "`ph-rs run connect` builds the browser app of a project and serves it. `--watch` also follows the source",
    ),
    Missing(
        "connect config",
        &[],
        NotYet,
        "Change `connect` in powerhouse.config.json, and run `ph-rs connect build` again",
    ),
    Missing(
        "publish",
        &[],
        NotYet,
        "`ph-rs build` writes a package to dist/package. Publish that folder with `npm publish`",
    ),
    Missing("unpublish", &[], NotYet, "Use `npm unpublish`"),
    Missing(
        "registry-login",
        &[],
        NotYet,
        "Use `npm login`, or name a variable with a token in `ph-rs registry --token-env`",
    ),
    Missing(
        "keyframes",
        &[],
        NotYet,
        "`node.keyframes` in the settings of a server configures them",
    ),
    Missing("migrate", &[], NotHere, SDK),
    Missing(
        "install",
        &["add", "i"],
        NotYet,
        "`ph-rs package add NAME@VERSION` approves a package for a server",
    ),
    Missing(
        "uninstall",
        &["remove"],
        NotYet,
        "Delete the entry of the package in ph-packages/catalog.json",
    ),
    Missing(
        "host check",
        &[],
        NotYet,
        "`ph-rs run NAME --check` prepares a host without a start",
    ),
    Missing("use", &[], NotHere, SDK),
    Missing("update", &[], NotHere, SDK),
    Missing(
        "self-update",
        &[],
        NotHere,
        "Build `ph-rs` again from the checkout that you want",
    ),
    Missing(
        "setup-globals",
        &[],
        NotHere,
        "`ph-rs` works without a global project",
    ),
    Missing(
        "use-local",
        &[],
        NotHere,
        "A project always uses a checkout of the SDK. `ph-rs init --sdk PATH` selects it",
    ),
];

/// Earlier names, and the ones that replace them.
const EARLIER: [(&str, &str); 18] = [
    ("new", "init"),
    ("serve", "switchboard"),
    ("token", "access-token"),
    ("create", "document create"),
    ("get", "document get"),
    ("apply", "document apply"),
    ("undo", "document undo"),
    ("redo", "document redo"),
    ("history", "document history"),
    ("upgrade", "document upgrade"),
    ("rename", "document rename"),
    ("duplicate", "document duplicate"),
    ("delete", "document delete"),
    ("access", "document access"),
    ("export", "document export"),
    ("import", "document import"),
    ("generate model", "generate document-model"),
    ("identity logout", "logout"),
];

/// Names that have another meaning now.
const CHANGED: [(&str, &str); 5] = [
    (
        "list",
        "`ph-rs list` lists the packages of a project. `ph-rs document list` lists documents",
    ),
    (
        "inspect",
        "`ph-rs inspect` prints a package of a project. `ph-rs model inspect` prints a document model",
    ),
    (
        "build",
        "`ph-rs build` compiles the models of a project. `ph-rs run HOST build` packages a host as an app",
    ),
    (
        "identity login",
        "`ph-rs login --renown-url URL` signs in with a browser. `ph-rs identity login` uses a wallet file",
    ),
    (
        "access-token",
        "`ph-rs access-token` always prints only the token. Set its lifetime with `--expiry`",
    ),
];

/// Add the missing names as hidden commands that take every argument.
pub fn with_missing(mut root: Command) -> Command {
    let typescript = TYPESCRIPT.iter().map(|m| (m.0, m.1));
    for (path, aliases) in typescript.chain(EARLIER.map(|(path, _)| (path, &[][..]))) {
        let mut words = path.split(' ').rev();
        let name = words.next().unwrap_or_default();
        let rest = Arg::new("rest")
            .num_args(0..)
            .trailing_var_arg(true)
            .allow_hyphen_values(true);
        let command = Command::new(name)
            .aliases(aliases)
            .hide(true)
            .disable_help_flag(true)
            .arg(rest);
        root = match words.next() {
            Some(group) => root.mut_subcommand(group, |group| group.subcommand(command)),
            None => root.subcommand(command),
        };
    }
    root
}

/// What to use in place of a command that is not here.
pub fn missing(path: &[&str]) -> Option<String> {
    let path = path.join(" ");
    if let Some((_, new)) = EARLIER.iter().find(|(old, _)| *old == path) {
        return Some(format!("`ph-rs {path}` is now `ph-rs {new}`"));
    }
    let Missing(_, _, reason, instead) = TYPESCRIPT.iter().find(|m| m.0 == path)?;
    let reason = match reason {
        NotYet => "is not available in the Rust port yet",
        NotHere => "has no use in the Rust port",
    };
    Some(format!("`ph {path}` {reason}. {instead}"))
}

/// Tell about the new meaning of a name when its options do not fit.
pub fn explain(error: Error, line: &[OsString]) -> Error {
    if error.kind() != ErrorKind::UnknownArgument {
        return error;
    }
    let text = error.to_string();
    let changed = CHANGED.iter().find(|(name, _)| {
        let words = name
            .split(' ')
            .filter(|name| line.iter().any(|w| w == name));
        words.count() == name.split(' ').count() && text.contains(&format!("ph-rs {name}"))
    });
    let Some((_, meaning)) = changed else {
        return error;
    };
    let text = text.strip_prefix("error: ").unwrap_or(&text);
    Error::raw(error.kind(), format!("{}\n\n{meaning}\n", text.trim_end()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Options;
    use clap::CommandFactory;
    use serde_json::Value;
    use std::collections::{BTreeMap, BTreeSet};

    /// The names in `COMMANDS.json` of both TypeScript CLIs.
    const NAMES: &str = include_str!("../tests/fixtures/typescript-commands.json");
    const MAP: &str = include_str!("../../../docs/commands.md");

    /// The names and aliases of the commands of TypeScript.
    fn typescript() -> BTreeMap<String, BTreeSet<String>> {
        let names: Value = serde_json::from_str(NAMES).unwrap();
        let mut all = BTreeMap::<_, BTreeSet<_>>::new();
        for cli in ["ph-cli", "ph-cmd"] {
            for (path, aliases) in names[cli].as_object().unwrap() {
                let aliases = aliases.as_array().unwrap().iter();
                let aliases = aliases.map(|alias| alias.as_str().unwrap().to_owned());
                all.entry(path.clone()).or_default().extend(aliases);
            }
        }
        assert!(all.len() > 40);
        all
    }
    /// The first two cells of each row below a heading of the map.
    fn rows(heading: &str) -> Vec<(String, String)> {
        let map = MAP.replace("\r\n", "\n");
        let (_, section) = map.split_once(&format!("\n## {heading}\n")).unwrap();
        let section = section.split("\n## ").next().unwrap();
        let rows = section.lines().filter(|line| line.starts_with("| `"));
        let cell = |cell: &str| cell.trim().trim_matches('`').to_owned();
        rows.map(|row| {
            let mut cells = row.split('|').skip(1).map(cell);
            (cells.next().unwrap(), cells.next().unwrap())
        })
        .collect()
    }
    fn find(path: &str) -> Option<Command> {
        let mut command = with_missing(Options::command());
        for name in path.split(' ') {
            command = command.find_subcommand(name)?.clone();
        }
        Some(command)
    }
    fn refusal(path: &str) -> String {
        for end in ["", "--some option", "--help", "x --y=z"] {
            let line = format!("ph-rs {path} {end}");
            let error = Options::read(line.split_whitespace()).err();
            let error = error.unwrap_or_else(|| panic!("{line} works"));
            assert_eq!(error.exit_code(), 2, "{line}");
            assert_eq!(
                error.kind(),
                ErrorKind::InvalidSubcommand,
                "{line}: {error}"
            );
        }
        let error = Options::read(format!("ph-rs {path}").split(' ')).err();
        error.unwrap().to_string()
    }

    #[test]
    fn the_map_has_every_command_of_typescript() {
        let typescript = typescript();
        let rows = rows("Commands of TypeScript");
        let mapped: BTreeSet<_> = rows.iter().map(|(name, _)| name.clone()).collect();
        assert_eq!(mapped.len(), rows.len(), "a command has two rows");
        let names: BTreeSet<_> = typescript.keys().cloned().collect();
        assert_eq!(mapped, names, "docs/commands.md and the fixture differ");
        let mut absent = BTreeSet::new();
        for (path, status) in rows {
            let aliases = &typescript[&path];
            let (group, name) = path.rsplit_once(' ').unwrap_or(("", &path));
            let names = aliases.iter().map(String::as_str).chain([name]);
            for name in names {
                let path = format!("{group} {name}");
                let command = find(path.trim()).unwrap_or_else(|| panic!("{path} is unknown"));
                let expected = match status.as_str() {
                    "Same" | "Different" => {
                        assert!(!command.is_hide_set(), "{path} is missing");
                        continue;
                    }
                    "Not yet available" => "not available in the Rust port yet",
                    "Not applicable" => "no use in the Rust port",
                    other => panic!("{path}: unknown status {other}"),
                };
                let error = refusal(path.trim());
                assert!(error.contains(expected), "{path}: {error}");
                assert!(error.contains(&format!("ph {group}")), "{error}");
            }
            if !["Same", "Different"].contains(&status.as_str()) {
                absent.insert(path);
            }
        }
        let table: BTreeSet<_> = TYPESCRIPT.iter().map(|m| m.0.to_owned()).collect();
        assert_eq!(table, absent);
    }

    #[test]
    fn the_map_has_every_command_of_rust() {
        let mut mapped: BTreeSet<_> = typescript().into_keys().collect();
        mapped.extend(rows("Commands of Rust alone").into_iter().map(|row| row.0));
        let root = Options::command();
        for command in root.get_subcommands().filter(|c| !c.is_hide_set()) {
            assert!(mapped.remove(command.get_name()), "{}", command.get_name());
        }
        for (name, _) in rows("Commands of Rust alone") {
            assert!(!mapped.contains(&name), "`{name}` does not exist");
        }
    }

    #[test]
    fn an_earlier_name_fails_with_the_new_one() {
        let rows = rows("Earlier names of Rust commands");
        let expected: Vec<_> = EARLIER.map(|(a, b)| (a.into(), b.into())).into();
        assert_eq!(rows[..expected.len()], expected);
        for (old, new) in EARLIER {
            let error = refusal(old);
            assert!(error.contains(&format!("is now `ph-rs {new}`")), "{error}");
            assert!(!find(new).unwrap().is_hide_set(), "{new}");
        }
        // The names that mean something else now.
        for (line, expected) in [
            ("list --model lab/sprint", "ph-rs document list"),
            ("--url http://localhost:1 list", "ph-rs document list"),
            ("list --deleted --data-dir x", "ph-rs document list"),
            ("inspect lab/sprint --sdl", "ph-rs model inspect"),
            ("inspect lab/sprint --version 1", "ph-rs model inspect"),
            ("build host.json --format app", "ph-rs run HOST build"),
            ("identity login --renown http://x", "ph-rs login"),
            ("access-token --raw", "--expiry"),
            ("access-token --seconds 60", "--expiry"),
        ] {
            let line = format!("ph-rs {line}");
            let error = Options::read(line.split(' ')).err();
            let error = error.unwrap_or_else(|| panic!("{line} works"));
            assert!(error.to_string().contains(expected), "{line}: {error}");
        }
        let error = Options::read(["ph-rs", "document", "list", "--nope"]).err();
        assert!(!error.unwrap().to_string().contains("packages"));
    }

    #[test]
    #[ignore = "set PH_TS_SOURCE to a Powerhouse TypeScript checkout"]
    fn the_copy_of_the_names_is_the_one_of_the_checkout() {
        let source = std::env::var_os("PH_TS_SOURCE").expect("PH_TS_SOURCE");
        let copy: Value = serde_json::from_str(NAMES).unwrap();
        for cli in ["ph-cli", "ph-cmd"] {
            let path = std::path::Path::new(&source).join("clis").join(cli);
            let text = std::fs::read_to_string(path.join("COMMANDS.json")).unwrap();
            let source: Value = serde_json::from_str(&text).unwrap();
            let commands = source["commands"].as_array().unwrap().iter();
            let names: serde_json::Map<_, _> = commands
                .map(|c| (c["path"].as_str().unwrap().into(), c["aliases"].clone()))
                .collect();
            assert_eq!(copy[cli], Value::Object(names), "{cli}");
        }
    }
}
