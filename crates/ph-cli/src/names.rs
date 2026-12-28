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

const SDK: &str = "`ph-rs use REVISION` changes the version of the SDK in Cargo.toml";
/// Commands of the TypeScript CLI.
const TYPESCRIPT: [Missing; 14] = [
    Missing(
        "generate all",
        &[],
        NotHere,
        "Each `ph-rs generate` command writes complete code. After you rename or delete a module, run `ph-rs generate index`",
    ),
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
    Missing("migrate", &[], NotHere, SDK),
    Missing(
        "host check",
        &[],
        NotYet,
        "`ph-rs run NAME --check` prepares a host without a start",
    ),
    Missing("update", &[], NotHere, SDK),
    Missing(
        "self-update",
        &[],
        NotHere,
        "Run `cargo install` again with another commit. See docs/install.md",
    ),
    Missing(
        "setup-globals",
        &[],
        NotHere,
        "`ph-rs` works without a global project",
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
    use serde_json::{Value, json};
    use std::collections::{BTreeMap, BTreeSet};

    /// The commands in `COMMANDS.json` of both TypeScript CLIs, with their other
    /// names and their options.
    const NAMES: &str = include_str!("../tests/fixtures/typescript-commands.json");
    const MAP: &str = include_str!("../../../docs/commands.md");

    /// The names and aliases of the commands of TypeScript.
    fn typescript() -> BTreeMap<String, BTreeSet<String>> {
        let names: Value = serde_json::from_str(NAMES).unwrap();
        let mut all = BTreeMap::<_, BTreeSet<_>>::new();
        for cli in ["ph-cli", "ph-cmd"] {
            for (path, command) in names[cli].as_object().unwrap() {
                let aliases = command["aliases"].as_array().unwrap().iter();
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

    /// Commands, their options that Rust leaves out, and the reason. Without a
    /// command, it holds for each one that lacks the option.
    const LEFT_OUT: &[(&[&str], &[&str], &str)] = &[
        (
            &[],
            &["--debug"],
            "An error always has its cause, and LOG_LEVEL is for a server",
        ),
        (
            &["init", "install", "uninstall"],
            &["--package-manager", "--npm", "--pnpm", "--yarn", "--bun"],
            "Cargo builds a project, and ph-rs gets the packages itself",
        ),
        (
            &["init", "use"],
            &["--tag", "--version"],
            "Nothing is published. ph-rs use names a revision of the repository",
        ),
        (
            &["init"],
            &["--dev", "--staging", "--rc", "--next"],
            "Nothing is published. --sdk selects a checkout",
        ),
        (
            &["init"],
            &["--clone", "--remote-drive", "--uniform-runners"],
            "Cargo has a store of its own, node.drives has the drives, and the last one is deprecated",
        ),
        (
            &[
                "generate document-model",
                "generate editor",
                "generate app",
                "generate processor",
                "generate subgraph",
                "generate piece",
            ],
            &["--document", "--dir", "--all", "--extract"],
            "The source is the specification, so nothing is generated again from a file",
        ),
        (
            &["generate document-model", "generate subgraph"],
            &["--id", "--extension", "--force"],
            "--type has the ID, and a name that is in use is always refused",
        ),
        (
            &["generate editor", "generate app", "generate processor"],
            &[
                "--document-type",
                "--document-types",
                "--type",
                "--apps",
                "--disable-drag-and-drop",
            ],
            "The code of the module says this, and an app has no settings",
        ),
        (
            &[
                "generate piece",
                "generate piece-action",
                "generate piece-trigger",
            ],
            &[
                "--auth",
                "--require-reactor",
                "--default-timeout-seconds",
                "--default-max-attempts",
            ],
            "The code of the piece says this",
        ),
        (
            &[
                "generate processor",
                "generate subgraph",
                "generate piece",
                "generate piece-action",
                "generate piece-trigger",
            ],
            &["--skip-install"],
            "Nothing is installed",
        ),
        (
            &["connect build"],
            &[
                "--json",
                "--renown-url",
                "--renown-network-id",
                "--renown-chain-id",
                "--renown-namespace",
                "--renown-switchboard-url",
                "--allow-add-drive",
                "--workflows",
                "--remote-drives-enabled",
                "--remote-drives-allow-add",
                "--remote-drives-allow-delete",
                "--local-drives-enabled",
                "--local-drives-allow-add",
                "--local-drives-allow-delete",
                "--app-name",
                "--home-background",
                "--sentry-dsn",
                "--sentry-env",
                "--sentry-tracing-enabled",
                "--favicon",
                "--base",
                "--log-level",
                "--packages",
                "--local-package",
                "--default-drives-url",
                "--drive-preserve-strategy",
            ],
            "powerhouse.config.json, or the file of --settings, has the settings",
        ),
        (
            &["connect build"],
            &[
                "--external-packages",
                "--packages-registry",
                "--dynamic-base",
            ],
            "The build fixes the packages and the path of a site",
        ),
        (
            &["connect build"],
            &[
                "--outDir",
                "--force",
                "--ignore-local",
                "--ignore-type-errors",
            ],
            "--output names one new archive, and a build is always complete",
        ),
        (
            &["build"],
            &["--no-shared-deps", "--ignore-type-errors", "--release"],
            "The package has WebAssembly, and ph-rs model check has the checks of a release",
        ),
        (
            &["publish"],
            &["--require-approval"],
            "It always checks the files that it publishes, and ph-rs model check the models",
        ),
        (
            &["mcp"],
            &["--project-dir", "--start-timeout"],
            "It starts no server. --url names a running one",
        ),
        (
            &["model check", "model inspect"],
            &["--release", "--prepack", "--json"],
            "It is always the check of a release, and always prints JSON",
        ),
        (
            &["switchboard"],
            &["--https", "--https-key-file", "--https-cert-file"],
            "A proxy serves HTTPS",
        ),
        (
            &["switchboard"],
            &[
                "--base-path",
                "--mcp",
                "--remote-drives",
                "--packages",
                "--db-path",
            ],
            "The settings of the server have this, or --package and --data-dir",
        ),
        (
            &["switchboard"],
            &[
                "--dev",
                "--ignore-local",
                "--vetra-drive-id",
                "--use-vetra-drive",
            ],
            "ph-rs run switchboard serves the models of a project, and there is no Vetra",
        ),
        (
            &["switchboard"],
            &["--use-identity", "--require-identity", "--keypair-path"],
            "A server makes a key if it has none. PH_RENOWN_PRIVATE_KEY sets another one",
        ),
        (
            &["switchboard"],
            &["--migrate", "--migrate-status", "--reset", "--yes"],
            "A start migrates the store, doctor shows its version, and no command empties it",
        ),
        (
            &["install"],
            &["--local", "--allow-build"],
            "ph-packages has each package, and no script of a package runs",
        ),
        (
            &["run"],
            &["--explain", "--stop"],
            "ph-rs host inspect prints the settings, and ph-rs stop stops a host",
        ),
        (&["use-local"], &["--path"], "The path is an argument"),
    ];
    /// Defaults that differ on purpose.
    const OTHER_DEFAULT: [(&str, &str, &str); 1] = [(
        "build",
        "--out-dir",
        "dist has the installers of ph-rs bundle, so the package is in dist/package",
    )];

    #[test]
    fn each_option_of_typescript_exists_or_has_a_reason() {
        let commands: Value = serde_json::from_str(NAMES).unwrap();
        // This also gives each command the options of its group.
        let mut root = Options::command();
        root.build();
        let mut wrong = vec![];
        let (mut used, mut checked) = (BTreeSet::new(), 0);
        let all = ["ph-cli", "ph-cmd"].map(|cli| commands[cli].as_object().unwrap());
        for (path, command) in all.into_iter().flatten() {
            if TYPESCRIPT.iter().any(|m| m.0 == path) {
                continue; // The whole command has a reason.
            }
            let mut own = &root;
            for name in path.split(' ') {
                own = own.find_subcommand(name).unwrap();
            }
            for (option, expected) in command["options"].as_object().unwrap() {
                if option == "--help" {
                    continue;
                }
                checked += 1;
                let place = format!("{path} {option}");
                let name = option.trim_start_matches("--");
                let found = own.get_arguments().find(|arg| {
                    let others = arg.get_all_aliases().unwrap_or_default();
                    arg.get_long() == Some(name) || others.contains(&name)
                });
                let reason = LEFT_OUT.iter().position(|(paths, options, _)| {
                    (paths.is_empty() || paths.contains(&&**path)) && options.contains(&&**option)
                });
                let Some(arg) = found else {
                    match reason {
                        Some(row) => {
                            used.insert((row, option.clone()));
                        }
                        None => wrong.push(format!("{place}: missing without a reason")),
                    }
                    continue;
                };
                if reason.is_some_and(|row| !LEFT_OUT[row].0.is_empty()) {
                    wrong.push(format!("{place}: exists, so it needs no reason"));
                }
                if let Some(short) = expected["short"].as_str() {
                    let short = short.trim_start_matches('-').chars().next();
                    if arg.get_short() != short {
                        wrong.push(format!("{place}: not {:?} but {short:?}", arg.get_short()));
                    }
                }
                let defaults = expected["defaults"].as_array().unwrap().iter();
                let default = defaults.filter_map(|text| text.as_str()?.strip_prefix("default: "));
                for default in default.filter(|text| !["", "false"].contains(text)) {
                    // A default that depends on a setting is only in the text.
                    let help = arg.get_help().map(ToString::to_string).unwrap_or_default();
                    let mut words = help.split_whitespace();
                    let same = arg.get_default_values().iter().any(|own| own == default)
                        || words.any(|word| word.trim_end_matches([',', '.']) == default);
                    let known = OTHER_DEFAULT
                        .iter()
                        .any(|d| (d.0, d.1) == (&**path, &**option));
                    if same == known {
                        wrong.push(format!("{place}: the default of TypeScript is {default}"));
                    }
                }
            }
        }
        assert!(checked > 150, "{checked}");
        for (row, (paths, options, reason)) in LEFT_OUT.iter().enumerate() {
            for option in *options {
                if !used.contains(&(row, (*option).to_owned())) {
                    wrong.push(format!("{paths:?} {option}: not in TypeScript ({reason})"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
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
                .map(|c| {
                    let parts = [&c["options"], &c["flags"]];
                    let options = parts.into_iter().filter_map(Value::as_array).flatten();
                    let options: serde_json::Map<_, _> = options
                        .map(|o| {
                            let own = json!({"short": o["short"], "defaults": o["defaults"]});
                            (o["name"].as_str().unwrap().into(), own)
                        })
                        .collect();
                    let command = json!({"aliases": c["aliases"], "options": options});
                    (c["path"].as_str().unwrap().into(), command)
                })
                .collect();
            assert_eq!(copy[cli], Value::Object(names), "{cli}");
        }
    }
}
