//! The options that select and open a runtime. Each command names the ones it
//! uses. They work before the command and after it.
use crate::Options;
use clap::{
    Arg, ArgMatches, Args, Command, CommandFactory, FromArgMatches, error::ErrorKind,
    parser::ValueSource,
};
use ph_host::Verb;
use std::{collections::BTreeMap, ffi::OsString, path::PathBuf};

#[derive(Args)]
#[command(next_help_heading = "Runtime options, for the commands that use them")]
pub struct Shared {
    /// JSON runtime configuration. Resolve relative paths from this file.
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Use the server's runtime, environment and attachment storage settings.
    #[arg(long, conflicts_with = "config")]
    pub switchboard_config: Option<PathBuf>,
    #[arg(long, env = "PH_DATA_DIR")]
    pub data_dir: Option<PathBuf>,
    #[arg(long)]
    pub memory: bool,
    /// Load an approved code-first package manifest. Repeat for dependencies.
    #[arg(long, value_name = "MANIFEST")]
    pub package: Vec<PathBuf>,
    /// Read the PostgreSQL URL from this environment variable.
    #[arg(long)]
    pub postgres_env: Option<String>,
    /// Persist the Reactor in a private, append-only Hypercore directory.
    #[arg(long)]
    pub hypercore: Option<PathBuf>,
    /// Load the example models. The local commands do so by default.
    #[arg(long, conflicts_with = "no_examples")]
    pub examples: bool,
    #[arg(long)]
    pub no_examples: bool,
    /// Accept, for this start of a server, access settings that open documents
    /// which were protected before. Later starts do not need it.
    #[arg(long)]
    pub confirm_open: bool,
    #[arg(long, default_value = "main")]
    pub branch: String,
    /// Use this running server instead of a store, such as http://localhost:4001.
    #[arg(long = "url", value_name = "URL")]
    pub server_url: Option<String>,
    /// Send the token in this environment variable to the server of --url.
    // The registry has a `token_env` of its own.
    #[arg(long = "token-env", value_name = "VARIABLE")]
    pub server_token_env: Option<String>,
}

type Names = &'static [&'static str];
const SETTINGS: Names = &["config", "switchboard_config"];
const MODELS: Names = &["package", "examples", "no_examples"];
const STORAGE: Names = &["data_dir", "postgres_env", "hypercore"];
const CONNECTION: Names = &["server_url", "server_token_env"];

/// The app key and the credentials, without documents.
pub const IDENTITY: &[Names] = &[SETTINGS, &["data_dir"]];
/// Only the folder of the data.
pub const FOLDER: &[Names] = &[&["data_dir"]];
/// The account that administers a running server.
pub const ADMIN: &[Names] = &[SETTINGS, &["data_dir"], CONNECTION];
/// A database that is not in the data folder.
pub const OTHER_STORAGE: &[Names] = &[&["postgres_env", "hypercore"]];
/// The same, or a running server.
pub const ONLINE_ROTATION: &[Names] = &[&["postgres_env", "hypercore"], CONNECTION];
/// The database without its models, or a running server that has it.
pub const ONLINE_STORE: &[Names] = &[SETTINGS, STORAGE, CONNECTION];
/// The installed models, without documents.
pub const CATALOG: &[Names] = &[SETTINGS, MODELS];
/// A replay in memory that never opens the selected database.
pub const REPLAY: &[Names] = &[SETTINGS, MODELS, &["data_dir", "memory"]];
/// The command chooses the folder of the database.
pub const REPLACE: &[Names] = &[SETTINGS, MODELS];
/// A database that outlives the command.
pub const PERSISTENT: &[Names] = &[SETTINGS, MODELS, STORAGE];
pub const RUNTIME: &[Names] = &[SETTINGS, MODELS, STORAGE, &["memory"]];
/// The whole store, or a running server that has it.
pub const MAINTENANCE: &[Names] = &[SETTINGS, MODELS, STORAGE, &["memory"], CONNECTION];
pub const DOCUMENTS: &[Names] = &[SETTINGS, MODELS, STORAGE, &["memory", "branch"]];
/// The whole store, or the one of a running server.
pub const SAVED: &[Names] = &[SETTINGS, MODELS, STORAGE, &["memory"], CONNECTION];
/// The same for a database that outlives the command.
pub const RESTORED: &[Names] = &[SETTINGS, MODELS, STORAGE, CONNECTION];
/// The store, or a running server that has it.
pub const ONLINE: &[Names] = &[SETTINGS, MODELS, STORAGE, &["memory", "branch"], CONNECTION];
pub const REMOTE: &[Names] = &[CONNECTION];
pub const SERVER: &[Names] = &[SETTINGS, MODELS, STORAGE, &["memory", "confirm_open"]];
/// A host file takes the place of the settings file.
pub const HOST: &[Names] = &[MODELS, STORAGE, &["memory", "confirm_open"]];
pub const PACKAGES: &[Names] = &[&["package"]];
pub const INSTALLER: &[Names] = &[&["package", "no_examples"]];

/// The arguments for a command that uses these options. Clap copies the value
/// of a global argument between the positions, and to the nested commands.
pub fn uses(groups: &[Names]) -> Vec<Arg> {
    let all = Shared::augment_args(Command::new("shared"));
    let find = |name: &&str| {
        let arg = all.get_arguments().find(|arg| arg.get_id() == name);
        arg.expect("a shared option").clone().global(true)
    };
    groups.iter().copied().flatten().map(find).collect()
}

/// The options that some commands of the group use, after those of all.
pub fn identity() -> Vec<Arg> {
    [uses(IDENTITY), within(OTHER_STORAGE), within(REMOTE)].concat()
}

/// The arguments between a group and its command. Only some commands of the
/// group use them, so the group does not pass them on or show them.
pub fn within(groups: &[Names]) -> Vec<Arg> {
    let args = uses(groups).into_iter();
    args.map(|arg| arg.global(false).hide(true)).collect()
}

impl Options {
    /// Refuses an option before a command that does not use it. Clap does the
    /// same for an option after the command.
    pub fn read(
        line: impl IntoIterator<Item = impl Into<OsString> + Clone>,
    ) -> Result<Self, clap::Error> {
        let line: Vec<OsString> = line.into_iter().map(Into::into).collect();
        if let Some(app) = crate::app::read(&line)? {
            return Ok(app);
        }
        let mut root = crate::names::with_missing(Self::command());
        let matches = root
            .try_get_matches_from_mut(&line)
            .map_err(|error| crate::names::explain(error, &line))?;
        let shared = Shared::augment_args(Command::new("shared"));
        let mut unused = Vec::<Arg>::new();
        let mut given = BTreeMap::<String, Arg>::new();
        let mut path = Vec::new();
        let (mut command, mut found): (_, &ArgMatches) = (&mut root, &matches);
        loop {
            for arg in command.get_arguments() {
                let id = arg.get_id();
                if shared.get_arguments().all(|a| a.get_id() != id) {
                    continue;
                }
                let typed = found.value_source(id.as_str()) == Some(ValueSource::CommandLine);
                if typed {
                    given.insert(id.to_string(), arg.clone());
                }
                // A command that uses an option passes it on. The others only read it.
                if arg.is_global_set() {
                    unused.retain(|a| a.get_id() != id);
                } else if typed {
                    unused.push(arg.clone());
                }
            }
            let Some((name, next)) = found.subcommand() else {
                break;
            };
            command = command.find_subcommand_mut(name).expect("a parsed command");
            path.push(name);
            found = next;
        }
        if let Some(message) = crate::names::missing(&path) {
            return Err(command.error(ErrorKind::InvalidSubcommand, message));
        }
        // `package run` has no verb.
        if command.get_arguments().any(|arg| arg.get_id() == "verb") {
            let packages = found.get_one::<Verb>("verb") == Some(&Verb::Build);
            let mut misplaced = None;
            for arg in command.get_arguments() {
                let id = arg.get_id().as_str();
                let typed = found.value_source(id) == Some(ValueSource::CommandLine);
                if typed && !packages && arg.get_help_heading() == Some(crate::host::PACKAGING) {
                    misplaced = misplaced.or(arg.get_long().map(str::to_owned));
                }
                let installs = INSTALLER.iter().any(|names| names.contains(&id));
                if packages && given.contains_key(id) && !installs {
                    unused.push(arg.clone());
                }
            }
            if let Some(option) = misplaced {
                let message = format!(
                    "'--{option}' needs the verb build, as in `ph-rs run HOST build --{option}`"
                );
                return Err(command.error(ErrorKind::ArgumentConflict, message));
            }
        }
        if let Some(option) = unused.first().and_then(Arg::get_long) {
            let name = command.get_bin_name().unwrap_or_default();
            let message = format!("'{name}' does not use the option '--{option}'");
            let error = command.error(ErrorKind::UnknownArgument, message);
            return Err(crate::names::explain(error, &line));
        }
        // PH_DATA_DIR in the environment is no choice for this command.
        let url = given.contains_key("server_url");
        // There these options select the account, and the address has a default.
        let admin = path == ["keyframes"];
        let local =
            |id: &&String| !["server_url", "server_token_env", "branch"].contains(&id.as_str());
        if let Some(option) = given.keys().find(local).filter(|_| url && !admin) {
            let option = given[option].get_long().unwrap_or_default();
            let message = format!(
                "the option '--{option}' selects a local store, so it cannot be used with '--url'"
            );
            return Err(command.error(ErrorKind::ArgumentConflict, message));
        }
        if given.contains_key("server_token_env") && !url && !admin {
            let message = "the option '--token-env' needs '--url'";
            return Err(command.error(ErrorKind::MissingRequiredArgument, message));
        }
        Self::from_arg_matches(&matches).map_err(|e| e.format(&mut root))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [&[&str]; 12] = [
        &["--config", "x"],
        &["--switchboard-config", "x"],
        &["--data-dir", "x"],
        &["--memory"],
        &["--package", "x"],
        &["--postgres-env", "X"],
        &["--hypercore", "x"],
        &["--examples"],
        &["--no-examples"],
        &["--confirm-open"],
        &["--branch", "x"],
        &["--url=http://x"],
    ];

    #[test]
    fn a_command_accepts_only_the_options_it_uses_before_and_after_it() {
        // Each letter stands for the option at that position in ALL.
        for (used, line) in [
            ("------------", "init app"),
            ("------------", "use v1"),
            ("------------", "use-local sdk"),
            ("------------", "generate index"),
            ("------------", "licenses a.json app out"),
            ("------------", "ps"),
            ("------------", "stop host"),
            ("------------", "worker entry -o out"),
            ("------------", "registry search"),
            ("------------", "package verify x.json"),
            ("----p-------", "host inspect x.json"),
            ("------------", "host protocol x.json"),
            ("------------", "connect pack site -o x.zip"),
            ("-----------u", "mcp"),
            ("----p-------", "host import x.json -o out"),
            ("----p-------", "connect build app -o x.zip"),
            ("----p---n---", "bundle"),
            ("----p---n---", "run host.json build"),
            ("--dmpgheno--", "run host.json"),
            ("--dmpgheno--", "run host.json serve"),
            ("--dmpgheno--", "dev host"),
            ("csdmpgheno--", "switchboard"),
            ("csd---------", "identity status"),
            ("csd--gh----u", "identity rotate"),
            ("csd--------u", "identity grant x.json"),
            ("csd--------u", "identity accepted"),
            ("csd--------u", "identity revoke 0x1 did:key:x"),
            ("csd--gh----u", "workflow secrets rotate"),
            ("cs--p--en---", "models"),
            ("cs--p--en---", "cloud move --from http://x --to y"),
            ("cs--p--en---", "model inspect lab/sprint"),
            ("cs--p--en---", "bindings lab/sprint"),
            ("cs--p--en---", "cases x.json"),
            ("csdmp--en---", "hypercore check x"),
            ("csd-pghen---", "hypercore import x"),
            ("csd-pghen--u", "restore x"),
            ("csd-pghen---", "import-server --from x"),
            ("csdmpghen--u", "doctor"),
            ("csdmpghen---", "document import x"),
            ("csdmpghen--u", "backup x"),
            ("csdmpghen---", "channels"),
            ("csdmpghen--u", "rebuild"),
            ("csdmpghen--u", "compact"),
            ("csdmpghen--u", "processors list"),
            ("-----------u", "maintenance status"),
            ("csd---------", "access-token"),
            ("csd---------", "identity token"),
            ("csd---------", "login"),
            ("csd---------", "logout"),
            ("csd--------u", "keyframes preview"),
            ("------------", "build"),
            ("------------", "model check"),
            ("------------", "list"),
            ("------------", "inspect notes"),
            ("csdmpghen-bu", "document create lab/sprint x"),
            ("csdmpghen-bu", "document list"),
            ("csdmpghen-bu", "document get x"),
            ("csdmpghen-bu", "document apply x SET_NAME"),
            ("csdmpghen-bu", "document undo x"),
            ("csdmpghen-bu", "document redo x"),
            ("csdmpghen-bu", "document history x"),
            ("csdmpghen-bu", "document upgrade x 2"),
            ("csdmpghen-bu", "document rename x y"),
            ("csdmpghen-b-", "document duplicate x y"),
            ("csdmpghen-bu", "document delete x"),
            ("csdmpghen-bu", "drive create x"),
            ("csdmpghen-b-", "document access x show"),
            ("csdmpghen-b-", "document export x y"),
            ("csdmpghen-b-", "sync http://x"),
        ] {
            let line: Vec<_> = line.split(' ').collect();
            Options::read([&["ph-rs"], &line[..]].concat()).unwrap_or_else(|e| panic!("{e}"));
            for (option, used) in ALL.into_iter().zip(used.chars()) {
                let before = [&["ph-rs"], option, &line].concat();
                // Before the command of a group. Else this is the same as before or after.
                let group = usize::from(
                    [
                        "connect",
                        "document",
                        "host",
                        "hypercore",
                        "identity",
                        "model",
                    ]
                    .contains(&line[0]),
                );
                let within = [&["ph-rs"], &line[..group], option, &line[group..]].concat();
                let after = [&["ph-rs"], &line[..], option].concat();
                for args in [before, within, after].into_iter().skip(1 - group) {
                    let result = Options::read(&args);
                    assert_eq!(result.is_ok(), used != '-', "{args:?}");
                    if let Err(error) = result {
                        let name = option[0].split('=').next().unwrap();
                        assert!(error.to_string().contains(name), "{error}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_server_replaces_the_options_of_a_local_store() {
        let read = |line: &str| Options::read(line.split(' ')).map(|options| options.shared);
        for line in [
            "ph-rs --url http://x --token-env X document list",
            "ph-rs --token-env X document list --url http://x",
            "ph-rs drive --url http://x list x --token-env X --branch draft",
        ] {
            let shared = read(line).unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(shared.server_url.as_deref(), Some("http://x"), "{line}");
            assert_eq!(shared.server_token_env.as_deref(), Some("X"), "{line}");
        }
        for option in ["--data-dir x", "--memory", "--postgres-env X", "--config x"] {
            for line in [
                format!("ph-rs {option} document list --url http://x"),
                format!("ph-rs document list --url http://x {option}"),
            ] {
                let error = read(&line).err().expect(&line).to_string();
                let option = option.split(' ').next().unwrap();
                assert!(error.contains(option) && error.contains("--url"), "{error}");
            }
        }
        for line in [
            "ph-rs registry --token-env X whoami",
            "ph-rs registry whoami --token-env X",
        ] {
            read(line).unwrap_or_else(|e| panic!("{e}"));
        }
        let error = read("ph-rs document list --token-env X")
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("--url"), "{error}");
    }

    #[test]
    fn the_value_of_an_option_does_not_depend_on_its_position() {
        for args in [
            ["ph-rs", "--branch", "draft", "drive", "list", "x"],
            ["ph-rs", "drive", "--branch", "draft", "list", "x"],
            ["ph-rs", "drive", "list", "x", "--branch", "draft"],
        ] {
            assert_eq!(Options::read(args).unwrap().shared.branch, "draft");
        }
        // Only some commands of this group use the option.
        let line = [
            "ph-rs",
            "connect",
            "--package",
            "x",
            "build",
            "app",
            "-o",
            "y",
        ];
        assert_eq!(
            Options::read(line).unwrap().shared.package,
            [PathBuf::from("x")]
        );
    }
}
