//! The options that select and open a runtime. Each command names the ones it
//! uses. They work before the command and after it.
use crate::Options;
use clap::{
    Arg, ArgMatches, Args, Command, CommandFactory, FromArgMatches, error::ErrorKind,
    parser::ValueSource,
};
use std::{ffi::OsString, path::PathBuf};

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
}

type Names = &'static [&'static str];
const SETTINGS: Names = &["config", "switchboard_config"];
const MODELS: Names = &["package", "examples", "no_examples"];
const STORAGE: Names = &["data_dir", "postgres_env", "hypercore"];

/// The app key and the credentials, without documents.
pub const IDENTITY: &[Names] = &[SETTINGS, &["data_dir"]];
/// A database that is not in the data folder.
pub const OTHER_STORAGE: &[Names] = &[&["postgres_env", "hypercore"]];
/// The database, without its models.
pub const STORE: &[Names] = &[SETTINGS, STORAGE];
/// The installed models, without documents.
pub const CATALOG: &[Names] = &[SETTINGS, MODELS];
/// A replay in memory that never opens the selected database.
pub const REPLAY: &[Names] = &[SETTINGS, MODELS, &["data_dir", "memory"]];
/// The command chooses the folder of the database.
pub const REPLACE: &[Names] = &[SETTINGS, MODELS];
/// A database that outlives the command.
pub const PERSISTENT: &[Names] = &[SETTINGS, MODELS, STORAGE];
pub const RUNTIME: &[Names] = &[SETTINGS, MODELS, STORAGE, &["memory"]];
pub const DOCUMENTS: &[Names] = &[SETTINGS, MODELS, STORAGE, &["memory", "branch"]];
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
    [uses(IDENTITY), within(OTHER_STORAGE)].concat()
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
        let mut root = Self::command();
        let matches = root.try_get_matches_from_mut(line)?;
        let shared = Shared::augment_args(Command::new("shared"));
        let mut unused = Vec::<Arg>::new();
        let (mut command, mut found): (_, &ArgMatches) = (&mut root, &matches);
        loop {
            for arg in command.get_arguments() {
                let id = arg.get_id();
                if shared.get_arguments().all(|a| a.get_id() != id) {
                    continue;
                }
                // A command that uses an option passes it on. The others only read it.
                if arg.is_global_set() {
                    unused.retain(|a| a.get_id() != id);
                } else if found.value_source(id.as_str()) == Some(ValueSource::CommandLine) {
                    unused.push(arg.clone());
                }
            }
            let Some((name, next)) = found.subcommand() else {
                break;
            };
            command = command.find_subcommand_mut(name).expect("a parsed command");
            found = next;
        }
        if let Some(option) = unused.first().and_then(Arg::get_long) {
            let name = command.get_bin_name().unwrap_or_default();
            let message = format!("'{name}' does not use the option '--{option}'");
            return Err(command.error(ErrorKind::UnknownArgument, message));
        }
        Self::from_arg_matches(&matches).map_err(|e| e.format(&mut root))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [&[&str]; 11] = [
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
    ];

    #[test]
    fn a_command_accepts_only_the_options_it_uses_before_and_after_it() {
        // Each letter stands for the option at that position in ALL.
        for (used, line) in [
            ("-----------", "new app"),
            ("-----------", "generate index"),
            ("-----------", "licenses a.json app out"),
            ("-----------", "ps"),
            ("-----------", "stop host"),
            ("-----------", "worker entry -o out"),
            ("-----------", "registry search"),
            ("-----------", "package verify x.json"),
            ("-----------", "host inspect x.json"),
            ("-----------", "host protocol x.json"),
            ("-----------", "connect pack site -o x.zip"),
            ("----p------", "host import x.json -o out"),
            ("----p------", "connect build app -o x.zip"),
            ("----p---n--", "bundle"),
            ("----p---n--", "build host"),
            ("--dmpgheno-", "run host"),
            ("--dmpgheno-", "dev host"),
            ("csdmpgheno-", "serve"),
            ("csd--------", "identity status"),
            ("csd--gh----", "identity rotate"),
            ("csd--gh----", "workflow secrets rotate"),
            ("cs--p--en--", "models"),
            ("cs--p--en--", "inspect lab/sprint"),
            ("cs--p--en--", "bindings lab/sprint"),
            ("cs--p--en--", "cases x.json"),
            ("csdmp--en--", "hypercore check x"),
            ("csd-pghen--", "hypercore import x"),
            ("csd-pghen--", "restore x"),
            ("csd-pghen--", "import-server --from x"),
            ("csdmpghen--", "doctor"),
            ("csdmpghen--", "import x"),
            ("csdmpghen--", "backup x"),
            ("csdmpghen--", "channels"),
            ("csdmpghen--", "rebuild"),
            ("csdmpghen--", "compact"),
            ("csdmpghen--", "processors list"),
            ("csdmpghen--", "token"),
            ("csdmpghen-b", "create lab/sprint x"),
            ("csdmpghen-b", "list"),
            ("csdmpghen-b", "get x"),
            ("csdmpghen-b", "apply x SET_NAME"),
            ("csdmpghen-b", "undo x"),
            ("csdmpghen-b", "redo x"),
            ("csdmpghen-b", "history x"),
            ("csdmpghen-b", "upgrade x 2"),
            ("csdmpghen-b", "rename x y"),
            ("csdmpghen-b", "duplicate x y"),
            ("csdmpghen-b", "delete x"),
            ("csdmpghen-b", "drive create x"),
            ("csdmpghen-b", "access x show"),
            ("csdmpghen-b", "export x y"),
            ("csdmpghen-b", "sync http://x"),
        ] {
            let line: Vec<_> = line.split(' ').collect();
            Options::read([&["ph-rs"], &line[..]].concat()).unwrap_or_else(|e| panic!("{e}"));
            for (option, used) in ALL.into_iter().zip(used.chars()) {
                let before = [&["ph-rs"], option, &line].concat();
                // Before the command of a group. Else this is the same as before or after.
                let group =
                    usize::from(["connect", "host", "hypercore", "identity"].contains(&line[0]));
                let within = [&["ph-rs"], &line[..group], option, &line[group..]].concat();
                let after = [&["ph-rs"], &line[..], option].concat();
                for args in [before, within, after].into_iter().skip(1 - group) {
                    let result = Options::read(&args);
                    assert_eq!(result.is_ok(), used != '-', "{args:?}");
                    if let Err(error) = result {
                        assert!(error.to_string().contains(option[0]), "{error}");
                    }
                }
            }
        }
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
