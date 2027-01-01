//! The allocator of macOS keeps most of its free pages. With a setting of the
//! environment it gives them back at once, and it reads this setting only when
//! a process starts.
use std::{env, os::unix::process::CommandExt, process::Command};

/// Apple does not document it. A version of macOS that does not know it
/// ignores it, and the app then needs more memory.
const SETTING: &str = "MallocSpaceEfficient";

/// Only the second start has it. Without it the program would start again and
/// again if macOS ever takes the setting away.
const AGAIN: &str = "PH_STARTED_AGAIN";

/// Start this program again with the setting, as the same process. The second
/// time this only takes the setting away, so that no program that the app
/// starts gets it. A person who gives a value keeps it.
pub(super) fn use_less_memory() {
    if env::var_os(AGAIN).is_some() {
        for name in [AGAIN, SETTING] {
            // SAFETY: the program has no other thread yet.
            unsafe { env::remove_var(name) };
        }
        return;
    }
    if env::var_os(SETTING).is_some() {
        return;
    }
    let Ok(program) = env::current_exe() else {
        return;
    };
    let mut arguments = env::args_os();
    let mut again = Command::new(program);
    if let Some(name) = arguments.next() {
        again.arg0(name);
    }
    // It comes back only with an error. The app works without the setting too.
    let error = again
        .args(arguments)
        .envs([(SETTING, "1"), (AGAIN, "1")])
        .exec();
    eprintln!("The app needs more memory, because it could not start again: {error}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Stdio;

    const INSIDE: &str = "PH_TEST_LESS_MEMORY";
    const NAME: &str = "start::heap::tests::the_program_starts_again_once_with_the_same_arguments";
    const ARGUMENTS: [&str; 4] = ["--exact", NAME, "--nocapture", "--test-threads=1"];

    /// What this test prints as a program of its own.
    fn inside(given: Option<&str>) -> Vec<String> {
        let mut child = Command::new(env::current_exe().unwrap());
        child.args(ARGUMENTS).env(INSIDE, "1");
        child.env_remove(SETTING).stdout(Stdio::piped());
        child.envs(given.map(|value| (SETTING, value)));
        let child = child.spawn().unwrap();
        let prefix = format!("{} ", child.id());
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        let text = String::from_utf8(output.stdout).unwrap();
        let lines = text.lines().filter_map(|line| line.split_once(&prefix));
        lines.map(|(_, line)| line.to_owned()).collect()
    }

    #[test]
    fn the_program_starts_again_once_with_the_same_arguments() {
        if env::var_os(INSIDE).is_some() {
            let show = |when| {
                let names = [SETTING, AGAIN].map(|name| env::var(name).unwrap_or_default());
                println!("{} {when} {names:?}", std::process::id());
            };
            show("before");
            use_less_memory();
            show("after");
            let arguments: Vec<_> = env::args().skip(1).collect();
            assert_eq!(arguments, ARGUMENTS);
            return;
        }
        let again = [
            r#"before ["", ""]"#,
            r#"before ["1", "1"]"#,
            r#"after ["", ""]"#,
        ];
        assert_eq!(inside(None), again);
        let kept = [r#"before ["0", ""]"#, r#"after ["0", ""]"#];
        assert_eq!(inside(Some("0")), kept);
    }
}
