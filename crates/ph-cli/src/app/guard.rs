//! Ends an app whose `ph-rs run` is gone, for example after `kill -9`.
//!
//! A program that is killed cannot stop another one, so a second process waits
//! for that. Its input closes together with `ph-rs run`, on every system. It
//! asks the app to end in the same way as `ph-rs stop`, so the app writes its
//! data, needs no code for this, and keeps its own input.
use super::GRACE;
use anyhow::{Context, Result};
use ph_host::runs::{Program, interrupt};
use std::{
    io::{BufRead, Write},
    process::{ChildStdin, Command, Stdio},
    time::{Duration, Instant},
};

pub struct Guard(ChildStdin);
impl Guard {
    pub fn start() -> Result<Self> {
        let program = std::env::current_exe()?;
        let mut command = Command::new(&program);
        command
            .arg("guard-app")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        // Windows does not remove a folder that a program is in.
        if let Some(folder) = program.parent() {
            command.current_dir(folder);
        }
        // Ctrl+C in the terminal, and its end, are not for this process.
        #[cfg(unix)]
        std::os::unix::process::CommandExt::process_group(&mut command, 0);
        #[cfg(windows)]
        {
            const CREATE_NEW_PROCESS_GROUP: u32 = 0x200;
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            let flags = CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW;
            std::os::windows::process::CommandExt::creation_flags(&mut command, flags);
        }
        let mut child = command.spawn().context("start the guard of the app")?;
        Ok(Self(child.stdin.take().context("missing input")?))
    }
    /// Look after this app, and no longer after the one before it.
    pub fn watch(&mut self, app: &tokio::process::Child) -> Result<()> {
        if let Some(pid) = app.id() {
            writeln!(self.0, "{pid}").context("the guard of the app ended")?;
        }
        Ok(())
    }
}

/// The work of the second process.
pub fn run() {
    let mut app = None;
    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        // Find it now, because a later program can get the same PID.
        app = line.parse().ok().and_then(Program::find);
    }
    // `ph-rs run` is gone. Usually the app ended before it.
    let Some(app) = app else { return };
    let started = Instant::now();
    let mut asked = false;
    while app.runs() && started.elapsed() < GRACE {
        asked = asked || interrupt(app.pid());
        std::thread::sleep(Duration::from_millis(100));
    }
    if app.runs() {
        app.kill();
    }
}
