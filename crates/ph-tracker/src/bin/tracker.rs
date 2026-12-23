// Windows opens a console next to a program without this.
#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]
use clap::Parser;
use ph_desktop::start;
use ph_tracker::desktop::{Options, run};

fn main() -> std::process::ExitCode {
    start::console();
    let options = Options::parse();
    let report = options.report();
    start::run("Project tracker", report, || run(options))
}
