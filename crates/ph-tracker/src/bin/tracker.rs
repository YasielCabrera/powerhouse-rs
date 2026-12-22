use clap::Parser;
use ph_tracker::desktop::{Options, run};

fn main() -> anyhow::Result<()> {
    run(Options::parse())
}
