//! Generate a candidate manifest from a trusted local build. Run in the
//! deployment directory, review the JSON, and approve it out of band.
use ph_packages::Capture;
use std::{env, error::Error, path::Path};
const USAGE: &str = "expected NAME (node|wasm|quickjs) ENTRY [EXPORT_OR_DEFINITION|-] [--args JSON_ARRAY] [EXTRA_FILES...]";

fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let mut entry = Capture {
        name: args.next().ok_or(USAGE)?,
        runtime: args.next().ok_or(USAGE)?,
        path: args.next().ok_or(USAGE)?,
        selector: args.next().filter(|s| s != "-"),
        ..Default::default()
    };
    while let Some(arg) = args.next() {
        if arg == "--args" {
            entry.args = serde_json::from_str(&args.next().ok_or(USAGE)?)?;
        } else {
            entry.extra.push(arg);
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&entry.build(Path::new("."))?)?
    );
    Ok(())
}
