//! `cargo install --git` builds in a checkout that Cargo made. Record where it
//! came from, so that `ph-rs init` can take the SDK from the same revision.
use std::{env, fs, path::Path};

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    let folder = env::var("CARGO_MANIFEST_DIR").unwrap();
    let checkout = Path::new(&folder).ancestors().nth(2);
    if let Some((repository, revision)) = checkout.and_then(source) {
        println!("cargo::rustc-env=PH_SDK_REPOSITORY={repository}");
        println!("cargo::rustc-env=PH_SDK_REVISION={revision}");
    }
}

/// The repository and the commit of a checkout in `$CARGO_HOME/git`. There
/// may be no `git` program, because Cargo has its own. `None` for every other
/// folder, such as a clone of a developer.
pub fn source(checkout: &Path) -> Option<(String, String)> {
    // git/checkouts/NAME/COMMIT and git/db/NAME
    let name = checkout.parent()?.file_name()?;
    let database = checkout.ancestors().nth(3)?.join("db").join(name);
    if !checkout.join(".cargo-ok").is_file() {
        return None;
    }
    let git = checkout.join(".git");
    let head = fs::read_to_string(git.join("HEAD")).ok()?;
    let commit = match head.trim().strip_prefix("ref: ") {
        Some(name) => fs::read_to_string(git.join(name)).ok()?,
        None => head,
    };
    let commit = commit.trim();
    if commit.len() != 40 || !commit.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    // COMMIT<tab>...<tab>'NAME' of URL, or only the URL for the default branch
    let fetched = fs::read_to_string(database.join("FETCH_HEAD")).ok()?;
    let from = fetched.lines().next()?.splitn(3, '\t').nth(2)?;
    let url = from.split_once("' of ").map_or(from, |(_, url)| url);
    Some((public(url)?, commit.into()))
}

/// The address without a user or a token, which must not get into a program.
/// SSH needs its user name.
fn public(url: &str) -> Option<String> {
    let Some((scheme, rest)) = url.split_once("://") else {
        return Some(url.into());
    };
    let (host, path) = rest.split_once('/')?;
    let host = match (scheme, host.rsplit_once('@')) {
        (_, None) => host.to_owned(),
        ("ssh", Some((user, host))) => format!("{}@{host}", user.split(':').next()?),
        (_, Some((_, host))) => host.to_owned(),
    };
    Some(format!("{scheme}://{host}/{path}"))
}
