//! Names the rules that this program checks and builds a schema with.
use std::{
    env, fs,
    hash::{DefaultHasher, Hash, Hasher},
    io,
    path::{Path, PathBuf},
};

/// All files below this folder, in a fixed order.
fn files(folder: &Path, found: &mut Vec<PathBuf>) -> io::Result<()> {
    for entry in fs::read_dir(folder)? {
        let path = entry?.path();
        if path.is_dir() {
            files(&path, found)?;
        } else {
            found.push(path);
        }
    }
    found.sort();
    Ok(())
}

fn main() -> io::Result<()> {
    let folder = PathBuf::from(env::var("CARGO_MANIFEST_DIR").map_err(io::Error::other)?);
    let mut rules = vec![];
    files(&folder.join("src"), &mut rules)?;
    println!("cargo::rerun-if-changed=src");
    // The versions of the GraphQL libraries. A project that uses this crate
    // from elsewhere has no such file here.
    let versions = folder.join("../../Cargo.lock");
    if versions.exists() {
        println!("cargo::rerun-if-changed={}", versions.display());
        rules.push(versions);
    }
    let mut hash = DefaultHasher::new();
    env!("CARGO_PKG_VERSION").hash(&mut hash);
    for file in rules {
        fs::read(file)?.hash(&mut hash);
    }
    println!("cargo::rustc-env=PH_SCHEMA_RULES={:016x}", hash.finish());
    Ok(())
}
