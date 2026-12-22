//! How a server starts.
use anyhow::Result;
use std::{fs, path::Path, time::Duration};
use tokio::{process::Command, time::timeout};

const LIMIT: Duration = Duration::from_secs(30);

fn command(folder: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ph-switchboard"));
    let system = ["PATH", "SystemRoot", "TEMP"];
    let system = system.map(|name| Some((name, std::env::var_os(name)?)));
    command
        .current_dir(folder)
        .env_clear()
        .envs(system.into_iter().flatten())
        .args(args)
        .kill_on_drop(true);
    command
}

#[tokio::test]
async fn a_pglite_folder_is_refused_without_a_new_file() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("pg");
    fs::create_dir_all(folder.join("base"))?;
    fs::write(folder.join("PG_VERSION"), "17\n")?;
    for args in [&["--data-dir", "pg", "--check"][..], &["--data-dir", "pg"]] {
        let output = timeout(LIMIT, command(dir.path(), args).output()).await??;
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{error}");
        assert!(error.contains("PGlite folder"), "{error}");
        assert!(error.contains("docs/operations.md"), "{error}");
        assert_eq!(fs::read_dir(&folder)?.count(), 2);
        assert_eq!(fs::read_dir(dir.path())?.count(), 1);
    }
    Ok(())
}
