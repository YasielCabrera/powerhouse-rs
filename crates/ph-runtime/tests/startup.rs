//! What a start does before the first write.
use anyhow::Result;
use ph_runtime::{Config, Runtime};
use std::{fs, path::Path};

fn pglite(folder: &Path) -> Result<()> {
    fs::create_dir_all(folder.join("base"))?;
    fs::write(folder.join("PG_VERSION"), "17\n")?;
    Ok(())
}
fn names(folder: &Path) -> Result<Vec<String>> {
    let entry = |entry: std::io::Result<fs::DirEntry>| {
        Ok(entry?.file_name().to_string_lossy().into_owned())
    };
    let mut names: Vec<_> = fs::read_dir(folder)?.map(entry).collect::<Result<_>>()?;
    names.sort();
    Ok(names)
}

#[tokio::test]
async fn a_pglite_folder_is_refused_and_stays_as_it_is() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("reactor-storage");
    pglite(&folder)?;
    let config = Config::at(&folder);
    let mut hypercore = Config::at(dir.path().join("data"));
    hypercore.hypercore = Some(folder.clone());
    // Neither an override nor an unusual way to the store opens it.
    let mut allowed = config.clone();
    allowed.allow_typescript_database = true;
    for error in [
        Runtime::open(config.clone()).await.err().unwrap(),
        Runtime::open(allowed).await.err().unwrap(),
        Runtime::open(hypercore).await.err().unwrap(),
        config.database().await.err().unwrap(),
        config.identity().err().unwrap(),
    ] {
        let error = format!("{error:#}");
        assert!(error.contains("PGlite folder"), "{error}");
        assert!(error.contains("docs/operations.md"), "{error}");
    }
    assert_eq!(names(&folder)?, ["PG_VERSION", "base"]);
    assert_eq!(names(dir.path())?, ["reactor-storage"]);
    Ok(())
}

#[tokio::test]
async fn a_folder_with_a_package_database_still_opens() -> Result<()> {
    let dir = tempfile::tempdir()?;
    Runtime::open(Config::at(dir.path())).await?.close().await?;
    pglite(&dir.path().join("package-databases/team"))?;
    Runtime::open(Config::at(dir.path())).await?.close().await?;
    Ok(())
}
