use anyhow::{Context, Result, ensure};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};
#[derive(clap::Args)]
pub struct Options {
    model: String,
    #[arg(long)]
    version: Option<u32>,
    /// Write a Rust source file. Only a previously generated file can be refreshed.
    #[arg(short, long)]
    output: Option<PathBuf>,
    /// Fail on a stale file, without modifying it.
    #[arg(long, requires = "output")]
    check: bool,
}
impl Options {
    pub fn generate(&self, config: ph_runtime::Config) -> Result<()> {
        let catalog = ph_runtime::Builder::new(config).catalog()?;
        let model = match self.version {
            Some(v) => catalog.registry.get(&self.model, v),
            None => catalog.registry.latest(&self.model),
        }
        .context("model or version unavailable")?;
        let source = ph_codegen::generate(model)?;
        let Some(path) = &self.output else {
            std::io::stdout().lock().write_all(source.as_bytes())?;
            return Ok(());
        };
        if self.check {
            ensure!(
                fs::read(path).with_context(|| format!("cannot read {}", path.display()))?
                    == source.as_bytes(),
                "stale bindings for {} v{} in {}",
                model.id(),
                model.version(),
                path.display()
            );
            return Ok(());
        }
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let existing = path.try_exists()?;
        if existing {
            ensure!(
                fs::symlink_metadata(path)?.is_file(),
                "expected regular file"
            );
            let old = fs::read(path)?;
            if old == source.as_bytes() {
                return Ok(());
            }
            ensure!(
                old.starts_with(ph_codegen::HEADER.as_bytes()),
                "refusing to replace hand-written file {}",
                path.display()
            );
        }
        let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
        tmp.write_all(source.as_bytes())?;
        tmp.as_file().sync_all()?;
        if existing {
            tmp.persist(path)?;
        } else {
            tmp.persist_noclobber(path)?;
        }
        Ok(())
    }
}
