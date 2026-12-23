//! Read an existing Powerhouse registry using its public catalogue and npm
//! endpoints. Installing source is separate from approving an executable.
use anyhow::{Context, Result, ensure};
use clap::{Args, Subcommand};
use ph_registry::{Client, DEFAULT_URL, Kind, Query, Release, Request};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

#[derive(Args)]
pub struct Options {
    /// Registry base URL, overriding powerhouse.config.json.
    #[arg(long, env = "PH_REGISTRY_URL", global = true)]
    registry: Option<String>,
    /// Name of an environment variable with a bearer token for --registry only.
    #[arg(long, global = true)]
    token_env: Option<String>,
    /// Additional public URL prefix approved for tarballs. Never receives the registry token.
    #[arg(long, global = true)]
    asset_base: Vec<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct Page {
    /// Optional text filter.
    text: Option<String>,
    #[arg(long, default_value_t = 30)]
    limit: u32,
    #[arg(long, default_value_t = 0)]
    offset: u64,
}
impl Page {
    fn query(&self) -> Query {
        Query {
            search: self.text.clone(),
            limit: Some(self.limit),
            offset: self.offset,
            ..Default::default()
        }
    }
}
#[derive(Subcommand)]
enum Command {
    /// List Powerhouse packages. Repeat a filter to include more than one value.
    Search {
        #[command(flatten)]
        page: Page,
        #[arg(long)]
        name: Vec<String>,
        #[arg(long)]
        category: Vec<String>,
        #[arg(long)]
        publisher: Vec<String>,
        #[arg(long)]
        module_type: Vec<String>,
        #[arg(long)]
        document_type: Option<String>,
        #[arg(long)]
        full: bool,
        #[arg(long)]
        facets: bool,
    },
    /// Find package names that declare a document type.
    Lookup {
        document_type: String,
    },
    /// Inspect a package's catalogue metadata, including releases.
    Info {
        name: String,
    },
    /// Query available workflow pieces.
    Pieces {
        #[command(flatten)]
        page: Page,
        #[arg(long)]
        suggestions: bool,
    },
    Piece {
        name: String,
        #[arg(long)]
        version: Option<String>,
    },
    PieceVersions {
        name: String,
    },
    /// Check credentials against the selected registry.
    Whoami,
    /// Resolve a package tag or exact version into a new integrity lock. No installation.
    Lock {
        spec: String,
        #[arg(short, long)]
        output: PathBuf,
        /// Select a workflow piece bundle instead of an npm package.
        #[arg(long)]
        piece: bool,
    },
    /// Check the selected release stream without changing the lock.
    Outdated {
        lock: PathBuf,
    },
    /// Verify and unpack an exact release without executing its package code.
    Fetch {
        lock: PathBuf,
        directory: PathBuf,
        /// Use a local npm tarball. Do not contact a registry.
        #[arg(long)]
        offline: Option<PathBuf>,
    },
}

fn selected(project: &Path) -> Result<String> {
    let path = &project.join("powerhouse.config.json");
    if !path.is_file() {
        return Ok(DEFAULT_URL.into());
    }
    let config: Value = serde_json::from_slice(&fs::read(path)?)?;
    Ok(config["packageRegistryUrl"]
        .as_str()
        .unwrap_or(DEFAULT_URL)
        .to_owned())
}
pub fn read_lock(path: &Path) -> Result<Release> {
    ensure!(
        fs::metadata(path)?.len() <= 1024 * 1024,
        "release lock too large"
    );
    let lock: Release = serde_json::from_slice(&fs::read(path)?)?;
    lock.validate()?;
    Ok(lock)
}

/// The registry that the caller names, or the one of the project.
pub fn address(project: &Path, named: Option<&str>) -> Result<String> {
    named.map_or_else(|| selected(project), |url| Ok(url.to_owned()))
}
pub fn client(address: &str, assets: &[String]) -> Result<Client> {
    let mut client = Client::new(address)?;
    for address in assets {
        client = client.allow_assets(address)?;
    }
    Ok(client)
}

impl Options {
    fn client(&self) -> Result<Client> {
        let address = address(Path::new("."), self.registry.as_deref())?;
        let mut client = client(&address, &self.asset_base)?;
        if let Some(key) = &self.token_env {
            ensure!(
                self.registry.is_some(),
                "select --registry or PH_REGISTRY_URL explicitly for authenticated requests"
            );
            let token =
                zeroize::Zeroizing::new(std::env::var(key).context("missing registry token")?);
            client = client.bearer(&token)?;
        }
        Ok(client)
    }
    pub async fn run(&self) -> Result<Value> {
        if let Command::Fetch {
            lock,
            directory,
            offline: Some(archive),
        } = &self.command
        {
            let release = read_lock(lock)?;
            ensure!(
                fs::metadata(archive)?.len() <= 128 * 1024 * 1024,
                "release archive too large"
            );
            return Ok(json!(release.unpack(&fs::read(archive)?, directory)?));
        }
        let client = self.client()?;
        Ok(match &self.command {
            Command::Search {
                page,
                name,
                category,
                publisher,
                module_type,
                document_type,
                full,
                facets,
            } => {
                json!(
                    client
                        .packages(&Query {
                            names: name.clone(),
                            categories: category.clone(),
                            publishers: publisher.clone(),
                            modules: module_type.clone(),
                            document_type: document_type.clone(),
                            detail: *full,
                            facets: *facets,
                            ..page.query()
                        })
                        .await?
                )
            }
            Command::Lookup { document_type } => {
                json!(client.by_document_type(document_type).await?)
            }
            Command::Info { name } => client.package(name).await?,
            Command::Whoami => client.whoami().await?,
            Command::Pieces { page, suggestions } => json!(
                client
                    .pieces(&Query {
                        suggestions: *suggestions,
                        ..page.query()
                    })
                    .await?
            ),
            Command::Piece { name, version } => client.piece(name, version.as_deref()).await?,
            Command::PieceVersions { name } => json!(client.piece_versions(name).await?),
            Command::Lock {
                spec,
                output,
                piece,
            } => {
                ensure!(!output.try_exists()?, "output file already exists");
                let lock = client
                    .resolve(spec, if *piece { Kind::Piece } else { Kind::Package })
                    .await?;
                let parent = output
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new("."));
                fs::create_dir_all(parent)?;
                let mut temp = tempfile::NamedTempFile::new_in(parent)?;
                serde_json::to_writer_pretty(temp.as_file_mut(), &lock)?;
                writeln!(temp.as_file_mut())?;
                temp.as_file().sync_all()?;
                temp.persist_noclobber(output)?;
                json!(lock)
            }
            Command::Fetch {
                lock, directory, ..
            } => json!(client.fetch(&read_lock(lock)?, directory).await?),
            Command::Outdated { lock } => {
                let release = read_lock(lock)?;
                let request = release.spec.parse::<Request>()?;
                let info = match release.kind {
                    Kind::Package => client.package(&release.name).await?,
                    Kind::Piece => {
                        json!({"latestVersion":client.piece(&release.name,None).await?["version"]})
                    }
                };
                json!({"name":release.name,"current":release.version,
                    "update":request.update(&release.version,&info)})
            }
        })
    }
}
