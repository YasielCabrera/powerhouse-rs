use anyhow::{Context, Result, ensure};
use clap::Subcommand;
use ph_model_js::NodeOptions;
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Subcommand)]
pub enum Package {
    /// Download a package from a registry and approve it for a server.
    ///
    /// The command prepares an exact version with its dependencies and adds it
    /// to the approved packages of the project in the current folder, or of a
    /// settings file. No lifecycle script of a package runs. The package code
    /// itself runs on this computer, so add only packages that you trust.
    Add(Box<super::approve::Add>),
    /// Archive a portable package and print the independent release digest.
    Pack { manifest: PathBuf, output: PathBuf },
    /// Verify an archive and install it in a new directory without running package code.
    Unpack {
        archive: PathBuf,
        directory: PathBuf,
        #[arg(long)]
        sha256: String,
    },
    /// Create an npm and native package from an import-free Rust model guest.
    ExportNpm {
        /// Wasm library built with ph_model::export_model! or export_models!.
        guest: PathBuf,
        /// New directory to create. No registry writes.
        output: PathBuf,
        #[arg(long)]
        name: String,
        #[arg(long = "version", default_value = "0.1.0")]
        version: String,
        /// Check a portable behavior suite before including it in the package.
        #[arg(long = "case", value_name = "SUITE")]
        cases: Vec<PathBuf>,
        /// What a registry shows about the package. The default is the
        /// description of the first model.
        #[arg(long)]
        description: Option<String>,
        /// The name of the publisher. The default is the author of the first model.
        #[arg(long)]
        publisher: Option<String>,
        /// The website of the publisher.
        #[arg(long, value_name = "URL")]
        publisher_url: Option<String>,
        /// The Git repository with the source. npm needs it for --provenance.
        #[arg(long, value_name = "URL")]
        repository: Option<String>,
    },
    /// Build one approved manifest from a trusted local project or installed npm package.
    Import(Box<super::assemble::Options>),
    /// Invoke a named function from a pinned package.
    Call {
        manifest: PathBuf,
        export: String,
        #[arg(default_value="[]",value_parser=crate::json_arg)]
        arguments: Value,
    },
    /// Verify approved names, paths, versions and digests without executing code.
    Verify { manifest: PathBuf },
    /// Inspect a trusted installed package, local module or TypeScript source.
    Exports { module: String },
    /// Invoke an exported function with JSON arguments in a Node host.
    Invoke {
        module: String,
        export: String,
        #[arg(default_value = "[]",value_parser=crate::json_arg)]
        arguments: Value,
    },
    /// Run a trusted npm bin or program with inherited environment and terminal.
    Run {
        module: String,
        #[arg(long)]
        bin: Option<String>,
        #[arg(last = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Capture a reviewed model package. Paths must be relative to the manifest root.
    Lock {
        name: String,
        #[arg(value_parser=["node","wasm","quickjs"])]
        host: String,
        entry: String,
        #[arg(long)]
        select: Option<String>,
        #[arg(long)]
        include: Vec<String>,
        #[arg(long, default_value = "[]",value_parser=crate::json_arg)]
        args: Value,
        #[arg(long, default_value = ".")]
        root: PathBuf,
        #[arg(long)]
        output: Option<String>,
    },
    /// Load and print the definitions supplied by a trusted JavaScript entry.
    Models {
        module: String,
        #[arg(long, default_value = "")]
        export: String,
    },
}
impl Package {
    pub async fn run(&self) -> Result<Value> {
        let options = NodeOptions::default();
        Ok(match self {
            Self::ExportNpm {
                guest,
                output,
                name,
                version,
                cases,
                description,
                publisher,
                publisher_url,
                repository,
            } => {
                let bytes = std::fs::read(guest)?;
                let suites = cases
                    .iter()
                    .map(std::fs::read)
                    .collect::<std::io::Result<Vec<_>>>()?;
                let dist = ph_packages::npm::Distribution::build(
                    name,
                    version,
                    &bytes,
                    &suites,
                    &ph_packages::npm::Details {
                        description: description.clone(),
                        publisher: publisher.clone(),
                        publisher_url: publisher_url.clone(),
                        repository: repository.clone(),
                    },
                )?;
                let pack = dist.write(output)?;
                json!({"name":name,"version":version,"directory":output,"manifest":output.join("powerhouse.json"),"digest":pack.digest()?,"models":pack.models().collect::<Vec<_>>(),"cases":cases.len()})
            }
            Self::Add(add) => add.run().await?,
            Self::Import(config) => config.build().await?,
            Self::Pack { manifest, output } => json!(ph_packages::archive::pack(manifest, output)?),
            Self::Unpack {
                archive,
                directory,
                sha256,
            } => json!(ph_packages::archive::unpack(archive, directory, sha256)?),
            Self::Call {
                manifest,
                export,
                arguments,
            } => {
                let package = std::sync::Arc::new(ph_packages::verify(manifest)?);
                let mut matches = package
                    .extensions
                    .iter()
                    .enumerate()
                    .filter(|(_, v)| v.kind == "function" && v.export == *export);
                let (index, _) = matches.next().context("unknown function")?;
                ensure!(matches.next().is_none(), "ambiguous function");
                let entry = ph_extensions::PackageEntry::approved(package, index)?;
                let args = arguments
                    .as_array()
                    .context("expected an argument array")?
                    .clone();
                ph_extensions::invoke(entry, args, options).await?
            }
            Self::Verify { manifest } => {
                let package = ph_packages::verify(manifest)?;
                json!({"name":package.name,"verified":true,"digest":package.digest()?,"nodeTree":package.node_tree(),"versions":package.models().collect::<Vec<_>>(),"artifacts":package.approved_paths(),"extensions":package.extensions.iter().map(|e|json!({"kind":e.kind,"export":e.export})).collect::<Vec<_>>()})
            }
            Self::Invoke {
                module,
                export,
                arguments,
            } => {
                ph_extensions::execute_package(
                    module,
                    export,
                    arguments
                        .as_array()
                        .context("expected a JSON array")?
                        .clone(),
                    options,
                )
                .await?
            }
            Self::Exports { module } => Value::Array(
                options
                    .inspect(module)?
                    .iter()
                    .map(|e| json!({"name":e.name,"kind":e.kind,"length":e.length}))
                    .collect(),
            ),
            Self::Models { module, export } => Value::Array(
                options
                    .load(module, export)?
                    .iter()
                    .map(ph_model::Model::definition)
                    .cloned()
                    .collect(),
            ),
            Self::Run { module, bin, args } => {
                let child = tokio::process::Command::new("node")
                    .args([
                        "--experimental-import-meta-resolve",
                        "--input-type=module",
                        "-e",
                        const { ph_model_js::inline_script(include_str!("../js/run.mjs")) },
                        "--",
                        env!("CARGO_MANIFEST_DIR"),
                        module,
                        bin.as_deref().unwrap_or_default(),
                    ])
                    .args(args)
                    .kill_on_drop(true)
                    .status()
                    .await?;
                ensure!(child.success(), "package exited with {child}");
                Value::Null
            }
            Self::Lock {
                name,
                host,
                entry,
                select,
                include,
                args,
                root,
                output,
            } => {
                let request = ph_packages::Capture {
                    name: name.clone(),
                    runtime: host.clone(),
                    path: entry.clone(),
                    selector: select.clone(),
                    args: args
                        .as_array()
                        .context("expected an array of factory arguments")?
                        .clone(),
                    extra: include.clone(),
                };
                let lock = request.build(root)?;
                if let Some(file) = output {
                    ensure!(
                        std::path::Path::new(file)
                            .file_name()
                            .is_some_and(|p| p == file.as_str()),
                        "output must be a filename in the package root"
                    );
                    let dest = root.join(file);
                    let mut data = serde_json::to_vec_pretty(&lock)?;
                    data.push(b'\n');
                    super::backup::write(&dest, &data)?;
                    json!({"manifest":dest,"name":lock.name})
                } else {
                    json!(lock)
                }
            }
        })
    }
}
