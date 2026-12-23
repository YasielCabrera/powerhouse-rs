//! The browser app of a Rust project: build Connect with its models and
//! editors when something changed, and serve it on this computer.
use super::{App, Launch, Project, watch};
use crate::{
    connect,
    host::{connect_outputs, ready, wait},
    watch::{Changes, is_store, kept},
};
use anyhow::{Context, Result, ensure};
use clap::Parser;
use ph_connect::{Bundle, Live};
use ph_host::Verb;
use ph_switchboard::{Connect, shutdown_signal};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    process::Command,
};

/// Build the browser app of this project when it is missing or out of date, and
/// serve it on this computer. The verb `build` only builds it.
#[derive(Clone, Parser)]
#[command(name = "ph-rs run connect")]
pub struct Site {
    /// Listen on this port. Zero selects a free one.
    #[arg(long)]
    port: Option<u16>,
    /// Prepared Powerhouse TypeScript checkout, opened read-only.
    #[arg(long, env = "PH_TS_SOURCE")]
    source: Option<PathBuf>,
    /// Reuse a trusted shell without reading a TypeScript checkout.
    #[arg(long, env = "PH_CONNECT_SHELL")]
    shell: Option<PathBuf>,
    /// Require an exact SHA-256 of the reusable shell archive.
    #[arg(long, requires = "shell", env = "PH_CONNECT_SHELL_SHA256")]
    shell_sha256: Option<String>,
    /// Rust SDK checkout with npm dependencies installed.
    #[arg(long)]
    sdk: Option<PathBuf>,
    /// Include a digest-pinned package manifest. Repeat for more packages.
    #[arg(long, value_name = "MANIFEST")]
    package: Vec<PathBuf>,
}

/// Every file below a folder, without build output, dependencies and data.
fn files(folder: &Path, found: &mut Vec<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(folder).with_context(|| format!("read {}", folder.display()))? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') || ["target", "node_modules", "dist"].contains(&&*name) {
            continue;
        }
        let kind = entry.file_type()?;
        if kind.is_dir() {
            // A server writes there all the time.
            if !is_store(&entry.path()) {
                files(&entry.path(), found)?;
            }
        } else if kind.is_file() && !name.ends_with(".zip") && !name.ends_with(".tgz") {
            found.push(entry.path());
        }
    }
    Ok(())
}

impl Site {
    pub fn read(args: &[std::ffi::OsString]) -> Result<Self> {
        let line = [&["ph-rs run connect".into()], args].concat();
        Ok(Self::try_parse_from(line).unwrap_or_else(|error| error.exit()))
    }

    /// A digest of everything that the site is made from.
    fn inputs(&self, project: &Project, sdk: &Path) -> Result<String> {
        let mut hash = Sha256::new();
        let mut add = |name: &str, data: &[u8]| {
            hash.update((name.len() as u64).to_le_bytes());
            hash.update(name);
            hash.update((data.len() as u64).to_le_bytes());
            hash.update(data);
        };
        let mut sources = Vec::new();
        files(&project.root, &mut sources)?;
        sources.sort();
        for path in &sources {
            add(&path.to_string_lossy(), &fs::read(path)?);
        }
        // The SDK is large, so the dates of its files tell about a change.
        let mut sources = vec![sdk.join("Cargo.lock"), sdk.join("package-lock.json")];
        files(&sdk.join("crates"), &mut sources)
            .context("pass --sdk PATH to the Powerhouse Rust checkout")?;
        sources.sort();
        for path in &sources {
            let Ok(info) = fs::metadata(path) else {
                continue;
            };
            let state = format!("{:?} {}", info.modified()?, info.len());
            add(&path.to_string_lossy(), state.as_bytes());
        }
        for path in &self.package {
            add("package", &fs::read(path)?);
        }
        if let Some(shell) = &self.shell {
            add("shell", &fs::read(shell).context("read the Connect shell")?);
            add("digest", format!("{:?}", self.shell_sha256).as_bytes());
        } else if let Some(source) = &self.source {
            let head = Command::new("git")
                .current_dir(source)
                .args(["rev-parse", "HEAD"])
                .output();
            add("source", source.as_os_str().as_encoded_bytes());
            add("commit", &head.map(|o| o.stdout).unwrap_or_default());
        }
        Ok(hex::encode(hash.finalize()))
    }

    /// The path and the digest of a site that has the current sources.
    fn build(&self, project: &Project) -> Result<(PathBuf, String)> {
        let sdk = crate::sdk::root(self.sdk.as_deref())?;
        let folder = project.target.join("ph-connect");
        fs::create_dir_all(&folder)?;
        crate::project::lock(&project.root)?;
        let (site, record) = (folder.join("site.zip"), folder.join("site.json"));
        let inputs = self.inputs(project, &sdk)?;
        let known = fs::read(&record)
            .ok()
            .and_then(|text| serde_json::from_slice::<Value>(&text).ok());
        if let Some(sha256) = known
            .filter(|known| known["inputs"] == inputs)
            .and_then(|known| known["sha256"].as_str().map(str::to_owned))
            && ph_connect::Bundle::open(&site, Some(&sha256)).is_ok()
        {
            return Ok((site, sha256));
        }
        ensure!(
            self.shell.is_some() || self.source.is_some(),
            connect::NO_SHELL
        );
        eprintln!("Building the browser app. The first build takes some minutes");
        let work = tempfile::tempdir_in(&folder)?;
        let output = work.path().join("site.zip");
        let build = connect::Command::Build {
            project: project.root.clone(),
            source: self.source.clone(),
            shell: self.shell.clone(),
            shell_sha256: self.shell_sha256.clone(),
            sdk: self.sdk.clone(),
            settings: None,
            no_build: false,
            wasm: vec![],
            output: output.clone(),
        };
        let built = build.run(&self.package)?;
        let sha256 = built["sha256"].as_str().context("missing site digest")?;
        // Without the record, a build that stops here is not taken as current.
        let _ = fs::remove_file(&record);
        fs::rename(&output, &site)?;
        fs::write(
            &record,
            json!({"inputs": inputs, "sha256": sha256}).to_string(),
        )?;
        Ok((site, sha256.to_owned()))
    }

    /// Build the current sources, and open the site.
    fn latest(&self, project: &Project) -> Result<Bundle> {
        let (bundle, sha256) = self.build(project)?;
        let mut connect = Connect {
            bundle,
            sha256: Some(sha256),
            ..Default::default()
        };
        connect.environment(&ph_switchboard::dotenv::variable)?;
        connect.open()?.with_drives(&Default::default())
    }

    pub async fn start(&self, launch: &Launch, port: u16) -> Result<()> {
        // Two builds must not write the same site.
        let mut lease = launch.claim()?;
        if launch.verb == Verb::Build {
            let (bundle, sha256) = self.build(&launch.project)?;
            return crate::print(&json!({"site": bundle, "sha256": sha256}));
        }
        // Start first, so that a file saved during the build is not missed.
        let changes = launch.watch.then(|| watch::changes(launch)).transpose()?;
        let site = self.latest(&launch.project)?;
        let base = site.base().to_owned();
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, self.port.unwrap_or(port)));
        let live = launch.watch.then(|| Live::new(site.clone())).transpose()?;
        let router = match &live {
            Some(live) => live.router(),
            None => ph_connect::mount(Default::default(), site),
        };
        let server = ph_api::serve_router(router, address)
            .await
            .with_context(|| format!("listen on {address}. Use --port for another port"))?;
        let origin = format!("http://{}", server.address);
        let session = async {
            let outputs = connect_outputs(&origin, &base);
            let page = format!("{origin}{base}");
            lease.publish_app(launch.verb, Some(&outputs))?;
            ready(json!({ "url": page }))?;
            let stop = wait(&lease, &page, None, None, shutdown_signal());
            let (Some(live), Some(changes)) = (live, changes) else {
                return stop.await;
            };
            tokio::select! {
                result = stop => result,
                result = self.follow(launch, live, changes) => result,
            }
        };
        let result = session.await;
        result.and(server.stop().await)
    }

    /// Replace the site after each change.
    async fn follow(&self, launch: &Launch, live: Live, mut changes: Changes) -> Result<()> {
        let root = &launch.project.root;
        eprintln!(
            "watching {}. A change reloads the open pages",
            root.display()
        );
        loop {
            changes.next().await?;
            let (site, root) = (self.clone(), root.clone());
            let build = watch::beside(move || {
                let project = Project::read(root)?;
                ensure!(
                    matches!(project.apps.get("connect"), Some(App::Connect { .. })),
                    "Cargo.toml no longer declares the app connect"
                );
                site.latest(&project)
            });
            match build.await.and_then(|site| live.replace(site)) {
                Ok(true) => eprintln!("replaced the browser app"),
                Ok(false) => (),
                Err(error) => kept(&error),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_site_is_built_again_only_after_a_change() -> Result<()> {
        let root = tempfile::tempdir()?;
        let write = |name: &str, text: &str| -> Result<()> {
            let path = root.path().join(name);
            fs::create_dir_all(path.parent().context("folder")?)?;
            Ok(fs::write(path, text)?)
        };
        let manifest = "[package]\nname = \"site\"\nversion = \"0.1.0\"\n[workspace]\n";
        write("app/Cargo.toml", manifest)?;
        write("app/src/lib.rs", "")?;
        write("app/Cargo.lock", "")?;
        write("app/web/src/lib.rs", "// one")?;
        write("sdk/crates/ph-web/lib.rs", "// sdk")?;
        write("sdk/crates/ph-model/Cargo.toml", "")?;
        write("page/index.html", "<!doctype html>")?;
        let project = Project {
            root: root.path().join("app"),
            target: root.path().join("app/target"),
            package: Value::Null,
            apps: Default::default(),
        };
        let sdk = root.path().join("sdk");
        let line = [
            "ph-rs run connect".as_ref(),
            "--sdk".as_ref(),
            sdk.as_os_str(),
        ];
        let mut site = Site::try_parse_from(line)?;
        // Only the record tells that the site is current.
        (site.shell, site.source) = (None, None);
        let folder = project.target.join("ph-connect");
        fs::create_dir_all(&folder)?;
        let bundle = ph_connect::pack(&root.path().join("page"), &folder.join("site.zip"))?;
        let save = |site: &Site| -> Result<()> {
            let inputs = site.inputs(&project, &crate::sdk::root(site.sdk.as_deref())?)?;
            let record = json!({"inputs": inputs, "sha256": bundle.sha256});
            Ok(fs::write(folder.join("site.json"), record.to_string())?)
        };
        let builds = |site: &Site| match site.build(&project) {
            Ok((_, sha256)) => {
                assert_eq!(sha256, bundle.sha256);
                false
            }
            // Without a shell, a build stops here.
            Err(error) => {
                assert!(error.to_string().contains("PH_CONNECT_SHELL"), "{error:#}");
                true
            }
        };
        assert!(builds(&site));
        save(&site)?;
        assert!(!builds(&site));
        write("app/target/debug/output", "x")?;
        write("app/.server/main.db", "x")?;
        assert!(!builds(&site));
        for (name, text) in [
            ("app/web/src/lib.rs", "// two"),
            ("app/web/src/new.rs", ""),
            ("sdk/crates/ph-web/lib.rs", "// a longer change"),
        ] {
            write(name, text)?;
            assert!(builds(&site), "{name}");
            save(&site)?;
        }
        fs::write(folder.join("site.zip"), "damaged")?;
        assert!(builds(&site));
        Ok(())
    }
}
