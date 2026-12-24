//! Build the official desktop shell around a digest-pinned Rust service.
use super::{Application, Options, Signer, files, sign};
use anyhow::{Context, Result, ensure};
use ph_host::{Export, window::FileAssociation};
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

pub(crate) struct Shell {
    path: PathBuf,
    lock: Option<PathBuf>,
    port: u16,
    pub sign_in: bool,
    sign_updates: bool,
    version: Option<String>,
    associations: Vec<FileAssociation>,
}
impl Shell {
    pub(crate) fn read(
        path: &Path,
        root: &Path,
        export: &Export,
        requested: Option<u16>,
        lock: Option<&Path>,
        sign_updates: bool,
    ) -> Result<Self> {
        let path = dunce::canonicalize(path).context("--tauri requires an app.json")?;
        let app: ph_host::window::Application = serde_json::from_slice(&fs::read(&path)?)?;
        let project = root.join("package.json");
        let version = if project.is_file() {
            serde_json::from_slice::<Value>(&fs::read(project)?)?["version"]
                .as_str()
                .map(str::to_owned)
        } else {
            None
        };
        let member = export
            .host
            .children
            .iter()
            .flat_map(|c| c.values())
            .find(|c| c.host == "connect");
        let configured = member
            .and_then(|c| c.runner["port"].as_u64())
            .or_else(|| {
                export
                    .members
                    .get("connect")
                    .and_then(|c| c.runner["port"].as_u64())
            })
            .or_else(|| export.host.runner["port"].as_u64());
        let port = requested
            .or_else(|| configured.and_then(|p| p.try_into().ok()))
            .context("set --port to a stable loopback port for the Tauri shell")?;
        ensure!(port > 0, "Tauri requires a fixed port");
        ensure!(
            !sign_updates || app.updates.is_some(),
            "--sign-updates requires app.json updates"
        );
        let associations = app.file_associations.unwrap_or_default();
        Ok(Self {
            associations: serde_json::from_value(associations.into())
                .context("invalid fileAssociations")?,
            path,
            port,
            sign_in: app.sign_in == Some(true),
            version,
            lock: lock.map(dunce::canonicalize).transpose()?,
            sign_updates,
        })
    }

    pub(crate) fn policy(&self) -> Value {
        json!({"connectPort":self.port,"signIn":self.sign_in})
    }
    pub(crate) fn check_site(&self, site: &ph_connect::Bundle) -> Result<()> {
        let mode = site.configuration().unwrap_or_default()["connect"]["instance"]["reactorClient"]
            .clone();
        if mode != "remote" {
            ensure!(
                site.desktop_policy() == Some(self.policy()),
                "use --app or precompile Connect with the same rustDesktop port and identity settings"
            );
        }
        Ok(())
    }
    pub(super) fn stage(&self, work: &Path, app: &mut Application) -> Result<()> {
        let file = work.join("shell.json");
        fs::write(&file, serde_json::to_vec(&self.policy())?)?;
        app.resources.insert(
            "shell.json".into(),
            ph_packages::archive::file_digest(&file)?,
        );
        Ok(())
    }

    pub(super) fn package(
        &self,
        options: &Options,
        work: &Path,
        output: &Path,
        app: &Application,
        binary: &Path,
        signer: Option<&Signer>,
    ) -> Result<Value> {
        let sdk = dunce::canonicalize(&options.project)?
            .parent()
            .and_then(Path::parent)
            .context("missing desktop SDK")?
            .to_path_buf();
        let script = sdk.join("crates/ph-cli/js/tauri.mjs");
        let dest = work.join("out");
        let request = work.join("installer.json");
        let runtime = options
            .node_runtime
            .as_deref()
            .map(dunce::canonicalize)
            .transpose()?;
        let license = options
            .node_license
            .as_deref()
            .map(dunce::canonicalize)
            .transpose()?;
        let icon = options
            .icon
            .as_deref()
            .map(dunce::canonicalize)
            .transpose()?;
        // Both systems need more than the settings of Tauri can say.
        let associations = work.join("associations");
        let mime: Vec<_> = self.associations.iter().map(files::mime).collect();
        let known = match app.format.as_str() {
            "nsis" => Some(files::nsis(
                &self.associations,
                &app.identifier,
                files::Script::Tauri,
            )),
            "deb" if mime.iter().any(Option::is_some) => Some(files::types(&self.associations)),
            _ => None,
        };
        if let Some(text) = &known {
            fs::write(&associations, text)?;
        }
        let input = json!({
            "associations":known.map(|_|associations),"mimeTypes":mime,
            "source":self.path,"app":app,"port":self.port,"signIn":self.sign_in,
            "version":self.version,"debug":options.debug,"icon":icon,"runtime":runtime,
            "license":license,"binary":binary,"shellLock":self.lock,
            "signUpdates":self.sign_updates,"cli":std::env::current_exe()?,
            "signing":signer.map(|s|s.tauri(work)).transpose()?,
            "packages":app.packages.iter().map(|p|p.filename()).collect::<Vec<_>>(),
        });
        fs::write(&request, serde_json::to_vec(&input)?)?;
        let mut cmd = Command::new("node");
        cmd.arg(script).arg(&request).current_dir(sdk);
        sign::environment(signer, &mut cmd)?;
        if !self.sign_updates {
            cmd.env_remove("TAURI_SIGNING_PRIVATE_KEY");
            cmd.env_remove("TAURI_SIGNING_PRIVATE_KEY_PASSWORD");
        }
        // The application build prints progress on stderr. Keep the CLI's
        // stdout a single machine-readable result for release automation.
        let status = cmd
            .stdout(Stdio::null())
            .status()
            .context("start desktop packaging tools")?;
        ensure!(status.success(), "Powerhouse Tauri packaging failed");
        let receipt: Value = serde_json::from_slice(&fs::read(dest.join("release.json"))?)?;
        let mut artifacts = Vec::new();
        for file in fs::read_dir(&dest)? {
            let name = file?.file_name();
            if name != "release.json" && name != "Cargo.lock" {
                if let Some(signer) = signer
                    && name != "updates"
                {
                    signer.check(&dest.join(&name))?;
                }
                artifacts.push(output.join(name));
            }
        }
        ensure!(!artifacts.is_empty(), "Tauri emitted no installer");
        artifacts.sort();
        ensure!(!output.try_exists()?, "output already exists");
        ph_packages::archive::rename_folder(&dest, output)?;
        Ok(
            json!({"directory":output,"artifacts":artifacts,"application":app,"version":receipt["version"],"debug":options.debug,"shell":receipt["shell"],"signature":signer.map(Signer::describe)}),
        )
    }
}
