//! The Connect site of a deployment. The platform serves its files without the
//! server, so they leave their ZIP here, after the checks of a native server.
use super::*;
use ph_runtime::{PackageLoader, Registry, load_packages};

/// The project has it only until the next command, and Git ignores it.
const PLACE: &str = ".wrangler/site";
/// `assets.mjs` of the npm package puts all static files here. A path of
/// `__ph` is for the Worker and not for clients.
pub const FILES: &str = ".wrangler/assets";
const HIDDEN: &str = "/__ph/*";
/// The ZIP that the site comes from. `assets.mjs` compares its digest.
const SOURCE: &str = ".wrangler/site.json";
/// The platform reads these files as settings, and the server has the others.
const TAKEN: [&str; 6] = [
    "_headers",
    "_redirects",
    "_routes.json",
    "_worker.js",
    "admin.css",
    "admin.js",
];
/// The platform takes no larger file.
const LIMIT: u64 = 25 * 1024 * 1024;

#[derive(clap::Args)]
pub struct Site {
    /// The folder of the deployment.
    #[arg(default_value = ".")]
    folder: PathBuf,
}
impl Site {
    pub fn run(&self) -> Result<Value> {
        let project = Project::open(&self.folder)?;
        // A person can deploy later, and give the address then.
        let own = |name: &str| (name == ADDRESS).then(|| "http://127.0.0.1".to_owned());
        let settings = project.settings(own)?;
        Ok(json!({"connect": project.site(&settings)?}))
    }
}

/// The part of `wrangler.jsonc` about static files.
#[derive(Default, Deserialize)]
pub struct Assets {
    directory: Option<String>,
    binding: Option<String>,
    #[serde(default)]
    pub run_worker_first: Value,
}
#[derive(Default, Deserialize)]
pub struct Build {
    command: Option<String>,
}

impl Project {
    /// Without these entries, the explorer has no scripts and Connect no files.
    pub fn check_files(&self) -> Result<()> {
        let Worker { assets, build, .. } = &self.worker;
        let place = assets.directory.as_deref().unwrap_or_default();
        let place = place.trim_start_matches("./").trim_end_matches('/');
        let command = build.command.as_deref().unwrap_or_default();
        let first = &assets.run_worker_first;
        ensure!(
            place == FILES
                && assets.binding.as_deref() == Some("ASSETS")
                && command.contains("assets.mjs")
                && first
                    .as_array()
                    .is_some_and(|all| all.contains(&HIDDEN.into())),
            "{CONFIG} does not name the static files of the server. It needs these entries:\n\"build\": {{ \"command\": \"node node_modules/{}/assets.mjs\" }},\n\"assets\": {{ \"directory\": \"./{FILES}\", \"binding\": \"ASSETS\", \"run_worker_first\": [\"{HIDDEN}\"] }}",
            Package::read()?.name
        );
        Ok(())
    }

    /// Write the site of the settings into the project, if they name one. A site
    /// that does not fit to the server is refused.
    pub fn site(&self, settings: &Config) -> Result<Option<Value>> {
        let place = self.folder.join(PLACE);
        let source = self.folder.join(SOURCE);
        let old = place.exists();
        let Some(mut connect) = settings.server.site() else {
            if old {
                fs::remove_dir_all(&place)?;
            }
            let _ = fs::remove_file(&source);
            return Ok(None);
        };
        let digest = connect.digest()?;
        let bundle = std::mem::take(&mut connect.bundle);
        connect.bundle = self.folder.join(&bundle);
        let site = connect.open()?;
        let mut node = settings.node.clone();
        // The server knows the ids after its first start. A site that needs
        // another drive would stop it.
        let drives = node.resolve_drives()?.into_iter();
        let drives = drives.map(|drive| (drive.slug.clone(), drive.slug));
        site.clone().with_drives(&drives.collect())?;
        node.forget_drives()?;
        if let Some(models) = &site.models {
            // An uploaded package can bring more. The server checks them.
            let known = load_packages(&node, Registry::new(), &PackageLoader::default())?;
            let replay = node.protocol.resolve()?.fingerprint();
            models.fits(&known.registry, &replay)?;
        }
        let parent = place.parent().context("no parent folder")?;
        fs::create_dir_all(parent)?;
        // An interrupted command must not leave a part of a site.
        let new = tempfile::Builder::new()
            .prefix("site-")
            .tempdir_in(parent)?;
        site.publish(new.path(), digest, LIMIT)?;
        for name in TAKEN {
            ensure!(
                !new.path().join(name).exists(),
                "a site in a Worker cannot have the file {name}, because the server or the platform has one with this name"
            );
        }
        if old {
            fs::remove_dir_all(&place)?;
        }
        fs::rename(new.keep(), &place)?;
        let from = json!({"bundle": bundle, "sha256": site.inventory.sha256});
        fs::write(source, from.to_string())?;
        Ok(Some(serde_json::to_value(&site.inventory)?))
    }
}
