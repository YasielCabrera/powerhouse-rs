//! Package a native application through cargo-packager. Cargo selects the
//! executable. The application embeds the exact receipts for local resources.
use anyhow::{Context, Result, bail, ensure};
use ph_host::window::FileAssociation;
use ph_packages::archive::{Application, pack};
use serde::Deserialize;
use serde_json::{Value, json};
mod files;
mod sign;
mod tauri;
use crate::notices::{self, Notices, THIRD_PARTY};
pub(crate) use sign::Signer;
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    process::Command,
};
pub(crate) use tauri::Shell;

/// The license of the SDK, next to the licenses of Node and of the shell.
pub(crate) const LICENSE: &str = "powerhouse-LICENSE";

#[derive(clap::Args)]
pub struct Options {
    /// Project directory containing Cargo.toml with package.metadata.powerhouse.desktop.
    #[arg(default_value = ".")]
    pub project: PathBuf,
    #[command(flatten)]
    pub platform: Platform,
    /// Embed a complete Connect site in ph-window.
    #[arg(long)]
    pub connect: Option<PathBuf>,
    /// Local Switchboard settings for the embedded site.
    #[arg(long, requires = "connect")]
    pub services: Option<PathBuf>,
    /// Window title and dimensions, in app.json window format.
    #[arg(long, requires = "connect")]
    pub window: Option<PathBuf>,
    /// The documents that the installed app opens, in app.json fileAssociations
    /// format. Replaces fileAssociations in Cargo.toml.
    #[arg(long, value_name = "FILE")]
    pub file_associations: Option<PathBuf>,
}
#[derive(Clone, clap::Args)]
pub struct Platform {
    /// New output directory. Defaults to dist/<format> in the project.
    #[arg(long, short)]
    pub output: Option<PathBuf>,
    /// Build in the debug profile for local rehearsals.
    #[arg(long)]
    debug: bool,
    /// Require an existing, current Cargo.lock.
    #[arg(long)]
    locked: bool,
    /// Use a local installation of cargo-packager.
    #[arg(long, env = "PH_CARGO_PACKAGER", default_value = "cargo-packager")]
    packager: PathBuf,
    #[arg(long,value_parser=["app","dmg","deb","appimage","pacman","nsis","wix"])]
    pub(crate) format: Option<String>,
    /// Product name in the installer and native window.
    #[arg(long)]
    pub name: Option<String>,
    /// Reverse domain name. Also identifies the per-user application profile.
    #[arg(long)]
    pub identifier: Option<String>,
    /// Square SVG or PNG. Uses the bundled Powerhouse mark when omitted.
    #[arg(long)]
    pub icon: Option<PathBuf>,
    /// Include a local Node executable for approved TypeScript models.
    #[arg(long)]
    node_runtime: Option<PathBuf>,
    /// Node's LICENSE file when not installed alongside the selected executable.
    #[arg(long, requires = "node_runtime")]
    node_license: Option<PathBuf>,
}
impl std::ops::Deref for Options {
    type Target = Platform;
    fn deref(&self) -> &Self::Target {
        &self.platform
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Desktop {
    binary: String,
    identifier: String,
    product_name: String,
    #[serde(default)]
    features: Vec<String>,
    #[serde(default)]
    icon: Option<PathBuf>,
    #[serde(default)]
    packages: Vec<PathBuf>,
    #[serde(default)]
    deb_dependencies: Vec<String>,
    #[serde(default)]
    file_associations: Vec<FileAssociation>,
}
/// The program of an app around `ph-window`. All these apps have the same
/// executable, but Debian refuses two packages with the same files, and an MSI
/// installer replaces the app with the same program. The names of the package
/// files, the menu entry and the icon follow it.
///
/// cargo-packager cuts a name at its last dot, so the name has none.
fn program(identifier: &str) -> String {
    identifier.to_ascii_lowercase().replace('.', "-")
}

fn target(requested: Option<&str>) -> Result<&str> {
    let supported: &[&str] = match std::env::consts::OS {
        "macos" => &["app", "dmg"],
        "linux" => &["deb", "appimage", "pacman"],
        "windows" => &["nsis", "wix"],
        other => bail!("no native installer selected for {other}"),
    };
    let selected = requested.unwrap_or(supported[0]);
    ensure!(
        supported.contains(&selected),
        "use one of {supported:?} on this system"
    );
    Ok(selected)
}

fn metadata(root: &Path, locked: bool) -> Result<(Desktop, Value)> {
    let (package, _) = crate::project::package(root, locked)?;
    let settings: Desktop =
        serde_json::from_value(package["metadata"]["powerhouse"]["desktop"].clone())
            .context("expected [package.metadata.powerhouse.desktop] in Cargo.toml")?;
    ensure!(
        package["targets"].as_array().is_some_and(|targets| targets
            .iter()
            .any(|target| target["name"] == settings.binary && target["kind"] == json!(["bin"]))),
        "unknown desktop binary"
    );
    Ok((settings, package))
}

fn compile(
    root: &Path,
    options: &Options,
    app: &Application,
    settings: &Desktop,
    package: &Value,
) -> Result<PathBuf> {
    let mut command = Command::new("cargo");
    command
        .current_dir(root)
        .arg("build")
        .env("PH_DESKTOP_BUNDLE", serde_json::to_string(app)?);
    // A packaged executable expects resources beside the installed app.
    // Leave the user's ordinary debug/release programs runnable during and
    // after packaging, even for concurrent CLI and SDK acceptance tests.
    let base = if options.debug { "dev" } else { "release" };
    let profile = format!("ph-bundle-{base}");
    command.args([
        "--profile",
        &profile,
        "--config",
        &format!(r#"profile.{profile}.inherits="{base}""#),
    ]);
    if options.locked {
        command.arg("--locked");
    }
    command.args(crate::project::features(&settings.features));
    crate::project::compile(package, &settings.binary, &mut command)
}

fn icons(dir: &Path, path: Option<&Path>) -> Result<Vec<PathBuf>> {
    let data = match path {
        Some(path) => fs::read(path).with_context(|| format!("read icon {}", path.display()))?,
        None => include_bytes!("../../ph-desktop/assets/powerhouse.svg").to_vec(),
    };
    let image = if data.starts_with(b"\x89PNG") {
        image::load_from_memory_with_format(&data, image::ImageFormat::Png)?.into_rgba8()
    } else {
        use resvg::{tiny_skia, usvg};
        let tree = usvg::Tree::from_data(&data, &usvg::Options::default())?;
        let size = tree.size();
        ensure!(size.width() == size.height(), "use a square icon");
        let mut surface = tiny_skia::Pixmap::new(1024, 1024).context("create icon")?;
        let factor = 1024. / size.width();
        resvg::render(
            &tree,
            tiny_skia::Transform::from_scale(factor, factor),
            &mut surface.as_mut(),
        );
        image::RgbaImage::from_raw(1024, 1024, surface.take_demultiplied())
            .context("render icon")?
    };
    ensure!(image.width() == image.height(), "use a square icon");
    let mut paths = Vec::new();
    for size in [16, 32, 64, 128, 256, 512, 1024] {
        let file = if cfg!(target_os = "macos") && matches!(size, 64 | 1024) {
            dir.join(format!("icon-{}@2x.png", size / 2))
        } else {
            dir.join(format!("icon-{size}.png"))
        };
        let img =
            image::imageops::resize(&image, size, size, image::imageops::FilterType::Lanczos3);
        img.save(&file)?;
        paths.push(file);
        if cfg!(windows) && size == 256 {
            let file = dir.join("main.ico");
            img.save(&file)?;
            paths.push(file);
        }
    }
    Ok(paths)
}

fn package(packager: &Path, work: &Path, config: &Value, hook: Option<&Path>) -> Result<()> {
    let command = if packager.components().count() > 1 {
        dunce::canonicalize(packager)?
    } else {
        packager.to_path_buf()
    };
    let mut command = Command::new(command);
    if let Some(app) = hook {
        command
            .env("PH_SIGN_PROGRAM", std::env::current_exe()?)
            .env("PH_SIGN_APP", app);
    }
    let output = command
        .current_dir(work)
        .env_remove("CARGO_PACKAGER_SIGN_PRIVATE_KEY")
        .env_remove("CARGO_PACKAGER_SIGN_PRIVATE_KEY_PASSWORD")
        .arg("--config")
        .arg(serde_json::to_string(config)?)
        .output()
        .context("install cargo-packager 0.11.8 or set PH_CARGO_PACKAGER")?;
    ensure!(
        output.status.success(),
        "packager failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

// Let the platform's packaging tools resolve the GTK/WebKit ABI and any
// application-specific linked libraries from the actual selected binaries.
fn debian(work: &Path, settings: &Desktop, with_node: bool) -> Result<Value> {
    let control = work.join("debian");
    fs::create_dir(&control)?;
    fs::write(control.join("control"), "")?;
    let mut scan = Command::new("dpkg-shlibdeps");
    scan.current_dir(work)
        .args(["-O", "-e"])
        .arg(work.join(&settings.binary));
    if with_node {
        scan.arg("-e")
            .arg(work.join(ph_packages::archive::NODE_FILE));
    }
    let report = scan
        .output()
        .context("install dpkg-dev for Debian packaging")?;
    ensure!(
        report.status.success(),
        "resolve Debian dependencies: {}",
        String::from_utf8_lossy(&report.stderr)
    );
    let output = String::from_utf8(report.stdout)?;
    let mut depends: BTreeSet<&str> = output
        .lines()
        .find_map(|s| s.strip_prefix("shlibs:Depends="))
        .context("dpkg-shlibdeps did not return dependencies")?
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    // winit, glutin and the font loader also open these libraries at run time.
    depends.extend([
        "libegl1",
        "libgl1",
        "libfontconfig1",
        "libx11-6",
        "libx11-xcb1",
        "libxcursor1",
        "libxrandr2",
        "libxi6",
        "libxkbcommon-x11-0",
        "libxkbcommon0",
        "libwayland-client0",
    ]);
    for package in &settings.deb_dependencies {
        ensure!(
            !package.trim().is_empty() && !package.contains(['\r', '\n']),
            "invalid Debian dependency"
        );
        depends.insert(package.trim());
    }
    Ok(json!({"section":"utils","depends":depends}))
}

/// cargo-packager copies the start program of an AppImage without the right for
/// other users to start it, and appimagetool refuses that. The copy keeps the
/// rights of a file that is there already.
///
/// linuxdeploy changes each program below `usr/lib`, where the resources are.
/// Node must stay the approved file, so it has another folder.
fn appimage(work: &Path, binary: &str, with_node: bool) -> Result<Value> {
    let start = work.join("AppRun");
    fs::write(&start, "")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&start, fs::Permissions::from_mode(0o755))?;
    }
    let mut files = json!({start.display().to_string():"AppRun"});
    if with_node {
        let node = ph_packages::archive::NODE_FILE;
        files[work.join(node).display().to_string()] = json!(format!("usr/share/{binary}/{node}"));
    }
    Ok(json!({"files":files}))
}

impl Options {
    fn window_assets(
        &self,
        work: &Path,
        app: &mut Application,
        resources: &mut Vec<Value>,
    ) -> Result<()> {
        let Some(source) = &self.connect else {
            return Ok(());
        };
        let mut pin = |name: &str| -> Result<()> {
            let path = work.join(name);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
            }
            app.resources
                .insert(name.into(), ph_packages::archive::file_digest(&path)?);
            resources.push(json!({"src":name,"target":name}));
            Ok(())
        };
        let site = work.join("connect.zip");
        fs::copy(source, &site)?;
        if !ph_connect::Bundle::open(&site, None)?.contains(THIRD_PARTY) {
            eprintln!("warning: the Connect site has no {THIRD_PARTY}");
        }
        pin("connect.zip")?;
        if let Some(path) = &self.window {
            let window: ph_host::window::Window = serde_json::from_slice(&fs::read(path)?)?;
            window.validate()?;
            fs::write(work.join("window.json"), serde_json::to_vec(&window)?)?;
            pin("window.json")?;
        }
        if let Some(path) = &self.services {
            let services = ph_switchboard::Config::load(path)?.desktop_distribution()?;
            fs::write(work.join("services.json"), serde_json::to_vec(&services)?)?;
            pin("services.json")?;
        }
        Ok(())
    }
    pub fn build(&self, packages: &[PathBuf], no_examples: bool) -> Result<Value> {
        self.build_with_shell(packages, no_examples, None)
    }
    pub(crate) fn build_with_shell(
        &self,
        packages: &[PathBuf],
        no_examples: bool,
        shell: Option<&Shell>,
    ) -> Result<Value> {
        let project = dunce::canonicalize(&self.project)?;
        let (mut settings, pkg) = metadata(&project, self.locked)?;
        ensure!(
            (settings.binary == "ph-window") == self.connect.is_some(),
            "ph-window requires --connect, other desktop binaries use their compiled UI"
        );
        ensure!(
            self.connect.is_none()
                || self.services.is_some()
                || (packages.is_empty() && (self.node_runtime.is_none() || shell.is_some())),
            "use --services for server packages and the Node runtime. Browser packages are part of the site"
        );
        let format = target(self.format.as_deref())?;
        if let Some(path) = &self.file_associations {
            settings.file_associations = serde_json::from_slice(&fs::read(path)?)
                .context("expected a list of file associations")?;
        }
        files::check(&settings.file_associations, format)?;
        let signer = Signer::from_env(self.debug)?;
        let output = self
            .output
            .clone()
            .unwrap_or_else(|| project.join("dist").join(format));
        ensure!(!output.try_exists()?, "output already exists");
        let parent = output
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent)?;
        let stage = tempfile::tempdir_in(parent)?;
        // Print physical launch paths. The macOS resource resolver refuses
        // symlinked executable paths, including paths under the /var alias.
        let output =
            dunce::canonicalize(parent)?.join(output.file_name().context("missing output name")?);
        let work = dunce::canonicalize(stage.path())?;
        let dest = work.join("out");
        fs::create_dir(&dest)?;
        let mut resources = vec![];
        let mut files = BTreeSet::new();
        let mut app = Application {
            identifier: self
                .identifier
                .clone()
                .unwrap_or(settings.identifier.clone()),
            product_name: self.name.clone().unwrap_or(settings.product_name.clone()),
            packages: Vec::new(),
            resources: Default::default(),
            format: format.into(),
            node_sha256: None,
            no_examples,
        };
        app.validate()?;
        self.window_assets(&work, &mut app, &mut resources)?;
        if let Some(source) = &self.node_runtime
            && shell.is_none()
        {
            let source = dunce::canonicalize(source)?;
            let base = source.parent().context("missing Node runtime directory")?;
            let license = self
                .node_license
                .clone()
                .or_else(|| {
                    [base.join("LICENSE"), base.join("../LICENSE")]
                        .into_iter()
                        .find(|file| file.is_file())
                })
                .context("supply the runtime's LICENSE using --node-license")?;
            let filename = ph_packages::archive::NODE_FILE;
            let runtime = work.join(filename);
            fs::copy(source, &runtime)?;
            fs::copy(license, work.join("node-LICENSE"))?;
            if let Some(signer) = &signer {
                signer.program(&runtime, true)?;
            }
            app.node_sha256 = Some(ph_packages::archive::file_digest(&runtime)?);
            resources.push(json!("node-LICENSE"));
            if format != "appimage" {
                resources.push(json!(filename));
            }
        }
        for path in settings
            .packages
            .iter()
            .map(|p| project.join(p))
            .chain(packages.iter().cloned())
        {
            let next = work.join("next.zip");
            let receipt = match &signer {
                Some(signer) => signer.pack(&path, &next, &work)?,
                None => pack(&path, &next)?,
            };
            let name = receipt.filename();
            ensure!(files.insert(name.clone()), "duplicate package");
            fs::rename(next, work.join(&name))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(work.join(&name), fs::Permissions::from_mode(0o644))?;
            }
            resources.push(json!({"src":name,"target":name}));
            app.packages.push(receipt);
        }
        if let Some(shell) = shell {
            settings.binary = "ph-stack".into();
            shell.stage(&work, &mut app)?;
        }
        app.validate()?;
        let executable = compile(&project, self, &app, &settings, &pkg)?;
        let mut licenses = Notices::default();
        licenses.cargo(
            &project,
            &notices::compiler()?.0,
            &crate::project::features(&settings.features),
        )?;
        for package in &app.packages {
            licenses.prebuilt(&package.name);
        }
        if let Some(shell) = shell {
            licenses.save(&work.join(notices::RECORD))?;
            return shell.package(self, &work, &output, &app, &executable, signer.as_ref());
        }
        licenses.write(&work, LICENSE)?;
        resources.extend([json!(LICENSE), json!(THIRD_PARTY)]);
        let earlier = self.connect.as_ref().map(|_| settings.binary.clone());
        if earlier.is_some() {
            settings.binary = program(&app.identifier);
        }
        let binary = format!("{}{}", settings.binary, std::env::consts::EXE_SUFFIX);
        fs::copy(&executable, work.join(binary))?;
        let path = self
            .icon
            .clone()
            .or_else(|| settings.icon.as_ref().map(|p| project.join(p)));
        if path.is_none() {
            fs::write(
                work.join("powerhouse-mark-LICENSE"),
                include_bytes!("../../ph-desktop/assets/LICENSE"),
            )?;
            resources.push(json!("powerhouse-mark-LICENSE"));
        }
        let icons = icons(&work, path.as_deref())?;
        let mut config = json!({
            "productName":app.product_name,"version":pkg["version"],"identifier":app.identifier,
            "binaries":[{"path":settings.binary,"main":true}],
            "binariesDir":work,"outDir":dest,"formats":[format],"icons":icons,
            "resources":resources,"authors":pkg["authors"],
            "description":pkg["description"].as_str().unwrap_or(&app.product_name)
        });
        if format == "deb" {
            config["deb"] = debian(&work, &settings, app.node_sha256.is_some())?;
            if pkg["authors"].as_array().is_none_or(Vec::is_empty) {
                config["authors"] = json!([app.product_name]);
            }
        }
        if format == "appimage" {
            config["appimage"] = appimage(&work, &settings.binary, app.node_sha256.is_some())?;
        }
        files::declare(
            &settings.file_associations,
            &app.identifier,
            earlier.as_deref(),
            &work,
            &mut config,
        )?;
        // The app in a disk image needs its signature before the image exists.
        let image = signer.is_some() && format == "dmg";
        let bundle = dest.join(format!("{}.app", app.product_name));
        if let Some(signer) = &signer {
            signer.configure(&mut config);
        }
        if image {
            let debug = if self.debug { " --debug" } else { "" };
            config["formats"] = json!(["app", "dmg"]);
            config["beforeEachPackageCommand"] = json!(format!(
                r#"[ "$CARGO_PACKAGER_FORMAT" != dmg ] || "$PH_SIGN_PROGRAM" sign-app "$PH_SIGN_APP"{debug}"#
            ));
        }
        let hook = image.then_some(bundle.as_path());
        package(&self.packager, &work, &config, hook)?;
        if image {
            fs::remove_dir_all(&bundle)?;
        }
        let mut artifacts = Vec::new();
        for entry in fs::read_dir(&dest)? {
            let path = entry?.path();
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            if name.starts_with('.') {
                continue;
            }
            if let Some(signer) = &signer {
                if name.ends_with(".app") {
                    signer.app(&path)?;
                } else {
                    signer.installer(&path)?;
                }
            }
            #[cfg(target_os = "macos")]
            if signer.is_none() && name.ends_with(".app") {
                let status = Command::new("/usr/bin/codesign")
                    .args(["--force", "--sign", "-", "--timestamp=none"])
                    .arg(&path)
                    .status()?;
                ensure!(status.success(), "local ad hoc signing failed");
            }
            artifacts.push(output.join(name));
        }
        ensure!(!artifacts.is_empty(), "packager emitted no installation");
        artifacts.sort();
        fs::write(dest.join("release.json"), serde_json::to_vec_pretty(&app)?)?;
        ensure!(!output.try_exists()?, "output already exists");
        ph_packages::archive::rename_folder(&dest, &output)?;
        Ok(
            json!({"directory":output,"artifacts":artifacts,"application":app,"version":pkg["version"],"debug":self.debug,"signature":signer.as_ref().map(Signer::describe)}),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::program;

    #[test]
    fn each_window_app_has_a_program_of_its_own() {
        assert_eq!(
            program("org.example.Field-Notes"),
            "org-example-field-notes"
        );
        assert_ne!(program("org.example.notes"), program("org.example.tasks"));
    }
}
