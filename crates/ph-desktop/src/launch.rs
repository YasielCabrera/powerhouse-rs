//! Local Cargo runs keep the caller's development profile. An installed
//! bundle opens a per-user profile independent of its working directory.
use crate::Config;
use anyhow::{Context, Result, bail};
use cargo_packager_resource_resolver::{PackageFormat, resources_dir};
use ph_packages::archive::Application;
use std::path::{Path, PathBuf};

/// Pass `option_env!("PH_DESKTOP_BUNDLE")` in the **application** crate so
/// Cargo rebuilds the binary when its name, identifier or package pins change.
pub fn launch(
    mut config: Config,
    title: &str,
    path: Option<PathBuf>,
    embedded: Option<&str>,
) -> Result<(Config, String)> {
    config.own_keys = true;
    let Some(data) = embedded else {
        if let Some(path) = path {
            config.data_dir = path;
        }
        crate::start::describe(title, &config);
        return Ok((config, title.into()));
    };
    let bundle: Application =
        serde_json::from_str(data).context("invalid embedded launch profile")?;
    bundle.validate()?;
    config.data_dir = match path {
        Some(path) => path,
        None => dirs::data_local_dir()
            .context("missing per-user application directory")?
            .join(&bundle.identifier),
    };
    config.app_name = bundle.product_name.clone();
    config.examples &= !bundle.no_examples;
    crate::start::describe(&bundle.product_name, &config);
    if !bundle.packages.is_empty() || bundle.node_sha256.is_some() {
        let resources = resource_directory(&bundle)?;
        if let Some(digest) = &bundle.node_sha256 {
            let path = node_directory(&bundle.format, &resources)
                .context("missing installation prefix")?
                .join(ph_packages::archive::NODE_FILE);
            anyhow::ensure!(
                ph_packages::archive::file_digest(&path)? == *digest,
                "bundled Node runtime changed"
            );
            config.node_binary = Some(path);
        }
        config.directory()?;
        let cache = config.data_dir.join("installed");
        for receipt in &bundle.packages {
            let archive = resources.join(receipt.filename());
            config.packages.push(receipt.install(&archive, &cache)?);
        }
    }
    Ok((config, bundle.product_name))
}

/// The tool for an AppImage changes each program below `usr/lib`, which breaks
/// the digest of Node. It leaves `usr/share` alone.
fn node_directory(format: &str, resources: &Path) -> Option<PathBuf> {
    if format != "appimage" {
        return Some(resources.into());
    }
    let prefix = resources.parent()?.parent()?;
    Some(prefix.join("share").join(resources.file_name()?))
}

/// Resolve a packaged resource without using the current working directory.
pub fn resource_directory(bundle: &Application) -> Result<PathBuf> {
    bundle.validate()?;
    let kind = match bundle.format.as_str() {
        "app" => PackageFormat::App,
        "dmg" => PackageFormat::Dmg,
        "deb" => PackageFormat::Deb,
        "nsis" => PackageFormat::Nsis,
        "wix" => PackageFormat::Wix,
        "pacman" => PackageFormat::Pacman,
        "appimage" => PackageFormat::AppImage,
        name => bail!("unknown installer format {name}"),
    };
    // A staged Debian/Pacman installation has the same bin/ and lib/
    // layout under a different root. Never consult the working directory
    // or fall through to resources from a different installed version.
    let resources = match kind {
        PackageFormat::Deb | PackageFormat::Pacman => {
            let exe = std::env::current_exe()?;
            let base = exe.parent().context("missing application directory")?;
            anyhow::ensure!(base.ends_with("bin"), "expected a bin/ installation");
            base.parent()
                .context("missing installation prefix")?
                .join("lib")
                .join(exe.file_name().context("missing executable name")?)
        }
        _ => resources_dir(kind)?,
    };
    Ok(resources)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn node_has_its_own_place_in_an_appimage() {
        let resources = Path::new("mount/usr/lib/notes");
        for (format, place) in [("deb", "lib"), ("appimage", "share")] {
            assert_eq!(
                node_directory(format, resources),
                Some(Path::new("mount/usr").join(place).join("notes"))
            );
        }
    }
    #[test]
    fn build_identity_is_independent_of_the_current_directory() -> Result<()> {
        let profile = r#"{"identifier":"org.example.notes","productName":"Notebook","format":"app","packages":[]}"#;
        let (cfg, title) = launch(Config::at(".notes"), "Notes", None, Some(profile))?;
        assert_eq!(title, "Notebook");
        assert_eq!(
            cfg.data_dir,
            dirs::data_local_dir().unwrap().join("org.example.notes")
        );
        assert_eq!(cfg.app_name, title);
        let path = PathBuf::from("custom");
        let (custom, _) = launch(Config::default(), "Demo", Some(path.clone()), Some(profile))?;
        assert_eq!(custom.data_dir, path);
        let (dev, _) = launch(Config::at(".notes"), "Notes", None, None)?;
        assert_eq!(dev.data_dir, PathBuf::from(".notes"));
        assert!(
            launch(
                Config::default(),
                "",
                None,
                Some(&profile.replace("org.example", "a/.."))
            )
            .is_err()
        );
        Ok(())
    }
}
