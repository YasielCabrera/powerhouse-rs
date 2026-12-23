use super::{Client, MAX_TARBALL, base_url, contains, url_valid};
use anyhow::{Context, Result, ensure};
use semver::Version;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use ssri::{Algorithm, Integrity, IntegrityOpts};
use std::{
    path::{Path, PathBuf},
    str::FromStr,
};
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Package,
    Piece,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub name: String,
    pub selector: String,
}

pub(super) fn check_name(name: &str) -> Result<()> {
    let valid = |s: &str| {
        !s.is_empty()
            && !s.starts_with(['.', '_', '-'])
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._~-".contains(&b))
    };
    ensure!(
        name.len() <= 214
            && !matches!(name, "node_modules" | "favicon.ico")
            && name.strip_prefix('@').map_or_else(
                || valid(name),
                |v| v.split_once('/').is_some_and(|(a, b)| valid(a) && valid(b))
            ),
        "invalid package name"
    );
    Ok(())
}

fn version(s: &str) -> Option<Version> {
    Version::parse(s.strip_prefix('v').unwrap_or(s)).ok()
}
impl FromStr for Request {
    type Err = anyhow::Error;
    fn from_str(spec: &str) -> Result<Self> {
        let (name, selector) = spec
            .rsplit_once('@')
            .filter(|(prefix, _)| !prefix.is_empty())
            .unwrap_or((spec, "latest"));
        check_name(name)?;
        ensure!(
            (1..=128).contains(&selector.len())
                && selector
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_+.-".contains(&c))
                && !selector.starts_with('.'),
            "expected an exact version or dist tag"
        );
        Ok(Self {
            name: name.into(),
            selector: selector.into(),
        })
    }
}
impl Request {
    /// Match the TS registry's update stream. An exact installation reports
    /// newer stable releases but remains locked until explicitly replaced.
    pub fn update(&self, current: &str, info: &Value) -> Option<String> {
        let channel = if version(&self.selector).is_some() {
            "latest"
        } else {
            &self.selector
        };
        let target = info["distTags"][channel].as_str().or_else(|| {
            if channel == "latest" {
                info["latestVersion"].as_str()
            } else {
                None
            }
        })?;
        version(target)?
            .cmp_precedence(&version(current)?)
            .is_gt()
            .then(|| target.to_owned())
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Release {
    pub format_version: u32,
    pub registry: Url,
    pub kind: Kind,
    pub spec: String,
    pub name: String,
    pub version: String,
    pub tarball: Url,
    pub integrity: String,
}

fn check_integrity(value: &str) -> Result<Integrity> {
    ensure!(value.len() <= 128, "invalid npm integrity");
    let integrity = Integrity::from_str(value)?;
    ensure!(
        integrity.hashes.len() == 1
            && matches!(
                integrity.pick_algorithm(),
                Algorithm::Sha512 | Algorithm::Sha384 | Algorithm::Sha256
            )
            && integrity.to_string() == value,
        "expected a SHA-2 integrity pin"
    );
    Ok(integrity)
}

/// The integrity that npm records for these bytes.
pub fn integrity(bytes: &[u8]) -> String {
    let options = IntegrityOpts::new().algorithm(Algorithm::Sha512);
    options.chain(bytes).result().to_string()
}

impl Release {
    /// A tarball on this computer, for this registry.
    pub fn local(registry: &str, name: &str, version: &str, bytes: &[u8]) -> Result<Self> {
        let registry = base_url(registry)?;
        let release = Self {
            format_version: 1,
            tarball: registry.join("local.tgz")?,
            registry,
            kind: Kind::Package,
            spec: format!("{name}@{version}"),
            name: name.into(),
            version: version.into(),
            integrity: integrity(bytes),
        };
        release.validate()?;
        Ok(release)
    }
    pub fn validate(&self) -> Result<()> {
        let request = self.spec.parse::<Request>()?;
        ensure!(
            self.format_version == 1
                && request.name == self.name
                && version(&request.selector).is_none_or(|v| v.to_string() == self.version)
                && Version::parse(&self.version).is_ok(),
            "inconsistent registry lock"
        );
        ensure!(
            url_valid(&self.tarball) && self.registry == base_url(self.registry.as_str())?,
            "invalid release URL"
        );
        check_integrity(&self.integrity)?;
        Ok(())
    }
    pub fn verify(&self, bytes: &[u8]) -> Result<()> {
        self.validate()?;
        ensure!(bytes.len() <= MAX_TARBALL, "download too large");
        check_integrity(&self.integrity)?
            .check(bytes)
            .context("registry integrity mismatch")?;
        Ok(())
    }
    /// Verify the lock and internal package metadata before publishing the
    /// fresh directory. Never execute package hooks.
    pub fn unpack(&self, bytes: &[u8], destination: &Path) -> Result<super::Receipt> {
        self.verify(bytes)?;
        super::archive::unpack(self, bytes, destination)
    }
}

impl Client {
    fn approve(&self, tarball: &Url) -> Result<()> {
        ensure!(
            url_valid(tarball)
                && (contains(&self.base, tarball)
                    || self.assets.iter().any(|allowed| contains(allowed, tarball))),
            "tarball host or path is outside the configured registry and asset locations"
        );
        Ok(())
    }

    pub async fn resolve(&self, spec: &str, kind: Kind) -> Result<Release> {
        let request = spec.parse::<Request>()?;
        let exact = version(&request.selector).map(|v| v.to_string());
        let name = request.name;
        let (version, tarball, integrity) = match kind {
            Kind::Package => {
                let metadata: Value = self.json(self.endpoint(&[&name])).await?;
                let resolved = exact
                    .as_deref()
                    .or_else(|| metadata["dist-tags"][&request.selector].as_str())
                    .context("registry is missing this dist tag")?;
                Version::parse(resolved)?;
                let selected = &metadata["versions"][resolved];
                ensure!(
                    metadata["name"] == name
                        && selected["name"] == name
                        && selected["version"] == resolved,
                    "inconsistent registry metadata"
                );
                let dist = &selected["dist"];
                let url = self.base.join(
                    dist["tarball"]
                        .as_str()
                        .context("missing distribution URL")?,
                )?;
                self.approve(&url)?;
                let sri = dist["integrity"]
                    .as_str()
                    .context("registry did not publish an integrity pin")?;
                (resolved.to_string(), url, sri.to_owned())
            }
            Kind::Piece => {
                ensure!(
                    exact.is_some() || request.selector == "latest",
                    "pieces require an exact version or latest"
                );
                let detail = self.piece(&name, exact.as_deref()).await?;
                let resolved = detail["version"]
                    .as_str()
                    .context("missing piece version")?;
                Version::parse(resolved)?;
                ensure!(
                    detail["name"] == name && exact.as_deref().is_none_or(|v| v == resolved),
                    "inconsistent piece metadata"
                );
                let url = self
                    .base
                    .join(detail["bundleUrl"].as_str().context("no piece bundle")?)?;
                self.approve(&url)?;
                // Piece detail supplies a URL but no SRI. Record the digest
                // of the reviewed bytes and enforce it on every later pull.
                let bytes = self.read(url.clone(), MAX_TARBALL).await?;
                (resolved.to_string(), url, integrity(&bytes))
            }
        };
        let release = Release {
            format_version: 1,
            registry: self.base.clone(),
            kind,
            spec: spec.into(),
            name,
            version,
            tarball,
            integrity,
        };
        release.validate()?;
        Ok(release)
    }
    pub async fn download(&self, release: &Release) -> Result<Vec<u8>> {
        release.validate()?;
        ensure!(self.base == release.registry, "registry changed since lock");
        self.approve(&release.tarball)?;
        let bytes = self.read(release.tarball.clone(), MAX_TARBALL).await?;
        release.verify(&bytes)?;
        Ok(bytes)
    }
    pub async fn fetch(
        &self,
        release: &Release,
        destination: impl Into<PathBuf>,
    ) -> Result<super::Receipt> {
        let destination = destination.into();
        ensure!(!destination.try_exists()?, "destination already exists");
        let bytes = self.download(release).await?;
        let release = release.clone();
        tokio::task::spawn_blocking(move || super::archive::unpack(&release, &bytes, &destination))
            .await?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn respect_scopes_tags_and_prereleases() -> Result<()> {
        let tags = json!({"distTags":{"dev":"1.2.0-dev.12","latest":"1.1.0"}});
        for (spec, prior, next) in [
            ("@team/notes@dev", "1.2.0-dev.5", Some("1.2.0-dev.12")),
            ("@team/notes", "1.0.5", Some("1.1.0")),
            ("@team/notes@1.0.0", "1.0.0", Some("1.1.0")),
            ("@team/notes@dev", "1.2.0", None),
            ("@team/notes@missing", "1.0.0", None),
        ] {
            let request = spec.parse::<Request>()?;
            assert_eq!(request.name, "@team/notes");
            assert_eq!(request.update(prior, &tags).as_deref(), next);
        }
        for spec in [
            "@scope",
            "../pkg",
            "%2e",
            "https://example.test",
            "my/pkg",
            "@team/pkg@",
            "@team/pkg@../foo",
        ] {
            assert!(spec.parse::<Request>().is_err(), "{spec}");
        }
        for base in [
            "http://example.com",
            "https://user@registry.example",
            "https://example.test/x?key=1",
        ] {
            assert!(Client::new(base).is_err());
        }
        Ok(())
    }
}
