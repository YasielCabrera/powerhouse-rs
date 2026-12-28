use crate::{
    Artifact, Binding, ModelPin, PackageManifest, Starting, checks::Checks, manifest::valid_digest,
    sha256,
};
use ph_model::{ModelError, Result, Value};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};
use web_time::Instant;

pub(crate) const MAX_MANIFEST: u64 = 1024 * 1024;
const MAX_ARTIFACT: u64 = 64 * 1024 * 1024;
const MAX_PACKAGE: u64 = 256 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct Extension {
    pub kind: String,
    pub path: PathBuf,
    pub export: String,
    pub options: Value,
}

/// An approved package. No model or extension code has run. Executable paths
/// are resolved beneath the deployment directory. The files of a folder stay
/// there: this has their digests, and compares a file again when it reads it.
#[derive(Debug)]
pub struct VerifiedPackage {
    pub name: String,
    pub extensions: Vec<Extension>,
    pub(crate) root: PathBuf,
    pub(crate) manifest: PackageManifest,
    /// The files of a package without a folder.
    bytes: BTreeMap<String, Vec<u8>>,
    pub(crate) checks: Arc<Checks>,
}

impl VerifiedPackage {
    /// Includes executable artifact digests, exports, dependencies and the
    /// complete model inventory. Paths on the operator's disk are excluded.
    pub fn digest(&self) -> Result<String> {
        self.manifest.digest()
    }
    pub fn manifest(&self) -> &PackageManifest {
        &self.manifest
    }
    pub fn directory(&self) -> &Path {
        &self.root
    }
    /// Whether the files come from [`verify_files`]. They have no folder, and
    /// they cannot change any more.
    pub fn in_memory(&self) -> bool {
        self.checks.in_memory
    }
    pub fn approved_paths(&self) -> Vec<PathBuf> {
        self.paths()
            .map(|p| self.root.join(p))
            .chain(self.node_tree().map(|_| self.root.join("node_modules")))
            .collect()
    }
    /// Whether the code of the package itself contains this word. Its npm
    /// dependencies do not count.
    pub fn mentions(&self, word: &str) -> bool {
        let mut code = self.paths().filter(|path| {
            let kinds = [".js", ".mjs", ".cjs", ".jsx", ".ts", ".tsx"];
            // Declarations only describe the code.
            !path.ends_with(".d.ts") && kinds.iter().any(|kind| path.ends_with(kind))
        });
        let word = word.as_bytes();
        code.any(|path| {
            // Nobody runs a file that changed.
            let bytes = self.bytes(path).unwrap_or_default();
            bytes.windows(word.len()).any(|part| part == word)
        })
    }
    pub fn node_tree(&self) -> Option<&crate::NodeTree> {
        self.manifest.node_tree.as_ref()
    }
    pub fn models(&self) -> impl Iterator<Item = &ModelPin> {
        self.manifest.models.iter().flat_map(Binding::provides)
    }
    /// Read the checked binding descriptions without loading executable code.
    pub fn bindings(&self) -> &[Binding] {
        &self.manifest.models
    }

    /// The parts that the installation left out, because they cannot load.
    pub fn missing(&self) -> &[crate::MissingPart] {
        &self.manifest.missing
    }

    pub fn requires(&self) -> &[ModelPin] {
        &self.manifest.requires
    }

    /// The approved file with this path. This reads a file of a folder, and
    /// fails if it changed since the approval.
    pub fn bytes(&self, path: &str) -> Result<Cow<'_, [u8]>> {
        if let Some(bytes) = self.bytes.get(path) {
            return Ok(bytes.into());
        }
        let mut artifacts = self.manifest.artifacts.iter();
        match artifacts.find(|artifact| artifact.path == path) {
            Some(artifact) => Ok(approved(&self.root, artifact)?.into()),
            None => Err(ModelError::Invalid(format!("unapproved artifact {path}"))),
        }
    }
    /// Whether this is an approved file.
    pub fn has(&self, path: &str) -> bool {
        self.manifest.artifacts.iter().any(|a| a.path == path)
    }
    /// The approved files in the order of their paths, without the tree of npm.
    pub fn paths(&self) -> impl Iterator<Item = &str> {
        let artifacts = self.manifest.artifacts.iter();
        let mut paths: Vec<_> = artifacts.map(|artifact| artifact.path.as_str()).collect();
        paths.sort_unstable();
        paths.into_iter()
    }
    /// The bytes of files that this holds in memory.
    pub fn memory(&self) -> usize {
        self.bytes.values().map(Vec::len).sum()
    }

    /// Check the files again before a host starts that resolves its own
    /// imports. This reads all of them, so call it on a thread that may block.
    /// Callers at the same moment share one check.
    pub fn recheck(&self) -> Result<()> {
        self.checks.check()
    }
    /// Let everything that starts from now on share one check.
    pub fn starting(&self) -> Starting {
        self.checks.starting(None)
    }
    /// How often the files were read completely.
    pub fn checks(&self) -> u64 {
        self.checks.count()
    }
}

/// Compare the files with the approved digests.
pub(crate) fn unchanged(approved: &Checks) -> Result<()> {
    if let Some(tree) = &approved.node_tree {
        tree.verify(&approved.root)?;
    }
    for artifact in &approved.artifacts {
        self::approved(&approved.root, artifact)?;
    }
    Ok(())
}

/// The bytes of a file in a folder, if they are still the approved ones.
fn approved(root: &Path, artifact: &Artifact) -> Result<Vec<u8>> {
    let bytes = read(&resolve(root, &artifact.path)?, MAX_ARTIFACT)?;
    if sha256(&bytes) != artifact.sha256 {
        return Err(ModelError::Invalid(format!(
            "artifact changed: {}",
            artifact.path
        )));
    }
    Ok(bytes)
}

fn inaccessible(path: &Path, error: std::io::Error) -> ModelError {
    ModelError::Unavailable(format!("{}: {error}", path.display()))
}

fn read(path: &Path, limit: u64) -> Result<Vec<u8>> {
    let meta = fs::symlink_metadata(path).map_err(|error| inaccessible(path, error))?;
    if !meta.is_file() || meta.len() > limit {
        return Err(ModelError::Invalid(format!(
            "expected a regular file up to {limit} bytes: {}",
            path.display()
        )));
    }
    let file = File::open(path).map_err(|error| inaccessible(path, error))?;
    let mut bytes = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| inaccessible(path, error))?;
    if bytes.len() as u64 > limit {
        return Err(ModelError::Invalid(format!(
            "file exceeds {limit} bytes: {}",
            path.display()
        )));
    }
    Ok(bytes)
}

/// A path of a manifest stays inside of its package.
fn relative_path(relative: &str) -> Result<()> {
    if relative.contains(['\\', ':', '\0'])
        || relative
            .split('/')
            .any(|segment| matches!(segment, "" | "." | ".."))
    {
        return Err(ModelError::Invalid(format!(
            "invalid relative path {relative:?}"
        )));
    }
    Ok(())
}

fn resolve(root: &Path, relative: &str) -> Result<PathBuf> {
    relative_path(relative)?;
    let mut path = root.to_owned();
    for segment in relative.split('/') {
        path.push(segment);
        if fs::symlink_metadata(&path)
            .map_err(|error| inaccessible(&path, error))?
            .is_symlink()
        {
            return Err(ModelError::Invalid(format!(
                "symlink in artifact path {relative}"
            )));
        }
    }
    let canonical = path
        .canonicalize()
        .map_err(|error| inaccessible(&path, error))?;
    if !canonical.starts_with(root) {
        return Err(ModelError::Invalid(format!(
            "artifact outside package: {relative}"
        )));
    }
    Ok(canonical)
}

impl PackageManifest {
    /// Read metadata without loading artifacts or approving any code. Use
    /// verify before executing. A digest also binds the selected options.
    pub fn read(path: &Path) -> Result<Self> {
        Self::parse(&read(path, MAX_MANIFEST)?)
    }
    pub(crate) fn parse(text: &[u8]) -> Result<Self> {
        serde_json::from_slice(text)
            .map_err(|e| ModelError::Invalid(format!("invalid package manifest: {e}")))
    }
    /// The text with this digest.
    pub fn canonical(&self) -> Result<Vec<u8>> {
        serde_json_canonicalizer::to_vec(self).map_err(|e| ModelError::Invalid(e.to_string()))
    }
    pub fn digest(&self) -> Result<String> {
        Ok(sha256(&self.canonical()?))
    }
}

/// Verify a locally trusted manifest and all declared files. This API never
/// executes an entrypoint, even to determine its available exports.
pub fn verify(path: &Path) -> Result<VerifiedPackage> {
    Ok(verify_to_start(path)?.0)
}

/// Verify a package that starts now. Its start needs no other check of the
/// files while the caller keeps the second value.
pub fn verify_to_start(path: &Path) -> Result<(VerifiedPackage, Starting)> {
    let begin = Instant::now();
    let manifest = PackageManifest::read(path)?;
    let canonical = path
        .canonicalize()
        .map_err(|error| inaccessible(path, error))?;
    let root = canonical
        .parent()
        .ok_or_else(|| ModelError::Invalid("missing package directory".into()))?;
    let package = approve(manifest, Some(root), |path, limit| {
        let path = resolve(root, path)?;
        Ok((path.clone(), read(&path, limit)?))
    })?;
    package.checks.verified(begin);
    let starting = package.checks.starting(Some(begin));
    Ok((package, starting))
}

/// Verify a package whose files are not in a folder. `read` gives the bytes of
/// a file from the storage that has them. Nothing of the package has run.
pub fn verify_files(
    manifest: &[u8],
    read: impl Fn(&str) -> Result<Vec<u8>>,
) -> Result<VerifiedPackage> {
    let manifest = PackageManifest::parse(manifest)?;
    approve(manifest, None, |path, limit| {
        relative_path(path)?;
        let bytes = read(path)?;
        if bytes.len() as u64 > limit {
            return Err(ModelError::Invalid(format!(
                "file exceeds {limit} bytes: {path}"
            )));
        }
        Ok((path.into(), bytes))
    })
}

fn supported(manifest: &PackageManifest) -> Result<()> {
    if !matches!(
        (manifest.format_version, manifest.node_tree.is_some()),
        (1, false) | (2, true)
    ) || manifest.host_api != 1
    {
        return Err(ModelError::Unavailable(
            "expected format 1, or standalone format 2 with a Node tree, and host API 1".into(),
        ));
    }
    if manifest.name.trim().is_empty()
        || (manifest.models.is_empty() && manifest.extensions.is_empty())
    {
        return Err(ModelError::Invalid(
            "package needs a name and an entrypoint".into(),
        ));
    }
    Ok(())
}

/// Check everything in a manifest that needs no file.
pub(crate) fn structure(manifest: &PackageManifest) -> Result<()> {
    supported(manifest)?;
    let mut files = BTreeSet::new();
    for artifact in &manifest.artifacts {
        relative_path(&artifact.path)?;
        if !files.insert(artifact.path.as_str()) || !valid_digest(&artifact.sha256) {
            return Err(ModelError::Invalid(format!(
                "invalid or duplicate artifact {}",
                artifact.path
            )));
        }
    }
    let require_file = |file: &str| {
        if files.contains(file) {
            Ok(())
        } else {
            Err(ModelError::Invalid(format!("missing digest for {file}")))
        }
    };
    let mut models = BTreeSet::new();
    for pin in manifest
        .requires
        .iter()
        .chain(manifest.models.iter().flat_map(Binding::provides))
    {
        pin.validate()?;
        if !models.insert((&pin.id, pin.version)) {
            return Err(ModelError::Invalid(format!(
                "duplicate model pin {} v{}",
                pin.id, pin.version
            )));
        }
    }
    for binding in &manifest.models {
        if binding.provides().is_empty() {
            return Err(ModelError::Invalid(
                "entrypoint has no approved models".into(),
            ));
        }
        match binding {
            Binding::Node {
                path, export, args, ..
            } => {
                require_file(path)?;
                if !args.is_empty() && export.trim().is_empty() {
                    return Err(ModelError::Invalid(
                        "factory arguments need a named Node export".into(),
                    ));
                }
            }
            Binding::QuickJs { path, .. } => require_file(path)?,
            Binding::Wasm {
                path, definition, ..
            } => {
                require_file(path)?;
                if let Some(file) = definition {
                    require_file(file)?;
                }
            }
            Binding::Native { factory, .. } if factory.trim().is_empty() => {
                return Err(ModelError::Invalid("missing native factory name".into()));
            }
            Binding::Native { .. } => {}
        }
    }
    let mut seen = BTreeSet::new();
    for e in &manifest.extensions {
        require_file(&e.path)?;
        if e.kind.trim().is_empty()
            || e.export.trim().is_empty()
            || !seen.insert((&e.kind, &e.path, &e.export))
        {
            return Err(ModelError::Invalid(
                "empty or duplicate extension entry".into(),
            ));
        }
    }
    for path in manifest.bundles.keys() {
        require_file(path)?;
    }
    Ok(())
}

/// Compare everything with the manifest. `read` gives the place and the bytes
/// of a file, up to a limit.
fn approve(
    manifest: PackageManifest,
    root: Option<&Path>,
    read: impl Fn(&str, u64) -> Result<(PathBuf, Vec<u8>)>,
) -> Result<VerifiedPackage> {
    supported(&manifest)?;
    let mut bytes = BTreeMap::new();
    let mut remaining = MAX_PACKAGE;
    let mut files = BTreeSet::new();
    for artifact in &manifest.artifacts {
        let limit = remaining.min(MAX_ARTIFACT);
        let (path, content) = read(&artifact.path, limit)?;
        if !files.insert(path) {
            return Err(ModelError::Invalid(format!(
                "duplicate artifact {}",
                artifact.path
            )));
        }
        if sha256(&content) != artifact.sha256 {
            return Err(ModelError::Invalid(format!(
                "digest mismatch for {}",
                artifact.path
            )));
        }
        remaining -= content.len() as u64;
        if root.is_none() {
            bytes.insert(artifact.path.clone(), content);
        }
    }
    if let Some(tree) = &manifest.node_tree {
        let has = |name: &str| manifest.artifacts.iter().any(|a| a.path == name);
        if !has("package.json") || !has("package-lock.json") {
            return Err(ModelError::Invalid(
                "standalone package needs pinned npm project and lockfile".into(),
            ));
        }
        let root = root.ok_or_else(|| {
            ModelError::Unavailable(format!(
                "the package {} needs its folder node_modules, and this server has no folders",
                manifest.name
            ))
        })?;
        tree.verify(root)?;
    }
    structure(&manifest)?;
    let root = root.map(Path::to_owned).unwrap_or_default();
    let extensions = manifest.extensions.iter().map(|e| Extension {
        kind: e.kind.clone(),
        path: root.join(&e.path),
        export: e.export.clone(),
        options: e.options.clone(),
    });
    let extensions = extensions.collect();
    let checks = Checks::new(
        root.clone(),
        manifest.node_tree.clone(),
        manifest.artifacts.clone(),
        root.as_os_str().is_empty(),
    );
    Ok(VerifiedPackage {
        name: manifest.name.clone(),
        root,
        extensions,
        manifest,
        bytes,
        checks,
    })
}

impl crate::Artifact {
    /// Capture one local build output for the operator to review and approve.
    pub fn capture(root: &Path, path: &str) -> Result<Self> {
        let root = root
            .canonicalize()
            .map_err(|error| inaccessible(root, error))?;
        let bytes = read(&resolve(&root, path)?, MAX_ARTIFACT)?;
        Ok(Self {
            path: path.to_owned(),
            sha256: sha256(&bytes),
        })
    }
}
