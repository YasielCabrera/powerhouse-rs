//! The license notices of an installer and of a Connect site. The packages
//! come from the dependency graphs that Cargo and esbuild used for the build,
//! so the list follows the lock files.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
    process::Command,
};

pub const WASM: &str = "wasm32-unknown-unknown";
pub const THIRD_PARTY: &str = "THIRD-PARTY-LICENSES.txt";
/// The packages of a prebuilt part, for a later build that includes it. The
/// folder `assets` of a crate has one for the npm code in its files.
pub const RECORD: &str = "licenses.json";
const SDK: &str = "AGPL-3.0-only";
const LICENSE: &str = include_str!("../../../LICENSE");
pub const REPOSITORY: &str = "https://github.com/YasielCabrera/powerhouse-rs";
/// Many packages name one of these licenses and ship no copy of its text. A
/// package with a choice of both appears under the first.
const STANDARD: [(&str, &str); 2] = [
    ("MIT", include_str!("../licenses/MIT.txt")),
    ("Apache-2.0", include_str!("../licenses/Apache-2.0.txt")),
];

#[derive(Default, Serialize, Deserialize)]
struct Package {
    license: Option<String>,
    source: Option<String>,
    authors: Vec<String>,
    texts: BTreeSet<String>,
}
#[derive(Default, Serialize, Deserialize)]
pub struct Notices(BTreeMap<String, Package>);

impl Notices {
    /// Add the packages that Cargo links into a project for one target.
    pub fn cargo(&mut self, project: &Path, target: &str, features: &[String]) -> Result<()> {
        let output = Command::new("cargo")
            .current_dir(project)
            .args(["metadata", "--locked", "--format-version", "1"])
            .args(["--filter-platform", target])
            .args(features)
            .output()?;
        ensure!(
            output.status.success(),
            "cargo metadata failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let graph: Graph = serde_json::from_slice(&output.stdout)?;
        let packages: HashMap<_, _> = graph.packages.iter().map(|p| (&p.id, p)).collect();
        let nodes: HashMap<_, _> = graph.resolve.nodes.iter().map(|n| (&n.id, n)).collect();
        let root = graph.resolve.root.as_ref();
        let mut pending = vec![root.context("choose a package, not a workspace")?];
        let mut seen = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !seen.insert(id) {
                continue;
            }
            let node = nodes.get(id).context("incomplete Cargo graph")?;
            // Build scripts and tests do not become part of the program.
            let linked = |d: &&Dependency| d.dep_kinds.iter().any(|k| k.kind.is_none());
            pending.extend(node.deps.iter().filter(linked).map(|d| &d.pkg));
            let package = packages.get(id).context("incomplete Cargo graph")?;
            // The author of an application decides about the license of its code.
            let application = package.source.is_none() && graph.workspace_members.contains(id);
            if application && package.license.is_none() {
                continue;
            }
            let directory = package.manifest_path.parent().context("package folder")?;
            let vendored = directory.join("assets").join(RECORD);
            if package.license.as_deref() == Some(SDK) && vendored.is_file() {
                self.merge(&vendored)?;
            }
            self.insert(
                &package.name,
                &package.version,
                Package {
                    license: package.license.clone(),
                    source: package.repository.clone(),
                    authors: package.authors.clone(),
                    texts: texts(directory)?,
                },
            );
        }
        let (_, release) = compiler()?;
        let license = Some("MIT OR Apache-2.0".into());
        let library = Package {
            license,
            source: Some("https://github.com/rust-lang/rust".into()),
            ..Default::default()
        };
        self.insert("Rust standard library", &release, library);
        Ok(())
    }
    /// Add the npm packages in a list of directories.
    pub fn npm(&mut self, list: &Path) -> Result<()> {
        let directories: Vec<PathBuf> = serde_json::from_slice(&fs::read(list)?)?;
        for directory in directories {
            let info: Value = serde_json::from_slice(&fs::read(directory.join("package.json"))?)?;
            let text = |value: &Value| value.as_str().map(str::to_owned);
            let package = Package {
                // Old packages have an object with a type.
                license: text(&info["license"]).or_else(|| text(&info["license"]["type"])),
                source: text(&info["repository"]["url"]).or_else(|| text(&info["repository"])),
                authors: text(&info["author"]["name"])
                    .or_else(|| text(&info["author"]))
                    .into_iter()
                    .collect(),
                texts: npm_texts(&directory, &info)?,
            };
            let name = info["name"].as_str().context("npm package name")?;
            self.insert(name, info["version"].as_str().unwrap_or_default(), package);
        }
        Ok(())
    }
    /// Add a prebuilt file. It does not say which packages it contains.
    pub fn prebuilt(&mut self, name: &str) {
        self.insert(name, "(prebuilt)", Package::default());
    }
    pub fn merge(&mut self, record: &Path) -> Result<()> {
        let other: Self = serde_json::from_slice(&fs::read(record)?)?;
        self.0.extend(other.0);
        Ok(())
    }
    pub fn save(&self, record: &Path) -> Result<()> {
        Ok(fs::write(record, serde_json::to_vec(self)?)?)
    }
    fn insert(&mut self, name: &str, version: &str, package: Package) {
        self.0.insert(format!("{name} {version}"), package);
    }
    /// The packages that state no license, in their metadata or in a file.
    fn unknown(&self) -> Vec<&str> {
        // npm has two values that refer to something else than a license.
        let stated = |id: &str| id != "UNLICENSED" && !id.starts_with("SEE LICENSE");
        let unknown = |p: &Package| p.texts.is_empty() && !p.license.as_deref().is_some_and(stated);
        let all = self.0.iter().filter(|(_, p)| unknown(p));
        all.map(|(name, _)| name.as_str()).collect()
    }
    /// Write the license of Powerhouse in Rust and the list of the packages.
    /// Warn about each package without license information.
    pub fn write(&self, directory: &Path, license: &str) -> Result<()> {
        let unknown = self.unknown();
        if !unknown.is_empty() {
            eprintln!(
                "warning: no license information for {}. {THIRD_PARTY} lists them. Check them before you distribute this build.",
                unknown.join(", ")
            );
        }
        let path = directory.join(license);
        if !path.try_exists()? {
            fs::write(path, LICENSE)?;
        }
        fs::write(directory.join(THIRD_PARTY), self.render(license)?)?;
        Ok(())
    }
    fn render(&self, license: &str) -> Result<String> {
        let mut out = format!(
            "This build contains code of Powerhouse in Rust, which is licensed under\n{SDK}. See {license}. Source code: {REPOSITORY}\n\nIt also contains code of the packages below. The build creates this list from\nits dependency graph.\n\n"
        );
        let unknown = self.unknown();
        if !unknown.is_empty() {
            writeln!(out, "NO LICENSE INFORMATION\n\n{}\n", unknown.join("\n"))?;
        }
        out.push_str("PACKAGES\n\n");
        let mut groups = BTreeMap::<&str, Vec<&str>>::new();
        let mut standard = BTreeMap::<usize, Vec<String>>::new();
        for (name, package) in &self.0 {
            if unknown.contains(&name.as_str()) {
                continue;
            }
            let expression = package.license.as_deref().unwrap_or("see the text below");
            writeln!(out, "{name}: {expression}")?;
            if let Some(source) = &package.source {
                writeln!(out, "    {source}")?;
            }
            for text in &package.texts {
                groups.entry(text).or_default().push(name);
            }
            if package.texts.is_empty() && expression != SDK {
                let separator = |c: char| !c.is_ascii_alphanumeric() && !"-.".contains(c);
                let mut indexes: BTreeSet<_> = expression
                    .split(separator)
                    .filter(|word| !["", "AND", "OR", "WITH"].contains(word))
                    .map(|word| STANDARD.iter().position(|(id, _)| *id == word))
                    .map(|index| index.unwrap_or(STANDARD.len()))
                    .collect();
                // One license is enough when the package offers a choice.
                if !expression.contains(" AND ") {
                    indexes = indexes.into_iter().take(1).collect();
                }
                let mut line = format!("{name} ({expression})");
                if !package.authors.is_empty() {
                    write!(line, ", by {}", package.authors.join(", "))?;
                }
                for index in indexes {
                    standard.entry(index).or_default().push(line.clone());
                }
            }
        }
        let mut section = |title: &str, names: &str, text: &str| {
            let line = "=".repeat(78);
            writeln!(out, "\n{line}\n{title}\n\n{names}\n\n{text}")
        };
        for (text, names) in groups {
            section("License text of:", &names.join("\n"), text)?;
        }
        for (index, names) in standard {
            let (title, text) = match STANDARD.get(index) {
                Some((id, text)) => (
                    format!("Packages without a copy of their license. The {id} text is below:"),
                    *text,
                ),
                None => (
                    "Packages without a copy of their license:".into(),
                    "The standard texts are at https://spdx.org/licenses/\n",
                ),
            };
            section(&title, &names.join("\n"), text)?;
        }
        Ok(out)
    }
}

/// A package that comes from its source repository can leave its license at the
/// top of that repository. Its manifest says how far up that is.
fn npm_texts(directory: &Path, info: &Value) -> Result<BTreeSet<String>> {
    let own = texts(directory)?;
    let inner = info["repository"]["directory"].as_str().map(Path::new);
    match inner.filter(|inner| own.is_empty() && directory.ends_with(inner)) {
        Some(inner) => {
            let root = directory.ancestors().nth(inner.components().count());
            // The folders below hold the licenses of other packages.
            texts_within(root.context("repository folder")?, 0)
        }
        None => Ok(own),
    }
}

/// The host target and the version of the compiler.
pub fn compiler() -> Result<(String, String)> {
    let output = Command::new("rustc").arg("-vV").output()?;
    let text = String::from_utf8(output.stdout)?;
    let field = |name: &str| {
        let value = text.lines().find_map(|line| line.strip_prefix(name));
        value.map(str::to_owned).context("missing Rust toolchain")
    };
    Ok((field("host: ")?, field("release: ")?))
}

/// The license files of a package, and of the code that it carries.
fn texts(package: &Path) -> Result<BTreeSet<String>> {
    texts_within(package, 4)
}
fn texts_within(package: &Path, levels: usize) -> Result<BTreeSet<String>> {
    let mut texts = BTreeSet::new();
    let mut pending = vec![(package.to_owned(), 0)];
    while let Some((directory, depth)) = pending.pop() {
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().to_lowercase();
            if entry.file_type()?.is_dir() {
                let other = [
                    "target",
                    "node_modules",
                    "tests",
                    "test",
                    "examples",
                    "benches",
                ];
                if depth < levels && !name.starts_with('.') && !other.contains(&name.as_str()) {
                    pending.push((entry.path(), depth + 1));
                }
            } else if is_license(&name) || directory.ends_with("fonts") && name.ends_with(".txt") {
                let text = String::from_utf8_lossy(&fs::read(entry.path())?).into_owned();
                let lines: Vec<_> = text.lines().map(str::trim_end).collect();
                texts.insert(lines.join("\n").trim_matches('\n').to_owned());
            }
        }
    }
    texts.remove("");
    Ok(texts)
}
fn is_license(name: &str) -> bool {
    let (stem, extension) = name.rsplit_once('.').unwrap_or((name, ""));
    // An extension such as `.mit` or `.0` belongs to the name of the license.
    let code = "rs js mjs cjs ts mts tsx json toml yml yaml html xml py sh c h svg png map";
    let start = [
        "license",
        "licence",
        "copying",
        "copyright",
        "notice",
        "unlicense",
    ];
    !code.split(' ').any(|e| e == extension)
        && (start.iter().any(|s| name.starts_with(s))
            || extension == "license"
            || stem.ends_with("-license")
            || name.ends_with("-license"))
}

#[derive(Deserialize)]
struct Graph {
    packages: Vec<Crate>,
    workspace_members: Vec<String>,
    resolve: Resolve,
}
#[derive(Deserialize)]
struct Crate {
    id: String,
    name: String,
    version: String,
    source: Option<String>,
    license: Option<String>,
    repository: Option<String>,
    authors: Vec<String>,
    manifest_path: PathBuf,
}
#[derive(Deserialize)]
struct Resolve {
    root: Option<String>,
    nodes: Vec<Node>,
}
#[derive(Deserialize)]
struct Node {
    id: String,
    deps: Vec<Dependency>,
}
#[derive(Deserialize)]
struct Dependency {
    pkg: String,
    dep_kinds: Vec<Kind>,
}
#[derive(Deserialize)]
struct Kind {
    kind: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(name: &str, more: &str) -> String {
        format!("[package]\nname = \"{name}\"\nversion = \"1.2.3\"\nedition = \"2024\"\n{more}")
    }
    fn package(directory: &Path, manifest: &str) -> Result<()> {
        fs::create_dir_all(directory.join("src"))?;
        fs::write(directory.join("src/lib.rs"), "")?;
        Ok(fs::write(directory.join("Cargo.toml"), manifest)?)
    }

    #[test]
    fn a_package_in_its_repository_has_the_license_of_the_repository() -> Result<()> {
        let root = tempfile::tempdir()?;
        let inner = root.path().join("packages/shared");
        fs::create_dir_all(&inner)?;
        fs::create_dir_all(root.path().join("packages/other"))?;
        fs::write(root.path().join("LICENSE"), "Shared terms")?;
        fs::write(root.path().join("packages/other/LICENSE"), "Other terms")?;
        let info = |directory| serde_json::json!({"repository":{"directory":directory}});
        let read = |directory| npm_texts(&inner, &info(directory));
        assert_eq!(read("packages/shared")?, ["Shared terms".to_owned()].into());
        assert!(read("packages/elsewhere")?.is_empty());
        fs::write(inner.join("LICENSE"), "Own terms")?;
        assert_eq!(read("packages/shared")?, ["Own terms".to_owned()].into());
        Ok(())
    }

    #[test]
    fn a_list_names_linked_packages_with_their_texts_and_the_unknown_ones() -> Result<()> {
        let root = tempfile::tempdir()?;
        let at = |name: &str| root.path().join(name);
        package(
            &at("app"),
            &manifest(
                "app",
                "[workspace]\n[dependencies]\nopen = { path = \"../open\" }\nbare = { path = \"../bare\" }\n[build-dependencies]\ntool = { path = \"../tool\" }\n",
            ),
        )?;
        package(&at("open"), &manifest("open", "license = \"Zlib\"\n"))?;
        fs::write(at("open/LICENSE-ZLIB"), "Zlib terms\r\n")?;
        package(&at("bare"), &manifest("bare", ""))?;
        package(&at("tool"), &manifest("tool", ""))?;
        let lock = Command::new("cargo")
            .current_dir(at("app"))
            .args(["generate-lockfile", "--offline"])
            .output()?;
        assert!(lock.status.success());

        let mut notices = Notices::default();
        notices.cargo(&at("app"), WASM, &[])?;
        assert_eq!(notices.unknown(), ["bare 1.2.3"]);
        fs::create_dir(at("react"))?;
        fs::write(
            at("react/package.json"),
            r#"{"name":"react","version":"19.0.0","license":"MIT"}"#,
        )?;
        for (name, license) in [("both", "MIT AND Apache-2.0"), ("closed", "UNLICENSED")] {
            fs::create_dir(at(name))?;
            let info = serde_json::json!({"name":name,"version":"1.0.0","license":license});
            fs::write(at(name).join("package.json"), info.to_string())?;
        }
        let npm = [at("react"), at("both"), at("closed")];
        fs::write(at("list.json"), serde_json::to_vec(&npm)?)?;
        notices.npm(&at("list.json"))?;

        // A prebuilt part keeps its list for the build that includes it.
        notices.save(&at(RECORD))?;
        let mut site = Notices::default();
        site.merge(&at(RECORD))?;
        site.write(root.path(), "LICENSE.txt")?;
        assert_eq!(fs::read_to_string(at("LICENSE.txt"))?, LICENSE);
        let list = fs::read_to_string(at(THIRD_PARTY))?;
        assert!(list.contains("NO LICENSE INFORMATION\n\nbare 1.2.3\nclosed 1.0.0\n\nPACKAGES"));
        assert!(list.contains("\nopen 1.2.3: Zlib\n"));
        assert!(list.contains("open 1.2.3\n\nZlib terms\n"));
        assert!(list.contains("\nreact 19.0.0: MIT\n"));
        for (heading, end) in [("MIT", "Permission is"), ("Apache-2.0", "Apache License")] {
            let (_, section) = list
                .split_once(&format!("{heading} text is below:"))
                .unwrap();
            let (names, _) = section.split_once(end).unwrap();
            assert!(
                names.contains("\nboth 1.0.0 (MIT AND Apache-2.0)\n"),
                "{names}"
            );
        }
        assert!(list.contains("\nRust standard library"));
        assert!(list.contains("\nreact 19.0.0 (MIT)\n\nPermission is hereby granted"));
        assert!(
            !list.contains("tool") && !list.contains("app 1.2.3"),
            "{list}"
        );
        Ok(())
    }

    /// Every dependency of the port states a license.
    #[test]
    fn the_desktop_application_has_no_package_without_a_license() -> Result<()> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut notices = Notices::default();
        notices.cargo(&root.join("../ph-window"), &compiler()?.0, &[])?;
        notices.cargo(&root.join("../ph-desktop"), &compiler()?.0, &[])?;
        notices.cargo(&root.join("../ph-connect-worker"), WASM, &[])?;
        assert_eq!(notices.unknown(), Vec::<&str>::new());
        let list = notices.render("LICENSE.txt")?;
        for package in [
            "ph-window 0.1.0: AGPL-3.0-only",
            "axum 0.8",
            "egui 0.",
            "graphiql 4.1.2: MIT",
            // The font and a part of the icons of ph-desktop.
            "@fontsource-variable/inter 5.3.0: OFL-1.1",
            "lucide-react 1.16.0: ISC",
        ] {
            assert!(list.contains(package), "{package}");
        }
        Ok(())
    }
}
