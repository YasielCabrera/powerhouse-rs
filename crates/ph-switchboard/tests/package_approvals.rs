//! The operator approves a package in a file, and an administrator installs
//! it. The server reads the file again without a restart.
use anyhow::{Context, Result, ensure};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_runtime::{AppKey, Approved, Claims, now};
use ph_switchboard::{Config, Switchboard};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

const ADMIN: &str = "0x0000000000000000000000000000000000001234";

struct Site {
    folder: tempfile::TempDir,
    token: String,
}
impl Site {
    fn new() -> Result<Self> {
        let root = dunce::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))?;
        let site = Self {
            // The package needs the npm modules of the checkout.
            folder: tempfile::tempdir_in(root.join("target"))?,
            token: String::new(),
        };
        site.approve(&[], &[])?;
        let key = AppKey::generate();
        let claims = Claims {
            address: ADMIN.into(),
            app_key: key.did().into(),
            network_id: "eip155".into(),
            chain_id: 1,
            expires_at: None,
        };
        site.config()?.node.credentials()?.grant(&claims, None)?;
        let token = key.bearer(ADMIN, "eip155", 1, now(), 180, None)?;
        Ok(Self { token, ..site })
    }
    fn path(&self, name: &str) -> PathBuf {
        self.folder.path().join(name)
    }
    fn config(&self) -> Result<Config> {
        Config::load(&self.path("settings.json"))
    }
    /// What an operator writes to the settings file.
    fn approve(&self, catalog: &[&Approved], packages: &[&Path]) -> Result<()> {
        let settings = json!({
            "node": {"dataDir": "data", "examples": false, "catalog": catalog, "packages": packages},
            "server": {"port": 0},
            "authorization": {"policy": "ADMIN_ONLY", "admins": [ADMIN]},
        });
        std::fs::write(self.path("settings.json"), settings.to_string())?;
        Ok(())
    }
    /// A package whose subgraph gives this answer.
    fn package(&self, name: &str, version: &str, kind: &str) -> Result<Approved> {
        let folder = self.path(&format!("{name}-{version}"));
        std::fs::create_dir(&folder)?;
        let source = format!(
            r#"import {{ BaseSubgraph }} from "@powerhousedao/reactor-api";
            import {{ parse }} from "graphql";
            export class Entry extends BaseSubgraph {{
              name = "{name}";
              typeDefs = parse("type Query {{ {name}: String! }}");
              resolvers = {{ Query: {{ {name}: () => "{version}" }} }};
            }}"#
        );
        std::fs::write(folder.join("entry.ts"), source)?;
        let mut package = PackageManifest::new(name);
        package
            .artifacts
            .push(Artifact::capture(&folder, "entry.ts")?);
        package.extensions.push(ExtensionEntry {
            kind: kind.into(),
            export: "Entry".into(),
            path: "entry.ts".into(),
            options: match kind {
                "piece" => json!({"name": name, "version": version}),
                _ => json!({}),
            },
        });
        let manifest = folder.join("powerhouse.json");
        std::fs::write(&manifest, serde_json::to_vec(&package)?)?;
        let mut approved = Approved::local(&manifest);
        approved.version = Some(version.into());
        approved.digest = Some(ph_packages::verify(&manifest)?.digest()?);
        Ok(approved)
    }
    async fn send(&self, server: &Switchboard, query: &str, signed: bool) -> Result<Value> {
        let mut request = reqwest::Client::new()
            .post(format!("{}/graphql", server.url()))
            .json(&json!({ "query": query }));
        if signed {
            request = request.header("authorization", &self.token);
        }
        Ok(request.send().await?.json().await?)
    }
    async fn ask(&self, server: &Switchboard, query: &str) -> Result<Value> {
        let answer = self.send(server, query, true).await?;
        ensure!(answer["errors"].is_null(), "{answer}");
        Ok(answer["data"].clone())
    }
    async fn refused(&self, server: &Switchboard, query: &str) -> Result<(String, String)> {
        let answer = self.send(server, query, true).await?;
        let error = &answer["errors"][0];
        let text = |value: &Value| value.as_str().map(str::to_owned);
        Ok((
            text(&error["extensions"]["code"]).with_context(|| answer.to_string())?,
            text(&error["message"]).context("message")?,
        ))
    }
}

const RELOAD: &str = "mutation{Packages{reloadPackages{name version installed}}}";
fn install(name: &str) -> String {
    format!(r#"mutation{{Packages{{installPackage(name:"{name}"){{package{{version}}}}}}}}"#)
}

#[tokio::test]
async fn an_approval_applies_without_a_restart_and_survives_one() -> Result<()> {
    let site = Site::new()?;
    let server = Box::pin(Switchboard::start(site.config()?)).await?;

    let (code, message) = site.refused(&server, &install("notes")).await?;
    assert_eq!(code, "BAD_USER_INPUT");
    ensure!(message.contains("ph-rs package add notes"), "{message}");

    let old = site.package("notes", "1", "subgraph")?;
    site.approve(&[&old], &[])?;
    // The file alone changes nothing, and only an administrator reads it again.
    let (_, message) = site.refused(&server, &install("notes")).await?;
    ensure!(message.contains("PackageNotApprovedError"), "{message}");
    let answer = site.send(&server, RELOAD, false).await?;
    ensure!(answer["errors"].is_array(), "{answer}");
    let (_, message) = site.refused(&server, &install("notes")).await?;
    ensure!(message.contains("PackageNotApprovedError"), "{message}");

    let state = |version: &str, installed: bool| {
        json!({"Packages": {"reloadPackages": [
            {"name": "notes", "version": version, "installed": installed},
        ]}})
    };
    assert_eq!(site.ask(&server, RELOAD).await?, state("1", false));
    site.ask(&server, &install("notes")).await?;
    assert_eq!(site.ask(&server, "{notes}").await?, json!({"notes": "1"}));
    // The same package is installed only once, as in TypeScript.
    let (_, message) = site.refused(&server, &install("notes")).await?;
    ensure!(
        message.contains("PackageAlreadyInstalledError"),
        "{message}"
    );

    let new = site.package("notes", "2", "subgraph")?;
    site.approve(&[&new], &[])?;
    assert_eq!(site.ask(&server, RELOAD).await?, state("2", false));
    assert_eq!(site.ask(&server, "{notes}").await?, json!({"notes": "1"}));
    site.ask(&server, &install("notes")).await?;
    assert_eq!(site.ask(&server, "{notes}").await?, json!({"notes": "2"}));
    server.stop().await?;

    let server = Box::pin(Switchboard::start(site.config()?)).await?;
    assert_eq!(site.ask(&server, "{notes}").await?, json!({"notes": "2"}));
    assert_eq!(site.ask(&server, RELOAD).await?, state("2", true));
    server.stop().await
}

#[tokio::test]
async fn an_approval_that_is_not_valid_changes_nothing() -> Result<()> {
    let site = Site::new()?;
    let notes = site.package("notes", "1", "subgraph")?;
    site.approve(&[&notes], &[])?;
    let server = Box::pin(Switchboard::start(site.config()?)).await?;

    std::fs::write(site.path("settings.json"), "{")?;
    ensure!(
        site.send(&server, RELOAD, true).await?["errors"].is_array(),
        "half a file"
    );
    let mut wrong = site.package("other", "1", "subgraph")?;
    wrong.digest = notes.digest.clone();
    site.approve(&[&notes, &wrong], &[])?;
    ensure!(
        site.send(&server, RELOAD, true).await?["errors"].is_array(),
        "wrong digest"
    );

    // The approvals of the start are still there.
    site.ask(&server, &install("notes")).await?;
    let (_, message) = site.refused(&server, &install("other")).await?;
    ensure!(message.contains("PackageNotApprovedError"), "{message}");
    server.stop().await
}

#[tokio::test]
async fn a_piece_needs_a_restart_and_the_error_says_so() -> Result<()> {
    let site = Site::new()?;
    let server = Box::pin(Switchboard::start(site.config()?)).await?;
    let hello = site.package("hello", "1", "piece")?;
    site.approve(&[&hello], &[])?;
    site.ask(&server, RELOAD).await?;
    let (code, message) = site.refused(&server, &install("hello")).await?;
    assert_eq!(code, "BAD_USER_INPUT");
    ensure!(message.contains("restart the server"), "{message}");
    ensure!(message.contains("--at-start"), "{message}");
    let list = site
        .ask(&server, "{Packages{installedPackages{name}}}")
        .await?;
    assert_eq!(list["Packages"]["installedPackages"], json!([]));

    // `ph-rs package add` approves such a package for the next start.
    site.approve(&[], &[&hello.manifest])?;
    site.ask(&server, RELOAD).await?;
    let (code, message) = site.refused(&server, &install("hello")).await?;
    assert_eq!(code, "BAD_USER_INPUT");
    ensure!(message.contains("Restart the server"), "{message}");
    server.stop().await
}

#[tokio::test]
async fn a_package_of_the_start_leaves_with_a_restart() -> Result<()> {
    let site = Site::new()?;
    let notes = site.package("notes", "1", "subgraph")?;
    site.approve(&[], &[&notes.manifest])?;
    let server = Box::pin(Switchboard::start(site.config()?)).await?;
    let remove = r#"mutation{Packages{uninstallPackage(name:"notes")}}"#;
    let (code, message) = site.refused(&server, remove).await?;
    assert_eq!(code, "BAD_USER_INPUT");
    ensure!(message.contains("restart the server"), "{message}");
    assert_eq!(site.ask(&server, "{notes}").await?, json!({"notes": "1"}));
    server.stop().await
}
