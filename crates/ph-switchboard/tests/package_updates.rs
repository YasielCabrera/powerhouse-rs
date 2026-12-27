//! New versions of a package with a processor, while people edit.
use crate::group::{Group, LIMIT, User, until};
use anyhow::{Context, Result, ensure};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_runtime::Approved;
use ph_switchboard::{
    Config, Switchboard,
    sdk::{Action, system_models::DRIVE},
};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
};

const EDIT: &str = "mutation($id:String!,$actions:[JSONObject!]!){mutateDocumentAsync(documentIdentifier:$id,actions:$actions)}";
const RELOAD: &str = "mutation{Packages{reloadPackages{name}}}";
const INSTALL: &str = r#"mutation{Packages{installPackage(name:"notes"){package{version}}}}"#;

/// The versions of a package whose processor writes each goal to one file.
struct Notes(PathBuf);
impl Notes {
    /// `start` runs when the code is loaded.
    fn version(&self, version: &str, options: &Value, start: &str) -> Result<Approved> {
        let folder = self.0.join(format!("notes-{version}"));
        std::fs::create_dir_all(&folder)?;
        let (output, version_text) = (json!(self.0.join("goals.txt")), json!(version));
        let source = format!(
            r#"import {{ appendFileSync }} from "node:fs";
            {start}
            const tell = (what: unknown) =>
              appendFileSync({output}, JSON.stringify([{version_text}, what]) + "\n");
            export const processorFactory = () => () => [{{
              filter: {{ documentType: ["lab/sprint"], scope: ["global"] }},
              processor: {{
                async onOperations(operations: any[]) {{
                  for (const item of operations) tell(item.operation.action.input.goal);
                }},
                async onDisconnect() {{}},
                async clear() {{ tell("clear"); }},
              }},
            }}];"#
        );
        std::fs::write(folder.join("entry.ts"), source)?;
        let mut package = PackageManifest::new("notes");
        package
            .artifacts
            .push(Artifact::capture(&folder, "entry.ts")?);
        package.extensions.push(ExtensionEntry {
            kind: "processor".into(),
            export: "processorFactory".into(),
            path: "entry.ts".into(),
            options: options.clone(),
        });
        let manifest = folder.join("powerhouse.json");
        std::fs::write(&manifest, serde_json::to_vec(&package)?)?;
        let mut approved = Approved::local(&manifest);
        approved.version = Some(version.into());
        approved.digest = Some(ph_packages::verify(&manifest)?.digest()?);
        Ok(approved)
    }
    /// The version and the goal of each delivery, in their order.
    fn told(&self) -> Vec<(String, String)> {
        let text = std::fs::read_to_string(self.0.join("goals.txt")).unwrap_or_default();
        let whole = text.rsplit_once('\n').map_or("", |(lines, _)| lines);
        let lines = whole.lines().map(serde_json::from_str);
        lines.map(Result::unwrap).collect()
    }
    /// The goals that this version got.
    fn goals(&self, version: &str) -> Vec<String> {
        let own = self.told().into_iter().filter(|(by, _)| by == version);
        own.map(|(_, goal)| goal).collect()
    }
}

/// Servers with one store, and the settings file of each.
struct Servers<'a> {
    admin: &'a User,
    urls: Vec<String>,
    settings: Vec<PathBuf>,
    notes: Notes,
    file: String,
    edits: AtomicUsize,
}
impl Servers<'_> {
    /// Edit on one server after the other.
    async fn edit(&self) -> Result<()> {
        let number = self.edits.fetch_add(1, SeqCst);
        let goal = Action::new("SET_GOAL", json!({"goal":number.to_string()}));
        let url = &self.urls[number % self.urls.len()];
        let edit = json!({"id":self.file,"actions":[goal]});
        self.admin.ask(url, EDIT, edit).await?;
        Ok(())
    }
    /// All goals up to now. Two servers can take two edits in another order.
    fn all(&self) -> Vec<String> {
        sorted((0..self.edits.load(SeqCst)).map(|n| n.to_string()))
    }
    async fn approve(&self, version: &Approved) -> Result<()> {
        for (file, url) in self.settings.iter().zip(&self.urls) {
            let mut settings: Value = serde_json::from_slice(&std::fs::read(file)?)?;
            settings["node"]["catalog"] = json!([version]);
            std::fs::write(file, settings.to_string())?;
            self.admin.ask(url, RELOAD, json!({})).await?;
        }
        Ok(())
    }
    /// Install this version while somebody edits. The answer of the server.
    async fn install(&self, version: &Approved) -> Result<Value> {
        self.approve(version).await?;
        let done = AtomicBool::new(false);
        let edits = async {
            while !done.load(SeqCst) {
                self.edit().await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        let install = async {
            let answer = self.admin.answer(&self.urls[0], INSTALL, json!({})).await;
            done.store(true, SeqCst);
            answer
        };
        let (_, answer) = tokio::try_join!(edits, install)?;
        // Every server has the version, or none will.
        self.edit().await?;
        Ok(answer)
    }
}
fn sorted(goals: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut goals: Vec<_> = goals.into_iter().collect();
    goals.sort();
    goals
}

async fn updates(servers: &Servers<'_>) -> Result<()> {
    let notes = &servers.notes;
    let has = async |version: &str, goals: &dyn Fn() -> Vec<String>| {
        let what = format!("version {version} did not get every goal");
        let arrived = until(&what, async || Ok(goals().len() >= servers.all().len())).await;
        arrived.with_context(|| format!("{:?}", notes.told()))
    };
    for version in ["1", "2"] {
        let answer = servers
            .install(&notes.version(version, &json!({}), "")?)
            .await?;
        ensure!(answer["errors"].is_null(), "{answer}");
        let goals = || notes.told().into_iter().map(|(_, goal)| goal).collect();
        has(version, &goals).await?;
        // Each one arrived once, in both versions together.
        assert_eq!(sorted(goals()), servers.all());
        servers.edit().await?;
        has(version, &goals).await?;
    }
    let told = notes.told();
    let first = told.iter().position(|(version, _)| version == "2");
    let first = first.context("the new version got nothing")?;
    assert!(told[first..].iter().all(|(version, _)| version == "2"));

    // An author asks for a rebuild with another revision.
    let rebuilt = json!({"revision":"2"});
    let answer = servers.install(&notes.version("3", &rebuilt, "")?).await?;
    ensure!(answer["errors"].is_null(), "{answer}");
    let goals = || notes.goals("3").into_iter().skip(1).collect();
    has("3", &goals).await?;
    assert_eq!(notes.goals("3")[0], "clear");
    assert_eq!(sorted(goals()), servers.all());

    // Its code does not load, so the version before goes on.
    let broken = notes.version("4", &rebuilt, r#"throw new Error("no table");"#)?;
    let answer = servers.install(&broken).await?;
    ensure!(answer["errors"].is_array(), "{answer}");
    has("3", &goals).await?;
    assert_eq!(sorted(goals()), servers.all());

    // The same revision goes on, also after an update that failed.
    let answer = servers.install(&notes.version("5", &rebuilt, "")?).await?;
    ensure!(answer["errors"].is_null(), "{answer}");
    let goals = || {
        let both = notes.goals("3").into_iter().chain(notes.goals("5"));
        both.skip(1).collect()
    };
    has("5", &goals).await?;
    assert_eq!(sorted(goals()), servers.all());
    ensure!(!notes.goals("5").is_empty());
    Ok(())
}
async fn file(admin: &User, url: &str) -> Result<String> {
    admin.create(url, DRIVE).await?;
    admin.create(url, "lab/sprint").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_processor_goes_on_in_the_next_version_of_its_package() -> Result<()> {
    let root = dunce::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))?;
    // The package needs the npm modules of the checkout.
    let folder = tempfile::tempdir_in(root.join("target"))?;
    let admin = User::new("0x00000000000000000000000000000000000000a1");
    let path = folder.path().join("settings.json");
    let settings = json!({
        "server": {"port": 0, "requestSeconds": LIMIT.as_secs()},
        "node": {"dataDir": "data", "examples": true, "catalog": []},
        "authorization": {"policy": "ADMIN_ONLY", "admins": [admin.address]},
    });
    std::fs::write(&path, settings.to_string())?;
    let config = Config::load(&path)?;
    config.node.credentials()?.grant(&admin.claims(), None)?;
    let server = Box::pin(Switchboard::start(config)).await?;
    let url = server.url().to_owned();
    let servers = Servers {
        file: file(&admin, &url).await?,
        admin: &admin,
        urls: vec![url],
        settings: vec![path],
        notes: Notes(folder.path().to_owned()),
        edits: AtomicUsize::new(0),
    };
    Box::pin(updates(&servers)).await?;
    server.stop().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_processor_goes_on_in_the_next_version_on_two_servers() -> Result<()> {
    let group = Group::new().await?;
    let ((_first, a), (_second, b)) =
        tokio::try_join!(group.start_as("a", "all"), group.start_as("b", "all"))?;
    let folder = group.folder.path();
    let servers = Servers {
        file: file(&group.admin, &a).await?,
        admin: &group.admin,
        urls: vec![a, b],
        settings: ["a", "b"]
            .map(|name| folder.join(name).join("settings.json"))
            .into(),
        notes: Notes(folder.to_owned()),
        edits: AtomicUsize::new(0),
    };
    Box::pin(updates(&servers)).await
}
