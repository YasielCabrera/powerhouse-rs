//! `ph-rs package add` for packages with the shapes that authors publish: an
//! import of the own name, code that cannot load, peers that do not match and
//! models of the earlier format. The registry is local.
use crate::registry;

use anyhow::{Context, Result, ensure};
use registry::{Project, Server, registry};
use serde_json::{Value, json};

const NOTES: &str = include_str!("fixtures/notes.js");
const PIECE: &str = "export default { actions: () => ({}), triggers: () => ({}) };";
const EARLIER: &str = r#"
    export const Todo = { reducer: (state) => state, actions: {}, utils: {}, documentModel: { global: { id: "team/todo" } } };
"#;

fn notes(name: &str) -> String {
    NOTES
        .replace("TITLE", name)
        .replace("import { words } from \"@team/words\";", "")
        .replace("words[0]", "\"first\"")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_package_imports_itself_by_name_without_a_second_copy() -> Result<()> {
    let mut registry = registry()?;
    // Node finds this file through the exports, and a relative import directly.
    let models = format!(
        "import {{ box }} from '@team/own/box';\nimport {{ box as same }} from './files-box.js';\nif (box !== same) throw Error('two copies');\n{}",
        notes("own")
    );
    let files = [
        ("models.js", models.as_str()),
        ("files-box.js", "export const box = {};"),
    ];
    let exports = json!({"exports": {"./document-models": "./models.js", "./box": {"import": "./files-box.js"}}});
    registry.publish("@team/own", "1.0.0", exports, &files)?;
    // A package without exports gives all its files.
    let models = models.replace("@team/own/box", "@team/plain/files-box.js");
    let files = [("models.js", models.as_str()), files[1]];
    registry.publish("@team/plain", "1.0.0", json!({"main": "models.js"}), &files)?;
    // Node refuses a name that the exports do not have.
    let models = models.replace("@team/plain/files-box.js", "@team/closed/other");
    let files = [("models.js", models.as_str()), files[1]];
    let exports = json!({"exports": {"./document-models": "./models.js"}});
    registry.publish("@team/closed", "1.0.0", exports, &files)?;

    let project = Project::new(&registry)?;
    let error = project.refused(&["@team/closed"])?;
    ensure!(error.contains("'./other' is not defined by"), "{error}");
    project.add(&["@team/plain"])?;
    let project = Project::new(&registry)?;
    let added = project.add(&["--at-start", "@team/own"])?;
    assert_eq!(added["missing"], json!([]));
    let server = Server::open_project(&project)?;
    let created = server.create().await?;
    assert_eq!(
        created["data"]["Notes"]["createDocument"]["state"]["global"]["text"], "first",
        "{created}"
    );
    Ok(())
}

#[test]
fn a_part_that_cannot_load_is_left_out_and_named() -> Result<()> {
    let mut registry = registry()?;
    let models = notes("parts");
    let files = [
        ("models.js", models.as_str()),
        (
            "processors.js",
            "import { ui } from '@team/undeclared/ui'; export const processorFactory = () => ui;",
        ),
        (
            "pieces.js",
            "export const pieces = [{name:'good',entry:'good.js'},{name:'bad',entry:'bad.js'}];",
        ),
        ("good.js", PIECE),
        ("bad.js", "throw Error('no display');"),
    ];
    let meta = json!({"exports": {"./document-models": "./models.js", "./processors": "./processors.js", "./pieces": "./pieces.js"}});
    registry.publish("@team/parts", "1.0.0", meta, &files)?;
    // The models of this one need the package that is not declared.
    let models = format!("import '@team/undeclared';{models}");
    let meta = json!({"exports": {"./document-models": "./models.js"}});
    registry.publish("@team/broken", "1.0.0", meta, &[("models.js", &models)])?;

    let project = Project::new(&registry)?;
    let args = ["package", "add", "--registry", &registry.url, "@team/parts"];
    let (ok, out, err) = project.run(&args)?;
    ensure!(ok, "{err}");
    let added: Value = serde_json::from_str(&out)?;
    let expected = json!([
        {"part": "processors", "reason": "the code imports @team/undeclared/ui, but the package.json of @team/parts does not declare @team/undeclared"},
        {"part": "piece bad", "reason": "no display"},
    ]);
    assert_eq!(added["missing"], expected);
    assert_eq!(added["models"][0]["id"], "team/notes");
    assert_eq!(added["extensions"].as_array().map(Vec::len), Some(1));
    ensure!(
        err.contains("without its processors")
            && err.contains("without its piece bad")
            && !err.contains("--force"),
        "{err}"
    );
    // Somebody who looks later sees it too.
    let (ok, out, err) = project.run(&["list"])?;
    ensure!(ok, "{err}");
    let list: Value = serde_json::from_str(&out)?;
    assert_eq!(list[0]["missing"], expected);
    // A second run gives the same files.
    assert_eq!(project.add(&["@team/parts"])?["digest"], added["digest"]);

    // What somebody asks for by its name must load.
    let error = project.refused(&["--piece", "default", "@team/parts"])?;
    ensure!(!error.contains("approve @team/parts"), "{error}");
    let error = project.refused(&["@team/broken"])?;
    ensure!(
        error.contains("does not declare @team/undeclared"),
        "{error}"
    );
    Ok(())
}

#[test]
fn models_of_the_earlier_format_are_named() -> Result<()> {
    let mut registry = registry()?;
    let meta = json!({"exports": {"./document-models": "./models.js"}});
    let files = [("models.js", EARLIER)];
    registry.publish("@team/earlier", "1.0.0", meta.clone(), &files)?;
    let both = notes("both") + EARLIER;
    registry.publish("@team/both", "1.0.0", meta, &[("models.js", &both)])?;
    let project = Project::new(&registry)?;
    let error = project.refused(&["@team/earlier"])?;
    ensure!(
        error.contains("document models of the earlier format only: team/todo"),
        "{error}"
    );
    ensure!(!project.path("ph-packages/catalog.json").exists());
    let added = project.add(&["@team/both"])?;
    assert_eq!(added["models"].as_array().map(Vec::len), Some(1));
    assert_eq!(added["missing"][0]["part"], "document model team/todo");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn peers_that_do_not_match_give_a_warning() -> Result<()> {
    let mut registry = registry()?;
    let index = [("index.js", "export {};")];
    for version in ["1.0.0", "2.0.0"] {
        registry.publish("@team/base", version, json!({}), &index)?;
    }
    let peer = json!({"peerDependencies": {"@team/base": "^2.0.0"}});
    registry.publish("@team/ui", "1.0.0", peer.clone(), &index)?;
    let mut wrong = peer;
    wrong["testIntegrity"] = json!(format!("sha512-{}==", "A".repeat(86)));
    registry.publish("@team/changed-ui", "1.0.0", wrong, &index)?;
    // No package has this theme or its colors as a dependency, only as a peer.
    registry.publish("@team/colors", "1.0.0", json!({}), &index)?;
    let theme = json!({"peerDependencies": {"@team/colors": "^1.0.0"}});
    let uses = [("index.js", "import '@team/colors';")];
    registry.publish("@team/theme", "1.0.0", theme, &uses)?;
    let themed = json!({"peerDependencies": {"@team/theme": "^1.0.0"}});
    let uses = [("index.js", "import '@team/theme';")];
    registry.publish("@team/themed", "1.0.0", themed, &uses)?;
    let models = "import 'UI';\nimport '@team/themed';\n".to_owned() + &notes("peers");
    for (name, ui) in [
        ("@team/peers", "@team/ui"),
        ("@team/unsafe", "@team/changed-ui"),
    ] {
        // The code does not import the first one, as in many real packages.
        let dependencies = json!({"@team/base": "1.0.0", ui: "1.0.0", "@team/themed": "1.0.0"});
        let meta = json!({
            "exports": {"./document-models": "./models.js"},
            "dependencies": dependencies,
        });
        let models = models.replace("UI", ui);
        registry.publish(name, "1.0.0", meta, &[("models.js", &models)])?;
    }
    let project = Project::new(&registry)?;
    let add = ["package", "add", "--registry", &registry.url];
    let args = [&add[..], &["--at-start", "@team/peers"]].concat();
    let (ok, out, err) = project.run(&args)?;
    ensure!(
        ok && err.contains("npm installs them with --force") && err.contains("@team/base"),
        "{err}"
    );
    let added: Value = serde_json::from_str(&out)?;
    assert_eq!(added["models"][0]["id"], "team/notes");
    // The mode for peers accepts no file with another integrity.
    let error = project.refused(&["@team/unsafe"])?;
    ensure!(error.contains("EINTEGRITY"), "{error}");
    // The server loads the installed copy, and that has every peer.
    let server = Server::open_project(&project)?;
    let created = server.create().await?;
    let document = &created["data"]["Notes"]["createDocument"];
    assert_eq!(document["state"]["global"]["text"], "first", "{created}");
    Ok(())
}

#[test]
fn a_plain_npm_registry_answers_for_a_package() -> Result<()> {
    let mut registry = registry()?;
    registry.notes("1.1.0", "new")?;
    let project = Project::new(&registry)?;
    let ask = |args: &[&str]| {
        let own = [
            "registry",
            "--registry",
            &registry.url,
            "--token-env",
            "TEAM_TOKEN",
        ];
        project.run(&[&own, args].concat())
    };
    let (ok, out, err) = ask(&["info", "@team/notes"])?;
    ensure!(ok, "{err}");
    let info: Value = serde_json::from_str(&out)?;
    assert_eq!(info["version"], "1.1.0");
    assert_eq!(info["versions"], json!(["1.0.0", "1.1.0"]));
    assert_eq!(info["distTags"]["latest"], "1.1.0");
    let (ok, _, err) = ask(&["info", "@team/absent"])?;
    ensure!(!ok && err.contains("has no package @team/absent"), "{err}");
    let (ok, _, err) = ask(&["search", "notes"])?;
    ensure!(!ok && err.contains("has no Powerhouse catalogue"), "{err}");
    let lock = project.path("notes.lock.json");
    let lock = lock.to_str().context("path")?;
    ensure!(ask(&["lock", "@team/notes@1.0.0", "-o", lock])?.0);
    let (ok, out, err) = ask(&["outdated", lock])?;
    ensure!(ok, "{err}");
    let outdated: Value = serde_json::from_str(&out)?;
    assert_eq!(outdated["update"], "1.1.0");
    Ok(())
}
