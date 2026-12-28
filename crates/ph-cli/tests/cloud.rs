//! `ph-rs cloud` with a false `wrangler`, which records its calls. The tests of
//! the Worker run the real one.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

pub const ADMIN: &str = "0x00000000000000000000000000000000000012aB";
const PACKAGE: &str = "node_modules/@powerhousedao/ph-worker/package.json";
const LIST: &str = "secret list --format json";
const BUCKET: &str = "r2 bucket lifecycle list notes-files";
const STATUS: &str = "deployments status --json";
const UPLOAD: &str = "deploy --domain docs.example.org";

pub struct Cloud {
    folder: tempfile::TempDir,
    /// Everything that the commands printed.
    pub printed: String,
    /// A key in the environment.
    key: String,
}
impl Cloud {
    pub fn new() -> Result<Self> {
        let folder = tempfile::tempdir()?;
        let bin = folder.path().join("bin");
        fs::create_dir(&bin)?;
        let script = include_str!("fixtures/wrangler.mjs");
        fs::write(bin.join("wrangler.mjs"), script)?;
        let script = include_str!("fixtures/platform.mjs");
        fs::write(bin.join("platform.mjs"), script)?;
        for (name, script) in [
            ("wrangler", "wrangler.mjs\""),
            ("vercel", "platform.mjs\" vercel"),
            ("gcloud", "platform.mjs\" gcloud"),
            ("fly", "platform.mjs\" fly"),
        ] {
            if cfg!(windows) {
                let text = format!("@node \"%~dp0{script} %*\r\n");
                fs::write(bin.join(format!("{name}.cmd")), text)?;
                continue;
            }
            let text = format!("#!/bin/sh\nexec node \"$(dirname \"$0\")/{script} \"$@\"\n");
            fs::write(bin.join(name), text)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = fs::Permissions::from_mode(0o755);
                fs::set_permissions(bin.join(name), mode)?;
            }
        }
        fs::write(folder.path().join("server.tgz"), "a package")?;
        Ok(Self {
            folder,
            printed: String::new(),
            key: String::new(),
        })
    }
    pub fn path(&self, name: &str) -> PathBuf {
        self.folder.path().join("notes").join(name)
    }
    pub fn read(&self, name: &str) -> Result<String> {
        fs::read_to_string(self.path(name)).with_context(|| name.to_owned())
    }
    /// `ph-rs cloud ARGS notes`, with these lines as the answers.
    pub fn run(
        &mut self,
        args: &[&str],
        answers: &str,
        fail: &str,
    ) -> Result<Result<Value, String>> {
        let path = std::env::var_os("PATH").context("PATH")?;
        let own = std::iter::once(self.folder.path().join("bin"));
        let path = std::env::join_paths(own.chain(std::env::split_paths(&path)))?;
        let mut child = Command::new(env!("CARGO_BIN_EXE_ph-rs"))
            .current_dir(self.folder.path())
            .arg("cloud")
            .args(args)
            .arg("notes")
            .env("PATH", path)
            .env("FAIL", fail)
            // The file with the copy wins over it.
            .env("PH_RENOWN_PRIVATE_KEY", &self.key)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        // A command that asks nothing can end before this.
        let _ = child
            .stdin
            .take()
            .context("input")?
            .write_all(answers.as_bytes());
        let output = child.wait_with_output()?;
        let (out, err) = (
            String::from_utf8(output.stdout)?,
            String::from_utf8(output.stderr)?,
        );
        self.printed += &(out.clone() + &err);
        Ok(if output.status.success() {
            Ok(serde_json::from_str(&out).with_context(|| err)?)
        } else {
            Err(err)
        })
    }
    pub fn done(&mut self, args: &[&str], answers: &str) -> Result<Value> {
        self.run(args, answers, "")?.map_err(anyhow::Error::msg)
    }
    pub fn refused(&mut self, args: &[&str], reason: &str) -> Result<()> {
        let error = self.run(args, "", "")?.err().context("no error")?;
        ensure!(error.contains(reason), "{error}");
        Ok(())
    }
    /// The calls since the last time.
    pub fn calls(&self) -> Result<Vec<String>> {
        let file = self.folder.path().join("bin/calls.jsonl");
        let text = fs::read_to_string(&file).unwrap_or_default();
        let _ = fs::remove_file(file);
        text.lines()
            .map(|line| Ok(serde_json::from_str(line)?))
            .collect()
    }
    fn account(&self) -> Result<Value> {
        let text = fs::read(self.folder.path().join("bin/account.json"))?;
        Ok(serde_json::from_slice(&text)?)
    }
}
/// The signing key in a file of secrets.
pub fn key(text: &str) -> Result<String> {
    let (_, value) = text
        .split_once("PH_RENOWN_PRIVATE_KEY='")
        .context("no key")?;
    Ok(value.split('\'').next().unwrap_or_default().to_owned())
}
/// The folder of the project becomes a repository of Git.
pub fn repository(cloud: &Cloud) -> Result<()> {
    let git = Command::new("git")
        .args(["init", "--quiet"])
        .arg(cloud.path("."))
        .status()?;
    ensure!(git.success(), "git init");
    Ok(())
}
pub fn private(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(path)?.permissions().mode() & 0o777;
        ensure!(mode == 0o600, "{} has {mode:o}", path.display());
    }
    let ignored = Command::new("git")
        .current_dir(path.parent().context("folder")?)
        .args(["check-ignore", "--quiet", "--no-index"])
        .arg(path)
        .status()?;
    ensure!(ignored.success(), "Git would take {}", path.display());
    Ok(())
}

#[test]
fn a_deployment_takes_only_a_site_that_fits() -> Result<()> {
    let mut cloud = Cloud::new()?;
    let answers = format!("docs.example.org\n{ADMIN}\n");
    cloud.done(&["init", "--server", "server.tgz"], &answers)?;
    fs::create_dir_all(cloud.path(PACKAGE).parent().context("folder")?)?;
    fs::write(cloud.path(PACKAGE), r#"{"version":"0.1.0"}"#)?;
    let config = cloud.read("wrangler.jsonc")?;
    let connect = r#""server": { "connect": { "bundle": "site.zip" },"#;
    fs::write(
        cloud.path("wrangler.jsonc"),
        config.replace("\"server\": {", connect),
    )?;
    let source = cloud.folder.path().join("site");
    fs::create_dir(&source)?;
    fs::write(
        source.join("index.html"),
        "<script src=\"/main.js\"></script>",
    )?;
    fs::write(source.join("main.js"), "start()")?;
    let models = |digest: &str| {
        let pin =
            json!({"id": "powerhouse/reactor-drive", "version": 1, "definitionSha256": digest});
        json!({"formatVersion": 1, "models": [pin]}).to_string()
    };
    let archive = cloud.path("site.zip");
    ph_connect::pack(&source, &archive)?;
    let pack = |models: String| -> Result<()> {
        fs::write(source.join("powerhouse.models.json"), models)?;
        fs::remove_file(&archive)?;
        ph_connect::pack(&source, &archive).map(drop)
    };

    let plan = cloud.done(&["deploy", "--dry-run"], "")?;
    assert_eq!(plan["connect"]["files"], 2);
    assert_eq!(cloud.calls()?.len(), 1);
    assert_eq!(cloud.read(".wrangler/site/main.js")?, "start()");
    // The Worker answers a page, because it has a policy.
    ensure!(!cloud.path(".wrangler/site/index.html").exists());
    let known: Value = serde_json::from_str(&cloud.read(".wrangler/site/__ph/site.json")?)?;
    let page = &known["pages"]["index.html"];
    ensure!(
        page["policy"]
            .as_str()
            .is_some_and(|p| p.contains("script-src"))
    );

    // A site for another server stops before the first call.
    pack(models(&"b".repeat(64)))?;
    let reason = "disagree on powerhouse/reactor-drive v1";
    for args in [
        &["deploy", "--yes"][..],
        &["deploy", "--dry-run"],
        &["site"],
    ] {
        cloud.refused(args, reason)?;
    }
    assert_eq!(cloud.calls()?, [""; 0]);

    // The server has this file itself.
    fs::remove_file(source.join("powerhouse.models.json"))?;
    fs::write(source.join("admin.js"), "own()")?;
    fs::remove_file(&archive)?;
    ph_connect::pack(&source, &archive)?;
    cloud.refused(&["deploy", "--yes"], "the file admin.js")?;
    assert_eq!(cloud.calls()?, [""; 0]);

    // Without the setting, no file of the site stays.
    fs::write(cloud.path("wrangler.jsonc"), &config)?;
    assert_eq!(cloud.done(&["site"], "")?, json!({"connect": null}));
    ensure!(!cloud.path(".wrangler/site").exists());
    Ok(())
}

#[test]
fn a_deployment_can_stop_anywhere_and_creates_everything_once() -> Result<()> {
    let mut cloud = Cloud::new()?;
    let init = ["init", "--server", "server.tgz"];
    let mut bad = init.to_vec();
    bad.extend(["--url", "https://docs.example.org"]);
    cloud.refused(&bad, "--admin")?;
    ensure!(
        !cloud.path("wrangler.jsonc").exists(),
        "a file without an answer"
    );
    let made = cloud.done(&init, &format!("docs.example.org\n{ADMIN}\n"))?;
    assert_eq!(made["worker"], "notes");
    repository(&cloud)?;
    private(&cloud.path(".dev.vars"))?;
    let (config, local) = (cloud.read("wrangler.jsonc")?, cloud.read(".dev.vars")?);
    let lock: Value = serde_json::from_str(&cloud.read("package-lock.json")?)?;
    let entry = &lock["packages"]["node_modules/@powerhousedao/ph-worker"];
    assert_eq!(entry["resolved"], "file:server.tgz");
    // A second run asks nothing and changes nothing.
    assert_eq!(cloud.done(&init, "")?["created"], json!([]));
    assert_eq!(cloud.read("wrangler.jsonc")?, config);
    assert_eq!(cloud.read(".dev.vars")?, local);

    // As if npm had installed it.
    fs::create_dir_all(cloud.path(PACKAGE).parent().context("folder")?)?;
    fs::write(cloud.path(PACKAGE), r#"{"version":"0.1.0"}"#)?;
    let plan = cloud.done(&["deploy", "--dry-run"], "")?;
    assert_eq!(plan["domain"], "docs.example.org");
    assert_eq!(plan["administrators"], json!([ADMIN.to_lowercase()]));
    let steps = plan["steps"].to_string();
    for part in [
        "Worker notes",
        "notes-files",
        "PH_RENOWN_PRIVATE_KEY",
        UPLOAD,
        "/ready",
    ] {
        ensure!(steps.contains(part), "{part}: {steps}");
    }
    assert_eq!(cloud.calls()?, [format!("{UPLOAD} --dry-run")]);

    // What must not reach the account stops before the first call.
    for (part, other, reason) in [
        (ADMIN, "", "ADMINS"),
        (
            "\"new_sqlite_classes\"",
            "\"deleted_classes\": [\"Old\"], \"new_sqlite_classes\"",
            "delete",
        ),
        (
            "\"server\": {",
            "\"server\": { \"metricsAddress\": \"127.0.0.1:1\",",
            "metricsAddress",
        ),
        (
            "\"ADMINS\"",
            "\"PH_RENOWN_PRIVATE_KEY\": \"\", \"ADMINS\"",
            "`vars`",
        ),
        ("\"ASSETS\"", "\"FILES\"", "static files"),
        (
            "\"authorization\": {",
            "\"extensionDatabase\": \"TABLES\", \"authorization\": {",
            "wrangler hyperdrive create tables",
        ),
        (
            "\"PH_CONFIG\": {",
            "\"TABLES\": \"postgres://a:b@c/d\", \"PH_CONFIG\": { \"extensionDatabase\": \"TABLES\",",
            "password",
        ),
    ] {
        ensure!(config.contains(part), "{part}");
        fs::write(cloud.path("wrangler.jsonc"), config.replace(part, other))?;
        cloud.refused(&["deploy", "--yes"], reason)?;
    }
    fs::write(cloud.path("wrangler.jsonc"), &config)?;
    assert_eq!(cloud.calls()?, [""; 0]);

    // Nobody agreed.
    cloud.refused(&["deploy"], "--yes")?;
    assert_eq!(cloud.calls()?, [LIST, BUCKET]);
    ensure!(
        !cloud.path(".prod.vars").exists(),
        "a key before the consent"
    );

    // The second run goes on where the first one stopped.
    let deploy = ["deploy", "--yes", "--wait", "0"];
    let error = cloud.run(&deploy, "", "secret bulk")?;
    ensure!(error.is_err(), "a failure was lost");
    let own = key(&cloud.read(".prod.vars")?)?;
    private(&cloud.path(".prod.vars"))?;
    let create = "r2 bucket create notes-files";
    assert_eq!(cloud.calls()?, [LIST, BUCKET, create, "secret bulk"]);
    // The key of this file is the copy that somebody keeps, so it wins.
    cloud.key = key(&local)?;
    let done = cloud.done(&deploy, "")?;
    assert_eq!(done["url"], "https://docs.example.org");
    assert_eq!(
        cloud.calls()?,
        [LIST, BUCKET, "secret bulk", STATUS, UPLOAD, STATUS]
    );
    let account = cloud.account()?;
    assert_eq!(account["secrets"], json!({"PH_RENOWN_PRIVATE_KEY": own}));
    ensure!(own != key(&local)?, "both servers have one key");

    for _ in 0..2 {
        cloud.done(&deploy, "")?;
        assert_eq!(cloud.calls()?, [LIST, BUCKET, STATUS, UPLOAD, STATUS]);
    }
    // A secret that this command does not know goes along.
    let secrets = cloud.read(".prod.vars")? + "SENTRY_DSN='https://key@example.org/1'\n";
    fs::write(cloud.path(".prod.vars"), secrets)?;
    cloud.done(&deploy, "")?;
    assert_eq!(
        cloud.calls()?,
        [LIST, BUCKET, "secret bulk", STATUS, UPLOAD, STATUS]
    );
    let account = cloud.account()?;
    assert_eq!(
        account["secrets"]["SENTRY_DSN"],
        "https://key@example.org/1"
    );

    // The way back. Git gets the file for it, which has no secret.
    let history = cloud.read("deployments.json")?;
    ensure!(!history.contains("privateKey") && !history.contains("SENTRY"));
    let mut history: Value = serde_json::from_str(&history)?;
    let all = history["deployments"].as_array().context("deployments")?;
    let ids: Vec<_> = all.iter().map(|one| one["versionId"].clone()).collect();
    assert_eq!(ids, ["1", "2", "3", "4"]);
    let way = cloud.done(&["rollback", "--dry-run"], "")?;
    assert_eq!(
        (&way["version"], &way["storeGoesBackTo"]),
        (&json!("3"), &Value::Null)
    );
    assert_eq!(cloud.calls()?, [""; 0]);
    cloud.refused(&["rollback"], "--yes")?;
    assert_eq!(cloud.calls()?, [STATUS]);
    let back = ["rollback", "--yes", "--wait", "0"];
    assert_eq!(cloud.done(&back, "")?["version"], "3");
    let again = "rollback 3 --message ph-rs cloud rollback --yes";
    assert_eq!(cloud.calls()?, [STATUS, again]);
    // A later version of the server ran, which this one cannot follow.
    let last = &mut history["deployments"][3];
    let layout = last["layout"].as_u64().context("layout")? + 1;
    last["layout"] = json!(layout);
    last["reads"] = json!(layout);
    fs::write(cloud.path("deployments.json"), history.to_string())?;
    cloud.refused(&deploy, "ph-rs cloud rollback")?;
    let way = cloud.done(&["rollback", "--dry-run"], "")?;
    assert_eq!(way["storeGoesBackTo"], history["deployments"][3]["before"]);
    // To agree to the command is not to agree to the loss.
    cloud.refused(&["rollback", "--yes"], "--lose-newer-edits")?;
    assert_eq!(cloud.calls()?, [STATUS]);
    // The store went back and the version runs, but the last note is missing.
    history["returned"] = json!("3");
    fs::write(cloud.path("deployments.json"), history.to_string())?;
    assert_eq!(cloud.done(&back, "")?["version"], "3");
    assert_eq!(cloud.calls()?, [STATUS]);
    let left: Value = serde_json::from_str(&cloud.read("deployments.json")?)?;
    assert_eq!(left["deployments"].as_array().map(Vec::len), Some(3));
    assert!(left["returned"].is_null());

    // The project can have another server than this program. Its package says
    // what it does to the store.
    let package = cloud.read(PACKAGE)?;
    let mut later: Value = serde_json::from_str(&package)?;
    later["version"] = json!("99.0.0");
    fs::write(cloud.path(PACKAGE), later.to_string())?;
    cloud.refused(&deploy, "does not say how it changes the store")?;
    let mut changes = vec![json!({"name": "known"}); layout as usize - 1];
    changes.push(json!({"name": "names", "slow": true}));
    later["store"] = json!({"reads": layout, "changes": changes});
    fs::write(cloud.path(PACKAGE), later.to_string())?;
    let plan = cloud.done(&["deploy", "--dry-run"], "")?;
    assert_eq!(plan["server"], "99.0.0");
    let change = json!([{"name": "names", "kind": "slow"}]);
    assert_eq!(plan["storedForm"]["changes"], change);
    cloud.calls()?;
    // The upload arrived, and only its answer is lost. The time of the way back
    // is the one of the platform.
    let error = cloud.run(&deploy, "", "silent")?.err();
    ensure!(error.is_some_and(|e| e.contains("failed")), "no error");
    let left: Value = serde_json::from_str(&cloud.read("deployments.json")?)?;
    let last = &left["deployments"][3];
    assert_eq!(
        (&last["versionId"], &last["layout"], &last["server"]),
        (&json!("4"), &json!(layout), &json!("99.0.0"))
    );
    assert_eq!(last["before"], "2026-01-01T03:59:55.123Z");
    fs::write(cloud.path(PACKAGE), &package)?;
    cloud.refused(&deploy, "a later version of the server")?;
    let way = cloud.done(&["rollback", "--dry-run"], "")?;
    assert_eq!(way["storeGoesBackTo"], last["before"]);
    fs::remove_file(cloud.path("deployments.json"))?;
    cloud.calls()?;

    // A person said no to a question of wrangler.
    let error = cloud.run(&deploy, "", "decline")?.err();
    ensure!(
        error.is_some_and(|e| e.contains("uploaded nothing")),
        "no upload"
    );
    let left: Value = serde_json::from_str(&cloud.read("deployments.json")?)?;
    assert_eq!(left["deployments"], json!([]));
    // The domain can lead to something else, also if the file has the route.
    let route = r#""routes": [{"pattern": "docs.example.org", "custom_domain": true}], "vars": {"#;
    let marked = format!("\u{feff}{}", config.replace("\"vars\": {", route));
    fs::write(cloud.path("wrangler.jsonc"), marked)?;
    cloud.calls()?;
    cloud.refused(&["deploy"], "--yes")?;
    assert_eq!(cloud.calls()?, [LIST, BUCKET]);
    assert_eq!(cloud.account()?, account);
    for key in [own, key(&local)?] {
        let key: Value = serde_json::from_str(&key)?;
        let secret = key["privateKey"]["d"].as_str().context("d")?;
        ensure!(!cloud.printed.contains(secret), "a secret in the output");
    }
    Ok(())
}

#[test]
fn a_way_back_never_leaves_a_server_with_fewer_objects() -> Result<()> {
    let mut cloud = Cloud::new()?;
    let answers = format!("docs.example.org\n{ADMIN}\n");
    cloud.done(&["init", "--server", "server.tgz"], &answers)?;
    fs::create_dir_all(cloud.path(PACKAGE).parent().context("folder")?)?;
    fs::write(cloud.path(PACKAGE), r#"{"version":"0.1.0"}"#)?;
    let config = cloud.read("wrangler.jsonc")?;
    let deploy = ["deploy", "--yes", "--wait", "0"];
    cloud.done(&deploy, "")?;
    // A number and a text are the same for the server.
    for number in ["4", "\"4\""] {
        let vars = format!("\"vars\": {{ \"PH_SWITCHBOARD_OBJECTS\": {number},");
        let more = config.replace("\"vars\": {", &vars);
        fs::write(cloud.path("wrangler.jsonc"), more)?;
        cloud.done(&deploy, "")?;
    }
    let history = cloud.read("deployments.json")?;
    let mut all: Value = serde_json::from_str(&history)?;
    let objects = [0_usize, 1, 2].map(|n| all["deployments"][n]["objects"].clone());
    assert_eq!(objects, [json!(1), json!(4), json!(4)]);
    cloud.calls()?;

    let reason = "drives in 4 objects";
    cloud.refused(&["rollback", "--to", "1", "--dry-run"], reason)?;
    assert_eq!(cloud.calls()?, [""; 0]);
    cloud.refused(&["rollback", "--to", "1", "--yes"], reason)?;
    assert_eq!(cloud.calls()?, [STATUS]);
    assert_eq!(cloud.read("deployments.json")?, history);
    // The version with the same number is no problem, and the other one stays
    // out of reach after it.
    cloud.done(&["rollback", "--yes", "--wait", "0"], "")?;
    let again = "rollback 2 --message ph-rs cloud rollback --yes";
    assert_eq!(cloud.calls()?, [STATUS, again]);
    cloud.refused(&["rollback", "--yes"], reason)?;

    // Several stores cannot go back together.
    for (place, more) in [(1_usize, 1), (2, 2)] {
        let layout = all["deployments"][place]["layout"].as_u64();
        let layout = json!(layout.context("layout")? + more);
        all["deployments"][place]["reads"] = layout.clone();
        all["deployments"][place]["layout"] = layout;
    }
    fs::write(cloud.path("deployments.json"), all.to_string())?;
    let agreed = ["rollback", "--lose-newer-edits"];
    cloud.refused(&agreed, "cannot go back together")?;
    assert_eq!(cloud.calls()?, [STATUS, STATUS]);

    // An earlier `ph-rs` noted no number.
    let mut old: Value = serde_json::from_str(&history)?;
    old["deployments"][0]
        .as_object_mut()
        .context("deployment")?
        .remove("objects");
    fs::write(cloud.path("deployments.json"), old.to_string())?;
    cloud.done(&["rollback", "--to", "1", "--dry-run"], "")?;
    ensure!(cloud.printed.contains("does not say how many objects"));
    Ok(())
}

#[test]
fn code_for_node_gets_a_container_only_if_somebody_asks() -> Result<()> {
    let mut cloud = Cloud::new()?;
    let mut init = vec!["init", "--server", "server.tgz", "--admin", ADMIN];
    init.extend(["--url", "https://docs.example.org"]);
    let mut own = init.clone();
    own.extend(["--companion", "powerhouse-companion:test"]);
    let mut bad = init.clone();
    bad.extend(["--companion", "two words"]);
    cloud.refused(&bad, "not the name of an image")?;
    cloud.done(&own, "")?;
    fs::create_dir_all(cloud.path(PACKAGE).parent().context("folder")?)?;
    fs::write(cloud.path(PACKAGE), r#"{"version":"0.1.0"}"#)?;
    let image = cloud.read("companion/Dockerfile")?;
    ensure!(
        image.ends_with("\nFROM powerhouse-companion:test\n"),
        "{image}"
    );
    ensure!(cloud.read("src/worker.js")?.contains("Companion"), "entry");
    let plan = cloud.done(&["deploy", "--dry-run"], "")?;
    assert_eq!(plan["container"], true);
    let config = cloud.read("wrangler.jsonc")?;
    cloud.calls()?;

    // A file that lacks a part says which one, before the first call.
    for (part, other, reason) in [
        ("\"COMPANION\"", "\"OTHER\"", "durable_objects"),
        ("[\"Companion\"]", "[\"Other\"]", "migrations"),
        ("\"class_name\": \"Companion\",", "", "containers"),
    ] {
        ensure!(config.contains(part), "{part}");
        fs::write(cloud.path("wrangler.jsonc"), config.replace(part, other))?;
        cloud.refused(&["deploy", "--yes"], reason)?;
    }
    assert_eq!(cloud.calls()?, [""; 0]);

    // A project that has the container keeps it, also without the option.
    fs::write(cloud.path("wrangler.jsonc"), &config)?;
    fs::remove_file(cloud.path("src/worker.js"))?;
    cloud.done(&init, "")?;
    ensure!(cloud.read("src/worker.js")?.contains("Companion"), "entry");

    // The files without a container keep nothing of it, and a later wish for
    // one names the lines, because the file belongs to the person.
    fs::remove_dir_all(cloud.path(""))?;
    cloud.done(&init, "")?;
    for name in ["wrangler.jsonc", "src/worker.js"] {
        let text = cloud.read(name)?.to_lowercase();
        ensure!(!text.contains("companion"), "{name}: {text}");
    }
    ensure!(!cloud.path("companion").exists(), "a folder for nothing");
    cloud.refused(&own, "migrations")?;
    ensure!(!cloud.path("companion").exists(), "half of a change");
    Ok(())
}

#[test]
fn a_private_server_says_what_it_needs_before_it_writes_a_file() -> Result<()> {
    let mut cloud = Cloud::new()?;
    let init = ["init", "--server", "server.tgz", "--admin", ADMIN];
    let url = ["--url", "https://docs.example.org"];
    cloud.done(&[&init[..], &url].concat(), "")?;
    fs::create_dir_all(cloud.path(PACKAGE).parent().context("folder")?)?;
    fs::write(cloud.path(PACKAGE), r#"{"version":"0.1.0"}"#)?;
    let serve = ["serve", "--data-dir", "data"];
    let bin = cloud.folder.path().join("bin");
    let workerd = |version: &str| -> Result<PathBuf> {
        let (name, text) = if cfg!(windows) {
            ("workerd.cmd", format!("@echo workerd {version}\r\n"))
        } else {
            ("workerd", format!("#!/bin/sh\necho workerd {version}\n"))
        };
        fs::write(bin.join(name), text)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o755))?;
        }
        Ok(bin.join(name))
    };
    let old = workerd("2026-01-01")?;
    let old = old.to_str().context("path")?;

    // Nobody downloads the program for a person.
    cloud.refused(&serve, "Run `npm ci` in the project")?;
    let named = [&serve[..], &["--workerd", old]].concat();
    cloud.refused(&named, "has the version 2026-01-01")?;
    let header = [&named[..], &["--client-address-header", "x y"]].concat();
    cloud.refused(&header, "is not the name of a header")?;

    let config = cloud.read("wrangler.jsonc")?;
    let entry = cloud.read("src/worker.js")?;
    for (part, other, reason) in [
        (ADMIN, "", "ADMINS"),
        (
            "DOCUMENT_PERMISSIONS",
            "OPEN",
            "lets everybody read and write",
        ),
        (
            "\"server\": {",
            "\"extensions\": { \"companion\": true }, \"server\": {",
            "--companion",
        ),
    ] {
        ensure!(config.contains(part), "{part}: {config}");
        fs::write(cloud.path("wrangler.jsonc"), config.replace(part, other))?;
        cloud.refused(&named, reason)?;
    }
    fs::write(cloud.path("wrangler.jsonc"), &config)?;
    let own = config.replace("src/worker.js", "src/own.js");
    fs::write(cloud.path("wrangler.jsonc"), own)?;
    cloud.refused(&named, "is not src/worker.js")?;
    fs::write(cloud.path("wrangler.jsonc"), &config)?;
    let code = format!("{entry}\nconsole.log(1);\n");
    fs::write(cloud.path("src/worker.js"), code)?;
    cloud.refused(&named, "code of its own")?;
    fs::write(cloud.path("src/worker.js"), &entry)?;
    assert_eq!(cloud.calls()?, [""; 0]);
    ensure!(!cloud.folder.path().join("data").exists(), "a new folder");
    ensure!(!cloud.path(".prod.vars").exists(), "a new key");

    // A folder with documents needs the key of its server, and no older program.
    workerd("2026-12-20")?;
    let data = cloud.folder.path().join("data");
    fs::create_dir_all(data.join("objects"))?;
    fs::write(data.join("serve.lock"), "")?;
    cloud.refused(&named, "its signing key is missing")?;
    cloud.refused(&named, "PH_RENOWN_PRIVATE_KEY")?;
    fs::write(data.join("workerd.version"), "2026-12-21")?;
    cloud.refused(&named, "Name workerd 2026-12-21 or later")?;
    ensure!(!cloud.path(".prod.vars").exists(), "a new key");
    Ok(())
}
