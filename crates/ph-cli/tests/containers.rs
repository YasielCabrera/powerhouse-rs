//! `ph-rs cloud` for Vercel, Cloud Run and Fly.io, with false tools that record
//! their calls.
use crate::cloud::{ADMIN, Cloud, key, private, repository};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::fs;

const DATABASE: &str = "postgres://team:it-is-secret@db.example.org/notes";
fn init(platform: &str) -> Vec<&str> {
    let mut args = vec!["init", "--platform", platform, "--admin", ADMIN];
    args.extend(["--url", "https://docs.example.org"]);
    args.extend(["--image", "registry.example.org/switchboard:1"]);
    args.extend(["--region", "fra1"]);
    if platform == "cloudrun" {
        args.extend(["--project", "team-1", "--name", "team-notes"]);
    }
    args
}
const SHARED: [&str; 4] = [
    "--bucket",
    "https://s3.eu-west-1.amazonaws.com/files",
    "--sync-url",
    "https://sync.example.org",
];
/// Write these values into the file with the secrets.
fn fill(cloud: &Cloud, values: &[(&str, &str)]) -> Result<()> {
    let mut text = cloud.read(".prod.vars")?;
    for (name, value) in values {
        let empty = format!("{name}=''");
        ensure!(text.contains(&empty), "{name}");
        text = text.replace(&empty, &format!("{name}='{value}'"));
    }
    fs::write(cloud.path(".prod.vars"), text)?;
    Ok(())
}
const VALUES: [(&str, &str); 3] = [
    ("PH_REACTOR_DATABASE_URL", DATABASE),
    ("PH_ATTACHMENT_S3_ACCESS_KEY_ID", "the-id-of-the-bucket"),
    (
        "PH_ATTACHMENT_S3_SECRET_ACCESS_KEY",
        "the-key-of-the-bucket",
    ),
];
fn warnings(answer: &Value) -> usize {
    answer["warnings"].as_array().map_or(9, Vec::len)
}
/// What the false account keeps.
fn stored(cloud: &Cloud) -> Result<Value> {
    let text = cloud.read("../bin/platform.json")?;
    Ok(serde_json::from_str::<Value>(&text)?["secrets"].take())
}
fn is_quiet(cloud: &Cloud) -> Result<()> {
    let own = key(&cloud.read(".prod.vars")?)?;
    let calls = cloud.read("../bin/calls.jsonl").unwrap_or_default();
    for secret in [&own, "it-is-secret", "the-key-of-the-bucket"] {
        ensure!(!cloud.printed.contains(secret), "printed a secret");
        ensure!(!calls.contains(secret), "an argument has a secret");
    }
    Ok(())
}

#[test]
fn a_dry_run_shows_the_plan_of_each_platform_without_an_account() -> Result<()> {
    for (platform, tool) in [("vercel", "vercel"), ("cloudrun", "gcloud"), ("fly", "fly")] {
        let mut cloud = Cloud::new()?;
        let mut args = init(platform);
        let fleet = platform != "fly";
        if fleet {
            args.extend(SHARED);
        }
        let made = cloud.done(&args, "")?;
        assert_eq!(warnings(&made), 0, "{made}");
        repository(&cloud)?;
        private(&cloud.path(".prod.vars"))?;
        let plan = cloud.done(&["deploy", "--dry-run"], "")?;
        assert_eq!(plan["platform"], platform);
        assert_eq!(plan["url"], "https://docs.example.org");
        let open = plan["withoutValue"].as_array().context("values")?;
        assert_eq!(open.len(), if fleet { 3 } else { 0 }, "{plan}");
        let steps = plan["steps"].as_array().context("steps")?;
        ensure!(steps.len() > 2, "{plan}");
        for step in steps {
            let runs = step["runs"].as_str().context("runs")?;
            ensure!(runs.starts_with(&format!("{tool} ")), "{runs}");
        }
        assert_eq!(cloud.calls()?, [""; 0], "a dry run asks nobody");
        is_quiet(&cloud)?;
        // The option is a check here, because the project knows its platform.
        cloud.done(&["deploy", "--dry-run", "--platform", platform], "")?;
        let other = if fleet { "fly" } else { "vercel" };
        cloud.refused(&["deploy", "--platform", other], "the project is for")?;
        for args in [vec!["deploy", "--platform", "cloudflare"], vec!["rollback"]] {
            cloud.refused(&args, "only for a project on Cloudflare")?;
        }

        // A second run keeps what is there.
        let text = "changed by a person";
        fs::write(cloud.path("README.md"), text)?;
        let own = cloud.read(".prod.vars")?;
        assert_eq!(cloud.done(&args, "")?["created"], json!([]));
        assert_eq!(cloud.read("README.md")?, text);
        assert_eq!(cloud.read(".prod.vars")?, own);
    }
    Ok(())
}

#[test]
fn a_fleet_is_warned_about_what_it_lacks() -> Result<()> {
    for platform in ["vercel", "cloudrun"] {
        let mut cloud = Cloud::new()?;
        let made = cloud.done(&init(platform), "")?;
        assert_eq!(warnings(&made), 2, "{made}");
        for part in ["server.syncUrl", "no shared storage"] {
            ensure!(cloud.printed.contains(part), "{}", cloud.printed);
        }
        let plan = cloud.done(&["deploy", "--dry-run"], "")?;
        assert_eq!(warnings(&plan), 2, "{plan}");
        let settings = cloud.read("server/switchboard.json")?;
        // The disk of one copy would lose the files.
        let disk = settings.replace("\"enabled\": false", "\"enabled\": true");
        ensure!(disk != settings, "{settings}");
        fs::write(cloud.path("server/switchboard.json"), disk)?;
        cloud.refused(&["deploy", "--dry-run"], "needs S3 for attachments")?;
    }
    Ok(())
}

#[test]
fn a_deployment_stores_the_secrets_once_and_through_a_pipe() -> Result<()> {
    let count = |calls: &[String], part: &str| calls.iter().filter(|c| c.contains(part)).count();
    for platform in ["vercel", "cloudrun", "fly"] {
        let mut cloud = Cloud::new()?;
        let mut args = init(platform);
        let fleet = platform != "fly";
        if fleet {
            args.extend(SHARED);
        }
        cloud.done(&args, "")?;
        let deploy = ["deploy", "--wait", "0"];
        let agreed = ["deploy", "--wait", "0", "--yes"];
        if fleet {
            cloud.refused(&agreed, "needs the secret PH_")?;
            let calls = cloud.calls()?;
            assert_eq!(count(&calls, "deploy") + count(&calls, "replace"), 0);
            fill(&cloud, &VALUES)?;
        }
        cloud.refused(&deploy, "nothing changed")?;
        assert_eq!(cloud.calls()?, [""; 0]);

        let done = cloud.done(&agreed, "")?;
        assert_eq!(done["url"], "https://docs.example.org");
        is_quiet(&cloud)?;
        let first = cloud.calls()?;
        let secrets = stored(&cloud)?;
        let prefix = if platform == "cloudrun" {
            "team-notes-"
        } else {
            ""
        };
        let own = key(&cloud.read(".prod.vars")?)?;
        assert_eq!(secrets[format!("{prefix}PH_RENOWN_PRIVATE_KEY")], own);
        if fleet {
            assert_eq!(
                secrets[format!("{prefix}PH_REACTOR_DATABASE_URL")],
                DATABASE
            );
        }
        match platform {
            "vercel" => assert_eq!(first.last().unwrap(), "vercel deploy --prod --yes"),
            "cloudrun" => {
                assert_eq!(count(&first, "run services replace"), 2, "{first:?}");
                assert_eq!(count(&first, "secretAccessor"), 6, "{first:?}");
            }
            _ => assert_eq!(first.last().unwrap(), "fly deploy --ha=false --yes"),
        }

        // The next one finds everything, also on a computer without the file.
        fs::remove_file(cloud.path(".prod.vars"))?;
        cloud.done(&agreed, "")?;
        let next = cloud.calls()?;
        for part in [
            "env add PH_",
            "--data-file=-",
            "secrets import",
            "apps create",
        ] {
            assert_eq!(count(&next, part), 0, "{next:?}");
        }
        assert_eq!(stored(&cloud)?, secrets);
    }
    Ok(())
}

#[test]
fn a_project_with_a_mistake_is_refused_before_the_first_call() -> Result<()> {
    let mut cloud = Cloud::new()?;
    for (args, reason) in [
        (vec!["init", "--platform", "vercel"], "--image"),
        (
            vec!["init", "--bucket", "https://s3.example.org/a"],
            "--bucket",
        ),
        (
            vec!["init", "--platform", "fly", "--sync-url", "x"],
            "--sync-url",
        ),
        (
            vec!["init", "--platform", "fly", "--companion", "x"],
            "--companion",
        ),
        (vec!["init", "--platform", "heroku"], "vercel"),
    ] {
        cloud.refused(&args, reason)?;
    }
    let mut args = init("vercel");
    args.extend(SHARED);
    cloud.done(&args, "")?;
    fill(&cloud, &VALUES)?;
    for (file, old, new, reason) in [
        ("vercel.json", "800", "300", "connectionSeconds"),
        (
            "server/switchboard.json",
            "\"many\"",
            "\"one\"",
            "node.instances",
        ),
        ("server/switchboard.json", ADMIN, "0x12", "administrator"),
        (
            "server/switchboard.json",
            "https://docs",
            "http://docs",
            "address",
        ),
    ] {
        let text = cloud.read(file)?;
        ensure!(text.contains(old), "{file}: {old}");
        fs::write(cloud.path(file), text.replace(old, new))?;
        cloud.refused(&["deploy", "--yes"], reason)?;
        fs::write(cloud.path(file), text)?;
    }
    assert_eq!(cloud.calls()?, [""; 0]);

    // Another secret needs a place in the files of Cloud Run.
    let mut cloud = Cloud::new()?;
    cloud.done(&init("cloudrun"), "")?;
    let text = cloud.read(".prod.vars")? + "MAIL_KEY='1'\n";
    fs::write(cloud.path(".prod.vars"), text)?;
    cloud.refused(&["deploy", "--dry-run"], "team-notes-MAIL_KEY")?;
    assert_eq!(cloud.calls()?, [""; 0]);
    Ok(())
}

#[test]
fn a_command_that_was_interrupted_goes_on() -> Result<()> {
    // A mistake leaves nothing that the next run would keep.
    let mut cloud = Cloud::new()?;
    let mut args = init("vercel");
    args.extend(["--organization", "team"]);
    let wrong = [
        &args[..],
        &["--sync-url", "https://sync.example.org/graphql"],
    ]
    .concat();
    cloud.refused(&wrong, "syncUrl")?;
    cloud.done(&args, "")?;
    let own = cloud.read(".prod.vars")?;
    let settings = cloud.read("server/switchboard.json")?;
    fs::remove_file(cloud.path("cloud.json"))?;
    fs::remove_file(cloud.path("README.md"))?;
    let again = cloud.done(&args, "")?;
    assert_eq!(again["created"], json!(["README.md", "cloud.json"]));
    assert_eq!(cloud.read(".prod.vars")?, own);
    assert_eq!(cloud.read("server/switchboard.json")?, settings);
    // Other options would be another project.
    fs::remove_file(cloud.path("cloud.json"))?;
    let other = [&args[..], &SHARED].concat();
    cloud.refused(&other, "already has a project")?;

    // Google Cloud makes a secret before its value.
    let mut cloud = Cloud::new()?;
    cloud.done(&init("cloudrun"), "")?;
    fill(&cloud, &VALUES[..1])?;
    let deploy = ["deploy", "--wait", "0", "--yes"];
    let add = "gcloud secrets versions add team-notes-PH_RENOWN";
    ensure!(cloud.run(&deploy, "", add)?.is_err(), "a failure was lost");
    let name = "team-notes-PH_RENOWN_PRIVATE_KEY";
    assert_eq!(stored(&cloud)?[name], Value::Null);
    cloud.done(&deploy, "")?;
    assert_eq!(stored(&cloud)?[name], key(&cloud.read(".prod.vars")?)?);
    is_quiet(&cloud)
}

#[test]
fn a_project_has_its_organization_and_its_own_lines() -> Result<()> {
    for (platform, call) in [
        ("vercel", "vercel link --yes --project notes --scope team"),
        ("fly", "fly apps create notes --org team"),
    ] {
        let mut cloud = Cloud::new()?;
        let mut args = init(platform);
        args.extend(["--organization", "team"]);
        cloud.done(&args, "")?;
        let plan = cloud.done(&["deploy", "--dry-run"], "")?;
        assert_eq!(plan["steps"][0]["runs"], call);
        // An editor can leave out the end of the last line.
        let ignored = cloud.read(".gitignore")?.replace(".vercel/\n", "");
        fs::write(cloud.path(".gitignore"), ignored.trim_end())?;
        cloud.done(&["deploy", "--dry-run"], "")?;
        assert_eq!(cloud.read(".gitignore")?, ignored + ".vercel/\n");
    }
    Ok(())
}
