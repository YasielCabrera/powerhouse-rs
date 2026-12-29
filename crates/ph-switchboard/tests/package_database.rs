//! A package has a database without any setting, and keeps it to itself.
use crate::probe;
use crate::support;
use anyhow::{Context, Result, ensure};
use probe::{Probe, Server, until};
use serde_json::{Value, json};

const PACKAGES: [&str; 2] = ["@team/probe", "@team/other"];

/// Two packages with the same code, so with the same names for their tables.
fn probe() -> Result<Probe> {
    let mut probe = Probe::new()?;
    probe.settings["node"]["drives"] = json!([{"slug": "work", "name": "Work"}]);
    for package in PACKAGES {
        let entries = [("subgraph", "Probe"), ("processor", "processorFactory")];
        probe.package(package, &entries)?;
    }
    Ok(probe)
}
async fn ids(server: &Server, package: &str) -> Result<Vec<String>> {
    let rows = server.ask(package, "rows", "").await?;
    let rows = rows.as_array().context("rows")?.iter();
    Ok(rows
        .filter_map(|row| Some(row["id"].as_str()?.to_owned()))
        .collect())
}
/// Wait for the row that the processor of each package writes.
async fn projected(server: &Server) -> Result<()> {
    for package in ["probe", "other"] {
        let mut rows = vec![];
        for _ in 0..100 {
            rows = ids(server, package).await?;
            if rows.iter().any(|id| id.starts_with("processor ")) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        let projected = rows.iter().any(|id| id.starts_with("processor "));
        ensure!(projected, "{package}: {rows:?}\n{}", server.log());
    }
    Ok(())
}

/// Write to both packages, and check what each one sees.
async fn use_both(server: &Server) -> Result<()> {
    server.ask("probe", "write", "mine").await?;
    server.ask("other", "write", "theirs").await?;
    projected(server).await?;
    for (package, own, foreign) in [("probe", "mine", "theirs"), ("other", "theirs", "mine")] {
        let ids = ids(server, package).await?;
        ensure!(
            ids.contains(&own.into()) && !ids.contains(&foreign.into()),
            "{ids:?}"
        );
        let plain = server.ask(package, "plain", own).await?;
        ensure!(plain == json!([{"text": own}]), "{plain}");
    }
    let rows = server.ask("probe", "rows", "").await?;
    let row = rows
        .as_array()
        .and_then(|r| r.iter().find(|r| r["id"] == "mine"));
    let expected =
        json!({"id":"mine","text":"mine","tags":{"of":["mine"]},"at":"1970-01-01T00:00:04.711Z"});
    ensure!(row == Some(&expected), "{rows}");
    let errors = server.ask("probe", "errors", "mine").await?;
    ensure!(
        errors["duplicate"] == "23505" && errors["rolledBack"] == "changed my mind",
        "{errors}"
    );
    for package in ["probe", "other"] {
        let ids = ids(server, package).await?;
        ensure!(
            !ids.iter().any(|id| id == "lost" || id == "twice"),
            "{ids:?}"
        );
        let migrated = server.ask(package, "migrate", "").await?;
        ensure!(migrated == json!(["Success"]), "{migrated}");
    }
    Ok(())
}
async fn kept(server: &Server) -> Result<()> {
    projected(server).await?;
    ensure!(ids(server, "probe").await?.contains(&"mine".into()));
    ensure!(ids(server, "other").await?.contains(&"theirs".into()));
    ensure!(server.ask("probe", "migrate", "").await? == json!([]));
    Ok(())
}

#[tokio::test]
async fn tables_survive_a_crash_and_a_restart_without_settings() -> Result<()> {
    let mut probe = probe()?;
    probe.settings["node"]["leaseMs"] = json!(4000);
    let server = probe.start()?;
    use_both(&server).await?;
    ensure!(std::fs::read_dir(probe.path("data/package-databases"))?.count() == 2);
    // Nobody closes the databases. One start is enough, because a server takes
    // the lease of the killed one, or waits until it expires.
    server.kill()?;
    let server = probe.start()?;
    kept(&server).await?;
    server.stop()?;
    let server = probe.start()?;
    kept(&server).await?;
    server.stop()
}

#[tokio::test]
async fn a_server_in_memory_writes_no_tables_to_disk() -> Result<()> {
    let mut probe = probe()?;
    probe.settings["node"]["memory"] = json!(true);
    let server = probe.start()?;
    server.ask("probe", "write", "mine").await?;
    ensure!(ids(&server, "probe").await?.contains(&"mine".into()));
    ensure!(!probe.path("data/package-databases").exists());
    server.stop()
}

#[cfg(unix)]
#[tokio::test]
async fn many_queries_wait_for_one_new_start_of_the_database() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package("@team/probe", &[("subgraph", "Probe")])?;
    let server = probe.start()?;
    ensure!(server.ask("probe", "together", "20").await? == 20);
    let process = server.ask("probe", "process", "").await?;
    // The other Node process of the server is the database.
    let list = std::process::Command::new("ps")
        .args(["-A", "-o", "pid=,ppid=,args="])
        .output()?;
    let list = String::from_utf8_lossy(&list.stdout).into_owned();
    let own = server.id().to_string();
    let database = list.lines().find_map(|line| {
        let mut words = line.split_whitespace();
        let (id, parent) = (words.next()?, words.next()?);
        let node = words.next()?.contains("node");
        (node && parent == own && process != json!(id.parse::<u32>().ok()?)).then_some(id)
    });
    let database = database.context("database process")?;
    let killed = std::process::Command::new("kill")
        .args(["-KILL", database])
        .status()?;
    ensure!(killed.success());
    // Until the package notices the end, its queries still go to the old process.
    let end = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let answers = loop {
        match server.ask("probe", "together", "20").await {
            Err(error)
                if error
                    .to_string()
                    .contains("database of the package stopped")
                    && std::time::Instant::now() < end =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            answers => break answers?,
        }
    };
    ensure!(answers == 20);
    ensure!(server.ask("probe", "process", "").await? == process);
    server.stop()
}

#[tokio::test]
async fn an_unreachable_database_only_fails_its_queries() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package("@team/probe", &[("subgraph", "Probe")])?;
    probe.env(
        "DATABASE_URL",
        "postgres://team:hunter2-secret@127.0.0.1:1/app",
    );
    let server = probe.start()?;
    let query = r#"{teamprobe(action:"plain",input:"x")}"#;
    let answer = server.post(query, &[]).await?.to_string();
    ensure!(
        answer.contains("database of the package is not available"),
        "{answer}"
    );
    until("the reason is not in the log", || {
        server.log().contains("ECONNREFUSED")
    })
    .await?;
    let url = server.ask("probe", "environment", "DATABASE_URL").await?;
    ensure!(url == Value::Null, "the package can read the address");
    for text in [answer, server.log()] {
        ensure!(!text.contains("hunter2"), "{text}");
    }
    server.stop()
}

#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn tables_are_in_the_postgres_database_of_the_server() -> Result<()> {
    let pg = support::Cluster::start();
    let query = |database: &str, sql: &str| -> Result<String> {
        let url = pg.url().replace("/postgres?", &format!("/{database}?"));
        let out = support::command("psql")
            .args(["--no-psqlrc", "-At", "-c", sql, &url])
            .output()?;
        let error = String::from_utf8_lossy(&out.stderr);
        ensure!(out.status.success(), "psql: {error}");
        Ok(String::from_utf8(out.stdout)?)
    };
    let tables = "SELECT count(DISTINCT table_schema) FROM information_schema.tables \
        WHERE table_name = 'notes' AND table_schema LIKE 'package\\_team\\_%'";
    let mut probe = probe()?;
    probe.env("PH_REACTOR_DATABASE_URL", &pg.url());
    let server = probe.start()?;
    use_both(&server).await?;
    ensure!(query("postgres", tables)?.trim() == "2");
    ensure!(!probe.path("data/package-databases").exists());
    server.stop()?;
    let server = probe.start()?;
    kept(&server).await?;
    server.stop()?;

    // A database of their own for the packages.
    query("postgres", "CREATE DATABASE packages")?;
    // Without `sslmode`, a server that has no TLS is used without it.
    let url = pg.url().replace("/postgres?", "/packages?");
    let url = url.replace("sslmode=disable", "connect_timeout=5");
    probe.env("DATABASE_URL", &url);
    let server = probe.start()?;
    server.ask("probe", "write", "moved").await?;
    ensure!(ids(&server, "probe").await?.contains(&"moved".into()));
    ensure!(query("packages", tables)?.trim() != "0");
    ensure!(!server.log().contains(&url), "{}", server.log());
    server.stop()
}
