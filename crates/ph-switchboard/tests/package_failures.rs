//! A package subgraph that fails is left out by name, and the others run.
use anyhow::{Context, Result, ensure};
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::{Builder, Config};
use serde_json::{Value, json};
#[path = "support/probe.rs"]
mod probe;
use probe::{Probe, Server};

async fn get(server: &Server, path: &str) -> Result<(u16, String)> {
    let response = reqwest::get(format!("{}{path}", server.url())).await?;
    Ok((response.status().as_u16(), response.text().await?))
}
/// The subgraphs that `/operations` lists as left out, after a check that the
/// log and `/ready` have the same.
async fn omitted(server: &Server) -> Result<Vec<Value>> {
    let operations: Value = serde_json::from_str(&get(server, "/operations").await?.1)?;
    let list = operations["omittedSubgraphs"]
        .as_array()
        .with_context(|| operations.to_string())?;
    let (status, ready) = get(server, "/ready").await?;
    ensure!(status == 200 && ready.starts_with("OK"), "{status} {ready}");
    ensure!(ready.lines().count() == list.len() + 1, "{ready}");
    for item in list {
        for name in ["package", "export", "reason"] {
            let text = item[name].as_str().context("text")?;
            // Everybody can read `/ready`, so it does not have the reason.
            ensure!(
                ready.contains(text) == (name != "reason"),
                "{text}: {ready}"
            );
            ensure!(server.log().contains(text), "{text}: {}", server.log());
        }
    }
    Ok(list.clone())
}

#[tokio::test]
async fn the_server_runs_without_a_subgraph_that_fails() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package("@team/broken", &[("subgraph", "Fragile")])?;
    // The other parts of a package run without its failed subgraph.
    probe.package(
        "@team/partly",
        &[
            ("subgraph", "Missing"),
            ("subgraph", "LargeRoute"),
            ("subgraph", "Probe"),
        ],
    )?;
    probe.package("@team/probe", &[("subgraph", "Probe")])?;
    probe.settings["extensionEnvironment"] = json!({"@team/broken": ["PROBE_SECRET"]});
    probe.env("PROBE_SECRET", "s3cret-of-the-package");
    let server = probe.start()?;
    for package in ["probe", "partly"] {
        ensure!(server.ask(package, "process", "").await?.is_u64());
    }
    let list = omitted(&server).await?;
    let expected = [
        (
            "@team/broken",
            "Fragile",
            "cannot reach the vendor with [PROBE_SECRET]",
        ),
        ("@team/partly", "Missing", "Missing export Missing"),
        ("@team/partly", "LargeRoute", "server.limits.maxBodyBytes"),
    ];
    ensure!(list.len() == expected.len(), "{list:?}");
    for (item, (package, export, reason)) in list.iter().zip(expected) {
        ensure!(item["package"] == package, "{item}");
        ensure!(item["export"] == export, "{item}");
        let text = item["reason"].as_str().context("reason")?;
        ensure!(text.contains(reason) && !text.contains('\n'), "{item}");
    }
    ensure!(!server.log().contains("s3cret-of-the-package"));
    let answer = server
        .post(r#"{teambroken(action:"process",input:"")}"#, &[])
        .await?;
    ensure!(answer.to_string().contains("teambroken"), "{answer}");
    let route = format!("{}/api/@team/partly/large", server.url());
    let route = reqwest::Client::new().post(route).send().await?;
    ensure!(route.status() == 404, "{}", route.status());
    server.stop()
}

#[tokio::test]
async fn the_strict_setting_stops_the_start() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package("@team/probe", &[("subgraph", "Probe")])?;
    probe.package("@team/broken", &[("subgraph", "Missing")])?;
    probe.settings["strictExtensions"] = json!(true);
    let message = probe.refused()?;
    for part in ["subgraph Missing of @team/broken", "Missing export Missing"] {
        ensure!(message.contains(part), "{message}");
    }
    probe.settings["strictExtensions"] = json!(false);
    probe.start()?.stop()?;
    probe.env("PH_STRICT_EXTENSIONS", "true");
    ensure!(
        probe
            .refused()?
            .contains("subgraph Missing of @team/broken")
    );

    // A conflict between two packages is a failure, too.
    let mut probe = Probe::new()?;
    probe.package("@team/a", &[("subgraph", "Ledger")])?;
    probe.package("@team/b", &[("subgraph", "OtherLedger")])?;
    probe.settings["strictExtensions"] = json!(true);
    let message = probe.refused()?;
    for part in ["@team/a", "@team/b", "the GraphQL type Money"] {
        ensure!(message.contains(part), "{message}");
    }
    Ok(())
}

#[tokio::test]
async fn packages_can_share_a_type_only_with_the_same_definition() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package("@team/a", &[("subgraph", "Ledger")])?;
    probe.package("@team/b", &[("subgraph", "Ledger")])?;
    probe.package("@team/c", &[("subgraph", "OtherLedger")])?;
    let server = probe.start()?;
    let answer = server
        .post("{teama{amount owner} teamb{amount owner}}", &[])
        .await?;
    let expected = json!({
        "teama": {"amount": 5, "owner": "teama 5"},
        "teamb": {"amount": 5, "owner": "teamb 5"},
    });
    ensure!(answer["data"] == expected, "{answer}");
    let list = omitted(&server).await?;
    ensure!(list.len() == 1, "{list:?}");
    ensure!(list[0]["package"] == "@team/c", "{list:?}");
    let reason = list[0]["reason"].as_str().context("reason")?;
    for part in ["@team/a", "@team/c", "the GraphQL type Money"] {
        ensure!(reason.contains(part), "{reason}");
    }
    server.stop()
}

#[test]
fn other_parts_of_a_package_still_stop_the_start() -> Result<()> {
    for kind in ["processor", "job", "plugin"] {
        let mut probe = Probe::new()?;
        probe.package("@team/probe", &[(kind, "missing")])?;
        let message = probe.refused()?;
        for part in ["@team/probe", "Missing export missing"] {
            ensure!(message.contains(part), "{kind}: {message}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_installed_package_that_fails_later_can_be_removed() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package("@team/broken", &[("subgraph", "Fragile")])?;
    let manifest = probe.path("-team-broken").join("powerhouse.json");
    let mut config = Config::default();
    config.node.data_dir = probe.path("data");
    config.server.port = 0;
    config.node.catalog = vec![ph_runtime::Approved::local(&manifest)];
    let address = "0x0000000000000000000000000000000000001234";
    let key = AppKey::generate();
    let claims = Claims {
        address: address.into(),
        app_key: key.did().into(),
        network_id: "eip155".into(),
        chain_id: 1,
        expires_at: None,
    };
    config.authorization.policy = ph_identity::AuthorizationPolicy::AdminOnly;
    config.authorization.admins.push(address.into());
    config.node.credentials()?.grant(&claims, None)?;
    let token = key.bearer(address, "eip155", 1, now(), 180, None)?;
    let send = async |url: String, query: &str| -> Result<Value> {
        let request = reqwest::Client::new()
            .post(format!("{url}/graphql"))
            .header("authorization", &token)
            .json(&json!({ "query": query }));
        Ok(request.send().await?.json().await?)
    };
    let start = async |fail: bool| {
        let mut builder = Builder::new(config.clone());
        if fail {
            let environment = &mut builder.javascript.environment;
            environment.insert("PROBE_SECRET".into(), "s3cret".into());
        }
        builder.start().await
    };
    let install = r#"mutation{Packages{installPackage(name:"@team/broken"){package{name}}}}"#;
    let ask = r#"{teambroken(action:"process",input:"")}"#;

    // An operator who installs a package gets its failure at once.
    let server = start(true).await?;
    let refused = send(server.url(), install).await?.to_string();
    ensure!(refused.contains("cannot reach the vendor"), "{refused}");
    ensure!(server.app.api.host.omitted.list().is_empty());
    server.stop().await?;

    let server = start(false).await?;
    let done = send(server.url(), install).await?;
    ensure!(done["errors"].is_null(), "{done}");
    ensure!(send(server.url(), ask).await?["errors"].is_null());
    server.stop().await?;

    let server = start(true).await?;
    let list = server.app.api.host.omitted.list();
    ensure!(list.len() == 1 && list[0].package == "@team/broken");
    ensure!(!send(server.url(), ask).await?["errors"].is_null());
    let remove = r#"mutation{Packages{uninstallPackage(name:"@team/broken")}}"#;
    let done = send(server.url(), remove).await?;
    ensure!(done["errors"].is_null(), "{done}");
    ensure!(server.app.api.host.omitted.list().is_empty());
    server.stop().await
}
