//! A package reaches only the hosts that the operator lists.
use crate::probe::Probe;
use anyhow::{Result, ensure};
use serde_json::json;

#[tokio::test]
async fn a_package_reaches_only_its_listed_hosts() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.settings["extensionNetwork"] = json!({
        "@team/some": ["localhost"],
        "@team/none": [],
    });
    for name in ["@team/free", "@team/some", "@team/none"] {
        probe.package(name, &[("subgraph", "Probe")])?;
    }
    let server = probe.start()?;
    let address = format!("{}/health", server.url());
    let name = address.replace("127.0.0.1", "localhost");
    let both = format!("{address} {name}");
    let (yes, no) = (json!([200, 200]), json!(["EGRESS_DENIED", "EGRESS_DENIED"]));
    for (package, by_address, by_name) in [
        ("free", &yes, &yes),
        ("some", &no, &yes),
        ("none", &no, &no),
    ] {
        let answer = server.ask(package, "reach", &both).await?;
        ensure!(
            answer == json!({&address: by_address, &name: by_name}),
            "{package}: {answer}"
        );
        // Its tables are not in this network.
        server.ask(package, "write", "first").await?;
    }
    server.stop()
}

#[test]
fn a_wrong_list_stops_the_start() -> Result<()> {
    let mut probe = Probe::new()?;
    for entry in ["https://api.example.com", "api.example.com:443", "*"] {
        probe.settings["extensionNetwork"] = json!({"@team/probe": [entry]});
        let message = probe.refused()?;
        for part in ["extensionNetwork of @team/probe", entry] {
            ensure!(message.contains(part), "{message}");
        }
    }
    probe.settings["extensionNetwork"] = json!({"@team/prob": []});
    let server = probe.start()?;
    let log = server.log();
    ensure!(log.contains("extensionNetwork names @team/prob"), "{log}");
    server.stop()
}
