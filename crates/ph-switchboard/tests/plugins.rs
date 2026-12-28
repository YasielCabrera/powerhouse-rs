use anyhow::{Context, Result, ensure};
use ph_switchboard::{
    Builder, Config, Switchboard,
    api::async_trait,
    plugins::{ContextView, Contributions, Hook, Manifest, Options, Order, Plugin},
    runtime,
};
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

struct Audit {
    name: &'static str,
    dependency: Option<&'static str>,
    failed: Option<Hook>,
    log: Arc<Mutex<Vec<String>>>,
}
impl Audit {
    fn mark(&self, phase: &str) {
        self.log
            .lock()
            .unwrap()
            .push(format!("{} {phase}", self.name));
    }
}
#[async_trait]
impl Plugin for Audit {
    fn manifest(&self) -> Manifest {
        let mut manifest = Manifest::new(self.name);
        manifest.depends_on = self.dependency.into_iter().map(str::to_string).collect();
        if self.dependency.is_some() {
            manifest.enforce = Order::Pre
        } else {
            manifest.contributions.insert(
                "drives".into(),
                vec![json!({
                    "slug":"workbench","name":"Workbench","documentType":"powerhouse/reactor-drive"
                })],
            );
        }
        manifest
    }
    async fn transform(&self, options: &mut Options, contributions: &Contributions) -> Result<()> {
        self.mark("transform");
        ensure!(contributions["drives"].len() == 1);
        if self.dependency.is_none() {
            options.metrics = false;
        } else {
            ensure!(!options.metrics);
        }
        Ok(())
    }
    async fn observe(&self, hook: Hook, ctx: &ContextView<'_>) -> Result<()> {
        self.mark(&format!("{hook:?}"));
        ensure!(self.failed != Some(hook), "deliberate failure");
        if hook == Hook::OnDrivesReady {
            let host = ctx.host.unwrap();
            let doc = host
                .request(Default::default())
                .require(&ph_sdk::DocumentKey::main("workbench"))
                .await?;
            ensure!(doc.header.name == "Workbench");
        }
        Ok(())
    }
}

#[tokio::test]
async fn plugins_order_transforms_provision_once_and_cleanup_after_boot_failures() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = Config {
        node: runtime::Config::at(dir.path()),
        ..Default::default()
    };
    config.server.port = 0;
    for fail in [
        Some(Hook::OnSubgraphsRegistering),
        Some(Hook::OnDrivesReady),
        None,
        Some(Hook::OnShutdown),
        None,
    ] {
        let log = Arc::new(Mutex::new(vec![]));
        let result = Builder::new(config.clone())
            .plugin(Audit {
                name: "client",
                dependency: Some("service"),
                failed: None,
                log: log.clone(),
            })
            .plugin(Audit {
                name: "service",
                dependency: None,
                failed: fail,
                log: log.clone(),
            })
            .start()
            .await;
        if matches!(
            fail,
            Some(Hook::OnSubgraphsRegistering | Hook::OnDrivesReady)
        ) {
            assert!(result.is_err());
        } else {
            let app = result?;
            assert_eq!(app.app.runtime.drives.ids.len(), 1);
            assert!(!app.app.config.server.metrics);
            assert_eq!(app.stop().await.is_err(), fail.is_some());
        }
        let events = log.lock().unwrap();
        assert_eq!(events[0..2], ["service transform", "client transform"]);
        assert_eq!(
            events[events.len() - 2..],
            ["service OnShutdown", "client OnShutdown"]
        );
        if fail == Some(Hook::OnSubgraphsRegistering) {
            assert!(
                !events
                    .iter()
                    .any(|e| e == "client OnSubgraphsRegistering" || e.ends_with("OnDrivesReady"))
            );
        }
    }
    Ok(())
}

/// Its last hook never ends.
struct Hangs;
#[async_trait]
impl Plugin for Hangs {
    fn manifest(&self) -> Manifest {
        Manifest::new("hangs")
    }
    async fn observe(&self, hook: Hook, _: &ContextView<'_>) -> Result<()> {
        if hook == Hook::OnShutdown {
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_plugin_that_never_ends_does_not_keep_the_store() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = Config {
        node: runtime::Config::at(dir.path()),
        ..Default::default()
    };
    config.server.port = 0;
    config.server.drain_seconds = 1;
    config.server.lease_wait_ms = Some(0);
    let builder = Builder::new(config.clone()).plugin(Hangs);
    let stop = builder.start().await?.stop();
    // Without a deadline it would take forever.
    let stopped = tokio::time::timeout(Duration::from_secs(60), stop).await;
    let error = stopped.context("the server did not stop")?.unwrap_err();
    assert_eq!(error.to_string(), "a plugin did not stop in time");
    // The lease is free, so the next server does not wait for it.
    Switchboard::start(config).await?.stop().await
}

/// Declares a drive whose link has a hash of the project path.
struct Notes;
#[async_trait]
impl Plugin for Notes {
    fn manifest(&self) -> Manifest {
        let mut manifest = Manifest::new("notes");
        let drive = json!({"slug":"notes","name":"Notes","projectHash":true});
        manifest.contributions.insert("drives".into(), vec![drive]);
        manifest
    }
}

#[tokio::test]
async fn the_host_can_declare_the_drive_of_a_plugin_itself() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut node = runtime::Config::at(dir.path());
    node.project_root = Some(dir.path().into());
    let own = json!({"slug":"notes","name":"Own","projectHash":true});
    node.drives.push(serde_json::from_value(own)?);
    // A host file gives the server its drives with their final names.
    node.drives = node.resolve_drives()?;
    let mut config = Config {
        node,
        ..Default::default()
    };
    config.server.port = 0;
    let app = Builder::new(config).plugin(Notes).start().await?;
    assert_eq!(app.app.runtime.drives.ids.len(), 1);
    assert_eq!(app.app.config.node.drives[0].name.as_deref(), Some("Own"));
    app.stop().await
}
