use anyhow::{Result, ensure};
use ph_switchboard::{
    Builder, Config,
    api::async_trait,
    plugins::{ContextView, Contributions, Hook, Manifest, Options, Order, Plugin},
    runtime,
};
use serde_json::json;
use std::sync::{Arc, Mutex};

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
