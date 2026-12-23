use super::*;
use ph_inspector as report;

impl Service {
    /// Restricted to inspector-op messages by the port host. Application
    /// approval for each mutating method must precede this call.
    pub(crate) async fn inspect(&self, method: &str, args: &Value) -> Result<Value> {
        let r = self.client.reactor();
        let view = self.client.read();
        let key = || -> Result<DocumentKey> {
            Ok(DocumentKey::new(
                text(&args[0])?,
                args[1].as_str().unwrap_or("main"),
            ))
        };
        Ok(match method {
            "registry.listDocumentModels" => report::models(&r.registry()),
            "registry.loadsModelsOnDemand" => json!(false),
            "drives.list" => {
                let mut drives = vec![];
                for filter in report::drive_filters() {
                    drives.extend(view.find(&filter).await?);
                }
                report::drives(drives, &args[0], &args[1])?
            }
            "drives.checkIntegrity" => {
                let drive = view.require(&key()?).await?;
                report::integrity(&drive, &r.registry(), |k| {
                    let v = &view;
                    async move { v.get(&k).await }
                })
                .await?
            }
            "storage.health" => report::storage_health(r).await,
            "queue.getState" => json!(r.queue_state().await?),
            "queue.pause" => {
                r.pause_queue();
                Value::Null
            }
            "queue.resume" => {
                r.resume_queue().await?;
                Value::Null
            }
            "integrity.validate" => {
                let doc = view.require(&key()?).await?;
                json!(r.validate_document(&doc.key()).await?)
            }
            "integrity.rebuildKeyframes" | "integrity.rebuildSnapshots" => {
                let doc = view.require(&key()?).await?;
                let updated = r.rebuild(&doc.key()).await?;
                json!({"documentId":doc.header.id,"keyframesDeleted":0,"scopesInvalidated":updated.revisions.len()})
            }
            "attachments.info" => report::no_attachments(),
            method if method.starts_with("processors.") || method.starts_with("catchUp.") => {
                return self
                    .processors
                    .inspect(method, args, r.store().head().await?)
                    .await;
            }
            "telemetry.memory" => report::no_telemetry(),
            _ => anyhow::bail!("InspectorUnsupportedError: {method}"),
        })
    }
}
