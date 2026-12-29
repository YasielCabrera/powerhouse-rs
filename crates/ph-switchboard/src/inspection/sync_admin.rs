use super::*;
use crate::remotes::RemoteDrives;
use ph_sync::Repair;
use ph_wire::Fault;

/// Lets an operator repair one document of a sync channel, or end a connection,
/// without a restart.
pub(crate) struct SyncAdmin {
    pub host: Host,
    /// Loaded after this graph. A desktop app has none.
    pub remotes: Arc<OnceLock<Arc<RemoteDrives>>>,
}
#[async_trait]
impl Subgraph for SyncAdmin {
    fn name(&self) -> &str {
        "sync-admin"
    }
    fn sdl(&self) -> &str {
        ph_api::SYNC_ADMIN_SDL
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value> {
        ensure!(ctx.is_operator()?, Fault::FORBIDDEN);
        let args = &request.arguments;
        if request.field == "syncDisconnectRemoteDrive" {
            let remotes = self.remotes.get().context("no remote drives")?;
            remotes.disconnect(text(args, "driveId")?).await?;
            return Ok(json!(true));
        }
        let sync = &self.host.sync;
        if request.field == "syncAcceptOlderCopy" {
            let drive = args.get("driveId").and_then(Value::as_str);
            return Ok(json!(sync.settle_older_copies(drive).await?));
        }
        let channels = sync.states().await?;
        let channel = report::select(&channels, text(args, "remoteName")?)?;
        let repair = match request.field.as_str() {
            "syncRequeueDeadLetter" => Repair::Retry(text(args, "id")?),
            "syncClearDeadLetter" => Repair::ClearDiagnostic(text(args, "id")?),
            "syncResetChannel" => Repair::Rebuild,
            _ => bail!("unknown sync mutation"),
        };
        sync.repair(channel.role, &channel.id, repair).await?;
        Ok(json!(true))
    }
}
