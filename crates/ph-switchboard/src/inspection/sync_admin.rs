use super::*;
use ph_sync::Repair;
use ph_wire::Fault;

/// Lets an operator repair one document of a sync channel without a restart.
pub(crate) struct SyncAdmin(pub(crate) Host);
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
        let sync = &self.0.sync;
        let channels = sync.channels().await?;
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
