use super::*;
use ph_wire::Fault;

pub(crate) struct Admin(pub(crate) Inspector);
#[async_trait]
impl Subgraph for Admin {
    fn name(&self) -> &str {
        "inspection-admin"
    }
    fn sdl(&self) -> &str {
        ph_api::INSPECTION_ADMIN_SDL
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value> {
        ensure!(ctx.is_operator()?, Fault::FORBIDDEN);
        let s = &self.0;
        let args = &request.arguments;
        match request.field.as_str() {
            "inspectionAdmin" => Ok(
                json!({"processors":!s.runners().is_empty(),"catchUpPriority":!s.runners().is_empty(),
                "memoryTelemetry":memory::process_memory().is_some(),"keyframes":true}),
            ),
            "inspectionSetCatchUpPriority" => {
                let level = if args["level"].is_null() {
                    None
                } else {
                    Some(
                        args["level"]
                            .as_u64()
                            .context(Fault::BAD_USER_INPUT.because("invalid level"))?
                            as usize,
                    )
                };
                s.managed.priority().set(text(args, "mode")?, level)?;
                Ok(json!(true))
            }
            "inspectionSetMemoryTelemetry" => {
                s.memory.configure(args)?;
                Ok(json!(true))
            }
            "inspectionWriteHeapSnapshot" => {
                bail!("UNSUPPORTED: a native Rust process has no V8 heap")
            }
            "inspectionRetryProcessor" | "inspectionRerunProcessor" => {
                let id = text(args, "processorId")?;
                let runner = Runner::owner_of(&s.runners(), id).await?;
                let target = s.host.reactor.store().head().await?;
                if request.field == "inspectionRerunProcessor" {
                    let from = args["fromOrdinal"]
                        .as_f64()
                        .context(Fault::BAD_USER_INPUT)?;
                    ensure!(
                        (0.0..=9007199254740991.0).contains(&from) && from.fract() == 0.0,
                        Fault::BAD_USER_INPUT.because("invalid ordinal")
                    );
                    ph_rt::sendable(runner.rerun(id, from as u64, args["clear"] == true)).await?;
                } else {
                    ph_rt::sendable(runner.retry(id)).await?;
                }
                // The supervised runner owns the lease. Timing out only stops
                // this observer. No transaction or effect is cancelled.
                runner.wait_for(id, target, Duration::from_secs(2)).await?;
                Ok(json!(true))
            }
            "maintenance" => s.maintenance.current().await,
            "startMaintenance" => s.maintenance.start(text(args, "kind")?).await,
            "cancelMaintenance" => s.maintenance.cancel().await,
            other => s.keyframes.resolve(other, args),
        }
    }
}
