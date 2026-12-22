use super::*;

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
        ensure!(ctx.is_operator()?, "FORBIDDEN");
        let s = &self.0;
        let args = &request.arguments;
        match request.field.as_str() {
            "inspectionAdmin" => Ok(
                json!({"processors":!s.runners().is_empty(),"catchUpPriority":!s.runners().is_empty(),
                "memoryTelemetry":memory_stats::memory_stats().is_some(),"keyframes":true}),
            ),
            "inspectionSetCatchUpPriority" => {
                let level = if args["level"].is_null() {
                    None
                } else {
                    Some(
                        args["level"]
                            .as_u64()
                            .context("BAD_USER_INPUT: invalid level")?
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
                let runner = s
                    .runners()
                    .into_iter()
                    .find(|r| r.name() == id)
                    .context("ProcessorNotFoundError")?;
                let target = s.host.reactor.store().head().await?;
                if request.field == "inspectionRerunProcessor" {
                    let from = args["fromOrdinal"].as_f64().context("BAD_USER_INPUT")?;
                    ensure!(
                        (0.0..=9007199254740991.0).contains(&from) && from.fract() == 0.0,
                        "BAD_USER_INPUT: invalid ordinal"
                    );
                    if args["clear"] == true {
                        runner.reset().await?;
                    } else {
                        runner.rewind(from as u64).await?;
                    }
                }
                runner.wake();
                // The supervised runner owns the lease. Timing out only stops
                // this observer. No transaction or effect is cancelled.
                runner.wait_through(target, Duration::from_secs(2)).await?;
                Ok(json!(true))
            }
            other => s.keyframes.resolve(other, args),
        }
    }
}
