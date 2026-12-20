//! In-process option for prebundled, synchronous models without Node dependencies.
use crate::Model;
use anyhow::{Result, anyhow};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use p256::elliptic_curve::rand_core::{OsRng, RngCore};
use rquickjs::{CatchResultExt, Context, Function, Runtime};
use uuid::Uuid;

impl Model {
    /// Evaluate a trusted IIFE with the interface exported by interop/embedded.ts.
    pub fn embedded(bundle: &str) -> Result<Self> {
        let runtime = Runtime::new()?;
        runtime.set_memory_limit(64 * 1024 * 1024);
        let context = Context::full(&runtime)?;
        let definition = context.with(|ctx| -> Result<String> {
            let globals = ctx.globals();
            globals.set(
                "uuid",
                Function::new(ctx.clone(), || Uuid::new_v4().to_string())?,
            )?;
            globals.set(
                "utf8",
                Function::new(ctx.clone(), |s: String| s.into_bytes())?,
            )?;
            globals.set(
                "randomBytes",
                Function::new(ctx.clone(), |len: u32| {
                    let mut bytes = vec![0u8; len.min(65536) as usize];
                    OsRng.fill_bytes(&mut bytes);
                    bytes
                })?,
            )?;
            globals.set(
                "btoa",
                Function::new(ctx.clone(), |s: String| {
                    STANDARD.encode(s.chars().map(|ch| ch as u8).collect::<Vec<_>>())
                })?,
            )?;
            ctx.eval::<(), _>(include_str!("../interop/quickjs.js"))
                .catch(&ctx)
                .map_err(|e| anyhow!("{e}"))?;
            ctx.eval::<(), _>(bundle)
                .catch(&ctx)
                .map_err(|e| anyhow!("module: {e}"))?;
            ctx.eval("PowerhouseModel.definition")
                .catch(&ctx)
                .map_err(|e| anyhow!("{e}"))
        })?;
        Self::from_bridge(serde_json::from_str(&definition)?, move |line| {
            let result = context.with(|ctx| -> Result<String> {
                let step: Function = ctx.eval("PowerhouseModel.step")?;
                step.call((line,))
                    .catch(&ctx)
                    .map_err(|e| anyhow!("reducer: {e}"))
            })?;
            Ok(serde_json::from_str(&result)?)
        })
    }
}
