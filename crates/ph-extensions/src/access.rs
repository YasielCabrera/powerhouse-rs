//! The authorization services of package code. The Rust host decides for the
//! caller of the request that asks, so the package never names an identity
//! that the host then trusts.
use crate::{Result, Value, json};
use anyhow::{Context, bail, ensure};
use ph_api::{AuthGraph, FieldRequest, RequestContext, Right, Subgraph};
use ph_wire::Fault;

pub(crate) const NO_CALLER: &str = "authorization needs the request of a caller. Setup, processors and code that outlives its request have no rights";

fn text<'a>(args: &'a Value, name: &str) -> Result<&'a str> {
    args[name]
        .as_str()
        .filter(|value| !value.is_empty())
        .with_context(|| format!("missing {name}"))
}
pub(crate) async fn service(
    ctx: &RequestContext,
    method: &str,
    args: &Value,
    write: bool,
) -> Result<Value> {
    ctx.valid()?;
    let caller = ctx.subject.address.as_deref();
    let asked = args["address"].as_str();
    let same = match (asked, caller) {
        (Some(asked), Some(caller)) => asked.eq_ignore_ascii_case(caller),
        (asked, caller) => asked.is_none() && caller.is_none(),
    };
    ensure!(
        same,
        "authorization answers only for the caller of the current request"
    );
    match method {
        "decide" => {
            let items = args["items"].as_array().context("missing items")?;
            let mut answers = Vec::with_capacity(items.len());
            for item in items {
                let right = match text(item, "right")? {
                    "read" => Right::Read,
                    "write" => Right::Write,
                    "manage" => Right::Manage,
                    "execute" => Right::Execute(text(item, "operation")?),
                    _ => bail!("unknown right"),
                };
                answers.push(ctx.authorize(text(item, "id")?, right).await?);
            }
            Ok(json!(answers))
        }
        "readable" => Ok(json!(ctx.readable_documents().await?)),
        // The same rules as in the `auth` subgraph of the server.
        "permissions" => {
            let changes = args["changes"] == true;
            ensure!(
                write || !changes,
                Fault::FORBIDDEN.because("changing permissions requires a mutation")
            );
            let request = FieldRequest {
                parent_type: if changes { "Mutation" } else { "Query" }.into(),
                field: text(args, "field")?.into(),
                arguments: args["input"].clone(),
                parent: Value::Null,
                selection: Value::Null,
            };
            AuthGraph.resolve(ctx, request).await
        }
        _ => bail!("unknown authorization service"),
    }
}
