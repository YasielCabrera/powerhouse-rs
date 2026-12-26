use super::*;
use ph_identity::{Claims, Credentials};

/// Lets an operator change the accepted credentials of a server that keeps them
/// in its store. `ph-rs identity` cannot write there while the server runs.
pub(crate) struct IdentityAdmin(pub Credentials);

fn row(claims: &Claims) -> Value {
    json!({
        "address": claims.address,
        "networkId": claims.network_id,
        "chainId": claims.chain_id,
        "appDid": claims.app_key,
        "expiresAt": claims.expires_at,
    })
}
#[async_trait]
impl Subgraph for IdentityAdmin {
    fn name(&self) -> &str {
        "identity-admin"
    }
    fn sdl(&self) -> &str {
        ph_api::IDENTITY_ADMIN_SDL
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value> {
        ensure!(ctx.is_operator()?, Fault::FORBIDDEN);
        let args = &request.arguments;
        match request.field.as_str() {
            "identityCredentials" => {
                self.0.refresh().await?;
                Ok(self.0.grants()?.iter().map(row).collect())
            }
            "identityGrantCredential" => {
                let proof = &args["credential"];
                let now = ph_runtime::now();
                let grant = |all: &Credentials| all.grant_credential(proof, now);
                Ok(row(&self.0.change(grant).await?))
            }
            "identityRevokeCredential" => {
                let (address, app) = (text(args, "address")?, text(args, "appDid")?);
                let chain = args["chainId"].as_f64().unwrap_or(1.0);
                ensure!(
                    chain >= 0.0 && chain.fract() == 0.0,
                    Fault::BAD_USER_INPUT.because("invalid chainId")
                );
                let revoke =
                    |all: &Credentials| all.invalidate(address, Some(chain as u64), Some(app));
                Ok(json!(self.0.change(revoke).await? > 0))
            }
            _ => bail!("unknown identity field"),
        }
    }
}
