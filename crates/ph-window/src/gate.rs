//! Account binding for ph-desktop-shell. Only a wallet-signed delegation
//! already present in the selected identity directory may admit a local key.
use anyhow::{Context, Result, ensure};
use ph_identity::{AuthorizationPolicy, Enrollment, verify_credential};
use ph_switchboard::{
    Builder, Config, Scope,
    runtime::{Renown, RenownSource},
};
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

pub struct Gate {
    enrollment: Enrollment,
    proofs: Option<Vec<Value>>,
}

impl Gate {
    pub fn from_shell(root: &Path, address: String, kept: bool) -> Result<Self> {
        let enrollment = Enrollment {
            chain_id: 1, // The official shell's local wallet network.
            accounts: [address.to_ascii_lowercase()].into(),
        };
        enrollment.validate()?;
        let proofs = kept.then(|| read_kept(root, &address)).transpose()?;
        Ok(Self { enrollment, proofs })
    }
    pub(crate) fn authorize(self, mut config: Config) -> Result<Builder> {
        let local = self.proofs.is_some();
        config.authorization.policy = AuthorizationPolicy::AdminOnly;
        config.authorization.protected_by_default = true;
        config.authorization.admins = self.enrollment.accounts.iter().cloned().collect();
        config.authorization.require_authenticated_caller = true;
        config
            .authorization
            .require_authenticated_caller_exempt_paths
            .clear();
        config.node.chain_id = 1;
        config.node.network_id = "eip155".to_owned();
        config.node.renown_directory = None;
        let mut authority = None;
        let mut base_url = None;
        if local {
            config.node.renown = None;
            config.node.renown_directory = Some(self.enrollment);
            config
                .authorization
                .require_authenticated_caller_exempt_paths
                .push("/graphql/renown".into());
        } else {
            // The shell is the only source of a run-time authority override.
            // Never infer an issuer from an incoming bearer or the page.
            if let Ok(url) = std::env::var("SWITCHBOARD_URL") {
                config.node.renown = Some(Renown {
                    source: RenownSource::Switchboard,
                    url,
                    cache_ttl_ms: 60_000,
                });
            }
            let provider = config.node.renown.get_or_insert_with(|| Renown {
                source: RenownSource::Rest,
                url: std::env::var("RENOWN_URL").unwrap_or_else(|_| "https://www.renown.id".into()),
                cache_ttl_ms: 60_000,
            });
            if matches!(provider.source, RenownSource::Switchboard) {
                authority = Some(provider.url.clone());
            } else {
                base_url = Some(provider.url.clone());
            }
        }
        // This route publishes where to verify a delegation. It does not
        // carry the account, its password, bearer, proof or filesystem path.
        let info = json!({"local":local, "authority":authority, "baseUrl":base_url});
        let routes = axum::Router::new().route(
            "/session",
            axum::routing::get(move || async move {
                (
                    [(axum::http::header::CACHE_CONTROL, "no-store")],
                    axum::Json(info),
                )
            }),
        );
        let mut builder = Builder::new(config).scope(Scope::new("ph-desktop", routes).public());
        if let Some(proofs) = self.proofs {
            builder = builder.setup(move |runtime, _| {
                let at = now()?;
                for proof in proofs {
                    runtime.credentials.issue(proof, at)?;
                }
                Ok(())
            });
        }
        Ok(builder)
    }
}
fn now() -> Result<i64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_secs()
        .try_into()?)
}
fn read_kept(root: &Path, address: &str) -> Result<Vec<Value>> {
    let path = root.join(".ph/.credentials.json");
    let meta = fs::symlink_metadata(&path).context("missing desktop credential directory")?;
    ensure!(
        meta.is_file() && meta.len() < 8 * 1024 * 1024,
        "invalid desktop credential file"
    );
    let value: Value = serde_json::from_slice(&fs::read(path)?)?;
    let mut proofs = Vec::new();
    let prefix = format!("{}|1|", address.to_lowercase());
    let at = now()?;
    for (binding, credential) in value.as_object().context("invalid FileCredentialKeep")? {
        let Some(did) = binding.strip_prefix(&prefix) else {
            continue;
        };
        // Retired app keys may have expired since this folder was created.
        let Ok(claims) = verify_credential(credential, at) else {
            continue;
        };
        ensure!(
            claims.app_key == did
                && claims.address.eq_ignore_ascii_case(address)
                && claims.chain_id == 1
                && claims.network_id == "eip155"
                && credential["credentialSubject"]["app"] == "connect",
            "desktop credential binding mismatch"
        );
        proofs.push(credential.clone());
    }
    ensure!(
        !proofs.is_empty(),
        "missing active desktop delegation for this account"
    );
    Ok(proofs)
}
