//! `ph-rs install --url`: send the archive of a package to a server without
//! folders, and install it there.
use crate::{online::Server, packages::Archive};
use anyhow::{Context, Result, anyhow, bail, ensure};
use ph_registry::Release;
use ph_remote::Graphql;
use reqwest::{Client, StatusCode, header};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::time::Duration;

const TOKEN: &str = "--server-token-env";

/// The packages of a server in which the caller is an administrator.
pub struct Uploads {
    client: Client,
    server: Server,
    /// Never print it.
    authorization: String,
}
impl Uploads {
    /// Fails if the server would refuse the upload, before anything else runs.
    pub async fn open(url: &str, token_env: Option<&str>) -> Result<Self> {
        let server = Server::with_token(url, token_env, TOKEN)?;
        let authorization = server.authorization().map(str::to_owned);
        let authorization = authorization.with_context(|| {
            format!("name the variable with the token of an administrator with `{TOKEN}`. `ph-rs access-token` prints a token")
        })?;
        let uploads = Self {
            client: server.http()?.build()?,
            server,
            authorization,
        };
        // The server checks the rights first, and then it finds no archive.
        let (status, reason) = uploads.put(&"0".repeat(64), None, vec![]).await?;
        match status {
            StatusCode::BAD_REQUEST => Ok(uploads),
            _ => bail!(uploads.refusal(status, &reason)),
        }
    }
    async fn put(
        &self,
        digest: &str,
        registry: Option<&str>,
        archive: Vec<u8>,
    ) -> Result<(StatusCode, String)> {
        let url = self
            .server
            .endpoint(&format!("/operator/packages/{digest}"));
        let mut token = header::HeaderValue::from_str(&self.authorization)?;
        token.set_sensitive(true);
        let request = self.client.put(url.clone());
        let request = request.query(&registry.map(|url| [("registryUrl", url)]));
        let request = request.header(header::AUTHORIZATION, token).body(archive);
        let answer = request.send().await;
        let answer = answer.with_context(|| format!("no answer from {url}"))?;
        let status = answer.status();
        let body: Value = answer.json().await.unwrap_or_default();
        let reason = body["error"]["message"].as_str().unwrap_or_default();
        Ok((status, reason.to_owned()))
    }
    fn refusal(&self, status: StatusCode, reason: &str) -> String {
        let advice = match status {
            StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED => {
                "this server takes no packages over the network. Check the address. On the machine of a server with folders, run the command without `--url`"
            }
            StatusCode::UNAUTHORIZED => "the server refused the token. It can have ended",
            StatusCode::FORBIDDEN => {
                "the account of the token must be one of the administrators of the server"
            }
            status if status.is_redirection() => {
                self.server.advice(status.as_u16()).unwrap_or_default()
            }
            _ => reason,
        };
        match advice {
            "" => format!("the server answered with HTTP {status}"),
            advice => advice.to_owned(),
        }
    }
    /// The server keeps the old version until the new one runs.
    pub async fn install(&self, release: Release, archive: Archive) -> Result<Value> {
        let mut report = archive.report()?;
        // The server knows whether it has a companion for the other parts.
        let needs_node = archive.package.manifest().needs_node(true);
        ensure!(
            needs_node.is_empty(),
            "{} cannot run in this server, which does not have Node: {}",
            release.name,
            needs_node.join(", ")
        );
        for missing in archive.package.missing() {
            eprintln!(
                "warning: {} comes without its {}: {}",
                release.name, missing.part, missing.reason
            );
        }
        let registry = release.registry.as_str().trim_end_matches('/');
        let sent = self.put(&archive.digest, Some(registry), archive.bytes);
        let (status, reason) = sent.await?;
        ensure!(status.is_success(), self.refusal(status, &reason));
        self.activate(&release.name, &archive.digest).await?;
        report["registry"] = json!(release.registry);
        report["integrity"] = json!(release.integrity);
        Ok(report)
    }
    async fn packages<T: DeserializeOwned>(&self, call: &str, name: &str) -> Result<T> {
        let endpoint = self.server.endpoint("/graphql/packages");
        let token = self.authorization.clone();
        // The server starts the code of a package before it answers.
        let client = Graphql::with_timeout(endpoint.as_str(), Duration::from_secs(120))?
            .authenticated(move || Ok(token.clone()));
        client
            .request(call, json!({ "name": name }), "Packages")
            .await
    }
    async fn activate(&self, name: &str, digest: &str) -> Result<()> {
        const INSTALL: &str = "mutation($name: String!) { Packages { installPackage(name: $name) { package { name } } } }";
        const LIST: &str = "mutation { Packages { reloadPackages { name digest installed } } }";
        #[derive(Deserialize)]
        struct Package {
            name: String,
            digest: String,
            installed: bool,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Packages {
            reload_packages: Vec<Package>,
        }
        let answer = self.packages::<Value>(INSTALL, name).await;
        let refused = answer.err().map(|error| {
            // An earlier try can have installed it, and then its answer got lost.
            let done = error.to_string().contains("PackageAlreadyInstalledError");
            let error = error.context(format!(
                "the server has the files of {name}, but it did not install them. What ran before still runs"
            ));
            (done, error)
        });
        if let Some((false, error)) = refused {
            return Err(error);
        }
        let all: Packages = self.packages(LIST, name).await?;
        let mut all = all.reload_packages.iter();
        if all.any(|p| p.installed && p.name == name && p.digest == digest) {
            return Ok(());
        }
        let other = format!(
            "somebody else uploaded {name} at the same time, and the server has that one. Compare the versions, and run this command again if you want yours"
        );
        Err(refused.map_or_else(|| anyhow!(other), |(_, error)| error))
    }
}
