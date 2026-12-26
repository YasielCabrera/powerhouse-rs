//! What a server on a platform with limits of its own needs.
use super::Config;
use anyhow::{Context, Result, ensure};

impl Config {
    pub(super) fn check_platform(&self) -> Result<()> {
        if let Some(address) = &self.server.sync_url {
            check_address("server.syncUrl", address)?;
        }
        let attachments = &self.attachments;
        ensure!(
            self.server.limits.platform.is_none()
                || !attachments.enabled
                || attachments.s3.is_some(),
            "server.limits.platform needs S3 for attachments, with uploads and downloads that do not go through this server, because the platform refuses large requests. Set attachments.s3, or PH_ATTACHMENT_STORAGE=s3 with its variables, or turn attachments off with attachments.enabled"
        );
        Ok(())
    }
    /// What the operator should know, although the server can start.
    pub(crate) fn platform_notice(&self) -> Option<String> {
        let platform = self.server.limits.platform?;
        self.server.sync_url.is_none().then(|| {
            let most = platform.max_request() as f64 / 1e6;
            format!(
                "this platform refuses requests above {most} MB, and a TypeScript client then gives up what it wanted to send. Start one more server with the same store in a place without this limit, and set server.syncUrl or PH_SYNC_URL to its address. A client that has a drive already goes there after it removed the drive and added it again"
            )
        })
    }
}
/// The address of a server, which can have a path.
pub(super) fn check_address(setting: &str, address: &str) -> Result<()> {
    let url = url::Url::parse(address)
        .with_context(|| format!("{setting} must be a domain or an HTTP address"))?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "{setting} must be an HTTP address without a login, a query and a fragment"
    );
    ensure!(
        !url.path().contains("/graphql"),
        "{setting} is the address of the server, without /graphql"
    );
    Ok(())
}
