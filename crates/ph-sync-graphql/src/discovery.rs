use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveInfo {
    pub id: String,
    pub slug: Option<String>,
    pub name: String,
    #[serde(default)]
    pub meta: Value,
    pub icon: Option<Value>,
    pub graphql_endpoint: String,
}

impl Graphql {
    pub fn is_drive_link(value: &str) -> bool {
        let Ok(url) = Url::parse(value) else {
            return false;
        };
        let mut parts = url.path().trim_end_matches('/').rsplit('/');
        parts.next().is_some_and(|s| !s.is_empty()) && parts.next() == Some("d")
    }
    /// A drive link is a metadata response. Never let it redirect the
    /// caller's credentials to a different origin.
    pub async fn discover_drive(&self) -> Result<(Self, DriveInfo)> {
        ensure!(
            Self::is_drive_link(self.url.as_str()),
            "expected a /d/ drive link"
        );
        let (status, bytes) = self.fetch(None, 1024 * 1024).await?;
        ensure!(status.is_success(), "Drive discovery HTTP {status}");
        let info: DriveInfo = serde_json::from_slice(&bytes).context("invalid drive metadata")?;
        ph_wire::validate_name(&info.id)?;
        let url = Url::parse(&info.graphql_endpoint)?;
        ensure!(
            url.origin() == self.url.origin()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.path().trim_end_matches('/').ends_with("/graphql/r"),
            "expected a Reactor endpoint on the same origin as the drive link"
        );
        Ok((
            Self {
                url,
                drive_id: None,
                ..self.clone()
            },
            info,
        ))
    }
}
