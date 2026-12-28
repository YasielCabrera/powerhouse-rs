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

/// Why the answer behind a drive link is not usable.
#[derive(thiserror::Error, Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriveLinkError {
    #[error("expected a Reactor endpoint on the same origin as the drive link")]
    OtherOrigin,
    #[error("invalid drive metadata")]
    Metadata,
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
        let (status, bytes) = self
            .fetch(Request::get(self.url.clone()), 1024 * 1024)
            .await?;
        ensure!(
            status.is_success(),
            Refused {
                status: status.as_u16(),
                code: None,
                close: None,
                text: format!("Drive discovery HTTP {status}"),
            }
        );
        let mut answer: serde_json::Map<String, Value> =
            serde_json::from_slice(&bytes).context(DriveLinkError::Metadata)?;
        // A server can send TypeScript clients to another address.
        if let Some(own) = answer.remove("ownEndpoint") {
            answer.insert("graphqlEndpoint".into(), own);
        }
        let info: DriveInfo =
            serde_json::from_value(answer.into()).context(DriveLinkError::Metadata)?;
        ph_wire::validate_name(&info.id).context(DriveLinkError::Metadata)?;
        let url = Url::parse(&info.graphql_endpoint).context(DriveLinkError::Metadata)?;
        ensure!(
            url.origin() == self.url.origin()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.path().trim_end_matches('/').ends_with("/graphql/r"),
            DriveLinkError::OtherOrigin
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
