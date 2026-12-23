//! The Switchboard storage profile keeps provider credentials out of the
//! serializable configuration. Explicit S3 settings use the TypeScript layout.
//! The original AWS profile retains its own paths for existing installations.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use url::Url;

const ACCESS: &str = "PH_ATTACHMENT_S3_ACCESS_KEY_ID";
const SECRET: &str = "PH_ATTACHMENT_S3_SECRET_ACCESS_KEY";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct S3Config {
    /// The address of the S3 service.
    pub endpoint: String,
    /// The region of the bucket.
    pub region: String,
    /// The start of each object name.
    #[serde(default = "default_prefix")]
    pub prefix: String,
    /// Put the bucket in the path and not in the host name.
    #[serde(default)]
    pub force_path_style: bool,
}
fn default_prefix() -> String {
    "attachments".to_owned()
}

fn required(read: &dyn Fn(&str) -> Option<String>, name: &str) -> Result<String> {
    read(name)
        .filter(|v| !v.is_empty() && v.trim() == v)
        .with_context(|| format!("{name} is required and cannot have surrounding whitespace"))
}

impl S3Config {
    pub fn read(read: &dyn Fn(&str) -> Option<String>) -> Result<(String, Self)> {
        let bucket = required(read, "PH_ATTACHMENT_S3_BUCKET")?;
        let settings = Self {
            endpoint: required(read, "PH_ATTACHMENT_S3_ENDPOINT")?
                .trim_end_matches('/')
                .into(),
            region: required(read, "PH_ATTACHMENT_S3_REGION")?,
            prefix: read("S3_ATTACHMENT_PREFIX")
                .unwrap_or_else(default_prefix)
                .trim_end_matches('/')
                .into(),
            force_path_style: read("PH_ATTACHMENT_S3_FORCE_PATH_STYLE")
                .map(|v| v.parse::<bool>())
                .transpose()
                .context("invalid PH_ATTACHMENT_S3_FORCE_PATH_STYLE")?
                .unwrap_or(false),
        };
        settings.validate(&bucket)?;
        required(read, ACCESS)?;
        required(read, SECRET)?;
        Ok((bucket, settings))
    }
    pub fn validate(&self, bucket: &str) -> Result<()> {
        self.url(bucket)?;
        ensure!(
            !self.region.is_empty()
                && self
                    .region
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.')),
            "invalid S3 region"
        );
        ensure!(
            self.prefix.split('/').all(|s| {
                s.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
            }),
            "invalid S3_ATTACHMENT_PREFIX"
        );
        Ok(())
    }
    fn url(&self, bucket: &str) -> Result<Url> {
        ensure!(
            !bucket.is_empty()
                && bucket.len() <= 255
                && bucket.split('.').all(|s| !s.is_empty()
                    && s.bytes()
                        .all(|v| v.is_ascii_alphanumeric() || matches!(v, b'-' | b'_'))),
            "invalid S3 bucket"
        );
        let mut url = Url::parse(&self.endpoint).context("invalid PH_ATTACHMENT_S3_ENDPOINT")?;
        let host = url
            .host_str()
            .context("S3 endpoint requires a host")?
            .to_owned();
        let loopback = matches!(host.as_str(), "localhost" | "127.0.0.1" | "[::1]");
        ensure!(
            self.endpoint.trim() == self.endpoint
                && !self.endpoint.contains(['\r', '\n', '\t', '\\'])
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && (url.scheme() == "https" || (url.scheme() == "http" && loopback)),
            "S3 endpoint requires HTTPS or HTTP on loopback, without credentials, query or fragment"
        );
        // IP endpoints cannot host bucket subdomains. Follow the SDK's
        // path-style fallback for them and for TLS wildcard mismatches.
        if !self.path_style(bucket, &url) {
            url.set_host(Some(&format!("{bucket}.{host}")))?;
        }
        Ok(url)
    }
    fn path_style(&self, bucket: &str, url: &Url) -> bool {
        self.force_path_style
            || url.domain().is_none()
            || (url.scheme() == "https" && bucket.contains('.'))
            || !(3..=63).contains(&bucket.len())
            || bucket.bytes().any(|b| b == b'_' || b.is_ascii_uppercase())
    }
}

#[cfg(feature = "s3")]
pub(super) mod direct;
