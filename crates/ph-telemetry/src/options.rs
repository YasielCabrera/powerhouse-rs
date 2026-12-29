//! The settings.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct Options {
    /// Collector base URL. Per-signal OTLP paths are appended here.
    pub endpoint: String,
    /// The full URL for traces, if they go to another collector.
    pub traces_endpoint: Option<String>,
    /// False sends traces only.
    pub metrics: bool,
    /// The name of this server in the exported data.
    pub service_name: String,
    /// The time between two exports of metrics.
    pub interval_ms: u64,
    /// The time for one export.
    pub timeout_ms: u64,
    /// The part of the traces to send, from 0 to 1.
    pub sample_ratio: f64,
    /// Whether the caller of a request decides if its trace is sent, with the
    /// flag of its `traceparent`. Set it only if every request comes through a
    /// proxy of yours that sets this header. Without it, `sampleRatio` decides.
    pub trust_callers: bool,
    /// Describe this server in all exported data, such as `tenant.id`.
    pub attributes: BTreeMap<String, String>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:4318".into(),
            traces_endpoint: None,
            metrics: true,
            // Both as in TypeScript, so its dashboards show this server.
            service_name: "switchboard".into(),
            interval_ms: 5000,
            timeout_ms: 3000,
            sample_ratio: 1.,
            trust_callers: false,
            attributes: Default::default(),
        }
    }
}
impl Options {
    pub fn validate(&self) -> Result<()> {
        for endpoint in std::iter::once(&self.endpoint).chain(&self.traces_endpoint) {
            let url = url::Url::parse(endpoint)?;
            ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.host().is_some()
                    && url.query().is_none()
                    && url.fragment().is_none()
                    && url.username().is_empty()
                    && url.password().is_none(),
                "use a collector URL without credentials, query or fragment"
            );
        }
        ensure!(
            self.attributes.len() <= 64
                && self
                    .attributes
                    .iter()
                    .all(|(k, v)| (1..=128).contains(&k.len()) && v.len() <= 1024),
            "telemetry has too many attributes, or one is too long"
        );
        ensure!(
            (100..=3600000).contains(&self.interval_ms) && (100..=30000).contains(&self.timeout_ms),
            "invalid telemetry interval or timeout"
        );
        ensure!(
            (0.0..=1.0).contains(&self.sample_ratio),
            "trace sampling ratio must be from zero to one"
        );
        ensure!(
            !self.service_name.trim().is_empty() && self.service_name.len() <= 128,
            "invalid telemetry service name"
        );
        Ok(())
    }
}

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ErrorReports {
    /// Where to send events. It has a key, so do not log it.
    pub dsn: String,
    /// The environment in each report, such as `production`.
    pub environment: Option<String>,
    /// The release in each report.
    pub release: Option<String>,
}
impl std::fmt::Debug for ErrorReports {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ErrorReports")
            .field("environment", &self.environment)
            .field("release", &self.release)
            .finish_non_exhaustive()
    }
}
impl ErrorReports {
    pub fn validate(&self) -> Result<()> {
        // The error of the parser can repeat the address with its key.
        #[cfg(feature = "native")]
        let valid = self.dsn.parse::<sentry::types::Dsn>().is_ok();
        #[cfg(not(feature = "native"))]
        let valid = Dsn::parse(&self.dsn).is_some();
        ensure!(valid, "SENTRY_DSN is not a valid address");
        Ok(())
    }
    #[cfg(feature = "json")]
    pub(crate) fn address(&self) -> Result<Dsn> {
        use anyhow::Context;
        Dsn::parse(&self.dsn).context("SENTRY_DSN is not a valid address")
    }
}

/// The parts of a DSN, `https://<key>@<server>/<project>`.
#[cfg(any(feature = "json", not(feature = "native")))]
pub(crate) struct Dsn {
    #[cfg_attr(not(feature = "json"), expect(dead_code))]
    pub key: String,
    #[cfg_attr(not(feature = "json"), expect(dead_code))]
    pub envelopes: url::Url,
}
#[cfg(any(feature = "json", not(feature = "native")))]
impl Dsn {
    fn parse(text: &str) -> Option<Self> {
        let mut url = url::Url::parse(text).ok()?;
        let key = url.username().to_owned();
        let path = url.path().trim_end_matches('/').to_owned();
        let (folder, project) = path.rsplit_once('/')?;
        let valid = matches!(url.scheme(), "http" | "https")
            && url.has_host()
            && !key.is_empty()
            && !project.is_empty();
        if !valid {
            return None;
        }
        url.set_path(&format!("{folder}/api/{project}/envelope/"));
        url.set_query(None);
        url.set_fragment(None);
        url.set_username("").ok()?;
        url.set_password(None).ok()?;
        let envelopes = url;
        Some(Self { key, envelopes })
    }
}
