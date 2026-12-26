//! Switchboard caller admission, independent of per-document grants.
//! The only data sent to the licence service is the verified account.
use anyhow::{Result, ensure};
use async_trait::async_trait;
use ph_rt::time::{Duration, Instant};
use reqwest::{
    Client, Url,
    header::{AUTHORIZATION, HeaderMap, HeaderValue},
    redirect::Policy,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::sync::Mutex as Lock;

pub const NO_LICENCE: &str = "No licence for this app";

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Source {
    Gate,
    Cache,
    Grace,
    Refused,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Verdict {
    pub allowed: bool,
    pub source: Source,
}

const REFUSED: Verdict = Verdict {
    allowed: false,
    source: Source::Refused,
};
const BACKOFF: Duration = Duration::from_secs(5);

#[async_trait]
pub trait AccessGate: Send + Sync + 'static {
    async fn check(&self, address: &str) -> Verdict;
}

/// Limits for the Vetra gate. Secrets are configured separately and never
/// serialized or included in Debug output.
#[derive(Clone, Debug)]
pub struct Options {
    pub app_id: Option<String>,
    pub timeout: Duration,
    pub default_ttl: Duration,
    pub grace: Duration,
    pub max_entries: usize,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            app_id: None,
            timeout: Duration::from_secs(5),
            default_ttl: Duration::from_secs(60),
            grace: Duration::from_secs(86400),
            max_entries: 10000,
        }
    }
}

#[derive(Default)]
struct Cache {
    oldest: VecDeque<String>,
    entries: BTreeMap<String, Arc<Lock<Record>>>,
}
#[derive(Default)]
struct Record {
    answer: Option<(bool, Instant)>,
    last_positive: Option<Instant>,
    retry: Option<Instant>,
}
impl Record {
    fn grace(&self, now: Instant, limit: Duration) -> Verdict {
        if self
            .last_positive
            .is_some_and(|at| now.saturating_duration_since(at) <= limit)
        {
            Verdict {
                allowed: true,
                source: Source::Grace,
            }
        } else {
            REFUSED
        }
    }
    fn current(&self, now: Instant, limit: Duration) -> Option<Verdict> {
        if let Some((allowed, until)) = self.answer
            && until > now
        {
            Some(Verdict {
                allowed,
                source: Source::Cache,
            })
        } else if self.retry.is_some_and(|retry| retry > now) {
            Some(self.grace(now, limit))
        } else {
            None
        }
    }
    fn record(&mut self, outcome: Outcome, now: Instant, limit: Duration) -> Verdict {
        match outcome {
            Outcome::Answer(allowed, ttl) => {
                self.answer = Some((allowed, now + ttl));
                self.last_positive = allowed.then_some(now);
                self.retry = None;
                Verdict {
                    allowed,
                    source: Source::Gate,
                }
            }
            Outcome::Rejected | Outcome::Unavailable => {
                self.answer = None;
                self.retry = Some(now + BACKOFF);
                if matches!(outcome, Outcome::Rejected) {
                    self.last_positive = None;
                }
                self.grace(now, limit)
            }
        }
    }
}
#[derive(Copy, Clone)]
enum Outcome {
    Answer(bool, Duration),
    Rejected,
    Unavailable,
}

pub struct VetraGate {
    client: Client,
    url: Url,
    limits: Options,
    cache: Mutex<Cache>,
}

impl VetraGate {
    pub fn new(endpoint: &str, token: &str, options: Options) -> Result<Self> {
        let url = Url::parse(endpoint)?;
        ensure!(
            url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
                && url.host().is_some()
                && (url.scheme() == "https"
                    || url.scheme() == "http"
                        && (url.host_str() == Some("localhost")
                            || url
                                .host_str()
                                .and_then(|v| v
                                    .trim_matches(['[', ']'])
                                    .parse::<std::net::IpAddr>()
                                    .ok())
                                .is_some_and(|ip| ip.is_loopback()))),
            "the licence gate requires HTTPS outside loopback"
        );
        ensure!(
            !token.trim().is_empty() && !token.chars().any(char::is_whitespace),
            "missing or invalid gate token"
        );
        ensure!(
            !options.timeout.is_zero() && options.max_entries > 0,
            "invalid gate limits"
        );
        let mut headers = HeaderMap::new();
        let mut auth = HeaderValue::from_str(&format!("Bearer {token}"))?;
        auth.set_sensitive(true);
        headers.insert(AUTHORIZATION, auth);
        if let Some(app_id) = &options.app_id {
            headers.insert("x-vetra-app-id", HeaderValue::from_str(app_id)?);
        }
        let client = Client::builder()
            .timeout(options.timeout)
            .redirect(Policy::none())
            .default_headers(headers)
            .build()?;
        Ok(Self {
            client,
            url,
            limits: options,
            cache: Mutex::default(),
        })
    }

    fn entry(&self, address: &str) -> Option<Arc<Lock<Record>>> {
        let mut cache = self.cache.lock().ok()?;
        if let Some(cell) = cache.entries.get(address) {
            return Some(cell.clone());
        }
        if cache.entries.len() >= self.limits.max_entries {
            // Keep in-flight checks coalesced, even under address churn.
            let pos = cache
                .oldest
                .iter()
                .position(|k| Arc::strong_count(&cache.entries[k]) == 1)?;
            let key = cache.oldest.remove(pos)?;
            cache.entries.remove(&key);
        }
        let cell = Arc::new(Lock::new(Record::default()));
        cache.entries.insert(address.into(), cell.clone());
        cache.oldest.push_back(address.into());
        Some(cell)
    }

    async fn ask(&self, address: &str) -> Outcome {
        let Ok(mut response) = self
            .client
            .post(self.url.clone())
            .json(&json!({"address": address}))
            .send()
            .await
        else {
            return Outcome::Unavailable;
        };
        match response.status().as_u16() {
            400 | 401 => return Outcome::Rejected,
            200 => {}
            _ => return Outcome::Unavailable,
        }
        let mut bytes = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) if chunk.len() + bytes.len() <= 65536 => {
                    bytes.extend_from_slice(&chunk)
                }
                Ok(None) => break,
                _ => return Outcome::Unavailable,
            }
        }
        let Ok(body) = serde_json::from_slice::<Value>(&bytes) else {
            return Outcome::Unavailable;
        };
        let Some(allowed) = body["allowed"].as_bool() else {
            return Outcome::Unavailable;
        };
        let ttl = body["ttlSeconds"]
            .as_f64()
            .map(|v| Duration::from_secs_f64(v.clamp(1., 300.)))
            .unwrap_or(self.limits.default_ttl);
        Outcome::Answer(allowed, ttl)
    }
}
#[async_trait]
impl AccessGate for VetraGate {
    async fn check(&self, address: &str) -> Verdict {
        let address = address.to_ascii_lowercase();
        let Some(cell) = self.entry(&address) else {
            return REFUSED;
        };
        // No await holds a global lock. Cancellation drops this guard so a
        // second caller can retry an interrupted exchange.
        let mut entry = cell.lock().await;
        if let Some(hit) = entry.current(Instant::now(), self.limits.grace) {
            return hit;
        }
        let outcome = self.ask(&address).await;
        entry.record(outcome, Instant::now(), self.limits.grace)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn an_outage_cannot_resurrect_a_revoked_licence() {
        let start = Instant::now();
        let t = |n| start + Duration::from_secs(n);
        let ttl = Duration::from_secs(3);
        let grace = Duration::from_secs(20);
        for refusal in [Outcome::Rejected, Outcome::Answer(false, ttl)] {
            let mut record = Record::default();
            assert_eq!(record.record(Outcome::Unavailable, t(0), grace), REFUSED);
            assert_eq!(record.current(t(4), grace), Some(REFUSED));
            assert_eq!(record.current(t(5), grace), None);
            assert!(
                record
                    .record(Outcome::Answer(true, ttl), t(5), grace)
                    .allowed
            );
            assert_eq!(record.current(t(7), grace).unwrap().source, Source::Cache);
            assert_eq!(record.current(t(8), grace), None);
            assert_eq!(
                record.record(Outcome::Unavailable, t(8), grace).source,
                Source::Grace
            );
            assert_eq!(record.current(t(12), grace).unwrap().source, Source::Grace);
            assert!(record.record(Outcome::Unavailable, t(25), grace).allowed);
            assert_eq!(record.current(t(26), grace), Some(REFUSED));
            assert!(
                record
                    .record(Outcome::Answer(true, ttl), t(32), grace)
                    .allowed
            );
            assert!(!record.record(refusal, t(35), grace).allowed);
            assert_eq!(record.record(Outcome::Unavailable, t(41), grace), REFUSED);
        }
    }
}
