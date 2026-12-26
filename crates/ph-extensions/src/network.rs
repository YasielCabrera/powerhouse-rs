//! The hosts that the code of a package may reach.
use crate::Result;
use anyhow::ensure;
use serde::Serialize;
use std::{net::IpAddr, sync::Arc};

/// Names such as `api.example.com`, addresses, and `*.example.com` for all
/// names below one. The empty list permits no host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Hosts(Arc<[String]>);
impl Hosts {
    pub fn new<T: AsRef<str>>(names: &[T]) -> Result<Self> {
        let names = names.iter().map(|name| {
            let name = name.as_ref();
            let host = name.strip_prefix("*.").unwrap_or(name);
            let address = host.parse::<IpAddr>().ok();
            let label = |label: &str| {
                let plain = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_');
                !label.is_empty() && label.bytes().all(plain)
            };
            ensure!(
                if address.is_some() {
                    host == name
                } else {
                    host.split('.').all(label)
                },
                "{name:?} is not the name of a host, such as api.example.com or *.example.com. Leave out the scheme, the port and the path"
            );
            // An address has several texts, and a URL has the short one.
            Ok(address.map_or_else(|| name.to_ascii_lowercase(), |ip| ip.to_string()))
        });
        Ok(Self(names.collect::<Result<_>>()?))
    }
    /// `host` is a name or an address, as in a URL. `limitHosts` of
    /// `network.mjs` has the same rule.
    pub fn allows(&self, host: &str) -> bool {
        let host = host.trim_matches(['[', ']']);
        let host = host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase();
        self.0.iter().any(|name| match name.strip_prefix('*') {
            Some(end) => host.len() > end.len() && host.ends_with(end),
            None => host == *name,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_permits_only_its_hosts() {
        let hosts = Hosts::new(&[
            "API.example.com",
            "*.example.org",
            "192.0.2.1",
            "2001:DB8:0:0::1",
        ])
        .unwrap();
        for host in ["api.example.com", "Api.Example.com.", "a.example.org"] {
            assert!(hosts.allows(host), "{host}");
        }
        for host in ["b.a.example.org", "192.0.2.1", "[2001:db8::1]"] {
            assert!(hosts.allows(host), "{host}");
        }
        for host in [
            "example.com",
            "x.api.example.com",
            "example.org",
            ".example.org",
            "badexample.org",
            "api.example.com.evil.net",
            "",
        ] {
            assert!(!hosts.allows(host), "{host}");
        }
        assert!(!Hosts::new::<&str>(&[]).unwrap().allows("example.com"));
        for name in [
            "https://a.com",
            "a.com:443",
            "a.com/x",
            "*",
            "a.*.com",
            "",
            "*.192.0.2.1",
        ] {
            assert!(Hosts::new(&[name]).is_err(), "{name}");
        }
    }
}
