//! The addresses that a request may reach. A user or a document can choose an
//! address, and a request must then not reach the private network of the server.
use crate::{Error, Url};
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    sync::Arc,
};
use url::Host;

/// What `guardNetwork` of the pieces refuses.
const INTERNAL_V4: &[(Ipv4Addr, u8)] = &[
    (Ipv4Addr::new(0, 0, 0, 0), 8),
    (Ipv4Addr::new(10, 0, 0, 0), 8),
    (Ipv4Addr::new(100, 64, 0, 0), 10),
    (Ipv4Addr::new(127, 0, 0, 0), 8),
    (Ipv4Addr::new(169, 254, 0, 0), 16),
    (Ipv4Addr::new(172, 16, 0, 0), 12),
    (Ipv4Addr::new(192, 0, 0, 0), 24),
    (Ipv4Addr::new(192, 0, 2, 0), 24),
    (Ipv4Addr::new(192, 88, 99, 0), 24),
    (Ipv4Addr::new(192, 168, 0, 0), 16),
    (Ipv4Addr::new(198, 18, 0, 0), 15),
    (Ipv4Addr::new(198, 51, 100, 0), 24),
    (Ipv4Addr::new(203, 0, 113, 0), 24),
    (Ipv4Addr::new(224, 0, 0, 0), 3),
];
/// The networks of a home, of an office or of a host.
const PRIVATE_V4: &[(Ipv4Addr, u8)] = &[
    (Ipv4Addr::new(10, 0, 0, 0), 8),
    (Ipv4Addr::new(100, 64, 0, 0), 10),
    (Ipv4Addr::new(172, 16, 0, 0), 12),
    (Ipv4Addr::new(192, 168, 0, 0), 16),
];
const PRIVATE_V6: (Ipv6Addr, u8) = (Ipv6Addr::new(0xfc00, 0, 0, 0, 0, 0, 0, 0), 7);
const UNICAST_V6: (Ipv6Addr, u8) = (Ipv6Addr::new(0x2000, 0, 0, 0, 0, 0, 0, 0), 3);
/// Special ranges, and those that contain an IPv4 address.
const INTERNAL_V6: &[(Ipv6Addr, u8)] = &[
    (Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, 0), 23),
    (Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 0), 32),
    (Ipv6Addr::new(0x2002, 0, 0, 0, 0, 0, 0, 0), 16),
    (Ipv6Addr::new(0x3fff, 0, 0, 0, 0, 0, 0, 0), 20),
];
fn within_v4(ip: Ipv4Addr, (range, bits): (Ipv4Addr, u8)) -> bool {
    (ip.to_bits() ^ range.to_bits())
        .checked_shr(32 - u32::from(bits))
        .unwrap_or(0)
        == 0
}
fn within_v6(ip: Ipv6Addr, (range, bits): (Ipv6Addr, u8)) -> bool {
    (ip.to_bits() ^ range.to_bits())
        .checked_shr(128 - u32::from(bits))
        .unwrap_or(0)
        == 0
}
fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => !INTERNAL_V4.iter().any(|range| within_v4(ip, *range)),
        IpAddr::V6(ip) => {
            within_v6(ip, UNICAST_V6) && !INTERNAL_V6.iter().any(|range| within_v6(ip, *range))
        }
    }
}
fn is_private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => PRIVATE_V4.iter().any(|range| within_v4(ip, *range)),
        IpAddr::V6(ip) => within_v6(ip, PRIVATE_V6),
    }
}
/// The address in a URL. A name has one only after the lookup.
fn literal(url: &Url) -> Option<IpAddr> {
    match url.host()? {
        Host::Ipv4(ip) => Some(ip.into()),
        Host::Ipv6(ip) => Some(IpAddr::V6(ip).to_canonical()),
        Host::Domain(_) => None,
    }
}
/// Whether the name is `end` or below it.
fn is_below(name: &str, end: &str) -> bool {
    let rest = name.strip_suffix(end);
    rest.is_some_and(|rest| rest.is_empty() || rest.ends_with('.'))
}
fn plain(name: &str) -> String {
    name.trim_end_matches('.').to_ascii_lowercase()
}

/// The addresses that a request may reach.
#[derive(Clone, PartialEq)]
pub struct Egress {
    allowed: Arc<Vec<(IpAddr, u8)>>,
    /// Also the addresses that are not named.
    others: Others,
}
#[derive(Clone, Copy, PartialEq)]
enum Others {
    None,
    Public,
    /// The public ones and those of private networks.
    Network,
    /// `proxy` tells whether the proxy of the environment may look up the name.
    All {
        proxy: bool,
    },
}
/// The ends of names that belong to a private network or to one computer.
const INTERNAL_NAMES: &[&str] = &[
    "localhost",
    "local",
    "localdomain",
    "internal",
    "intranet",
    "private",
    "corp",
    "home",
    "lan",
    "home.arpa",
];
impl Egress {
    /// The rule for `url`. An operator chose the URL if it is `trusted`. Plain
    /// HTTP only reaches the addresses in `allowed`, such as `10.0.0.0/8`.
    pub fn new(allowed: &[String], url: &Url, trusted: bool) -> Result<Self, Error> {
        let others = match url.scheme() {
            "https" if trusted => Others::All { proxy: false },
            "https" => Others::Public,
            "http" => Others::None,
            _ => return Err(Error::Scheme(url.clone())),
        };
        let range = |entry: &String| {
            let (address, bits) = match entry.split_once('/') {
                Some((address, bits)) => (address, Some(bits)),
                None => (entry.as_str(), None),
            };
            let address: IpAddr = address.parse().ok()?;
            let most = if address.is_ipv4() { 32 } else { 128 };
            let bits = bits.map_or(Ok(most), str::parse).ok();
            Some((address, bits.filter(|bits| *bits <= most)?))
        };
        let ranges = allowed
            .iter()
            .map(|entry| range(entry).ok_or_else(|| Error::Range(entry.clone())));
        Ok(Self {
            allowed: Arc::new(ranges.collect::<Result<_, _>>()?),
            others,
        })
    }
    /// For a URL that an operator wrote in the settings.
    pub fn operator() -> Self {
        Self {
            allowed: Default::default(),
            others: Others::All { proxy: true },
        }
    }
    /// For a URL that the server at `base` named in an answer from `peer`, see
    /// [`Response::peer`](crate::Response::peer). A server in a
    /// private network can name addresses in private networks, and one on this
    /// computer all of them. Any other server can only name public ones.
    pub fn named_by(base: &Url, peer: Option<IpAddr>) -> Self {
        let ip = literal(base).or(peer.map(|peer| peer.to_canonical()));
        let name = plain(base.host_str().unwrap_or_default());
        let others = match ip {
            _ if is_below(&name, "localhost") => Others::All { proxy: true },
            Some(ip) if ip.is_loopback() => Others::All { proxy: true },
            Some(ip) if is_private(ip) => Others::Network,
            None if cfg!(target_arch = "wasm32") && Self::public(base).is_err() => Others::Network,
            _ => Others::Public,
        };
        Self {
            allowed: Default::default(),
            others,
        }
    }
    /// Refuse a URL that is not on a public host, for code that sends the
    /// request by itself. The scheme can be `http` too, and the one of a
    /// WebSocket. See [`Egress::check_unseen`] for what this cannot see.
    pub fn public(url: &Url) -> Result<(), Error> {
        if !matches!(url.scheme(), "https" | "http" | "wss" | "ws") {
            return Err(Error::Scheme(url.clone()));
        }
        let rule = Self {
            allowed: Default::default(),
            others: Others::Public,
        };
        rule.check_unseen(url)
    }
    /// A proxy would look up the name itself, without the rules.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn allows_proxy(&self) -> bool {
        self.others == Others::All { proxy: true }
    }
    /// Whether a request may reach this address.
    pub fn permits(&self, ip: IpAddr) -> bool {
        let ip = ip.to_canonical();
        let named = self.allowed.iter().any(|range| match (ip, range) {
            (IpAddr::V4(ip), (IpAddr::V4(range), bits)) => within_v4(ip, (*range, *bits)),
            (IpAddr::V6(ip), (IpAddr::V6(range), bits)) => within_v6(ip, (*range, *bits)),
            _ => false,
        });
        named
            || match self.others {
                Others::None => false,
                Others::Public => is_public(ip),
                Others::Network => is_public(ip) || is_private(ip),
                Others::All { .. } => true,
            }
    }
    /// Refuse a literal address that is not permitted. A name has an address
    /// only after the lookup.
    pub(crate) fn check_literal(&self, url: &Url) -> Result<(), Error> {
        if url.host().is_none() {
            return Err(Error::Request("the address has no host".into()));
        }
        let Some(ip) = literal(url) else {
            return Ok(());
        };
        match self.permits(ip) {
            true => Ok(()),
            false => Err(Error::Refused(ip.to_string())),
        }
    }
    /// The check for a platform that does not show the address of a name, such
    /// as `fetch`. It refuses the names of private networks. It cannot see a
    /// public name with a private address.
    pub(crate) fn check_unseen(&self, url: &Url) -> Result<(), Error> {
        self.check_literal(url)?;
        let Some(Host::Domain(name)) = url.host() else {
            return Ok(());
        };
        let own = plain(name);
        let internal = !own.contains('.') || INTERNAL_NAMES.iter().any(|end| is_below(&own, end));
        match self.others {
            Others::All { .. } => Ok(()),
            Others::Public if !internal => Ok(()),
            Others::Network if !is_below(&own, "localhost") => Ok(()),
            _ => Err(Error::Refused(name.to_owned())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_without_a_visible_address_must_be_public() {
        let check = |url: &str, trusted: bool| {
            let url = Url::parse(url).unwrap();
            let rule = Egress::new(&["10.0.0.0/8".into()], &url, trusted).unwrap();
            rule.check_unseen(&url).is_ok()
        };
        for host in ["api.example.com", "api.example.com.", "1.1.1.1", "10.1.2.3"] {
            assert!(check(&format!("https://{host}/"), false), "{host}");
        }
        for host in [
            "localhost",
            "LOCALHOST.",
            "app.localhost",
            "db",
            "printer.local",
            "metadata.google.internal",
            "router.home.arpa",
            "127.0.0.1",
            "2130706433",
            "0x7f.1",
            "192.168.1.1",
            "[::1]",
            "[::ffff:169.254.169.254]",
        ] {
            assert!(!check(&format!("https://{host}/"), false), "{host}");
        }
        // Only an operator may name them.
        assert!(check("https://db.internal/", true));
        let public = |url: &str| Egress::public(&Url::parse(url).unwrap()).is_ok();
        assert!(public("http://api.example.com/") && public("wss://1.1.1.1/"));
        assert!(!public("http://10.1.2.3/") && !public("ws://localhost/"));
        assert!(!public("ftp://api.example.com/"));
        // Plain HTTP reaches named addresses only, and a name shows none.
        assert!(check("http://10.1.2.3/", false));
        assert!(!check("http://api.example.com/", true));
        assert!(!check("http://1.1.1.1/", true));
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn a_server_names_addresses_of_its_own_kind_of_network() {
        for (base, expected) in [
            ("http://127.0.0.1:4001/", Others::All { proxy: true }),
            ("https://[::1]/", Others::All { proxy: true }),
            ("http://localhost:4001/", Others::All { proxy: true }),
            ("https://10.1.2.3/", Others::Network),
            ("https://100.64.0.1/", Others::Network),
            ("https://[fd00::1]/", Others::Network),
            ("https://[::ffff:192.168.1.1]/", Others::Network),
            ("https://1.1.1.1/", Others::Public),
            ("https://203.0.113.5/", Others::Public),
            // Nobody knows the address of this name.
            ("https://docs.example.org/", Others::Public),
        ] {
            let base = Url::parse(base).unwrap();
            let rule = Egress::named_by(&base, None);
            assert!(rule.others == expected, "{base}");
        }
        let base = Url::parse("https://docs.example.org/").unwrap();
        for (peer, expected) in [
            ("127.0.0.1", Others::All { proxy: true }),
            ("::ffff:10.1.2.3", Others::Network),
            ("1.1.1.1", Others::Public),
        ] {
            let rule = Egress::named_by(&base, Some(peer.parse().unwrap()));
            assert!(rule.others == expected, "{peer}");
        }
        let network = Egress {
            allowed: Default::default(),
            others: Others::Network,
        };
        let permits = |ip: &str| network.permits(ip.parse().unwrap());
        for ip in ["10.0.0.1", "192.168.1.1", "fd00::1", "1.1.1.1"] {
            assert!(permits(ip), "{ip}");
        }
        for ip in [
            "127.0.0.1",
            "::1",
            "0.0.0.0",
            "169.254.169.254",
            "fe80::1",
            "::ffff:127.0.0.1",
            "224.0.0.1",
        ] {
            assert!(!permits(ip), "{ip}");
        }
        let unseen = |url: &str| network.check_unseen(&Url::parse(url).unwrap()).is_ok();
        assert!(unseen("https://files.lan/") && !unseen("https://app.localhost/"));
    }
}
