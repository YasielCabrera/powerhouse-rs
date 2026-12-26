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

/// The addresses that a request may reach.
#[derive(Clone)]
pub struct Egress {
    allowed: Arc<Vec<(IpAddr, u8)>>,
    /// Also the addresses that are not named.
    others: Others,
}
#[derive(Clone, Copy, PartialEq)]
enum Others {
    None,
    Public,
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
                Others::All { .. } => true,
            }
    }
    /// Refuse a literal address that is not permitted. A name has an address
    /// only after the lookup.
    pub(crate) fn check_literal(&self, url: &Url) -> Result<(), Error> {
        let ip = match url.host() {
            Some(Host::Ipv4(ip)) => IpAddr::V4(ip),
            Some(Host::Ipv6(ip)) => IpAddr::V6(ip),
            Some(Host::Domain(_)) => return Ok(()),
            None => return Err(Error::Request("the address has no host".into())),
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
        let own = name.trim_end_matches('.').to_ascii_lowercase();
        let internal = !own.contains('.')
            || INTERNAL_NAMES.iter().any(|end| {
                let rest = own.strip_suffix(end);
                rest.is_some_and(|rest| rest.is_empty() || rest.ends_with('.'))
            });
        match self.others {
            Others::All { .. } => Ok(()),
            Others::Public if !internal => Ok(()),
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
}
