//! Open a page in the browser of the system. The window shows only its own
//! site, so a sign-in or a link to another site has to leave it.
use anyhow::{Context, Result, ensure};
use std::process::{Child, Command, Stdio};
use url::{Host, Url};

/// Accept a web page: `https`, or `http` on this computer, as for a Renown
/// instance that runs locally. A page must not start a file or a program, and
/// an address with a password can hide its real host.
pub(super) fn permit(address: &str) -> Result<Url> {
    let url = (address.len() <= 8192)
        .then(|| Url::parse(address).ok())
        .flatten()
        .context("This address is not valid")?;
    let local = match url.host() {
        Some(Host::Domain(name)) => name == "localhost",
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    };
    ensure!(
        url.scheme() == "https" || url.scheme() == "http" && local,
        "The app opens only https pages and pages on this computer"
    );
    ensure!(
        url.username().is_empty() && url.password().is_none(),
        "The app does not open an address that contains a user name or a password"
    );
    Ok(url)
}

/// Start the browser. The caller waits for the process, and a failure there
/// means that the system found no browser.
pub(super) fn open(url: &Url) -> Result<Child> {
    // No shell reads the address, and it starts with its scheme.
    let mut command = if cfg!(target_os = "macos") {
        Command::new("/usr/bin/open")
    } else if cfg!(windows) {
        let mut command = Command::new("rundll32");
        command.arg("url.dll,FileProtocolHandler");
        command
    } else {
        Command::new("xdg-open")
    };
    command
        .arg(url.as_str())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .context("The system browser did not start")
}

#[cfg(test)]
mod tests {
    use super::permit;

    #[test]
    fn only_web_pages_leave_the_window() {
        for (address, expected) in [
            ("https://www.renown.id/console?a=1#b", None),
            ("HTTPS://Example.org/a b", Some("https://example.org/a%20b")),
            ("http://127.0.0.1:4800/console", None),
            ("http://localhost:4800/console", None),
            ("http://[::1]:4800/", None),
        ] {
            let url = permit(address).unwrap();
            assert_eq!(url.as_str(), expected.unwrap_or(address));
        }
        for address in [
            "",
            "www.renown.id",
            "http://renown.test/console",
            "http://127.0.0.1.evil.test/",
            "http://localhost.evil.test/",
            "http://192.168.1.4/",
            "https://name@example.org/",
            "https://:password@example.org/",
            "http://localhost:1@evil.test/",
            "file:///etc/passwd",
            "file:///C:/Windows/notepad.exe",
            "ms-settings:",
            "mailto:a@example.org",
            "javascript:alert(1)",
            "data:text/html,a",
            "blob:https://example.org/a",
            "ftp://127.0.0.1/",
            "-a Calculator",
        ] {
            assert!(permit(address).is_err(), "{address}");
        }
        assert!(permit(&format!("https://example.org/{}", "a".repeat(8192))).is_err());
    }
}
