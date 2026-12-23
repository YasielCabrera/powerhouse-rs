//! What to do with a host. A TypeScript runner exports more verbs than a Rust
//! host has, and a host file can name the one that `run` stands for.
use anyhow::{Result, bail};
use std::str::FromStr;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Verb {
    #[default]
    Run,
    Serve,
    Build,
}

impl Verb {
    pub fn name(self) -> &'static str {
        match self {
            Self::Run => "run",
            Self::Serve => "serve",
            Self::Build => "build",
        }
    }
    /// `run` stands for the default verb of the host file. A Rust host follows
    /// only a default that starts a server.
    pub(crate) fn start(self, default: Option<&str>) -> Self {
        match default {
            Some("serve") if self == Self::Run => Self::Serve,
            _ => self,
        }
    }
    /// The host file asks for a start that a Rust host does not have.
    pub(crate) fn ignores(self, default: Option<&str>) -> bool {
        self == Self::Run && default.is_some_and(|verb| verb != "run" && verb != "serve")
    }
}

impl FromStr for Verb {
    type Err = anyhow::Error;
    fn from_str(name: &str) -> Result<Self> {
        let instead = match name {
            "run" => return Ok(Self::Run),
            "serve" => return Ok(Self::Serve),
            "build" => return Ok(Self::Build),
            "dev" => {
                "`ph-rs dev HOST` opens a host in a window, and `ph-rs dev --watch SOURCE` reloads a package that you edit"
            }
            "preview" => "Use the verb `serve`",
            "migrate" | "migrate-status" => {
                "A Rust server migrates its own store when it starts. `ph-rs doctor` checks the store, and `ph-rs import-server` moves the documents of a TypeScript server"
            }
            "reset" => "Stop the server and delete its data folder",
            _ => "Use the verb `run`, `serve` or `build`",
        };
        bail!("a Rust host has no verb `{name}`. {instead}")
    }
}
