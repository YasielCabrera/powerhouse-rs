//! How many servers use one store.
use crate::Config;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

/// How many servers use the store at the same time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Instances {
    /// One. A second server waits, or it refuses to start.
    #[default]
    One,
    /// Any number of servers with the same settings.
    Many,
}
impl Instances {
    pub(crate) fn is_default(&self) -> bool {
        *self == Self::One
    }
}
impl std::str::FromStr for Instances {
    type Err = anyhow::Error;
    fn from_str(name: &str) -> Result<Self> {
        match name {
            "one" => Ok(Self::One),
            "many" => Ok(Self::Many),
            _ => anyhow::bail!("expected \"one\" or \"many\""),
        }
    }
}

/// What this server does among [`Instances::Many`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// It answers requests, and takes its share of the background work.
    #[default]
    All,
    /// It answers requests, and does background work only when somebody calls
    /// `/operator/run-due`. The platform can freeze it between two requests.
    Requests,
    /// It does background work, and answers only `/health`, `/ready` and
    /// `/metrics`.
    Background,
}
impl Role {
    pub(crate) fn is_default(&self) -> bool {
        *self == Self::All
    }
}
impl std::str::FromStr for Role {
    type Err = anyhow::Error;
    fn from_str(name: &str) -> Result<Self> {
        match name {
            "all" => Ok(Self::All),
            "requests" => Ok(Self::Requests),
            "background" => Ok(Self::Background),
            _ => anyhow::bail!("expected \"all\", \"requests\" or \"background\""),
        }
    }
}

pub(crate) const POSTGRES: &str = "node.instances \"many\" needs PostgreSQL, because several servers cannot share another store. Name its URL with node.postgresEnv, or set node.instances to \"one\"";

impl Config {
    /// Refuse what is only right for one server.
    pub(crate) fn check_instances(&self) -> Result<()> {
        if self.instances == Instances::One {
            ensure!(
                self.role == Role::All,
                "node.role shares the work between several servers. Set node.instances to \"many\", or remove node.role"
            );
            return Ok(());
        }
        ensure!(!self.memory && self.hypercore.is_none(), POSTGRES);
        ensure!(
            self.stores_identity(),
            "node.instances \"many\" needs node.identityStore \"store\". With files, each server would have an owner and credentials of its own"
        );
        ensure!(
            self.development.is_none(),
            "a package in development runs from the disk of one computer. Set node.instances to \"one\""
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::IdentityStore;
    use serde_json::json;

    #[test]
    fn several_servers_refuse_what_is_right_for_one() -> Result<()> {
        let config = Config::at("data");
        assert_eq!(config.instances, Instances::One);
        assert_eq!(serde_json::to_value(&config)?.get("instances"), None);
        let several = Config {
            instances: serde_json::from_value(json!("many"))?,
            identity_store: IdentityStore::Store,
            ..config
        };
        several.check_instances()?;
        let refused = |config: Config| config.check_instances().unwrap_err().to_string();
        let error = refused(Config {
            memory: true,
            ..several.clone()
        });
        assert!(error.contains("needs PostgreSQL"), "{error}");
        let error = refused(Config {
            identity_store: IdentityStore::default(),
            ..several.clone()
        });
        assert!(error.contains("node.identityStore"), "{error}");
        for (name, role) in [
            ("requests", Role::Requests),
            ("background", Role::Background),
        ] {
            assert_eq!(name.parse::<Role>()?, role);
            assert_eq!(serde_json::to_value(role)?, name);
            let with_role = Config {
                role,
                ..several.clone()
            };
            with_role.check_instances()?;
            let error = refused(Config {
                instances: Instances::One,
                ..with_role
            });
            assert!(error.contains("node.role"), "{error}");
        }
        Ok(())
    }
    /// The start asks the store itself, because an application can bring one.
    #[tokio::test]
    async fn a_store_for_one_process_takes_no_group() -> Result<()> {
        let folder = tempfile::tempdir()?;
        crate::AppKey::open_or_create(folder.path().join("app-key.der"))?;
        let mut config = Config::at(folder.path());
        config.instances = Instances::Many;
        config.identity_store = IdentityStore::Store;
        let store = std::sync::Arc::new(ph_store::MemoryStore::default());
        let opened = crate::Builder::new(config).store(store).open().await;
        let error = opened.err().unwrap().to_string();
        assert!(error.contains("needs PostgreSQL"), "{error}");
        Ok(())
    }
}
