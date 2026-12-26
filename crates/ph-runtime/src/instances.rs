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

pub(crate) const POSTGRES: &str = "node.instances \"many\" needs PostgreSQL, because several servers cannot share another store. Name its URL with node.postgresEnv, or set node.instances to \"one\"";

impl Config {
    /// Refuse what is only right for one server.
    pub(crate) fn check_instances(&self) -> Result<()> {
        if self.instances == Instances::One {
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
            ..several
        });
        assert!(error.contains("node.identityStore"), "{error}");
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
