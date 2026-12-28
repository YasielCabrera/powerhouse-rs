//! The loopback application service is shared by the native window and
//! the process supervised by the Powerhouse Tauri shell.
mod earlier;
pub mod environment;
mod gate;
mod stack;
use anyhow::{Result, ensure};
pub use earlier::EarlierStore;
pub use gate::Gate;
use ph_desktop::Config;
use ph_switchboard::{Switchboard, api};
pub use stack::Stack;
use std::{
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
};

pub enum Service {
    Site(api::Server),
    Node(Box<Switchboard>),
}
impl Service {
    pub async fn start(
        path: PathBuf,
        digest: Option<String>,
        services: Option<ph_switchboard::Config>,
        node: &Config,
        port: u16,
        gate: Option<Gate>,
    ) -> Result<Self> {
        let host = Ipv4Addr::LOCALHOST.into();
        if let Some(mut config) = services {
            ensure!(
                config.server.host.is_loopback()
                    && config.server.prefix.is_empty()
                    && config.server.connect.is_none()
                    && config.server.public_url.is_none()
                    && !config.server.trust_forwarded_headers,
                "embedded services require local unprefixed HTTP"
            );
            config.server.host = host;
            config.server.port = port;
            config.server.select_site(path, digest);
            config.node.data_dir = node.data_dir.join("switchboard");
            config.node.own_keys = true;
            config.node.examples &= node.examples;
            config.node.node_binary = node.node_binary.clone();
            // The user sees no window during a wait, so report another
            // instance at once.
            config.server.lease_wait_ms = config.server.lease_wait_ms.or(Some(0));
            config.node.packages.extend(node.packages.iter().cloned());
            let builder = match gate {
                Some(identity) => identity.authorize(config)?,
                None => ph_switchboard::Builder::new(config),
            };
            return Ok(Self::Node(Box::new(builder.start().await?)));
        }
        ensure!(gate.is_none(), "a desktop identity requires local services");
        ensure!(
            node.packages.is_empty(),
            "server packages require local services"
        );
        let site =
            ph_connect::Bundle::open(&path, digest.as_deref())?.with_drives(&Default::default())?;
        let router = ph_connect::mount(axum::Router::new(), site);
        Ok(Self::Site(
            api::serve_router(router, SocketAddr::new(host, port)).await?,
        ))
    }
    pub fn address(&self) -> SocketAddr {
        match self {
            Self::Site(s) => s.address,
            Self::Node(s) => s.address(),
        }
    }
    pub async fn stop(self) -> Result<()> {
        match self {
            Self::Site(s) => s.stop().await,
            Self::Node(s) => s.stop().await,
        }
    }
}
