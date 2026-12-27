//! See `ph_extensions::companion`.
#[tokio::main]
async fn main() -> ph_extensions::Result<()> {
    anyhow::ensure!(
        std::env::args().len() == 1,
        "ph-extension-host has no arguments. It reads PH_EXTENSION_HOST_TOKEN, PH_EXTENSION_HOST_LISTEN and PH_EXTENSION_HOST_NODE from its environment"
    );
    ph_extensions::companion::run().await
}
