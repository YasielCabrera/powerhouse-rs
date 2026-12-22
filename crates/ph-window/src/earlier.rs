//! An app can replace a TypeScript desktop app with the same identifier, also
//! by an automatic update. Both use one folder, but not one database.
use anyhow::Result;
use ph_switchboard::api;
use std::{
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
};

/// Documents of the TypeScript app that this app does not have yet.
#[derive(Debug, PartialEq, Eq)]
pub struct EarlierStore {
    store: PathBuf,
    command: String,
}
impl EarlierStore {
    /// `services` is the folder of the Rust database, and `settings` the file
    /// with the settings of its service. This writes nothing.
    pub fn find(user_folder: &Path, services: &Path, settings: &Path) -> Option<Self> {
        let store = user_folder.join(".ph").join("reactor-storage");
        if !store.is_dir() || services.join("reactor.sqlite3").exists() {
            return None;
        }
        let window = if services.starts_with(user_folder.join(".ph")) {
            ""
        } else {
            " --window"
        };
        let command = format!(
            "ph-rs --switchboard-config \"{}\" import-desktop \"{}\"{window}",
            settings.display(),
            user_folder.display()
        );
        Some(Self { store, command })
    }
    pub fn message(&self) -> String {
        format!(
            "This version did not start, because the documents of the earlier version of this app are not imported yet. They are in {}, and nothing changed them. Import them with: {}. Then start the app again. The earlier version of the app can still open them too.",
            self.store.display(),
            self.command
        )
    }
    fn page(&self) -> String {
        let text = |value: &str| {
            value
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;")
        };
        format!(
            r#"<!doctype html><html lang="en"><meta charset="utf-8"><title>Import your documents</title>
<style>body{{font:16px/1.5 system-ui;margin:0;padding:12vh 24px;color:#17282c;background:#fff}}main{{max-width:640px;margin:auto}}h1{{font-size:24px}}code{{display:block;padding:12px;border-radius:8px;background:#eef2f4;overflow-wrap:anywhere;user-select:all}}@media(prefers-color-scheme:dark){{body{{color:#e6eef0;background:#14191b}}code{{background:#232c2f}}}}</style>
<main><h1>Import your documents</h1>
<p>This version did not start, because the documents of the earlier version of this app are not imported yet. They are in this folder, and nothing changed them:</p><code>{}</code>
<p>Close the app. Then run this command of the Rust SDK, or send it to the publisher of the app:</p><code>{}</code>
<p>If the app has document models of its own, add their packages with <b>--package</b>. The command names each document without a model, and it changes nothing until all of them have one.</p>
<p>Then start the app again. The earlier version of the app can still open the documents too.</p></main></html>"#,
            text(&self.store.display().to_string()),
            text(&self.command)
        )
    }
    /// Show the message in the window of the app. No other service runs.
    pub async fn serve(&self, port: u16) -> Result<api::Server> {
        use axum::http::{StatusCode, header};
        let page = self.page();
        let router = axum::Router::new().fallback(move || async move {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                [
                    (header::CONTENT_TYPE, "text/html; charset=utf-8"),
                    (header::CACHE_CONTROL, "no-store"),
                ],
                page,
            )
        });
        api::serve_router(router, SocketAddr::new(Ipv4Addr::LOCALHOST.into(), port)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[tokio::test]
    async fn a_profile_with_only_typescript_documents_gets_a_message() -> Result<()> {
        let root = tempfile::tempdir()?;
        let folder = root.path().join("a & b");
        let services = folder.join(".ph").join("switchboard");
        let settings = root.path().join("services.json");
        fs::create_dir_all(&folder)?;
        assert_eq!(EarlierStore::find(&folder, &services, &settings), None);

        let store = folder.join(".ph").join("reactor-storage");
        fs::create_dir_all(&store)?;
        let earlier = EarlierStore::find(&folder, &services, &settings).unwrap();
        let message = earlier.message();
        assert!(message.contains(&store.display().to_string()), "{message}");
        assert!(message.contains("import-desktop"), "{message}");
        assert!(message.contains(&settings.display().to_string()));
        let native = EarlierStore::find(&folder, &folder.join("switchboard"), &settings).unwrap();
        assert!(native.message().contains("--window"));

        let server = earlier.serve(0).await?;
        let mut stream = tokio::net::TcpStream::connect(server.address).await?;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        stream
            .write_all(b"GET /d/any HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await?;
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await?;
        server.stop().await?;
        assert!(reply.starts_with("HTTP/1.1 503"), "{reply}");
        assert!(reply.contains("a &amp; b"), "{reply}");
        assert!(!services.exists(), "the check wrote a file");

        fs::create_dir_all(&services)?;
        fs::write(services.join("reactor.sqlite3"), "")?;
        assert_eq!(EarlierStore::find(&folder, &services, &settings), None);
        Ok(())
    }
}
