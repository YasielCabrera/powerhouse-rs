//! Portable desktop application metadata. This maps the window and identity
//! of a host to native resources without invoking a bundled build script.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct Window {
    pub title: Option<String>,
    pub width: u32,
    pub height: u32,
    pub min_width: Option<u32>,
    pub min_height: Option<u32>,
    pub resizable: bool,
}
impl Default for Window {
    fn default() -> Self {
        Self {
            title: None,
            width: 1280,
            height: 840,
            min_width: None,
            min_height: None,
            resizable: true,
        }
    }
}
impl Window {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.title
                .as_ref()
                .is_none_or(|t| !t.trim().is_empty() && !t.chars().any(char::is_control)),
            "invalid window title"
        );
        for (size, min) in [(self.width, self.min_width), (self.height, self.min_height)] {
            ensure!(
                (1..=32768).contains(&size) && min.is_none_or(|m| m > 0 && m <= size),
                "invalid window dimensions"
            );
        }
        Ok(())
    }
}

/// Document files that the installed app opens from the file manager.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FileAssociation {
    /// The ends of the file names, without a dot.
    pub ext: Vec<String>,
    /// The kind of file that the file manager shows.
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
}
impl FileAssociation {
    /// Each extension of `list` belongs to one kind of file. The window opens
    /// no others than the Powerhouse documents.
    pub fn validate(list: &[Self]) -> Result<()> {
        let mut seen = vec![];
        for item in list {
            ensure!(!item.ext.is_empty(), "a file association has no extension");
            for ext in &item.ext {
                ensure!(
                    matches!(ext.as_str(), "phd" | "phdm"),
                    "this app opens only phd and phdm files, and not {ext:?}. {TAURI} for other files"
                );
                ensure!(!seen.contains(&ext), "two file associations for {ext}");
                seen.push(ext);
            }
            // The installer scripts contain this text.
            let plain = |text: &str| {
                !text.trim().is_empty()
                    && text.len() <= 100
                    && text
                        .chars()
                        .all(|c| c.is_alphanumeric() || " -_.,()".contains(c))
            };
            ensure!(
                plain(&item.name) && item.description.as_deref().is_none_or(plain),
                "use letters, digits and simple punctuation in the name of a file association"
            );
            ensure!(
                item.mime_type.as_deref().is_none_or(|kind| {
                    kind.split_once('/').is_some_and(|(group, name)| {
                        [group, name].iter().all(|part| {
                            !part.is_empty()
                                && part
                                    .bytes()
                                    .all(|b| b.is_ascii_alphanumeric() || b"+-._".contains(&b))
                        })
                    })
                }),
                "invalid MIME type of a file association"
            );
        }
        Ok(())
    }
}
/// The only route with the features of the published shell.
pub const TAURI: &str = "Use ph-rs run HOST build --tauri";

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Application {
    pub identifier: String,
    pub product_name: String,
    pub window: Option<Window>,
    pub icon: PathBuf,
    pub sign_in: Option<bool>,
    pub background: Option<Value>,
    pub loading: Option<Value>,
    pub splash: Option<String>,
    pub splash_dark: Option<String>,
    /// Checked by [`Application::associations`], because the published shell
    /// accepts more.
    pub file_associations: Option<Vec<Value>>,
    pub shell: Option<Value>,
    pub updates: Option<Value>,
}
impl Application {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.sign_in != Some(true),
            "the desktop sign-in screen needs the original shell. {TAURI}, or sign in inside Connect"
        );
        ensure!(
            self.updates.is_none(),
            "this installer has no update feed. {TAURI} for signed updates"
        );
        self.associations()?;
        if let Some(window) = &self.window {
            window.validate()?;
        }
        Ok(())
    }
    pub fn associations(&self) -> Result<Vec<FileAssociation>> {
        let list = self.file_associations.clone().unwrap_or_default();
        let list: Vec<FileAssociation> =
            serde_json::from_value(list.into()).context("invalid fileAssociations")?;
        FileAssociation::validate(&list)?;
        Ok(list)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_app_opens_documents_and_names_the_route_for_the_rest() {
        let read = |extra: Value| {
            let mut app =
                json!({"identifier":"org.example.notes","productName":"Notes","icon":"a.png"});
            let fields = extra.as_object().unwrap().clone();
            app.as_object_mut().unwrap().extend(fields);
            let app: Application = serde_json::from_value(app).unwrap();
            app.validate().map(|()| app.associations().unwrap())
        };
        let kind = json!({"ext":["phd"],"name":"Powerhouse Document"});
        assert_eq!(
            read(json!({"fileAssociations":[kind]})).unwrap()[0].ext,
            ["phd"]
        );
        assert!(read(json!({"fileAssociations":null})).unwrap().is_empty());
        for refused in [
            json!({"updates":{"endpoints":[]}}),
            json!({"signIn":true}),
            json!({"fileAssociations":[{"ext":["csv"],"name":"Table"}]}),
        ] {
            let error = read(refused).unwrap_err().to_string();
            assert!(error.contains("ph-rs run HOST build --tauri"), "{error}");
        }
        for refused in [
            json!([kind, kind]),
            json!([{"ext":[],"name":"Document"}]),
            json!([{"ext":["phd"],"name":"A\" $R0"}]),
            json!([{"ext":["phd"],"name":"Document","mimeType":"a/b;c"}]),
        ] {
            assert!(read(json!({"fileAssociations":refused})).is_err());
        }
    }
}
