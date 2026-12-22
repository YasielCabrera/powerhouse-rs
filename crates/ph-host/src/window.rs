//! Portable desktop application metadata. This maps the window and identity
//! of a host to native resources without invoking a bundled build script.
use anyhow::{Result, ensure};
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
    pub file_associations: Option<Vec<Value>>,
    pub shell: Option<Value>,
    pub updates: Option<Value>,
}
impl Application {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.sign_in != Some(true),
            "the desktop sign-in screen needs the original shell. This host can sign in inside Connect"
        );
        ensure!(
            self.updates.is_none(),
            "this installer does not configure an update feed"
        );
        ensure!(
            self.file_associations.as_ref().is_none_or(Vec::is_empty),
            "file associations require a native file handler"
        );
        if let Some(window) = &self.window {
            window.validate()?;
        }
        Ok(())
    }
}
