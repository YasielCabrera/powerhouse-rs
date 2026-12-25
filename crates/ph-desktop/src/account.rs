//! Native wallet controls. Passwords stay in process, are redacted in
//! diagnostics and are never copied into the persisted workspace state.
use crate::{Commands, egui::*, icons as icon, theme::*, workspace::Command};
use anyhow::{Result, ensure};
use ph_runtime::{Runtime, Wallet, now, verify_credential};
use std::path::PathBuf;
use zeroize::Zeroizing;

#[derive(Clone)]
pub struct Password(Zeroizing<String>);
impl Password {
    pub fn new(text: String) -> Self {
        Self(Zeroizing::new(text))
    }
}
impl std::fmt::Debug for Password {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[redacted]")
    }
}
#[derive(Clone, Debug)]
pub enum Change {
    Unlock {
        path: Option<PathBuf>,
        create: bool,
        password: Password,
    },
    Import(PathBuf),
    Logout,
}
impl Change {
    /// Read and check the new credential. A wallet needs a second for its
    /// password, so this work does not borrow the runtime.
    pub(crate) fn prepare(
        self,
        rt: &Runtime,
    ) -> Result<impl Future<Output = Result<Option<serde_json::Value>>> + Send + use<>> {
        ensure!(!rt.config.memory, "wallet sign-in requires a saved profile");
        let key = rt.key.clone();
        let config = rt.config.clone();
        let account = rt.account.clone();
        Ok(async move {
            let did = key.did().to_owned();
            let proof = match self {
                Self::Logout => return Ok(None),
                Self::Import(path) => {
                    ensure!(
                        tokio::fs::metadata(&path).await?.len() <= 256 * 1024,
                        "credential is too large"
                    );
                    serde_json::from_slice(&tokio::fs::read(path).await?)?
                }
                Self::Unlock {
                    path,
                    password,
                    create,
                } => {
                    tokio::task::spawn_blocking(move || {
                        let path = path.unwrap_or_else(|| config.wallet_path());
                        let wallet = if create {
                            Wallet::create(&path, &password.0)?
                        } else {
                            Wallet::open(&path, &password.0)?
                        };
                        config.delegate(&key, &wallet, 365)
                    })
                    .await??
                }
            };
            let claims = verify_credential(&proof, now())?;
            ensure!(
                claims.app_key == did,
                "the credential belongs to a different app key"
            );
            ensure!(
                claims.chain_id == account.chain_id && claims.network_id == account.network_id,
                "the credential belongs to a different network"
            );
            Ok(Some(proof))
        })
    }
}
#[derive(Debug, Default, Clone)]
pub struct Account {
    pub did: String,
    pub address: String,
    pub chain_id: u64,
    pub expires_at: Option<i64>,
    pub wallet: Option<PathBuf>,
    pub configured: bool,
}
impl Account {
    pub(crate) fn from_runtime(rt: &Runtime) -> Self {
        Self {
            did: rt.key.did().to_owned(),
            address: rt.account.address.clone(),
            chain_id: rt.account.chain_id,
            expires_at: rt.account.expires_at,
            wallet: (!rt.config.memory).then(|| rt.config.wallet_path()),
            configured: rt.config.actor.is_some(),
        }
    }
    /// Whether a person signed in. The app has a key of its own without that.
    pub fn signed_in(&self) -> bool {
        self.configured || self.expires_at.is_some()
    }
    pub fn label(&self) -> &str {
        match self.expires_at {
            Some(expiry) if expiry <= now() => "Renew sign-in",
            Some(_) => "Wallet",
            None if self.configured => "Configured account",
            None => "Device account",
        }
    }
}
#[derive(Default)]
pub(crate) struct Panel {
    path: Option<PathBuf>,
    password: Zeroizing<String>,
    confirm: Zeroizing<String>,
    renew: bool,
}

impl Panel {
    pub(crate) fn show(&mut self, ui: &mut Ui, data: &Account, commands: &Commands) -> bool {
        let t = Tokens::of(ui);
        let mut close = false;
        ui.data_mut(|d| d.insert_temp(Id::unique("account-visible"), true));
        ui.spacing_mut().item_spacing.y = 8.;
        group(ui).fill(t.muted).inner_margin(13).show(ui, |ui| {
            ui.set_width(ui.available_width());
            ui.horizontal(|ui| {
                let title = format!("{}  {}", icon::PERSON, data.label());
                ui.label(weighted(title, 14., 600., t.foreground));
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    muted(ui, format!("Chain {}", data.chain_id))
                });
            });
            ui.columns(2, |columns| {
                for (column, (title, value)) in columns
                    .iter_mut()
                    .zip([("Address", &data.address), ("App DID", &data.did)])
                {
                    column.horizontal(|ui| {
                        ui.label(text(title, 12., t.muted_foreground));
                        let copy = format!("{} {}", terse(value), icon::COPY);
                        let copy = quiet(ui, copy, t.foreground);
                        if copy.on_hover_text(value).clicked() {
                            ui.ctx().copy_text(value.clone());
                        }
                    });
                }
            });
            if let Some(expiry) = data
                .expires_at
                .and_then(|v| chrono::DateTime::from_timestamp(v, 0))
            {
                muted(
                    ui,
                    format!(
                        "Credential expires {} UTC",
                        expiry.format("%d %b %Y at %H:%M")
                    ),
                );
            }
        });
        ui.add_space(10.);
        let Some(default) = &data.wallet else {
            muted(ui, "Open a saved workspace to sign in with a wallet.");
            return false;
        };
        if data.expires_at.is_some() && !self.renew {
            muted(
                ui,
                "Signing out pauses sync. Your local documents and this device’s app key stay here.",
            );
            ui.add_space(8.);
            ui.horizontal(|ui| {
                if secondary(ui, "Sign out").clicked() {
                    commands.send(Command::Account(Change::Logout));
                    close = true;
                }
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if primary(ui, "Renew sign-in").clicked() {
                        self.renew = true;
                    }
                    if secondary(ui, "Save credential…").clicked()
                        && let Some(path) = rfd::FileDialog::new()
                            .set_file_name("renown.json")
                            .save_file()
                    {
                        commands.send(Command::SaveCredential(path));
                        close = true;
                    }
                });
            });
            return close;
        }
        let create = self.path.is_none() && !default.exists();
        ui.horizontal(|ui| {
            let title = if create {
                "New local wallet"
            } else {
                "Unlock wallet"
            };
            ui.label(weighted(title, 14., 600., t.foreground));
            let chosen = self.path.as_ref().unwrap_or(default);
            let filename = chosen.file_name().unwrap_or_default().to_string_lossy();
            ui.add_sized(
                [138., 20.],
                Label::new(text(filename, 12., t.muted_foreground)).truncate(),
            )
            .on_hover_text(chosen.display().to_string());
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                if secondary(ui, "Choose file…").clicked()
                    && let Some(file) = rfd::FileDialog::new()
                        .add_filter("Web3 V3", &["json"])
                        .pick_file()
                {
                    self.path = Some(file);
                    self.password = Default::default();
                    self.confirm = Default::default();
                }
            });
        });
        let create = self.path.is_none() && !default.exists();
        if create {
            muted(
                ui,
                "Keep a backup of the encrypted wallet and store your password separately.",
            );
        }
        let field = |ui: &mut Ui, value: &mut String, name: &str| {
            label(ui, name);
            Field::new(value).password().small(ui);
        };
        if create {
            ui.columns(2, |cols| {
                field(&mut cols[0], &mut self.password, "Wallet password");
                field(&mut cols[1], &mut self.confirm, "Confirm password");
            });
        } else {
            field(ui, &mut self.password, "Wallet password");
        }
        ui.add_space(6.);
        muted(
            ui,
            "This app key gets a one-year credential. Sync pauses until you resume it.",
        );
        ui.add_space(5.);
        ui.horizontal(|ui| {
            if secondary(ui, "Import credential…").clicked()
                && let Some(path) = rfd::FileDialog::new()
                    .add_filter("Renown credential", &["json"])
                    .pick_file()
            {
                commands.send(Command::Account(Change::Import(path)));
                close = true;
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                ui.add_enabled_ui(
                    !self.password.is_empty() && (!create || self.password == self.confirm),
                    |ui| {
                        if primary(
                            ui,
                            if create {
                                "Create & sign in"
                            } else {
                                "Sign in"
                            },
                        )
                        .clicked()
                        {
                            commands.send(Command::Account(Change::Unlock {
                                path: self.path.take(),
                                create,
                                password: Password(std::mem::take(&mut self.password)),
                            }));
                            close = true;
                        }
                    },
                );
            });
        });
        close
    }
}
