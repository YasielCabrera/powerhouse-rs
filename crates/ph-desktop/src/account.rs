//! Native wallet controls. Passwords stay in process, are redacted in
//! diagnostics and are never copied into the persisted workspace state.
use crate::{Commands, egui::*, icons as icon, theme::*, workspace::Command};
use anyhow::{Context as _, Result, bail, ensure};
use ph_identity::{CONSOLE_LIMIT, ConsoleLogin, Person, RENOWN};
use ph_runtime::{Runtime, Wallet, now, verify_credential};
use std::{path::PathBuf, sync::Arc, time::Duration};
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
/// Opens a page. The second value runs if the system finds no browser.
type Open = Arc<dyn Fn(&str, Box<dyn FnOnce() + Send>) -> Result<()> + Send + Sync>;
/// The Renown service where a person signs in with the browser of the system.
#[derive(Clone)]
pub(crate) struct Portal {
    pub address: String,
    pub open: Open,
    pub limit: Duration,
}
impl Default for Portal {
    fn default() -> Self {
        Self {
            address: RENOWN.into(),
            open: Arc::new(|page, failed| {
                crate::external::browse(&crate::external::permit(page)?, failed)
            }),
            limit: CONSOLE_LIMIT,
        }
    }
}
impl Portal {
    /// Each attempt has a session of its own, so an answer to an earlier one
    /// never signs in anybody.
    async fn sign_in(self, app_did: String) -> Result<SignIn> {
        let login = ConsoleLogin::new(&self.address, &app_did)?;
        let (sender, failed) = tokio::sync::oneshot::channel();
        (self.open)(
            login.url(),
            Box::new(move || {
                let _ = sender.send(());
            }),
        )?;
        let credential = tokio::select! {
            credential = login.wait(self.limit) => credential?,
            Ok(()) = failed => bail!("the system browser did not open the page of Renown"),
        };
        let address = verify_credential(&credential, now())?.address;
        // The name is only for the eye, and it comes with the next start too.
        let person = Person::find(&self.address, &address).await;
        Ok(SignIn {
            credential,
            person: Some(person.unwrap_or_default()),
        })
    }
}
/// What a person signs in with.
pub(crate) struct SignIn {
    pub credential: serde_json::Value,
    /// Only for an account of a Renown service. Nobody else knows a name.
    pub person: Option<Person>,
}

#[derive(Clone, Debug)]
pub enum Change {
    /// Sign in with Renown, on its page in the browser of the system.
    Browser,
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
        portal: &Portal,
    ) -> Result<impl Future<Output = Result<Option<SignIn>>> + Send + use<>> {
        ensure!(
            !rt.config.memory,
            "This workspace exists only in memory, so nobody can sign in"
        );
        let portal = portal.clone();
        let key = rt.key.clone();
        let config = rt.config.clone();
        let account = rt.account.clone();
        Ok(async move {
            let did = key.did().to_owned();
            let mut person = None;
            let proof = match self {
                Self::Logout => return Ok(None),
                Self::Browser => {
                    let signed = portal.sign_in(did.clone()).await;
                    let signed = signed.context("You are not signed in")?;
                    person = signed.person;
                    signed.credential
                }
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
            Ok(Some(SignIn {
                credential: proof,
                person,
            }))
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
    /// From the profile of the person at Renown.
    pub name: Option<String>,
    /// The address of a picture.
    pub picture: Option<Arc<str>>,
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
            name: None,
            picture: None,
        }
    }
    pub(crate) fn with(self, person: Option<&Person>) -> Self {
        let text = |value: &Option<String>| value.clone().filter(|text| !text.is_empty());
        Self {
            name: person.and_then(|person| text(&person.username)),
            picture: person
                .and_then(|person| text(&person.user_image))
                .map(Into::into),
            ..self
        }
    }
    /// Whether the credential of this person ended.
    pub fn expired(&self) -> bool {
        self.expires_at.is_some_and(|expiry| expiry <= now())
    }
    /// Whether a person signed in. The app has a key of its own without that.
    pub fn signed_in(&self) -> bool {
        self.configured || self.expires_at.is_some()
    }
    pub fn label(&self) -> &str {
        match self.expires_at {
            Some(_) if self.expired() => "The sign-in ended",
            Some(_) => "Signed in",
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
    pub(crate) fn show(&mut self, ui: &mut Ui, data: &Account, commands: &Commands) {
        let t = Tokens::of(ui);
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
            muted(ui, "Open a saved workspace to sign in.");
            return;
        };
        if data.expires_at.is_some() && !self.renew {
            muted(
                ui,
                "After you sign out, the documents of this account and the key of this app stay on this computer.",
            );
            ui.add_space(8.);
            ui.horizontal(|ui| {
                if secondary(ui, "Sign out").clicked() {
                    commands.send(Command::Account(Change::Logout));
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
                    }
                });
            });
            return;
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
        muted(ui, "The key of this app gets a credential for one year.");
        ui.add_space(5.);
        ui.horizontal(|ui| {
            if secondary(ui, "Import credential…").clicked()
                && let Some(path) = rfd::FileDialog::new()
                    .add_filter("Renown credential", &["json"])
                    .pick_file()
            {
                commands.send(Command::Account(Change::Import(path)));
                self.renew = false;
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
                            self.confirm = Default::default();
                            self.renew = false;
                        }
                    },
                );
            });
        });
    }
}
