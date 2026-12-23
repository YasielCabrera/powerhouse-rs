use crate::shared;
use anyhow::{Context, Result, ensure};
use clap::Subcommand;
use ph_runtime::{Config, Wallet, now};
use serde_json::{Value, json};
use std::{
    io::{self, BufRead},
    path::{Path, PathBuf},
};
use zeroize::Zeroizing;

#[derive(Subcommand)]
pub enum Command {
    /// Public app DID, account and expiry. Creates the app key on first use.
    Status,
    /// Create a Web3 V3 key and sign in. An existing wallet is never replaced.
    Create {
        #[arg(long)]
        wallet: Option<PathBuf>,
        #[arg(long, default_value_t = 365)]
        days: u32,
        /// Read one line from a private pipe instead of prompting at the TTY.
        #[arg(long)]
        password_stdin: bool,
    },
    /// Unlock a wallet keystore and issue an app-specific delegation.
    Login {
        /// A Web3 V3 keystore with the cipher aes-128-ctr. Its key derivation
        /// is scrypt (n up to 262144, r 8, p 1) or pbkdf2 (hmac-sha256, c up
        /// to 10000000). The default is the wallet of `identity create`.
        #[arg(long)]
        wallet: Option<PathBuf>,
        #[arg(long, default_value_t = 365)]
        days: u32,
        #[arg(long)]
        password_stdin: bool,
    },
    /// Sign in using an externally signed credential issued to this app DID.
    Bind { credential: PathBuf },
    /// End the wallet session on this device. Keeps local files and app key.
    Logout,
    /// Print the active signed credential or add it to a TS credential file.
    Credential {
        #[arg(long)]
        keep: Option<PathBuf>,
    },
    /// Approve a signed credential on a locally managed server.
    Grant {
        /// Without a file, approve the identity of this data directory.
        credential: Option<PathBuf>,
    },
    /// Remove a locally managed server binding for a specific app DID.
    Revoke {
        address: String,
        app_did: String,
        #[arg(long, default_value_t = 1)]
        chain_id: u64,
    },
    /// Replace the app key of a stopped server and revoke the earlier one.
    #[command(args = shared::uses(shared::OTHER_STORAGE))]
    Rotate {
        /// Continue although nobody can manage some protected documents after it.
        #[arg(long)]
        abandon_documents: bool,
    },
}

fn password(piped: bool, creating: bool) -> Result<Zeroizing<String>> {
    let secret = if piped {
        let mut secret = Zeroizing::new(String::new());
        io::stdin().lock().read_line(&mut secret)?;
        if secret.ends_with('\n') {
            secret.pop();
            if secret.ends_with('\r') {
                secret.pop();
            }
        }
        secret
    } else {
        let value = Zeroizing::new(rpassword::prompt_password("Wallet password  ")?);
        if creating {
            let again = Zeroizing::new(rpassword::prompt_password("Confirm password  ")?);
            ensure!(value == again, "passwords differ");
        }
        value
    };
    ensure!(!secret.is_empty(), "a wallet password is required");
    Ok(secret)
}

fn read(path: &Path) -> Result<Value> {
    let data = std::fs::read(path)?;
    ensure!(data.len() <= 256 * 1024, "credential too large");
    Ok(serde_json::from_slice(&data)?)
}

impl Command {
    pub async fn run(&self, cfg: &Config) -> Result<Value> {
        ensure!(
            !cfg.memory,
            "select a persistent data directory for identity commands"
        );
        if let Self::Rotate { abandon_documents } = self {
            let rotation = cfg.rotate_identity(*abandon_documents).await?;
            let (_, account) = cfg.identity()?;
            return Ok(json!({"rotated":rotation,"account":account}));
        }
        cfg.directory()?;
        match self {
            Self::Grant { credential } => {
                ensure!(
                    cfg.renown.is_none(),
                    "managed by the configured Renown authority"
                );
                let credential = match credential {
                    Some(path) => read(path)?,
                    None => {
                        let own = cfg.profile().read()?;
                        own.context("no active delegation. Use `identity create` first")?
                    }
                };
                return Ok(
                    json!({"granted":cfg.credentials()?.grant_credential(&credential,now())?}),
                );
            }
            Self::Revoke {
                address,
                app_did,
                chain_id,
            } => {
                ensure!(
                    cfg.renown.is_none(),
                    "managed by the configured Renown authority"
                );
                return Ok(
                    json!({"revoked":cfg.credentials()?.invalidate(address,Some(*chain_id),Some(app_did))?}),
                );
            }
            Self::Credential { keep } => {
                let proof = cfg.profile().read()?.context("no active delegation")?;
                let (key, _) = cfg.identity()?;
                ensure!(
                    proof["credentialSubject"]["id"] == key.did(),
                    "credential belongs to another app"
                );
                return if let Some(path) = keep {
                    Ok(json!({"saved":cfg.profile().share(path,now())?}))
                } else {
                    Ok(proof)
                };
            }
            Self::Create {
                wallet,
                days,
                password_stdin,
            }
            | Self::Login {
                wallet,
                days,
                password_stdin,
            } => {
                let create = matches!(self, Self::Create { .. });
                ensure!(*days > 0, "choose a positive credential lifetime");
                ensure!(
                    cfg.network_id == "eip155",
                    "wallet delegation requires the eip155 network"
                );
                let (key, _) = cfg.identity()?;
                let path = wallet.clone().unwrap_or_else(|| cfg.wallet_path());
                let secret = password(*password_stdin, create)?;
                let signer = if create {
                    Wallet::create(&path, &secret)?
                } else {
                    Wallet::open(&path, &secret)?
                };
                drop(secret);
                cfg.activate(&key, &cfg.delegate(&key, &signer, *days)?)?;
            }
            Self::Bind { credential } => {
                let (key, _) = cfg.identity()?;
                cfg.activate(&key, &read(credential)?)?;
            }
            Self::Logout => cfg.profile().deactivate()?,
            Self::Status | Self::Rotate { .. } => {}
        }
        let (_, account) = cfg.identity()?;
        let mode = match account.expires_at {
            Some(expiry) if expiry <= now() => "expired",
            Some(_) => "wallet",
            None if cfg.actor.is_some() => "configured",
            None => "device",
        };
        Ok(json!({"mode":mode,"account":account,"walletAvailable":cfg.wallet_path().is_file()}))
    }
}
