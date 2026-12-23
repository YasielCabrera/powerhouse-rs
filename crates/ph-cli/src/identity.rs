use crate::shared;
use anyhow::{Context, Result, ensure};
use clap::Subcommand;
use ph_identity::ConsoleLogin;
use ph_runtime::{AppKey, Config, Wallet, now};
use serde_json::{Value, json};
use std::{
    io::{self, BufRead, Read},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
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
    /// Sign in with a wallet file, or in the browser with a Renown service.
    Login {
        /// The address of a Renown service. Approve this app key on its page.
        #[arg(long, value_name = "URL", conflicts_with_all = ["wallet", "days", "password_stdin"])]
        renown: Option<String>,
        /// Only print the address of the page. Open it in any browser.
        #[arg(long, requires = "renown")]
        no_browser: bool,
        /// How many seconds to wait for the approval.
        #[arg(long, requires = "renown", default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..=86_400))]
        timeout: u64,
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
    /// Sign with the app key that the TypeScript tools keep in
    /// `.ph/.keypair.json`. Their file stays as it is.
    #[command(args = shared::uses(shared::OTHER_STORAGE))]
    ImportKey {
        file: PathBuf,
        /// Give up the key that this data directory already has, and revoke it
        /// here. The server must not run.
        #[arg(long)]
        replace: bool,
        /// Continue although nobody can manage some protected documents after it.
        #[arg(long, requires = "replace")]
        abandon_documents: bool,
    },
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

/// The error never repeats the content, because it is a secret.
fn read_key(path: &Path) -> Result<AppKey> {
    const LIMIT: u64 = 64 * 1024;
    let file = std::fs::File::open(path).with_context(|| format!("read {}", path.display()))?;
    // Its capacity never grows, which would leave a copy in memory.
    let mut text = Zeroizing::new(String::with_capacity(LIMIT as usize + 1));
    let read = file.take(LIMIT + 1).read_to_string(&mut text);
    let key = match read {
        Ok(size) if size as u64 <= LIMIT => AppKey::from_key_pair(&text).ok(),
        _ => None,
    };
    key.with_context(|| {
        format!(
            "{} holds no P-256 key pair of the TypeScript tools",
            path.display()
        )
    })
}

/// The page stays in the browser, so nothing has to come back from it.
async fn open_browser(url: &str) -> bool {
    // `xdg-open` reads this variable itself.
    let chosen = std::env::var_os("BROWSER")
        .filter(|name| !name.is_empty() && cfg!(any(target_os = "macos", windows)));
    let mut command = match chosen {
        Some(program) => tokio::process::Command::new(program),
        None if cfg!(target_os = "macos") => tokio::process::Command::new("open"),
        None if cfg!(windows) => {
            // Not `cmd /c start`, which splits the address at each `&`.
            let mut command = tokio::process::Command::new("rundll32");
            command.arg("url.dll,FileProtocolHandler");
            command
        }
        None => tokio::process::Command::new("xdg-open"),
    };
    let command = command
        .arg(url)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command.status().await.is_ok_and(|status| status.success())
}
async fn browser_login(service: &str, key: &AppKey, browser: bool, seconds: u64) -> Result<Value> {
    let login = ConsoleLogin::new(service, key.did())?;
    let url = login.url();
    eprintln!(
        "Approve the app key {} on this page within {seconds} seconds:\n\n  {url}\n",
        key.did()
    );
    let open = async {
        if browser && !open_browser(url).await {
            eprintln!("No browser could be opened. Open the address above yourself.");
        }
        std::future::pending::<()>().await
    };
    tokio::select! {
        credential = login.wait(Duration::from_secs(seconds)) => Ok(credential?),
        () = open => unreachable!(),
    }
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
        if let Self::ImportKey {
            file,
            replace,
            abandon_documents,
        } = self
        {
            let rotation = cfg
                .import_identity(read_key(file)?, *replace, *abandon_documents)
                .await?;
            let (_, account) = cfg.identity()?;
            return Ok(json!({"replaced":rotation,"account":account}));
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
            Self::Login {
                renown: Some(service),
                no_browser,
                timeout,
                ..
            } => {
                let (key, _) = cfg.identity()?;
                let credential = browser_login(service, &key, !no_browser, *timeout).await?;
                cfg.activate(&key, &credential)?;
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
                ..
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
            Self::Status | Self::Rotate { .. } | Self::ImportKey { .. } => {}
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
