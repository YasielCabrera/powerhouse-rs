use crate::{maintenance, online::Server, shared};
use anyhow::{Context, Result, bail, ensure};
use clap::Subcommand;
use ph_identity::{ConsoleLogin, Credentials};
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
    /// Sign in with a wallet file.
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
    /// Print a token of the account of this data directory. Without a sign-in,
    /// it is the account of the app key. `ph-rs access-token` prints one only
    /// after a sign-in.
    Token(Token),
    /// Print the active signed credential or add it to a TS credential file.
    Credential {
        #[arg(long)]
        keep: Option<PathBuf>,
    },
    /// Approve a signed credential on a locally managed server. A server with
    /// its identity in the store must not run, or name it with `--url`.
    #[command(args = shared::uses(shared::REMOTE))]
    Grant {
        /// Without a file, approve the identity of this data directory.
        credential: Option<PathBuf>,
    },
    /// List the approved credentials of a locally managed server.
    #[command(args = shared::uses(shared::REMOTE))]
    Accepted,
    /// Remove a locally managed server binding for a specific app DID. A
    /// server with its identity in the store must not run, or name it with
    /// `--url`.
    #[command(args = shared::uses(shared::REMOTE))]
    Revoke {
        address: String,
        app_did: String,
        #[arg(long, default_value_t = 1)]
        chain_id: u64,
    },
    /// Replace the app key and revoke the earlier one. A running server in a
    /// Worker needs the new key in PH_RENOWN_NEXT_PRIVATE_KEY.
    #[command(args = shared::uses(shared::ONLINE_ROTATION))]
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
        persistent(cfg)?;
        if let Self::Rotate { abandon_documents } = self {
            let rotation = cfg.rotate_identity(*abandon_documents).await?;
            let (_, account) = cfg.current_identity().await?;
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
            let (_, account) = cfg.current_identity().await?;
            return Ok(json!({"replaced":rotation,"account":account}));
        }
        cfg.directory()?;
        match self {
            Self::Grant { credential } => {
                ensure!(
                    cfg.renown.is_none(),
                    "managed by the configured Renown authority"
                );
                let credential = proof(cfg, credential.as_deref()).await?;
                let grant = |all: &Credentials| all.grant_credential(&credential, now());
                return Ok(json!({"granted":cfg.change_credentials(grant).await?}));
            }
            Self::Accepted => {
                ensure!(
                    cfg.renown.is_none(),
                    "managed by the configured Renown authority"
                );
                return Ok(json!(cfg.accepted_credentials().await?));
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
                let revoke =
                    |all: &Credentials| all.invalidate(address, Some(*chain_id), Some(app_did));
                return Ok(json!({"revoked":cfg.change_credentials(revoke).await?}));
            }
            Self::Credential { keep } => {
                let proof = cfg.account_proof().await?;
                let proof = proof.context("no active delegation")?;
                let key = cfg.signing_key()?;
                ensure!(
                    proof["credentialSubject"]["id"] == key.did(),
                    "credential belongs to another app"
                );
                return if let Some(path) = keep {
                    Ok(json!({"saved":ph_identity::share_credential(&proof,path,now())?}))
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
                let (key, _) = cfg.current_identity().await?;
                cfg.can_change_account().await?;
                let path = wallet.clone().unwrap_or_else(|| cfg.wallet_path());
                let secret = password(*password_stdin, create)?;
                let signer = if create {
                    Wallet::create(&path, &secret)?
                } else {
                    Wallet::open(&path, &secret)?
                };
                drop(secret);
                let proof = cfg.delegate(&key, &signer, *days)?;
                cfg.change_account(&key, Some(&proof)).await?;
            }
            Self::Bind { credential } => {
                let (key, _) = cfg.current_identity().await?;
                cfg.change_account(&key, Some(&read(credential)?)).await?;
            }
            Self::Status | Self::Token(_) | Self::Rotate { .. } | Self::ImportKey { .. } => {}
        }
        status(cfg).await
    }
    /// Change the accepted credentials of a running server.
    pub async fn online(&self, server: &Server, cfg: &Config) -> Result<Value> {
        const ROW: &str = "{ address networkId chainId appDid expiresAt }";
        let accepted = |row: &Value| {
            json!({
                "address":row["address"],"appKey":row["appDid"],"networkId":row["networkId"],
                "chainId":row["chainId"],"expiresAt":row["expiresAt"],
            })
        };
        match self {
            Self::Grant { credential } => {
                let credential = proof(cfg, credential.as_deref()).await?;
                let field = "identityGrantCredential";
                let call = format!(
                    "mutation($credential: JSONObject!) {{ {field}(credential: $credential) {ROW} }}"
                );
                let variables = json!({ "credential": credential });
                let row = server.identity(&call, variables, field).await?;
                Ok(json!({"granted":accepted(&row)}))
            }
            Self::Accepted => {
                let field = "identityCredentials";
                let call = format!("query {{ {field} {ROW} }}");
                let rows = server.identity(&call, json!({}), field).await?;
                let rows = rows.as_array().context("invalid answer of the server")?;
                Ok(rows.iter().map(accepted).collect())
            }
            Self::Revoke {
                address,
                app_did,
                chain_id,
            } => {
                let field = "identityRevokeCredential";
                let call = format!(
                    "mutation($address: String!, $app: String!, $chain: Float!) {{ {field}(address: $address, appDid: $app, chainId: $chain) }}"
                );
                let variables = json!({"address":address,"app":app_did,"chain":chain_id});
                let revoked = server.identity(&call, variables, field).await?;
                Ok(json!({"revoked":u8::from(revoked == true)}))
            }
            Self::Rotate {
                abandon_documents: false,
            } => maintenance::rotate_key(server).await,
            _ => bail!("this command needs the data directory, so it cannot be used with `--url`"),
        }
    }
}
/// The credential in this file, or the one of the own account.
async fn proof(cfg: &Config, file: Option<&Path>) -> Result<Value> {
    match file {
        Some(path) => read(path),
        None => {
            let own = cfg.account_proof().await?;
            own.context("no active delegation. Use `identity create` first")
        }
    }
}

async fn status(cfg: &Config) -> Result<Value> {
    let (_, account) = cfg.current_identity().await?;
    let mode = match account.expires_at {
        Some(expiry) if expiry <= now() => "expired",
        Some(_) => "wallet",
        None if cfg.actor.is_some() => "configured",
        None => "device",
    };
    Ok(json!({"mode":mode,"account":account,"walletAvailable":cfg.wallet_path().is_file()}))
}

/// The options of `ph login`.
#[derive(clap::Args)]
pub struct Login {
    /// The address of the Renown service.
    #[arg(
        long,
        value_name = "URL",
        env = "PH_CONNECT_RENOWN_URL",
        default_value = ph_identity::RENOWN
    )]
    renown_url: String,
    /// How many seconds to wait for the approval.
    #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..=86_400))]
    timeout: u64,
    /// Only print the address of the page. Open it in any browser.
    #[arg(long)]
    no_browser: bool,
    /// End the session, like `ph-rs logout`.
    #[arg(long, conflicts_with_all = ["status", "show_did"])]
    logout: bool,
    /// Print the account of this device.
    #[arg(long, conflicts_with = "show_did")]
    status: bool,
    /// Print only the DID of the app key.
    #[arg(long)]
    show_did: bool,
}
impl Login {
    pub async fn run(&self, cfg: &Config) -> Result<Value> {
        persistent(cfg)?;
        if self.logout {
            return logout(cfg).await;
        }
        let (key, _) = cfg.current_identity().await?;
        if self.show_did {
            println!("{}", key.did());
            return Ok(Value::Null);
        }
        if !self.status {
            cfg.can_change_account().await?;
            let service = &self.renown_url;
            let credential = browser_login(service, &key, !self.no_browser, self.timeout).await?;
            cfg.change_account(&key, Some(&credential)).await?;
        }
        status(cfg).await
    }
}

pub async fn logout(cfg: &Config) -> Result<Value> {
    persistent(cfg)?;
    cfg.change_account(&cfg.signing_key()?, None).await?;
    status(cfg).await
}

/// A token of the account of this data folder, with the word Bearer.
pub async fn bearer(
    settings: &ph_switchboard::Config,
    signed_in: bool,
    seconds: u64,
    audience: Option<&str>,
) -> Result<String> {
    let config = &settings.node;
    persistent(config)?;
    let (_, account) = config.current_identity().await?;
    ensure!(
        !signed_in || account.expires_at.is_some() || config.actor.is_some(),
        "not signed in. Run `ph-rs login` first. `ph-rs identity token` prints a token of the account of the app key"
    );
    let limit = settings.authorization.max_token_seconds;
    ensure!(
        seconds <= u64::from(limit),
        "a token can last {limit} seconds at most, and servers refuse a longer one. If your server accepts more, set authorization.maxTokenSeconds or PH_TOKEN_MAX_SECONDS here too"
    );
    config.bearer(seconds, audience).await
}

/// The options of `ph access-token`.
#[derive(clap::Args)]
pub struct Token {
    /// The lifetime, such as 7d, 24h or 3600s. A plain number is seconds. The
    /// default is 7d, or the limit in the settings when that is shorter.
    #[arg(long, value_name = "TIME", value_parser = lifetime)]
    expiry: Option<u64>,
    /// The server that may accept the token.
    #[arg(long)]
    audience: Option<String>,
}
impl Token {
    /// Only the token goes to stdout, so that a script can take it.
    pub async fn print(&self, settings: &ph_switchboard::Config, signed_in: bool) -> Result<()> {
        let limit = u64::from(settings.authorization.max_token_seconds);
        let seconds = self.expiry.unwrap_or(limit.min(7 * DAY));
        let token = bearer(settings, signed_in, seconds, self.audience.as_deref()).await?;
        let (key, account) = settings.node.current_identity().await?;
        // It ends with the sign-in, if that is earlier.
        let left = account.expires_at.map(|end| end.saturating_sub(now()));
        let seconds = left.map_or(seconds, |left| seconds.min(left.max(0) as u64));
        eprintln!("App DID: {}", key.did());
        eprintln!("ETH address: {}", account.address);
        eprintln!("Token expires in: {}", duration(seconds));
        println!("{}", token.strip_prefix("Bearer ").unwrap_or(&token));
        Ok(())
    }
}

pub const DAY: u64 = 24 * 60 * 60;
/// The durations of `ph access-token --expiry`.
pub fn lifetime(text: &str) -> Result<u64, String> {
    let text = text.trim().to_ascii_lowercase();
    let digits = text.trim_end_matches(['d', 'h', 's']);
    let unit = match &text[digits.len()..] {
        "d" => DAY,
        "h" => 60 * 60,
        "s" | "" => 1,
        _ => 0,
    };
    let count = digits.bytes().all(|b| b.is_ascii_digit()).then_some(digits);
    count
        .and_then(|digits| digits.parse::<u64>().ok()?.checked_mul(unit))
        .filter(|seconds| *seconds > 0)
        .ok_or_else(|| "use a whole number with d, h or s, such as 7d, 24h or 3600s".into())
}
pub fn duration(seconds: u64) -> String {
    let count = |count: u64, unit: &str| {
        let end = if count == 1 { "" } else { "s" };
        format!("{count} {unit}{end}")
    };
    match (seconds / DAY, seconds % DAY / 3600) {
        (0, 0) => count(seconds, "second"),
        (0, hours) => count(hours, "hour"),
        (days, 0) => count(days, "day"),
        (days, hours) => format!("{} and {}", count(days, "day"), count(hours, "hour")),
    }
}

/// Whether this shell or the file `.env` of this folder names the server's
/// store as the place of the identity. The settings of the server then tell
/// where that store is.
pub fn stored_here() -> bool {
    const NAME: &str = "PH_IDENTITY_STORE";
    let file = || {
        let set = ph_switchboard::dotenv::read(Path::new("."));
        set.is_ok_and(|set| set.contains_key(NAME))
    };
    ph_switchboard::dotenv::variable(NAME).is_some() || file()
}

/// An identity in memory is gone after the command.
fn persistent(cfg: &Config) -> Result<()> {
    ensure!(
        !cfg.memory,
        "select a persistent data directory for identity commands"
    );
    Ok(())
}
