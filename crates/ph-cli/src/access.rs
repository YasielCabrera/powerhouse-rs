use anyhow::{Result, ensure};
use clap::{Args, Subcommand, ValueEnum};
use ph_sdk::{Client, DocumentKey, GLOBAL, Grant, Principal};
use serde_json::{Value, json};

/// All writes are signed by the active profile and submitted to the Reactor.
#[derive(Args)]
pub struct Access {
    /// Document id or slug.
    #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
    id: String,
    #[command(subcommand)]
    change: Change,
}

#[derive(Clone, Copy, ValueEnum)]
enum Role {
    Viewer,
    Editor,
}

#[derive(Args)]
#[group(required = true, multiple = false)]
struct Recipient {
    /// Account backed by an enrolled credential.
    #[arg(long)]
    address: Option<String>,
    /// Signing app DID.
    #[arg(long)]
    key: Option<String>,
    /// Id of a Reactor group on main.
    #[arg(long)]
    #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
    group: Option<String>,
    /// Include anonymous users if the host also permits them.
    #[arg(long)]
    anyone: bool,
}
impl Recipient {
    fn principal(self) -> Result<Principal> {
        let principal = if let Some(a) = self.address {
            Principal::Address(a)
        } else if let Some(k) = self.key {
            ensure!(k.starts_with("did:key:"), "expected an app DID");
            Principal::Key(k)
        } else if let Some(g) = self.group {
            Principal::Group(g)
        } else {
            ensure!(self.anyone, "missing recipient");
            Principal::Anyone
        };
        Ok(principal)
    }
}
#[derive(Subcommand)]
enum Change {
    /// Show the signed grants and your effective readable scopes.
    Show,
    /// Initialize an open document with a private creator policy.
    Protect,
    /// Add or update one content grant. Does not grant administrative rights.
    Allow {
        grant_id: String,
        #[command(flatten)]
        recipient: Recipient,
        #[arg(long, value_enum, default_value = "viewer")]
        role: Role,
        /// Restrict the editor to specific action types. Repeat as needed.
        #[arg(long)]
        operation: Vec<String>,
    },
    /// Submit a full grant, including conditional rules and denials.
    Set {
        #[arg(value_parser=crate::json_arg)]
        grant: Value,
    },
    /// Change precedence. The last matching grant wins.
    Move {
        grant_id: String,
        index: u32,
    },
    /// Remove a grant. This does not erase previously shared data.
    Revoke {
        grant_id: String,
    },
    /// Restore full privileges to the key currently signing this request.
    RestoreOwner,
    /// Read a group's roster.
    Members,
    AddMember {
        address: String,
    },
    RemoveMember {
        address: String,
    },
}

impl Access {
    pub async fn run(self, c: &Client, branch: &str) -> Result<Value> {
        let key = c
            .reactor()
            .resolve(&DocumentKey::new(&self.id, branch))
            .await?;
        let sharing = c.sharing(&key);
        let roster = c.roster(&key);
        let result = match self.change {
            Change::Show => {
                return Ok(
                    json!({"policy":sharing.policy().await?,"readableScopes":c.read().access(&key).await?}),
                );
            }
            Change::Protect => sharing.protect().await?,
            Change::Allow {
                grant_id,
                recipient,
                role,
                operation,
            } => {
                let target = recipient.principal()?;
                let grant = match role {
                    Role::Viewer => {
                        ensure!(operation.is_empty(), "--operation requires --role editor");
                        Grant::read(&grant_id, target, GLOBAL)
                    }
                    Role::Editor => {
                        let mut grant = Grant::execute(&grant_id, target, GLOBAL);
                        if !operation.is_empty() {
                            grant = grant.operations(
                                &operation.iter().map(String::as_str).collect::<Vec<_>>(),
                            );
                        }
                        grant
                    }
                };
                sharing.set(grant).await?
            }
            Change::Set { grant } => sharing.set(serde_json::from_value(grant)?).await?,
            Change::Move { grant_id, index } => sharing.move_to(&grant_id, index).await?,
            Change::Revoke { grant_id } => sharing.remove(&grant_id).await?,
            Change::RestoreOwner => sharing.set(c.owner_grant()).await?,
            Change::Members => return Ok(json!(roster.members().await?)),
            Change::AddMember { address } => {
                roster.add(&address).await?;
                return Ok(json!({"added":address}));
            }
            Change::RemoveMember { address } => {
                roster.remove(&address).await?;
                return Ok(json!({"removed":address}));
            }
        };
        Ok(
            json!({"id":key.document_id,"branch":key.branch,"jobId":result.id,"status":result.status}),
        )
    }
}
