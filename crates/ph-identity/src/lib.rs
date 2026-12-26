//! Renown transport identity, account-to-key grants and delegated signing proof.
//! Verifying the signed carrier alone authenticates a key. Admission must also
//! verify that a trusted account authority has granted the key its claim.
#![cfg_attr(not(windows), forbid(unsafe_code))]
#![cfg_attr(windows, deny(unsafe_code))]
#![doc = include_str!("../README.md")]

#[cfg(windows)]
#[allow(unsafe_code)]
mod acl;
#[cfg(all(feature = "renown-http", not(target_arch = "wasm32")))]
mod authority;
mod authorization;
mod bearer;
#[cfg(all(feature = "renown-http", not(target_arch = "wasm32")))]
mod console;
mod credentials;
mod delegation;
mod directory;
pub use directory::{Enrollment, ProfileUpdate, RenownAuth, RenownRecord, UserProfile};
#[cfg(all(feature = "renown-http", not(target_arch = "wasm32")))]
mod http;
#[cfg(all(feature = "renown-http", not(target_arch = "wasm32")))]
pub use authority::{Authority, RemoteGrant};
mod key;
#[cfg(not(target_arch = "wasm32"))]
#[cfg_attr(not(feature = "renown-http"), allow(dead_code))]
mod offline;
#[cfg(not(target_arch = "wasm32"))]
pub use key::store::LockedFile;
#[cfg(not(target_arch = "wasm32"))]
pub mod private;
mod proof;
#[cfg(all(feature = "wallet", not(target_arch = "wasm32")))]
mod wallet;
#[cfg(all(feature = "wallet", not(target_arch = "wasm32")))]
pub use wallet::{Profile, Wallet, share_credential};
mod records;
mod renown;
mod stored;

pub use authorization::{
    Authorization, AuthorizationPolicy, DocumentPermissions, GrantRecord, PermissionLevel,
    local_owner,
};
pub use bearer::{Claims, TokenRules, verify_bearer, websocket_authorization};
#[cfg(all(feature = "renown-http", not(target_arch = "wasm32")))]
pub use console::{CONSOLE_LIMIT, ConsoleError, ConsoleLogin, Person, RENOWN};
pub use credentials::{Credentials, IssuedCredentials};
pub use delegation::{Delegation, delegation_binding, verify_delegated_action, verify_delegation};
#[cfg(all(feature = "renown-http", not(target_arch = "wasm32")))]
pub use http::RenownClient;
pub use key::AppKey;
pub use proof::{verify_credential, verify_issued_credential};
pub use records::{Records, store_account, stored_account};
#[cfg(not(target_arch = "wasm32"))]
pub use records::{copy_identity, has_identity, take_over};
pub use renown::{
    RenownSource, issued_credential, switchboard_credentials_query, verify_issued_response,
    verify_renown_response,
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum IdentityError {
    #[error("invalid authentication carrier")]
    Carrier,
    #[error("invalid P-256 application key")]
    Key,
    #[error("invalid signature")]
    Signature,
    #[error("credential is not valid at the requested time")]
    Time,
    #[error("the token has no end time")]
    Unlimited,
    #[error("the token is valid for longer than the {0} seconds that this server accepts")]
    TooLong(u32),
    #[error("invalid credential subject")]
    Subject,
    #[error("credential audience mismatch")]
    Audience,
    #[error("no active credential for this identity")]
    NotAdmitted,
    #[error("credential proof does not bind this app to this account")]
    Proof,
    #[error("invalid delegated action")]
    Delegation,
    #[error("{} must be a regular file that only its owner can access", .0.display())]
    Permissions(std::path::PathBuf),
    #[error("credential store unavailable")]
    Unavailable,
    /// The database that holds the credentials did not answer or refused.
    #[error("credential store unavailable")]
    Store(#[source] ph_store::StoreError),
    #[error(
        "the credentials are in the store of the server, so only `Credentials::change` can change them"
    )]
    Stored,
    #[error(
        "the store already has the identity of a server, and {} is another one. Move this file away, or use the store that belongs to it", .0.display()
    )]
    Occupied(std::path::PathBuf),
    #[error(
        "this file is no supported wallet keystore. These work: Web3 V3 files with the cipher aes-128-ctr and either scrypt (n up to 262144, r 8, p 1) or pbkdf2 (hmac-sha256, c up to 10000000). Open the wallet in another program and export it in one of these formats"
    )]
    Keystore,
    #[error("unable to unlock the wallet")]
    Unlock,
    #[error("the wallet already exists")]
    AlreadyExists,
    #[error(
        "invalid address of a Renown service. Use https, or http on this computer, without a user, a password or a query"
    )]
    Endpoint,
    #[error("credential I/O failed: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T, E = IdentityError> = std::result::Result<T, E>;
