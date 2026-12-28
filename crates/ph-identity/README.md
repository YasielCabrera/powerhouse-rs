# Powerhouse identity

`ph-identity` handles application keys, Renown carriers, wallet-issued credentials, workflow delegation and host permissions. The Reactor verifies v2 action signatures separately. The document's own grants still decide access to its scopes.

## Admit a caller

```rust
use ph_identity::{AppKey, Claims, Credentials, TokenRules};

let now = 1_800_000_000;
let app = AppKey::generate();
let accounts = Credentials::default();

// A trusted administrator provisioned this account and app together.
let account = Claims {
    address: "0x0011223344556677889900aabbccddeeff112233".into(),
    chain_id: 1,
    network_id: "eip155".into(),
    app_key: app.did().to_owned(),
    expires_at: None,
};
accounts.grant(&account, Some(now + 3600))?;
let header = app.bearer(&account.address, "eip155", 1, now, 60, Some("reactor"))?;
let caller = accounts.authenticate(&header, now, &TokenRules::audience("reactor"))?;
assert_eq!(caller.subject(), account.subject());
accounts.revoke(&account)?;
assert!(!accounts.is_authorized(&caller, now + 1)?);
# Ok::<(), ph_identity::IdentityError>(())
```

`verify_bearer` proves possession of a P-256 app key. The address in this self-signed carrier is a claim. Never use it to auto-enroll a caller. Check the complete address, network, chain and app binding against one of these authorities.

| Authority | How to use it |
| --- | --- |
| Local administrator | `Credentials::default` starts empty. `grant`, `replace_key`, `revoke` and `invalidate` are trusted operations. `open_or_create` keeps the registry in a private file. `in_store` keeps it in a `Store`, one record for each credential. |
| Renown over HTTPS | Enable `renown-http` and configure `RenownClient::rest(origin)` or `RenownClient::switchboard(read_model_endpoint)`. Call `authenticate` on entry and `recheck` before continuing a subscription. The client sends only public lookup fields and rejects redirects. It limits replies to 1 MiB and requests to five seconds. Plain HTTP is accepted on loopback for development. |
| Console page of Renown | `ConsoleLogin::new(origin, app_did)` gives the `url()` of a page, and `wait` returns the verified credential after the user approved the app key there. It uses the polling protocol of the TypeScript SDK and opens no browser itself. |
| Embedded read model | Use `switchboard_credentials_query` with `include_revoked = false`, then pass the trusted GraphQL response envelope to `verify_renown_response`. A trusted REST response is supported too. |

Use HTTPS or a trusted local channel for bearer transport. These tokens can be replayed until expiry or revocation. The issuer uses ES256 with an explicit JWT type. `TokenRules` decides which tokens a host accepts. An expected audience must be present and match. Without one, a token can name the public address of the host or no audience, and a host without an address refuses every audience. Expiration is exclusive. A token without an end time, or with more than seven days left, is refused. The pinned SDK creates a token without an end time when the caller omits `expiresIn`. Read [which tokens a server accepts](../../docs/operations.md#which-tokens-a-server-accepts).

`Credentials::authenticate_optional` handles optional HTTP credentials. `authenticate_websocket` accepts GraphQL connection parameters. A missing token yields no identity. An invalid one fails admission. Before delivering subscription updates, check `is_authorized` and recompute the current document read gate. Disk-backed registries observe revocations across processes on the next check. They read the file only after a change, and for about three seconds after it. For a registry in a store, call `refresh` at the start of each request. It reads one record. Change such a registry with `change`, which saves the whole edit in one commit and repeats it after a conflict. Put no signing key into a store. `Authority` caches an answer of the network in memory for a short time. Only a private host that calls `keep_offline` stores confirmed credentials, and accepts them until their own end while the service does not answer.

## Verify an action

1. Verify the last v2 signature over the action and its exact document and branch. A client that signs an action again appends to the list, so earlier signatures prove nothing.
2. Call `verify_delegated_action` with `Some(host_did)` for direct writes and `None` only for replicated loads. The content of the list decides whether an action is delegated, not its length: an earlier `dlg1` entry, or a last signature that names a statement. An incomplete or changed delegation is an error and never an ordinary action. For a delegation, compare `resource` with the operation's exact resource under the host's naming rules. The signed subject, delegate key, environment, allowed operation, time window and statement binding all participate. Only `PUBLISH_WORKFLOW` is delegable.
3. For ordinary direct actions, compare `caller.matches_action(&action)`. For ordinary historical actions, use `IssuedCredentials` rebuilt from verified wallet proofs, or `RenownClient::authorize_issued_action`. A verified historical signature survives later expiration or revocation. The REST endpoint only serves current credentials. The Switchboard read model can also return historical proofs. See [how to add a replica](../../docs/operations.md#add-a-replica-after-a-credential-ended) when REST is the only source.
4. Resolve slugs to canonical document IDs before using `Authorization`. Feed it the same parent edges and permission rows as the protected read or write. An inherited ADMIN grant permits writing, while managing and purging require authority on that document. Explicit operation grants constrain regular writers. `claim_local_owner` is for a private loopback host only, after authenticating its first account. `local_owner` reads its record after a restart.
5. Evaluate document grants using the verified signer and historical scope state. A forwarding peer is a separate transport identity.

## Keep keys private

`AppKey::open_or_create` stores an **unencrypted PKCS#8** private key. Use a private directory controlled by the application account. Unix loads reject other owners, group or public permissions, hard links and symbolic links. On Windows each new file belongs to the current user, and its access list allows only that user, `SYSTEM` and `Administrators`. Later loads refuse symbolic links, other owners, and entries for any account except the user, `SYSTEM` and `Administrators`. A file that an earlier version, a TypeScript host or a copy created can inherit such entries from its folder. The error names the file. [Repair its access list](../../docs/operations.md#key-files-on-windows). A drive without access lists, such as FAT, gives a warning instead. Atomic replacements use a stable sibling lock file. An existing malformed key is an error. For platform-managed storage, inject a key with `AppKey::from_signing_key`, or with `AppKey::from_key_pair` for the JSON Web Key pair of a TypeScript host. Browser builds use injected or in-memory keys and host-managed storage.

`AppKey::rotate` and `AppKey::replace` change only the key file. `AppKey::install` stores a key only if the file does not exist. Update the authorized binding separately with `replace_key` or a fresh signed credential, revoke the old key with `Credentials::invalidate_key`, and reconnect with the new key. Keep the old public proofs needed for history. For a server, use `ph_runtime::Config::rotate_identity`. It does these steps in an order that survives a crash. See [Replace a leaked key](../../docs/operations.md#replace-a-leaked-key). A new app key does not inherit creator rights from an existing signed document.

## Verify the contract

Run `cargo test -p ph-identity --all-features`. The optional HTTP tests use loopback fixtures. `node interop/identity-contract.mjs` checks real two-way carriers and delegated statements with the pinned Renown SDK and ephemeral keys, without contacting a deployed service. The signed test fixture targets document `sample` on branch `main` and carries resource `sample/workflow:123`. Its captured clock makes verification repeatable. No private test key is stored.

The reference is `packages/renown/src` and `packages/reactor-api/src/services` at Powerhouse revision `9d50bea2271f1350df2ad9ae87afeef76e9be629`. The implementation pins the Renown v1 credential schema and its [EIP-712](https://eips.ethereum.org/EIPS/eip-712) message types. The issuer, domain, proof and subject must agree. Follow [JWT best practices](https://www.rfc-editor.org/rfc/rfc8725.html) when deploying hosts.
