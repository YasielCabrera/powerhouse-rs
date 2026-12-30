// Only the trusted project module can select the credential resolver and the
// peer endpoints. RPC clients may supply an account, never an authority.
export function walletPolicy({ wallet, verifyIdentity, bearer }) {
  if (!wallet) return;
  if (verifyIdentity || bearer || typeof wallet.resolve !== "function")
    throw Error("Wallet sessions require one credential provider");
  const peers = new Map();
  for (const { url, audience } of wallet.peers ?? []) {
    const target = new URL(url);
    if (
      target.username ||
      target.password ||
      target.hash ||
      target.search ||
      peers.has(target.href) ||
      (audience !== undefined && (typeof audience !== "string" || !audience))
    )
      throw Error("Invalid wallet peer");
    peers.set(target.href, audience);
  }
  return {
    partitioned: wallet.partitioned === true,
    forget: wallet.forget,
    async prepare({ appKey, user, journal, signal }) {
      accountId(user);
      const { address, chainId, networkId } = user;
      // Pin a profile to one chain, account and application key. The trusted
      // resolver must check current admission, including any revocation.
      const pin = JSON.stringify([
        appKey,
        networkId,
        chainId,
        address.toLowerCase(),
      ]);
      const check = (value) => {
        if (value != null && value !== pin)
          throw Error("WalletProfileMismatch");
      };
      check(await journal.settings("account"));
      const result = await wallet.resolve({
        appKey,
        user: { address, chainId, networkId },
        journal,
        signal,
      });
      if (!result?.credential) throw Error("IdentityNotAuthorizedError");
      return {
        proof: JSON.stringify(result),
        async pin() {
          check(await journal.settings("account", pin));
          await wallet.record?.(journal, result);
        },
      };
    },
    peer(target) {
      if (!peers.has(target.href))
        throw Error(
          `RemoteDenied: this site does not send your account to ${target.href}. The peers of its rustRenown settings can permit it`,
        );
      return peers.get(target.href);
    },
  };
}

export function accountId(user) {
  if (user == null) return null;
  const { address, chainId, networkId } = user;
  if (
    typeof address !== "string" ||
    !/^0x[0-9a-fA-F]{40}$/.test(address) ||
    !Number.isSafeInteger(chainId) ||
    chainId < 1 ||
    networkId !== "eip155"
  )
    throw Error("InvalidWalletAccount");
  return JSON.stringify([networkId, chainId, address.toLowerCase()]);
}
export const profileNamespace = async (namespace, user) =>
  user ? accountNamespace(namespace, accountId(user)) : namespace;
/** The name of the store of an account, which `accountId` gives. */
export async function accountNamespace(namespace, account) {
  const bytes = new TextEncoder().encode(JSON.stringify([namespace, account]));
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
  return (
    "account-" +
    Array.from(digest, (x) => x.toString(16).padStart(2, "0")).join("")
  );
}
