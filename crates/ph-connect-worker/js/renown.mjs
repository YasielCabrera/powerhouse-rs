// The authority comes from the public settings of the site and the peers are
// sealed into the worker build. RPC can select an account but cannot choose
// who issues or receives its tokens.
import { SwitchboardClient } from "@renown/sdk";

function endpoint(url) {
  const target = new URL(
    url.replace(/^\$\{origin\}(?=\/)/, self.location.origin),
  );
  if (
    target.hash ||
    target.search ||
    target.username ||
    target.password ||
    (target.protocol !== "https:" &&
      !(target.origin === self.location.origin && target.protocol === "http:"))
  )
    throw Error("Invalid Renown URL");
  return target.href;
}

export function renownWallet({ authority, peers, offlineSeconds = 0 }) {
  const url = endpoint(authority);
  const client = new SwitchboardClient(async (query, variables) => {
    const res = await fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query, variables }),
      signal: AbortSignal.timeout(10000),
      credentials: "omit",
      redirect: "error",
      cache: "no-store",
    });
    if (!res.ok) throw Error("Credential lookup denied");
    const result = await res.json();
    if (result.errors?.length || !result.data)
      throw Error("Credential lookup failed");
    return result.data;
  });
  const entry = "renown:" + url;
  return {
    partitioned: true,
    peers: peers.map(({ url, audience }) => ({ url: endpoint(url), audience })),
    async resolve({ user, appKey, journal }) {
      const binding = {
        address: user.address,
        chainId: user.chainId,
        appDid: appKey,
      };
      const observed = Math.floor(Date.now() / 1000);
      let credential;
      try {
        credential = await client.getCredential(binding);
      } catch (error) {
        // Only an actual network outage may use an operator-enabled grace
        // period. Failed authorization and malformed replies never qualify.
        if (
          !offlineSeconds ||
          !(error instanceof TypeError || error.name === "TimeoutError")
        )
          throw error;
        const old = JSON.parse((await journal.settings(entry)) ?? "null");
        if (
          !old?.credential ||
          old.observed > observed ||
          observed >= old.observed + offlineSeconds
        )
          throw error;
        return {
          credential: old.credential,
          validUntil: old.observed + offlineSeconds,
        };
      }
      if (!credential) {
        await journal.db.query("DELETE FROM ph_settings WHERE key=$1", [entry]);
        throw Error("Wallet delegation unavailable");
      }
      return { credential };
    },
    async record(journal, result) {
      if (!offlineSeconds || result.validUntil) return;
      const record = JSON.stringify({
        credential: result.credential,
        observed: Math.floor(Date.now() / 1000),
      });
      await journal.db.query(
        "INSERT INTO ph_settings VALUES ($1,$2) ON CONFLICT(key) DO UPDATE SET body=EXCLUDED.body",
        [entry, record],
      );
    },
    async forget(journal) {
      await journal.db.query("DELETE FROM ph_settings WHERE key=$1", [entry]);
    },
  };
}
