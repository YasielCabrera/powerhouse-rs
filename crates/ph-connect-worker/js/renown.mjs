// The authority comes from the public settings of the site and the peers are
// sealed into the worker build. RPC can select an account but cannot choose
// who issues or receives its tokens.
import { resolveSwitchboardEndpoint, SwitchboardClient } from "@renown/sdk";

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

// The default of `connect.renown.url`.
const RENOWN = "https://www.renown.id";
// How long a service without a Switchboard counts as one.
const DISCOVERY_MS = 10 * 60000;
export const MISSING_SERVICE =
  "connect.renown.url: set this or connect.renown.switchboardUrl. The site enforces permissions (connect.reactor.featureFlags.authEnforcement), and needs a Renown service to verify who signed an edit";

/** Runs a request with a time limit. `outage` marks an error of the network or
 * the end of the limit, and nothing that the service answered. Safari calls the
 * end of the limit an AbortError, and so does Firefox while it reads the
 * answer. `stop` ends the request earlier, which is no outage. A browser does not
 * tell why it kept an answer from the page. So a service without CORS headers,
 * and one that the content policy of the site forbids, look like an outage. */
async function limited(seconds, request, stop) {
  const limit = AbortSignal.timeout(seconds * 1000);
  try {
    return await request(stop ? AbortSignal.any([limit, stop]) : limit);
  } catch (error) {
    stop?.throwIfAborted();
    if (limit.aborted && /^(Abort|Timeout)Error$/.test(error.name)) {
      const text = `The Renown service did not answer within ${seconds} seconds`;
      throw Object.assign(new DOMException(text, "TimeoutError"), {
        outage: true,
      });
    }
    throw error instanceof TypeError
      ? Object.assign(error, { outage: true })
      : error;
  }
}

// The edits of a page wait for each answer.
const answer = (url, options) =>
  limited(5, async (signal) => {
    const res = await fetch(url, {
      ...options,
      signal,
      credentials: "omit",
      cache: "no-store",
    });
    // The REST service has no other answer for a key without a credential.
    if (!options && res.status === 404) return { credential: null };
    if (!res.ok) throw Error(`The Renown service answered ${res.status}`);
    return res.json();
  });

// Answers which credentials an account issued to a key. Those that are expired
// or revoked count too: what the key signed before stays signed. Only a
// Switchboard knows them.
export function signerCredentials({ url, switchboardUrl } = {}) {
  const local = (address) =>
    address?.replace(/^\$\{origin\}(?=\/|$)/, self.location.origin);
  const baseUrl = local(url ?? RENOWN);
  let endpoint = local(switchboardUrl);
  let looked = -Infinity;
  if (!baseUrl && !endpoint) console.error(MISSING_SERVICE);
  return async ({ address, chainId, appKey, query }) => {
    if (!baseUrl && !endpoint) throw Error(MISSING_SERVICE);
    if (!endpoint && performance.now() - looked > DISCOVERY_MS) {
      endpoint = await resolveSwitchboardEndpoint({ baseUrl });
      if (!endpoint) looked = performance.now();
    }
    if (endpoint)
      return {
        source: "switchboard",
        body: await answer(endpoint, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(query),
        }),
      };
    const target = new URL("/api/auth/credential", baseUrl);
    target.search = new URLSearchParams({
      address,
      chainId,
      connectId: appKey,
      appId: appKey,
    });
    return { source: "rest", body: await answer(target) };
  };
}

export function renownWallet({ authority, peers, offlineSeconds = 0 }) {
  const url = endpoint(authority);
  const lookup = (binding, seconds, stop) =>
    new SwitchboardClient((query, variables) =>
      limited(
        seconds,
        async (signal) => {
          const res = await fetch(url, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ query, variables }),
            signal,
            credentials: "omit",
            // A redirect is an answer, and "error" would report it as an outage.
            redirect: "manual",
            cache: "no-store",
          });
          if (!res.ok) throw Error("Credential lookup denied");
          const result = await res.json();
          if (result?.errors?.length || !result?.data)
            throw Error("Credential lookup failed");
          return result.data;
        },
        stop,
      ),
    ).getCredential(binding);
  const entry = "renown:" + url;
  return {
    partitioned: true,
    peers: peers.map(({ url, audience }) => ({ url: endpoint(url), audience })),
    async resolve({ user, appKey, journal, signal }) {
      const binding = {
        address: user.address,
        chainId: user.chainId,
        appDid: appKey,
      };
      const observed = Math.floor(Date.now() / 1000);
      let credential;
      try {
        credential = await lookup(binding, 10, signal);
      } catch (error) {
        // Only an actual network outage may use an operator-enabled grace
        // period. Failed authorization and malformed replies never qualify.
        if (!error.outage) throw error;
        const old = offlineSeconds
          ? JSON.parse((await journal.settings(entry)) ?? "null")
          : null;
        if (
          old?.credential &&
          old.observed <= observed &&
          observed < old.observed + offlineSeconds
        )
          return {
            credential: old.credential,
            validUntil: old.observed + offlineSeconds,
          };
        if (error.name !== "TimeoutError") throw error;
        // A slow phone or server is no reason to refuse a sign-in. A person
        // waits for this answer, so there is only one more attempt.
        credential = await lookup(binding, 20, signal);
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
