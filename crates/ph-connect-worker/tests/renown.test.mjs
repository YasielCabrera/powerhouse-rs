import { test } from "node:test";
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";

globalThis.self ??= { location: { origin: "https://site.example" } };
const { renownWallet } = await import("../js/renown.mjs");

const address = "0x" + "a".repeat(40);
const row = {
  credentialId: "one",
  credentialSubjectId: "did:key:app",
  issuerId: "did:pkh:eip155:1:" + address,
  issuerEthereumAddress: address,
  issuanceDate: "2026-01-01T00:00:00Z",
  proofEip712Domain: '{"version":"1","chainId":1}',
};
const found = () => Response.json({ data: { renownCredentials: [row] } });
/** Names the end of a time limit as WebKit does. */
const hangs = ({ signal }) =>
  new Promise((_, reject) =>
    signal.addEventListener("abort", () =>
      reject(new DOMException("Fetch is aborted", "AbortError")),
    ),
  );
/** Looks up a credential at a service with these answers. */
function lookup(
  t,
  answers,
  { offlineSeconds, record, signal, limit = 20 } = {},
) {
  const limits = [];
  t.mock.method(AbortSignal, "timeout", (ms) => {
    limits.push(ms / 1000);
    const stop = new AbortController();
    const end = () => stop.abort(new DOMException("", "TimeoutError"));
    setTimeout(end, limit).unref();
    return stop.signal;
  });
  t.mock.method(globalThis, "fetch", async (_url, options) =>
    answers[limits.length - 1](options),
  );
  const wallet = renownWallet({
    authority: "https://renown.example/graphql",
    peers: [],
    offlineSeconds,
  });
  const journal = { settings: async () => record && JSON.stringify(record) };
  const user = { address, chainId: 1 };
  const appKey = "did:key:app";
  const result = wallet.resolve({ user, appKey, journal, signal });
  return { limits, result };
}

test("a sign-in asks a slow service again, and waits longer", async (t) => {
  const { limits, result } = lookup(t, [hangs, found]);
  assert.equal((await result).credential.id, "one");
  assert.deepEqual(limits, [10, 20]);
});

test("a service that never answers ends the sign-in with its name", async (t) => {
  const { limits, result } = lookup(t, [hangs, hangs]);
  await assert.rejects(result, /Renown service did not answer within 20 s/);
  assert.equal(limits.length, 2);
});

const record = () => ({
  credential: { id: "earlier" },
  observed: Math.floor(Date.now() / 1000) - 60,
});

test("a slow service counts as an outage in each browser", async (t) => {
  const { limits, result } = lookup(t, [hangs], {
    offlineSeconds: 3600,
    record: record(),
  });
  const { credential, validUntil } = await result;
  assert.equal(credential.id, "earlier");
  assert(validUntil > Date.now() / 1000);
  assert.equal(limits.length, 1);
});

test("a refusal at the end of the limit is no outage", async (t) => {
  const refuses = async ({ signal }) => {
    while (!signal.aborted) await new Promise((next) => setTimeout(next, 5));
    return new Response(null, { status: 403 });
  };
  const { limits, result } = lookup(t, [refuses], {
    offlineSeconds: 3600,
    record: record(),
  });
  await assert.rejects(result, /Credential lookup denied/);
  assert.equal(limits.length, 1);
});

test("a redirect is an answer, and no outage", async (t) => {
  const asked = [];
  const server = createServer((request, response) => {
    asked.push(request.url);
    response.writeHead(302, { location: "/elsewhere" }).end();
  }).listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  const service = `http://127.0.0.1:${server.address().port}/graphql`;
  const send = fetch;
  const { result } = lookup(t, [(options) => send(service, options)], {
    offlineSeconds: 3600,
    record: record(),
    limit: 10000,
  });
  await assert.rejects(result, /Credential lookup denied/);
  assert.deepEqual(asked, ["/graphql"]);
});

for (const data of [
  {},
  { renownCredentials: null },
  { renownCredentials: [null] },
  { renownCredentials: [{ credentialSubjectId: "did:key:app" }] },
])
  test(
    "a malformed answer is no outage: " + JSON.stringify(data),
    async (t) => {
      const { limits, result } = lookup(t, [() => Response.json({ data })], {
        offlineSeconds: 3600,
        record: record(),
      });
      const credential = await result.then(
        (value) => value.credential,
        () => undefined,
      );
      assert.equal(credential, undefined);
      assert.equal(limits.length, 1);
    },
  );

test("a worker that retires does not wait for a slow service", async (t) => {
  const stop = new AbortController();
  const { limits, result } = lookup(t, [hangs, hangs], {
    offlineSeconds: 3600,
    record: record(),
    signal: stop.signal,
  });
  stop.abort(Error("the worker retires"));
  await assert.rejects(result, /the worker retires/);
  assert.equal(limits.length, 1);
});
