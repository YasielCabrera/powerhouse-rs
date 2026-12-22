import assert from "node:assert/strict";
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { WebSocket } from "ws";
import { withSwitchboard } from "./managed.mjs";

const token = randomUUID();
let allowed = true;
const requests = [];
const gate = createServer(async (req, res) => {
  let body = "";
  for await (const chunk of req) body += chunk;
  const valid =
    req.url === "/apps/gate/check" &&
    req.method === "POST" &&
    req.headers["x-vetra-app-id"] === "test" &&
    req.headers.authorization === "Bearer " + token;
  requests.push({ valid, payload: JSON.parse(body) });
  res.writeHead(valid ? 200 : 401, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ allowed, ttlSeconds: 1 }));
});
gate.listen(0, "127.0.0.1");
await once(gate, "listening");

async function init(url, payload) {
  const ws = new WebSocket(
    url.replace(/^http/, "ws") + "/graphql/r/subscriptions",
    "graphql-transport-ws",
  );
  const frames = [];
  ws.on("message", (v) => frames.push(JSON.parse(v.toString())));
  await once(ws, "open", { signal: AbortSignal.timeout(6000) });
  ws.send(JSON.stringify({ type: "connection_init", payload }));
  return { ws, frames };
}
async function refused(url, payload, expected = "bearer-rejected") {
  const { ws, frames } = await init(url, payload);
  try {
    const [code, reason] = await once(ws, "close", {
      signal: AbortSignal.timeout(5000),
    });
    assert.equal(code, 4403);
    assert.equal(reason.toString(), expected);
    assert.equal(
      frames.some((f) => f.type === "connection_ack"),
      false,
    );
  } finally {
    ws.terminate();
  }
}

try {
  await withSwitchboard(
    async ({ url, authorization, guest }) => {
      const query = (auth) =>
        fetch(url + "/graphql/r", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            ...(auth ? { authorization: auth } : {}),
          },
          body: JSON.stringify({ query: "{ __typename }" }),
          signal: AbortSignal.timeout(5000),
        });
      assert.equal((await query()).status, 401);
      assert.equal((await query(authorization)).status, 200);
      await refused(url, {}, "authentication-required");
      await refused(url, { authorization: "Bearer bad" });
      assert.equal(requests.length, 0);
      const { ws, frames } = await init(url, { authorization: guest });
      try {
        await once(ws, "message", { signal: AbortSignal.timeout(5000) });
        assert.equal(frames[0].type, "connection_ack");
        ws.send(
          JSON.stringify({
            type: "subscribe",
            id: "one",
            payload: { query: "subscription {documentChanges {type}}" },
          }),
        );
        assert.equal((await query(guest)).status, 200);
        assert.equal(requests.length, 1);
        console.log(
          "PASS  WebSocket and HTTP share a verified licence. Missing credentials are refused and the listed admin skips the gate.",
        );
        const idle = await init(url, { authorization: guest });
        await once(idle.ws, "message", { signal: AbortSignal.timeout(5000) });
        const closed = Promise.all(
          [ws, idle.ws].map((socket) =>
            once(socket, "close", { signal: AbortSignal.timeout(6500) }),
          ),
        );
        allowed = false;
        for (const [code, reason] of await closed) {
          assert.equal(code, 4403);
          assert.equal(reason.toString(), "credential-revoked");
        }
        assert.equal(
          frames.some((f) => f.payload?.data),
          false,
        );
        await refused(url, { authorization: guest });
        const denial = await query(guest);
        assert.equal(denial.status, 403);
        assert.equal((await denial.json()).error, "No licence for this app");
        assert.equal((await query(authorization)).status, 200);
        assert.ok(requests.length >= 2);
        for (const r of requests)
          assert.deepEqual(r, {
            valid: true,
            payload: { address: "0x000000000000000000000000000000000000cafe" },
          });
        console.log(
          "PASS  A revoked licence closes idle and subscribed sockets with 4403 and blocks new connections and HTTP requests.",
        );
      } finally {
        ws.terminate();
      }
    },
    ["--licensed"],
    {
      VETRA_GATE_URL:
        "http://127.0.0.1:" + gate.address().port + "/apps/gate/check",
      VETRA_GATE_TOKEN: token,
      VETRA_APP_ID: "test",
    },
  );
} finally {
  gate.closeAllConnections();
  gate.close();
}
