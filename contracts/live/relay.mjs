// Byte-preserving loopback proxy. Lose the response only after the live
// responder accepts a push containing the chosen signed action.
import { createServer } from "node:http";
import { once } from "node:events";
import { request } from "node:http";
import assert from "node:assert/strict";

export async function proxy(endpoint) {
  const service = new URL(endpoint);
  assert.equal(service.protocol, "http:");
  assert.equal(service.hostname, "127.0.0.1");
  assert.ok(service.port && !service.password && !service.username);
  const trace = {
    touch: 0,
    poll: 0,
    push: 0,
    offline: 0,
    lost: 0,
    accepted: 0,
  };
  let offline = false;
  let drop;
  let fault;
  const server = createServer(async (req, res) => {
    try {
      const buffers = [];
      for await (const b of req) buffers.push(b);
      const body = Buffer.concat(buffers);
      const payload = body.toString("utf8");
      if (offline) {
        trace.offline++;
        res
          .writeHead(503, { "content-type": "text/plain" })
          .end("disconnected by live controller");
        return;
      }
      assert.equal(req.method, "POST");
      const op = JSON.parse(payload).query;
      if (/\btouchChannel\s*\(/.test(op)) trace.touch++;
      if (/\bpollSyncEnvelopes\s*\(/.test(op)) trace.poll++;
      const push = /\bpushSyncEnvelopes\s*\(/.test(op);
      if (push) trace.push++;
      const result = await new Promise((resolve, reject) => {
        const call = request(
          service,
          {
            method: "POST",
            headers: {
              "content-length": body.length,
              "content-type": "application/json",
              accept: "application/json",
            },
            timeout: 8000,
          },
          (remote) => {
            const chunks = [];
            remote.on("data", (b) => chunks.push(b));
            remote.on("end", () =>
              resolve({
                status: remote.statusCode,
                bytes: Buffer.concat(chunks),
              }),
            );
            remote.on("error", reject);
          },
        );
        call.on("timeout", () => call.destroy(Error("server HTTP timeout")));
        call.on("error", reject);
        call.end(body);
      });
      if (
        push &&
        result.status === 200 &&
        JSON.parse(result.bytes).data?.pushSyncEnvelopes === true
      ) {
        trace.accepted++;
        if (drop && payload.includes(drop)) {
          trace.lost++;
          drop = null;
          res.destroy();
          return;
        }
      }
      res.writeHead(result.status, { "content-type": "application/json" });
      res.end(result.bytes);
    } catch (error) {
      fault ??= error;
      res.destroy();
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return {
    endpoint:
      "http://127.0.0.1:" +
      server.address().port +
      service.pathname +
      service.search,
    disconnect() {
      offline = true;
    },
    reconnect(actionId) {
      drop = actionId;
      offline = false;
    },
    trace,
    check() {
      if (fault) throw fault;
    },
    async close() {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
    },
  };
}
