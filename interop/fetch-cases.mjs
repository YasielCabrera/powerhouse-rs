// The rules that each form of `fetch` in ph-http keeps: redirects, limits and
// addresses. The answers come from a real server on this computer.
import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";

/**
 * `open` makes a probe with these limits. `announced` tells whether the host
 * sends the length of a streamed upload.
 */
export async function check(open, announced) {
  const seen = [];
  let gone = 0;
  const routes = {
    "/ok": (request, response) =>
      response.end("hello " + request.headers.authorization),
    "/moved": (_, response) =>
      response.writeHead(302, { location: "/target" }).end("over there"),
    "/target": (_, response) => response.end("followed"),
    "/failed": (_, response) => response.writeHead(503).end("busy"),
    "/full": (_, response) => response.writeHead(507).end("no room"),
    // Never an answer. Without reading, it would not see the end of an upload.
    "/silent": (request) => request.resume(),
    "/stalled": (_, response) => response.write("first"),
    "/announced": (_, response) => {
      response.writeHead(200, { "content-length": 1 << 20 });
      response.write("x");
    },
    // A block again and again, without an end and without a length.
    "/endless": (_, response) => {
      const timer = setInterval(() => response.write("x".repeat(100)), 20);
      response.on("close", () => clearInterval(timer));
    },
    "/count": async (request, response) => {
      let size = 0;
      try {
        for await (const block of request) size += block.length;
      } catch {
        // The upload ended too early.
        return;
      }
      const length = request.headers["content-length"] ?? "an unknown length";
      response.end(`got ${size} of ${length}`);
    },
  };
  const server = createServer((request, response) => {
    seen.push(request.url);
    response.on("close", () => (gone += response.writableFinished ? 0 : 1));
    routes[request.url](request, response);
  });
  try {
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const at = "http://127.0.0.1:" + server.address().port;
    const plain = open(10_000);
    assert.equal(await plain.get(at + "/ok", 100), "200 hello Bearer probe");
    assert.equal(await plain.get(at + "/failed", 100), "503 busy");
    assert.equal(await plain.get(at + "/moved", 100), "302 over there");
    assert.ok(!seen.includes("/target"), "a redirect was followed");
    assert.equal(
      await plain.put(at + "/count", 5, 70_000, 0),
      `got 350000 of ${announced ? 350_000 : "an unknown length"}`,
    );
    // A server can refuse an upload before it is complete.
    assert.equal(await plain.put(at + "/full", 50, 70_000, 0), "no room");
    if (announced)
      assert.match(
        await plain.put(at + "/count", 5, 70_000, 1),
        /^the exchange with .* failed$/,
        "an upload without its last byte",
      );
    assert.match(
      await plain.get("http://127.0.0.1:1/?token=hidden", 100),
      /^the exchange with http:\/\/127\.0\.0\.1:1 failed$/,
    );

    // A size limit counts an announced length and the blocks.
    assert.equal(await plain.get(at + "/announced", 1000), "large");
    assert.equal(await plain.get(at + "/endless", 1000), "large");

    const short = open(300);
    for (const path of ["/silent", "/stalled", "/endless"])
      assert.equal(await short.get(at + path, 1 << 20), "late", path);
    assert.equal(await short.put(at + "/silent", 50, 70_000, 0), "late");
    const idle = open(undefined, 300);
    assert.equal(await idle.get(at + "/silent", 100), "late");
    assert.equal(await idle.get(at + "/stalled", 100), "late");
    // An answer that moves can take longer than the idle time.
    assert.equal(await idle.get(at + "/endless", 5000), "large");

    // Dropping an answer ends the exchange.
    assert.equal(await plain.first(at + "/stalled"), "first");
    assert.equal(await plain.leave(at + "/silent", 100), true);
    const end = Date.now() + 5000;
    const ended = 2 + 4 + 3 + 2 + (announced ? 1 : 0);
    while (gone < ended && Date.now() < end)
      await new Promise((done) => setTimeout(done, 20));
    assert.equal(gone, ended, "an exchange stayed open");

    // A refused address sees no request.
    const before = seen.length;
    const guarded = open(300, undefined, "https://api.example.com");
    const own = at.replace("http:", "https:");
    for (const url of [own, "https://localhost", "https://10.0.0.1"])
      assert.equal(await guarded.get(url + "/ok", 100), "refused", url);
    assert.equal(seen.length, before);
  } finally {
    server.closeAllConnections();
    server.close();
  }
}
