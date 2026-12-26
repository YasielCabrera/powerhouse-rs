// The WebAssembly form of ph-http against a real server: redirects, limits
// and addresses. It needs the program wasm-bindgen.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { bindings } from "../crates/ph-connect-worker/js/bindgen.mjs";

const wasm32 = ["--target", "wasm32-unknown-unknown"];
execFileSync(
  "cargo",
  ["build", "--quiet", "--locked", "--release", "-p", "ph-http"].concat(
    ["--example", "fetch_probe"],
    wasm32,
  ),
  { stdio: "inherit" },
);
const seen = [];
let gone = 0;
const routes = {
  "/ok": (request, response) =>
    response.end("hello " + request.headers.authorization),
  "/moved": (_, response) =>
    response.writeHead(302, { location: "/target" }).end("over there"),
  "/target": (_, response) => response.end("followed"),
  "/failed": (_, response) => response.writeHead(503).end("busy"),
  // Never an answer.
  "/silent": () => {},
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
    for await (const block of request) size += block.length;
    response.end("got " + size);
  },
};
const server = createServer((request, response) => {
  seen.push(request.url);
  response.on("close", () => (gone += response.writableFinished ? 0 : 1));
  routes[request.url](request, response);
});
const out = mkdtempSync(join(tmpdir(), "ph-fetch-"));
try {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const at = "http://127.0.0.1:" + server.address().port;
  const target = process.env.CARGO_TARGET_DIR ?? "target";
  const file = "wasm32-unknown-unknown/release/examples/fetch_probe.wasm";
  bindings(resolve(target, file), out, "probe");
  const { initSync, Probe } = await import(
    pathToFileURL(join(out, "probe.js")).href
  );
  initSync({ module: readFileSync(join(out, "probe_bg.wasm")) });

  const plain = new Probe(10_000);
  assert.equal(await plain.get(at + "/ok", 100), "200 hello Bearer probe");
  assert.equal(await plain.get(at + "/failed", 100), "503 busy");
  assert.equal(await plain.get(at + "/moved", 100), "302 over there");
  assert.ok(!seen.includes("/target"), "a redirect was followed");
  assert.equal(await plain.put(at + "/count", 5, 70_000), "got 350000");
  assert.match(
    await plain.get("http://127.0.0.1:1/?token=hidden", 100),
    /^the exchange with http:\/\/127\.0\.0\.1:1 failed$/,
  );

  // A size limit counts an announced length and the blocks.
  assert.equal(await plain.get(at + "/announced", 1000), "large");
  assert.equal(await plain.get(at + "/endless", 1000), "large");

  const short = new Probe(300);
  for (const path of ["/silent", "/stalled", "/endless"])
    assert.equal(await short.get(at + path, 1 << 20), "late", path);
  const idle = new Probe(undefined, 300);
  assert.equal(await idle.get(at + "/silent", 100), "late");
  assert.equal(await idle.get(at + "/stalled", 100), "late");
  // An answer that moves can take longer than the idle time.
  assert.equal(await idle.get(at + "/endless", 5000), "large");

  // Dropping an answer ends the exchange.
  assert.equal(await plain.first(at + "/stalled"), "first");
  assert.equal(await plain.leave(at + "/silent", 100), true);
  const end = Date.now() + 5000;
  const ended = 2 + 3 + 3 + 2;
  while (gone < ended && Date.now() < end)
    await new Promise((done) => setTimeout(done, 20));
  assert.equal(gone, ended, "an exchange stayed open");

  // A refused address sees no request.
  const before = seen.length;
  const guarded = new Probe(300, undefined, "https://api.example.com");
  const own = at.replace("http:", "https:");
  for (const url of [own, "https://localhost", "https://10.0.0.1"])
    assert.equal(await guarded.get(url + "/ok", 100), "refused", url);
  assert.equal(seen.length, before);
  console.log("The fetch form keeps every rule");
} finally {
  server.closeAllConnections();
  server.close();
  rmSync(out, { recursive: true, force: true });
}
