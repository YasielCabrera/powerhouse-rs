// A page on one origin uses a Switchboard on another, through the client that
// TypeScript applications ship. Only the environment configures the server.
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import assert from "node:assert/strict";
import { build } from "esbuild";
import {
  launch,
  browserName,
} from "../crates/ph-connect-worker/tests/launch.mjs";

const DRIVE = "powerhouse/reactor-drive";
const binary = resolve(
  process.env.PH_SWITCHBOARD ?? "target/debug/ph-switchboard",
);

/** The published package also names parts of the in-process Reactor, which
 * needs Node. This client calls none of them, so any class can stand in. */
function withoutReactor({ onResolve, onLoad }) {
  const filter = /^@powerhousedao\/reactor$/;
  onResolve({ filter }, ({ path }) => ({ path, namespace: "stub" }));
  onLoad({ filter, namespace: "stub" }, () => ({
    contents:
      "module.exports = Object.create(new Proxy({}, { get: () => class {} }));",
  }));
}
const bundle = await build({
  stdin: {
    contents: `export { GraphQLReactorClient } from "@powerhousedao/reactor-browser/graphql-client";`,
    resolveDir: process.cwd(),
  },
  bundle: true,
  format: "esm",
  platform: "browser",
  define: { "process.env.NODE_ENV": '"production"' },
  plugins: [{ name: "reactor", setup: withoutReactor }],
  write: false,
  logLevel: "error",
});
const site = createServer((request, response) => {
  const script = request.url === "/client.js";
  response.setHeader("content-type", script ? "text/javascript" : "text/html");
  response.end(
    script ? bundle.outputFiles[0].text : "<!doctype html><title>App</title>",
  );
});
site.listen(0, "127.0.0.1");
await once(site, "listening");
const page = "http://localhost:" + site.address().port;

async function withServer(origins, run) {
  const directory = await mkdtemp(join(tmpdir(), "ph-origin-"));
  const env = {
    PATH: process.env.PATH,
    SystemRoot: process.env.SystemRoot,
    PH_SWITCHBOARD_PORT: "0",
    PH_USER_DATA_DIR: join(directory, "data"),
    ...(origins ? { PH_SWITCHBOARD_ORIGINS: origins } : {}),
  };
  const server = spawn(binary, [], {
    cwd: directory,
    env,
    stdio: ["ignore", "pipe", "ignore"],
  });
  const closed = once(server, "close");
  try {
    const lines = createInterface({ input: server.stdout });
    const first = await lines[Symbol.asyncIterator]().next();
    assert(!first.done, "the server did not start");
    await run(JSON.parse(first.value).url);
  } finally {
    server.kill();
    await closed;
    await rm(directory, { recursive: true, force: true });
  }
}

/** Runs in the page. */
async function exercise({ url, type }) {
  const { GraphQLReactorClient } = await import("/client.js");
  const post = async (query, headers) => {
    const response = await fetch(url + "/graphql", {
      method: "POST",
      headers: { "content-type": "application/json", ...headers },
      body: JSON.stringify({ query }),
    });
    return await response.json();
  };
  const created = await post(
    `mutation{createEmptyDocument(documentType:"${type}"){id}}`,
  );
  const id = created.data.createEmptyDocument.id;
  const client = new GraphQLReactorClient({
    url: url + "/graphql",
    tokenProvider: () => undefined,
    // The client then sends a Drive-Id header with the calls of this drive.
    driveIdFor: ({ documentId }) => documentId,
  });
  const other = new GraphQLReactorClient({
    url: url + "/graphql",
    tokenProvider: () => undefined,
  });
  const seen = [];
  other.subscribe({ ids: [id] }, (event) => seen.push(event.type));
  const rename = (name) =>
    client.execute(id, "main", [
      {
        id: crypto.randomUUID(),
        type: "SET_NAME",
        scope: "global",
        timestampUtcMs: new Date().toISOString(),
        input: { name },
      },
    ]);
  // The socket opens in the background, so write until it reports a change.
  let name;
  for (let i = 0; i < 40 && !seen.length; i++) {
    const document = await rename("Plan " + i);
    name = [document.header.name, "Plan " + i];
    await new Promise((done) => setTimeout(done, 100));
  }
  await client.deleteDocument(id);
  const left = await post(
    `{findDocuments(search:{type:"${type}"}){items{id}}}`,
  );
  return { name, seen, left: left.data.findDocuments.items.length };
}

let browser;
try {
  browser = await launch();
  for (const origins of [page + ", https://app.example.org", "*"]) {
    await withServer(origins, async (url) => {
      const tab = await browser.newPage();
      const headers = [];
      tab.on("request", (request) => {
        const drive = request.headers()["drive-id"];
        if (drive) headers.push(drive);
      });
      await tab.goto(page);
      const result = await tab.evaluate(exercise, { url, type: DRIVE });
      assert.equal(result.name[0], result.name[1]);
      assert(result.seen.length > 0, "no change arrived over the WebSocket");
      assert.equal(result.left, 0);
      assert(headers.length > 1, "the client sent no Drive-Id header");
      await tab.close();
    });
    console.log(
      "PASS ",
      browserName,
      "query, write, subscription and drive deletion from another origin with",
      origins === "*" ? "every origin allowed" : "a list of origins",
    );
  }
  await withServer(undefined, async (url) => {
    const tab = await browser.newPage();
    await tab.goto(page);
    const refused = await tab.evaluate(async (url) => {
      const request = fetch(url + "/graphql?query={__typename}");
      const socket = new WebSocket(
        url.replace("http", "ws") + "/graphql/subscriptions",
        "graphql-transport-ws",
      );
      const opened = new Promise((done) => {
        socket.onopen = () => done(true);
        socket.onerror = () => done(false);
      });
      return [await request.then(() => false).catch(() => true), await opened];
    }, url);
    assert.deepEqual(refused, [true, false]);
    // The page of the server itself needs no setting.
    await tab.goto(url + "/explorer");
    const own = await tab.evaluate(async () => {
      const response = await fetch("/graphql?query={__typename}");
      return (await response.json()).data.__typename;
    });
    assert.equal(own, "Query");
    await tab.close();
  });
  console.log(
    "PASS ",
    browserName,
    "a server without origins refuses the page",
  );
} finally {
  await browser?.close();
  site.closeAllConnections();
  site.close();
}
