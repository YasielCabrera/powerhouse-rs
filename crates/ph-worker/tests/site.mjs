// The Connect site, the explorer and the page for administrators as static
// files of the Worker: the answers are the ones of a native server, and the
// object does not start for them.
//   node crates/ph-worker/tests/site.mjs
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { prepare } from "../js/local.mjs";
import { check, finish, Native, OPEN } from "./harness.mjs";

const work = mkdtempSync(join(tmpdir(), "ph-worker-site-"));
process.once("exit", () => rmSync(work, { recursive: true, force: true }));

const page = (base) => `<html><head><script>start()</script>
<script src="${base}/main.js"></script></head></html>`;
/** Packs a site with the real command. `more` has files by their paths. */
let packed = 0;
function pack({ basePath, drives = [], more = {} }) {
  const folder = join(work, `site-${++packed}`);
  const config = {
    connect: {
      app: { basePath },
      drives: { defaultDrives: drives.map((url) => ({ url })) },
    },
    packages: [],
  };
  const files = {
    "index.html": page(basePath ?? ""),
    "help.html": "<p>Help</p>",
    "main.js": "start()",
    // The build gives the first name, and a person the other one.
    "chunk-AB2CD7EF.js": "chunk()",
    "asset-HOMEPAGE.svg": "<svg/>",
    "__reactor_worker__/reactor.worker.js": 'import "./asset-worker-0a1b.js"',
    "__reactor_worker__/asset-worker-0a1b.js": "worker()",
    "powerhouse.hashed.json":
      '["__reactor_worker__/asset-worker-0a1b.js","chunk-AB2CD7EF.js"]',
    "assets/app.css": "body {}",
    "icon.svg": "<svg/>",
    "@scope/a+b.js": "scoped()",
    "powerhouse.config.json": JSON.stringify(config),
    ...more,
  };
  for (const [path, text] of Object.entries(files)) {
    mkdirSync(dirname(join(folder, path)), { recursive: true });
    writeFileSync(join(folder, path), text);
  }
  const bundle = folder + ".zip";
  execFileSync("target/debug/ph-rs", ["connect", "pack", folder, "-o", bundle]);
  return bundle;
}
const settings = ({ prefix, ...connect }, node = {}) => ({
  ...OPEN,
  node: { ...OPEN.node, ...node },
  server: { ...OPEN.server, ...(prefix && { prefix }), connect },
});

const HTML = "text/html,*/*;q=0.8";
const HEADERS = [
  "content-type",
  "content-security-policy",
  "cache-control",
  "x-content-type-options",
  "referrer-policy",
  "vary",
  "location",
];
/** Every host compresses in its own way, and names the character set of a text
 * or not. */
const plain = (value) =>
  value?.replace(/,? *accept-encoding|; ?charset=utf-8/i, "") || null;
/** What a client sees of an answer. Each server has another id for its drive. */
async function seen(host, [path, accept = "*/*", method = "GET"]) {
  const answer = await host.fetch(path, {
    method,
    redirect: "manual",
    headers: { accept },
  });
  const { status, headers } = answer;
  const names = HEADERS.map((name) => [name, plain(headers.get(name))]);
  return {
    status,
    text: (await answer.text()).replaceAll(host.drive, "THE DRIVE"),
    ...Object.fromEntries(names),
    etag: headers.get("etag"),
  };
}
/** Compares both servers, and gives how they answer. */
async function same(host, native, requests) {
  const all = [];
  for (const request of requests) {
    const [{ etag, ...own }, { etag: other, ...expected }] = await Promise.all(
      [host, native].map((server) => seen(server, request)),
    );
    assert.deepEqual(own, expected, request.join(" "));
    // Each server names a version of a file in its own way.
    if (other) assert(etag, request.join(" "));
    if (etag) {
      const again = await host.fetch(request[0], {
        headers: { accept: request[1] ?? "*/*", "if-none-match": etag },
      });
      assert.equal(again.status, 304, request.join(" "));
      const { "content-security-policy": policy } = own;
      assert.equal(again.headers.get("content-security-policy"), policy);
    }
    all.push(own);
  }
  return all;
}
/** A native server with the same settings. */
async function beside(settings, run) {
  const native = new Native(settings);
  try {
    await native.start();
    // It has the prefix, and the paths of the tests too.
    native.server.url = new URL(native.url).origin;
    await run(native);
  } finally {
    await native.close();
  }
}

const first = settings(
  {
    bundle: pack({ drives: ["${origin}/d/${drive:team}"] }),
    settings: { connect: { renown: { url: "https://renown.example" } } },
    contentSecurityPolicy: { "img-src": ["'self'", "https://media.example"] },
  },
  { drives: [{ slug: "team", name: "Team" }] },
);
const root = check("A site at the root", first, (host) =>
  beside(first, async (native) => {
    const [shell] = await same(host, native, [
      ["/", HTML],
      ["/index.html"],
      ["/help.html"],
      ["/main.js"],
      ["/main.js", "*/*", "HEAD"],
      ["/chunk-AB2CD7EF.js"],
      ["/__reactor_worker__/reactor.worker.js"],
      ["/__reactor_worker__/asset-worker-0a1b.js"],
      ["/asset-HOMEPAGE.svg"],
      ["/assets/app.css"],
      ["/icon.svg"],
      ["/?theme=dark", HTML],
      ["/d/team/a-document", HTML],
      ["/settings/look", HTML],
      ["//", HTML],
      ["//settings/look", HTML],
      ["/settings/look", HTML, "HEAD"],
      ["/explorer/assets/v1/react.js"],
      ["/explorer/assets/v1/graphiql.css"],
    ]);
    assert.equal(shell.text, page(""));
    const { "content-security-policy": policy } = shell;
    assert.match(policy, /'sha256-.*frame-ancestors.*https:\/\/media\.example/);
    assert.equal(host.count("start"), 0, "a file started the object");

    const path = "/powerhouse.config.json";
    for (const server of [host, native]) {
      const { connect } = await server.json(path);
      const [{ url }] = connect.drives.defaultDrives;
      server.drive = url.replace("${origin}/d/", "");
    }
    const [config, drive] = await same(host, native, [[path], ["/d/team"]]);
    assert.equal(JSON.parse(drive.text).id, "THE DRIVE");
    assert(config.text.includes("https://renown.example"), config.text);
    assert.equal(host.count("start"), 1);
    // The Worker in front keeps the ids, so the object is not asked again.
    await host.fetch("/test/trap");
    const again = await seen(host, [path]);
    assert.equal(again.text, config.text);
    assert.equal(host.count("start"), 1, "the configuration is not kept");

    // The names of the API stay with the API, also if they do not exist.
    await same(host, native, [
      ["/d/nobody"],
      ["/ready"],
      ["/graphql/nothing", HTML],
      ["/api/nothing", HTML],
      ["/attachments/nothing", HTML],
      ["/explorer/assets/v1/nothing.js"],
      ["/admin/nothing", HTML],
      ["/.well-known/nothing", HTML],
      ["/missing.js", HTML],
      ["/missing"],
      ["//"],
      ["/settings", HTML, "POST"],
      ["/__x", HTML],
    ]);
    // The scripts and the policy of this page differ in each answer.
    const explorer = await seen(host, ["/explorer", HTML]);
    assert.match(explorer.text, /explorer\/assets\/v1\/react\.js/);
    // What is for the Worker is not for clients.
    for (const path of ["/__ph/site.json", "/%5F%5Fph/site%2Ejson"])
      assert.notEqual((await seen(host, [path])).status, 200, path);
  }),
);

// The page of the server that tells what is missing wins over the site.
const incomplete = check(
  "A site without an administrator",
  { ...first, authorization: { policy: "DOCUMENT_PERMISSIONS" } },
  async (host) => {
    const page = await seen(host, ["/", HTML]);
    assert.equal(page.status, 503);
    assert.match(page.text, /<code>ADMINS<\/code>/);
  },
  { ADMINS: "" },
);

const second = settings({
  prefix: "/team",
  bundle: pack({ basePath: "/team/connect" }),
  contentSecurityPolicy: false,
});
const nested = check("A site below the prefix of a server", second, (host) =>
  beside(second, async (native) => {
    const [, , , hashed, worker, , page] = await same(host, native, [
      ["/team", HTML],
      ["/team/connect?theme=dark"],
      ["/team/connect/main.js"],
      ["/team/connect/chunk-AB2CD7EF.js"],
      ["/team/connect/__reactor_worker__/asset-worker-0a1b.js"],
      ["/team/connect/powerhouse.config.json"],
      ["/team/connect/", HTML],
      ["/team/connect/d/one/two", HTML],
      ["/team/explorer/assets/v1/explorer.js"],
    ]);
    assert.match(hashed["cache-control"], /immutable/);
    assert.match(worker["cache-control"], /immutable/);
    assert.equal(page["content-security-policy"], null);
    assert.equal(host.count("start"), 0, "a file started the object");
    await same(host, native, [
      ["/team/connect/graphql", HTML],
      ["/team/settings", HTML],
      ["/team/main.js"],
      ["/team/ready"],
    ]);
    // The platform sends a client from this name to the encoded one.
    const path = "/team/connect/@scope/a+b.js";
    assert.equal((await seen(host, [path])).status, 307);
    assert.equal(await (await host.fetch(path)).text(), "scoped()");
  }),
);
const whole = settings({
  prefix: "/team",
  bundle: pack({ basePath: "/team" }),
});
const together = check("A site at the prefix of a server", whole, (host) =>
  beside(whole, async (native) => {
    const [bare, start, ...rest] = await same(host, native, [
      ["/team", HTML],
      ["/team/", HTML],
      ["/team/settings/look", HTML],
      ["/team/main.js"],
      ["/team/graphql/nothing", HTML],
      ["/team/api/nothing", HTML],
    ]);
    assert.deepEqual([bare.status, bare.location], [307, "/team/"]);
    assert.deepEqual([start.status, start.text], [200, page("/team")]);
    const codes = rest.map(({ status }) => status);
    assert.deepEqual(codes, [200, 200, 404, 404]);
  }),
);
// A proxy can remove the prefix. Then the Worker in front looks for each file.
const third = settings({ prefix: "/team", bundle: pack({}) });
const proxied = check("A site without the prefix", third, (host) =>
  beside(third, async (native) => {
    await same(host, native, [
      ["/team/settings/look", HTML],
      ["/team/main.js"],
      ["/team/chunk-AB2CD7EF.js"],
      ["/team/@scope/a+b.js"],
      ["/team/missing.js"],
    ]);
  }),
);

/** Why `ph-rs cloud site` refuses these settings. */
function refused(settings) {
  try {
    prepare(settings, mkdtempSync(join(work, "refused-")), true);
  } catch (error) {
    return error.stderr;
  }
  throw Error("the site was accepted");
}
const other = check("A site that does not fit", first, async (host) => {
  const models = (index) => ({
    "powerhouse.models.json": JSON.stringify({
      ...{ formatVersion: 1, models: [], packages: [] },
      ...index,
    }),
  });
  const pin = { id: "lab/sprint", version: 1 };
  const strange = { ...pin, definitionSha256: "b".repeat(64) };
  for (const [reason, options] of [
    [/disagree on lab\/sprint v1/, { more: models({ models: [strange] }) }],
    [/replay settings/, { more: models({ replayFingerprint: "other" }) }],
    [/does not have this drive/, { drives: ["${drive:nobody}"] }],
    [/cannot have the file admin\.js/, { more: { "admin.js": "own()" } }],
  ])
    assert.match(refused(settings({ bundle: pack(options) })), reason);

  // Somebody can also deploy the files of older settings.
  host.assets = prepare(second, join(work, "older"), true);
  await host.restart();
  const answer = await host.fetch("/ready");
  assert.equal(answer.status, 503, await answer.text());
  assert(host.count(/belong to other settings/), host.server.log());
});

await Promise.all([root, nested, together, proxied, incomplete, other]);
finish();
