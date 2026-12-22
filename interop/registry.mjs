// A local registry serves npm's own archive, its metadata, Powerhouse
// discovery routes and a versioned piece. No network package is installed.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";
import { promisify } from "node:util";
import { resolve, join } from "node:path";
import {
  mkdtemp,
  readFile,
  writeFile,
  mkdir,
  rm,
  copyFile,
} from "node:fs/promises";
import { existsSync } from "node:fs";
import { createHash, randomUUID } from "node:crypto";

const run = promisify(execFile);
const npm = process.platform === "win32" ? "npm.cmd" : "npm";
const token = randomUUID();
const tmp = await mkdtemp(resolve("target/npm-release-"));
const tool = resolve("target/debug/ph-rs");
const json = JSON.stringify;
const name = "@team/notes",
  version = "1.2.3",
  piece = "@team/piece-hello";
const src = join(tmp, "pkg"),
  flag = join(tmp, "postinstall-hook");
async function pack(dir, meta) {
  await writeFile(join(dir, "package.json"), json({ type: "module", ...meta }));
  const [{ filename }] = JSON.parse(
    (
      await run(npm, ["pack", "--json", "--offline", "--ignore-scripts"], {
        cwd: dir,
        shell: process.platform === "win32",
      })
    ).stdout,
  );
  return readFile(join(dir, filename));
}
const serve = async (fn) => {
  const server = createServer(fn);
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return [server, "http://127.0.0.1:" + server.address().port];
};
let bytes,
  asset,
  redirect = false,
  credential = false,
  assetHits = 0;
const [cdn, base] = await serve((req, res) => {
  if (req.headers.authorization) credential = true;
  assetHits++;
  res.end(asset);
});
const [registry, url] = await serve((req, res) => {
  const { pathname, searchParams: q } = new URL(req.url, url);
  const path = decodeURIComponent(pathname);
  if (
    !path.startsWith("/r/") ||
    req.headers.authorization !== "Bearer " + token
  ) {
    res.writeHead(401).end();
    return;
  }
  const send = (v) => {
    res.setHeader("content-type", "application/json");
    res.end(json(v));
  };
  switch (path.slice(2)) {
    case "/-/whoami":
      return send({ username: "local" });
    case "/packages":
      return send({
        items: [{ name, version, filters: q.getAll("moduleType") }],
        total: 1,
        limit: 1,
        offset: 0,
        hasMore: false,
      });
    case "/packages/by-document-type":
      return send(q.get("type") === "lab/sprint" ? [name] : []);
    case "/packages/" + name:
      return send({
        name,
        latestVersion: "1.2.4",
        distTags: { dev: "1.3.0-dev.5" },
      });
    case "/" + name:
      if (redirect) {
        res.writeHead(302, { location: base + "/npm/redirect" }).end();
        return;
      }
      return send({
        name,
        "dist-tags": { dev: version },
        versions: {
          [version]: {
            name,
            version,
            dist: {
              tarball: base + "/npm/test.tgz",
              integrity:
                "sha512-" + createHash("sha512").update(bytes).digest("base64"),
            },
          },
        },
      });
    case "/pieces":
      return send({
        items: [{ name: piece, suggestions: q.get("suggestionType") }],
        total: 1,
        limit: 30,
        offset: 0,
        hasMore: false,
      });
    case "/pieces/" + piece + "/versions":
      return send([{ version }]);
    case "/pieces/" + piece:
      return send({
        name: piece,
        version,
        bundleUrl:
          url + "/r/-/pieces/bundled/" + piece + "/" + version + ".tgz",
      });
    case "/-/pieces/bundled/" + piece + "/" + version + ".tgz":
      res.end(pieceBytes);
      return;
    default:
      res.writeHead(404).end();
  }
});
const env = {
  ...process.env,
  PH_REGISTRY_URL: url + "/r",
  PH_TEST_REGISTRY: token,
};
async function ph(...args) {
  const { stdout, stderr } = await run(tool, args, { cwd: tmp, env });
  assert(!stdout.includes(token) && !stderr.includes(token));
  return JSON.parse(stdout);
}
const command = (...args) =>
  ph("registry", "--token-env", "PH_TEST_REGISTRY", ...args);
const remote = (...args) => command("--asset-base", base + "/npm", ...args);
let pieceBytes;
try {
  await mkdir(src);
  await copyFile("interop/sprint.ts", join(src, "sprint.ts"));
  bytes = await pack(src, {
    name,
    version,
    exports: { "./document-models": "./sprint.ts" },
    scripts: {
      postinstall: `node -e 'require("node:fs").writeFileSync("${flag}", "bad")'`,
    },
  });
  asset = bytes;
  await mkdir(join(tmp, "piece"));
  await writeFile(
    join(tmp, "piece", "index.js"),
    "export const greeting = name => 'Hi '+name",
  );
  pieceBytes = await pack(join(tmp, "piece"), {
    name: piece,
    version,
    main: "./index.js",
  });
  assert.equal((await command("whoami")).username, "local");
  assert.deepEqual(await command("lookup", "lab/sprint"), [name]);
  assert.deepEqual(
    (
      await command(
        "search",
        "notes",
        "--module-type",
        "editors",
        "--module-type",
        "documentModels",
      )
    ).items[0].filters,
    ["editors", "documentModels"],
  );
  const lock = ["lock", name + "@dev", "-o", "approved.json"];
  await assert.rejects(command(...lock), /outside the configured registry/);
  redirect = true;
  await assert.rejects(remote(...lock), /302/);
  assert.equal(assetHits, 0);
  redirect = false;
  const pin = await remote(...lock);
  assert.equal(pin.version, version);
  assert.equal(
    (await command("outdated", "approved.json")).update,
    "1.3.0-dev.5",
  );
  await assert.rejects(remote(...lock), /already exists/);
  asset = Buffer.from("changed bytes");
  const fetch = ["fetch", "approved.json", "downloaded"];
  await assert.rejects(remote(...fetch), /integrity mismatch/);
  assert(!existsSync(join(tmp, "downloaded")));
  asset = bytes;
  const receipt = await remote(...fetch);
  assert.equal(receipt.files, 2);
  await assert.rejects(remote(...fetch), /already exists/);
  assert.equal(assetHits, 2);
  assert(!credential);
  assert(!existsSync(flag));
  await writeFile(join(tmp, "cache.tgz"), asset);
  await ph(
    "registry",
    "fetch",
    "approved.json",
    "again",
    "--offline",
    "cache.tgz",
  );
  assert.equal(assetHits, 2);
  await writeFile(join(tmp, "wrong.json"), json({ ...pin, version: "1.2.4" }));
  await assert.rejects(
    ph("registry", "fetch", "wrong.json", "wrong", "--offline", "cache.tgz"),
    /metadata does not match/,
  );
  assert(!existsSync(join(tmp, "wrong")));
  console.log(
    "PASS scoped npm release, lookup, tag updates, separate asset host, redirect refusal, offline fetch, changed bytes and version refusal",
  );
  const approved = await ph(
    "package",
    "import",
    "downloaded",
    "bundle",
    "--select",
    "Sprint",
    "--connect",
  );
  assert.equal(approved.models[0].id, "lab/sprint");
  await ph(
    "--no-examples",
    "--package",
    "bundle/powerhouse.json",
    "cases",
    resolve("contracts/models/sprint.json"),
  );
  assert(!existsSync(flag));
  assert.equal(
    (await command("pieces", "--suggestions")).items[0].suggestions,
    "ACTION_AND_TRIGGER",
  );
  assert.deepEqual(await command("piece-versions", piece), [{ version }]);
  const pinned = await command(
    "lock",
    piece + "@" + version,
    "--piece",
    "-o",
    "piece.json",
  );
  assert.equal(pinned.kind, "piece");
  await command("fetch", "piece.json", "action");
  assert.equal(
    await ph("package", "invoke", "./action/index.js", "greeting", '["Ada"]'),
    "Hi Ada",
  );
  console.log(
    "PASS downloaded code-first TS package, behavior cases through the Rust host and a pinned workflow piece",
  );
} finally {
  registry.close();
  cdn.close();
  await rm(tmp, { recursive: true, force: true });
}
