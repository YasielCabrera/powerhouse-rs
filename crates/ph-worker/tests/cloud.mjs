// `ph-rs cloud` and the template with the packed Worker, as a person gets them,
// with the real wrangler and without an account. `npm ci` takes wrangler from
// the npm registry.
//   node crates/ph-worker/tests/cloud.mjs
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import {
  closeSync,
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { pack } from "../js/pack.mjs";

const root = fileURLToPath(new URL("../../../", import.meta.url));
const command = join(root, "target/debug/ph-rs");
const work = mkdtempSync(join(tmpdir(), "ph-worker-cloud-"));
const env = {
  ...process.env,
  // wrangler keeps its login and its log here. The test has none.
  XDG_CONFIG_HOME: join(work, "config"),
  WRANGLER_SEND_METRICS: "false",
  CLOUDFLARE_CF_FETCH_ENABLED: "false",
  WRANGLER_HIDE_BANNER: "true",
};
for (const name of Object.keys(env))
  if (/^(CLOUDFLARE_(API|ACCOUNT)|CF_|PH_)/.test(name)) delete env[name];

/** Runs to the end and gives the output. The log is in the error. */
async function run(cwd, program, ...args) {
  const child = spawn(program, args, {
    cwd,
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let [output, log] = ["", ""];
  child.stdout.on("data", (text) => (output += text));
  child.stderr.on("data", (text) => (log += text));
  const [code] = await once(child, "close");
  assert.equal(code, 0, `${program} ${args.join(" ")}\n${output}${log}`);
  assert(!log.includes("No environment found"), log);
  return output;
}
async function freePort() {
  const server = createServer().listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address();
  server.close();
  await once(server, "close");
  return port;
}
/** Gives the deployment a small Connect site. */
async function connect(project) {
  const site = join(work, "site");
  mkdirSync(site);
  writeFileSync(join(site, "index.html"), `<script src="/main.js"></script>`);
  writeFileSync(join(site, "main.js"), "start()");
  await run(work, command, "connect", "pack", site, "-o", site + ".zip");
  cpSync(site + ".zip", join(project, "site.zip"));
  const file = join(project, "wrangler.jsonc");
  const [server, bundle] = [`"server": {`, `{ "bundle": "site.zip" }`];
  const text = readFileSync(file, "utf8");
  assert(text.includes(server));
  const changed = text.replace(server, `${server} "connect": ${bundle},`);
  writeFileSync(file, changed);
}
/** Runs a server until `use` ends, and stops it as Ctrl-C does. */
async function serve(cwd, port, program, args, use) {
  const path = join(work, `${port}.log`);
  const log = openSync(path, "w");
  const child = spawn(program, args, {
    cwd,
    env,
    detached: true,
    stdio: ["ignore", log, log],
  });
  closeSync(log);
  const ended = once(child, "close");
  try {
    const url = `http://127.0.0.1:${port}`;
    const end = Date.now() + 180_000;
    while (
      !(await fetch(url + "/ready").then(
        () => true,
        () => false,
      ))
    ) {
      assert(child.exitCode === null, "the server ended");
      assert(Date.now() < end, "the server does not answer");
      await delay(100);
    }
    await use(url);
    process.kill(-child.pid, "SIGINT");
    return (await ended)[0];
  } catch (error) {
    error.message += "\n" + readFileSync(path, "utf8").slice(-4000);
    throw error;
  } finally {
    try {
      process.kill(-child.pid, "SIGKILL");
    } catch {} // It ended before.
  }
}
async function got(url) {
  const answer = await fetch(url);
  const { status, headers } = answer;
  return { status, headers, text: await answer.text() };
}
/** The commands of the first deployment in the guide, without `ph-rs`. */
function guide() {
  const text = readFileSync(join(root, "docs/serverless.md"), "utf8");
  const [, part] = text.split(/^## The first deployment$/m);
  const lines = part
    .split(/^## /m)[0]
    .replace(/\\\r?\n/g, " ")
    .split("\n");
  const words = lines.map((line) => line.trim().split(/\s+/));
  return words
    .filter(([first]) => first === "ph-rs")
    .map((all) => all.slice(1));
}
async function step(name, run) {
  const start = Date.now();
  await run();
  console.log(`ok   ${name} (${((Date.now() - start) / 1000).toFixed(1)} s)`);
}

try {
  let file;
  const notes = join(work, "notes");
  const template = join(work, "template");
  // A person types these, so the test runs them as they are in the guide.
  const [init, dev, dryRun] = guide();
  assert.deepEqual(
    [init, dev, dryRun].map((all) => [...all.slice(0, 3), all.at(-1)]),
    [
      ["cloud", "init", "notes", `0x${"1".repeat(40)}`],
      ["cloud", "dev", "notes", "notes"],
      ["cloud", "deploy", "notes", "--dry-run"],
    ],
  );
  await step("The package", () => (file = pack(true)));
  assert.equal(basename(init[4]), basename(file), "the guide has another name");

  await step("init, and dev with the packages that it installs", async () => {
    await run(
      work,
      command,
      ...init.map((word) => (word.endsWith(".tgz") ? file : word)),
    );
    await connect(notes);
    const port = await freePort();
    const args = [...dev, "--port", port];
    const code = await serve(work, port, command, args, async (url) => {
      const ready = await fetch(url + "/ready");
      assert.equal(ready.status, 200, await ready.text());
      const page = await fetch(url, { headers: { accept: "text/html" } });
      assert.match(await page.text(), /main\.js/);
      assert.equal((await got(url + "/explorer")).status, 200);
      const policy = page.headers.get("content-security-policy");
      assert.match(policy, /script-src 'self'/);
      // The platform answers these. The rules of its headers are ours.
      for (const [path, text, cache] of [
        ["/main.js", "start()", "no-cache"],
        ["/robots.txt", "User-agent", "no-cache"],
        ["/admin.css", "{", "no-cache"],
        ["/explorer/assets/v1/react.js", "React", "public,max-age=86400"],
      ]) {
        const { status, headers, ...file } = await got(url + path);
        assert.equal(status, 200, path);
        assert(file.text.includes(text), path);
        assert.equal(headers.get("cache-control"), cache, path);
        assert.equal(headers.get("x-content-type-options"), "nosniff", path);
      }
      assert.equal((await got(url + "/__ph/site.json")).status, 404);
      // A change in this folder needs no new start.
      writeFileSync(join(notes, "public/news.txt"), "news");
      const late = Date.now() + 120_000;
      while ((await got(url + "/news.txt")).text !== "news") {
        assert(Date.now() < late, "the new file is not served");
        await delay(200);
      }
      assert.equal((await got(url + "/graphql/main.js")).status, 404);
      const { data, errors } = await (
        await fetch(url + "/graphql", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            query: `mutation { createEmptyDocument(documentType: "powerhouse/document-drive") { id } }`,
          }),
        })
      ).json();
      assert(!data?.createEmptyDocument && errors, "a stranger can write");
    });
    assert.equal(code, 0, "Ctrl-C is a good end");
    assert(existsSync(join(notes, ".wrangler/state")), "no local data");
  });

  await step("deploy --dry-run", async () => {
    // This environment would be another Worker, and wrangler does not know it.
    writeFileSync(join(notes, ".env"), "CLOUDFLARE_ENV=other\n");
    const plan = JSON.parse(await run(work, command, ...dryRun));
    assert.equal(plan.domain, "notes.example.org");
    assert.equal(plan.connect.files, 2);
    // wrangler without `ph-rs` must not upload the files of an older ZIP.
    const zip = join(notes, "site.zip");
    const before = readFileSync(zip);
    writeFileSync(zip, Buffer.concat([before, Buffer.from([0])]));
    const wrangler = ["--no-install", "wrangler", "deploy", "--dry-run"];
    await assert.rejects(run(notes, "npx", ...wrangler), /site\.zip changed/);
    writeFileSync(zip, before);
    assert(!existsSync(join(notes, ".prod.vars")));
  });

  // The dry run builds the image, so wrangler accepts all lines for it. An
  // image that this computer lacks comes from the internet.
  if (process.platform === "linux")
    await step("A container for Node, and deploy --dry-run", async () => {
      const node = join(work, "node");
      await run(
        work,
        command,
        ...["cloud", "init", node, "--server", file],
        ...["--url", "https://node.example.org"],
        ...["--admin", `0x${"1".repeat(40)}`],
        ...["--companion", "node:24-trixie-slim"],
      );
      const plan = JSON.parse(
        await run(work, command, "cloud", "deploy", node, "--dry-run"),
      );
      assert.equal(plan.container, true);
    });

  await step("The template, and its page without a key", async () => {
    // Nobody published the package yet. `init` adds the two files that name
    // it again, with the packed one, and a test of ph-cli compares the others.
    mkdirSync(template);
    cpSync(join(root, "examples/cloud"), template, {
      recursive: true,
      filter: (path) =>
        !/node_modules|\.wrangler|package(-lock)?\.json$/.test(path),
    });
    await run(work, command, "cloud", "init", template, "--server", file);
    rmSync(join(template, ".dev.vars"));
    await run(template, "npm", "ci", "--no-audit", "--no-fund");
    await run(
      template,
      "npx",
      "--no-install",
      "wrangler",
      "deploy",
      "--dry-run",
    );
    const port = await freePort();
    const args = ["--no-install", "wrangler", "dev", "--ip", "127.0.0.1"];
    args.push("--port", port);
    await serve(template, port, "npx", args, async (url) => {
      const page = await fetch(url, { headers: { accept: "text/html" } });
      const text = await page.text();
      assert.equal(page.status, 503, text);
      for (const name of [
        "PH_RENOWN_PRIVATE_KEY",
        "PH_SWITCHBOARD_PUBLIC_URL",
        "ADMINS",
      ])
        assert(text.includes(`<code>${name}</code>`), `the page lacks ${name}`);
      for (const path of ["/ready", "/graphql", "/explorer"])
        assert.equal((await fetch(url + path)).status, 503, path);
    });
  });
} finally {
  rmSync(work, { recursive: true, force: true, maxRetries: 5 });
}
