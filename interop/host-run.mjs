// Only launch child processes in throw-away projects. Read and stop them
// with the actual host-core tooling used by the TypeScript CLI.
import assert from "node:assert/strict";
import { spawn, spawnSync, execFileSync } from "node:child_process";
import { once } from "node:events";
import {
  mkdtempSync,
  writeFileSync,
  readFileSync,
  rmSync,
  mkdirSync,
  existsSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
const repository = process.env.PH_TS_SOURCE;
assert(repository);
const load = (path) => import(pathToFileURL(join(repository, path)));
const core = await load("packages/host-core/dist/index.mjs");
const sb = await load("clis/ph-run/dist/runners/switchboard.mjs");
const web = await load("clis/ph-run/dist/runners/connect.mjs");
const root = mkdtempSync(join(tmpdir(), "ph-record-"));
const data = join(root, "profile");
const bin = resolve("target/debug/ph-rs");
const env = { ...process.env, PH_USER_DATA_DIR: data };
delete env.PH_DATA_DIR;
const args = { cwd: root, env, encoding: "utf8", timeout: 30000 };
const ph = (...params) => JSON.parse(execFileSync(bin, params, args));
const refuse = (...params) => {
  const x = spawnSync(bin, params, args);
  assert(x.status > 0, x.error?.message ?? x.stdout);
  return x.stderr;
};
const read = (file) => JSON.parse(readFileSync(file, "utf8"));
const fixture = (name) =>
  join(
    repository,
    "apps/reactor-monitor/src/lib/__fixtures__/host-export",
    name + ".json",
  );
const recordPath = (name) => join(data, ".ph", "run", name + ".json");
const project = "my-project";
const alive = new Set();
async function launch(host, ...extra) {
  const child = spawn(bin, ["run", host, "--port", "0", ...extra], {
    env,
    cwd: root,
    stdio: ["ignore", "pipe", "pipe"],
  });
  alive.add(child);
  let errors = "";
  child.stderr.on("data", (s) => (errors += s));
  const exited = once(child, "exit").then(([code, signal]) => {
    alive.delete(child);
    return { code, signal };
  });
  const lines = createInterface({ input: child.stdout });
  const timer = AbortSignal.timeout(120000);
  const output = await Promise.race([
    once(lines, "line", { signal: timer }).then(([s]) => JSON.parse(s)),
    exited.then((exit) => {
      throw Error("ph-rs run exited " + JSON.stringify(exit) + " " + errors);
    }),
  ]);
  const { record, url } = output;
  assert.equal(child.pid, record.pid);
  assert.equal(record.host, read(recordPath(record.host)).host);
  assert.deepEqual(core.runRecordSchema.parse(record), record);
  assert.deepEqual(core.readRunRecord(root, record.host, env), record);
  assert.equal(core.probeRun(root, record.host, project, env).status, "live");
  assert.equal(
    core.probeRun(root, record.host, "another", env).status,
    "foreign",
  );
  assert.equal(ph("ps")[record.host].status, "live");
  assert.equal(
    ph("ps", "--project-name", "another")[record.host].status,
    "foreign",
  );
  assert.match(
    refuse("stop", record.host, "--project-name", "another"),
    /foreign/,
  );
  assert(!existsSync(join(root, ".ph", "run")));
  async function stop(mode = "rust") {
    if (mode === "ts") {
      // Assert the PID locally before asking the upstream stop API to act.
      assert.equal(core.readRunRecord(root, record.host, env).pid, child.pid);
      const result = await core.stopRun(root, record.host, {
        timeoutMs: 30000,
        env,
      });
      assert.deepEqual(result, { status: "stopped", pid: child.pid });
    } else {
      assert.deepEqual(ph("stop", record.host), {
        host: record.host,
        status: "stopped",
        pid: child.pid,
      });
    }
    const exit = await exited;
    assert.equal(exit.code, 0, JSON.stringify(exit) + errors);
    assert(!existsSync(recordPath(record.host)));
  }
  return { record, url, output, stop, child, exited };
}
async function checkServer(url, data) {
  const outputs = sb.outputsSchema.parse(data);
  assert.equal(outputs.origin, url);
  assert.equal(outputs.endpoints.graphql, url + "/graphql");
  assert.equal(outputs.endpoints.mcp, url + "/mcp");
  assert((await fetch(url + "/health")).ok);
  assert.deepEqual(Object.keys(outputs.drives).sort(), [
    "powerhouse",
    "workflows",
  ]);
  for (const [slug, drive] of Object.entries(outputs.drives)) {
    assert.equal(drive.url, url + "/d/" + slug);
    assert(drive.id.length > 20);
    const response = await fetch(drive.url, {
      headers: { accept: "application/json" },
    });
    assert(response.ok, drive.url);
    const body = await response.json();
    assert(
      JSON.stringify(body).includes(drive.id),
      JSON.stringify(body).slice(0, 400),
    );
  }
}
async function checkBrowser(url, data, mode) {
  const outputs = web.outputsSchema.parse(data);
  assert.equal(outputs.origin, url);
  const home = await fetch(outputs.endpoints.connect, {
    headers: { accept: "text/html" },
  });
  assert(home.ok);
  assert.match(await home.text(), /<html\b/);
  const settings = await (await fetch(url + "/powerhouse.config.json")).json();
  assert.equal(settings.connect.instance.reactorClient, mode);
  const { launch } =
    await import("../crates/ph-connect-worker/tests/launch.mjs");
  for (const engine of (process.env.PH_BROWSER ?? "chromium").split(",")) {
    const context = await launch(engine, join(root, engine + "-" + mode), {
      loopbackOnly: true,
    });
    try {
      await context.route("https://**", (r) => r.abort());
      const page = await context.newPage();
      page.setDefaultTimeout(25000);
      const reject = page.getByRole("button", {
        name: "Reject all cookies",
        exact: true,
      });
      await page.addLocatorHandler(reject, async () => reject.click());
      page.on("pageerror", (e) =>
        console.error("exception", e.message.slice(0, 320)),
      );
      if (process.env.PH_DEBUG_BROWSER)
        page.on("console", (m) =>
          console.warn(m.type(), m.text().slice(0, 230)),
        );
      await page.goto(url);
      await page
        .getByRole("link", { name: "my-project Drive Explorer App" })
        .click()
        .catch(async (e) => {
          console.warn((await page.locator("body").innerText()).slice(0, 850));
          throw e;
        });
      await page
        .getByRole("button", { name: "Add new", exact: true })
        .waitFor();
      const header = await page.evaluate(
        async () =>
          (await window.ph.reactorClient.read.get("powerhouse")).header,
      );
      assert.equal(header.slug, "powerhouse");
      assert.equal(header.protocolVersions.signature, 2);
      if (mode === "remote")
        assert.equal(
          header.id,
          (await (await fetch(url + "/d/powerhouse")).json()).id,
        );
      console.log(
        "PASS",
        engine,
        mode,
        "launch and signed drive in the generic explorer",
      );
    } finally {
      await context.close();
    }
  }
}
try {
  writeFileSync(
    join(root, "package.json"),
    JSON.stringify({ name: project, type: "module" }),
  );
  if (!process.argv.includes("--web")) {
    mkdirSync(join(root, "hosts", "test"), { recursive: true });
    writeFileSync(
      join(root, "hosts", "test", "host.js"),
      "export default " +
        JSON.stringify(read(fixture("switchboard")).host) +
        ";\n",
    );
    const first = await launch("test");
    const name = first.record.host;
    await checkServer(first.url, first.record.outputs);
    assert.match(
      refuse("run", fixture("switchboard"), "--port", "0"),
      /already starting or running/,
    );
    assert.equal(read(recordPath(name)).pid, first.child.pid);
    await first.stop("ts");
    console.log(
      "PASS project host.js, TypeScript live probe, strict service outputs and host-core graceful stop",
    );
    const second = await launch(fixture("switchboard"));
    assert.deepEqual(
      second.output.status.drives.ids,
      first.output.status.drives.ids,
    );
    assert.equal(second.output.status.appKey, first.output.status.appKey);
    await second.stop();
    assert.equal(
      second.output.status.workflowRuntime,
      "requires-administrator",
    );
    const protectedHost = read(fixture("switchboard"));
    protectedHost.host.runner.plugins.push(
      "@powerhousedao/switchboard/plugins/privacy",
      {
        module: "@powerhousedao/switchboard/plugins/ai",
        config: { defaultModel: "example/chat", maxOutputTokens: 32 },
      },
    );
    const file = join(root, "protected.json");
    writeFileSync(file, JSON.stringify(protectedHost));
    const authorization = {
      AUTH_ENABLED: "true",
      ADMINS: "0x000000000000000000000000000000000000fFeE",
      PH_PRIVACY_ENABLED: "true",
      PH_PRIVACY_DEPLOYMENT_SECRET: "deployment-test".repeat(4),
    };
    const check = (overrides = {}) =>
      spawnSync(bin, ["run", file, "--check", "--memory"], {
        ...args,
        env: { ...env, ...authorization, ...overrides },
      });
    const secure = check();
    assert.equal(secure.status, 0, secure.stderr);
    assert.ok(
      !secure.stdout.includes(authorization.PH_PRIVACY_DEPLOYMENT_SECRET),
    );
    const verified = JSON.parse(secure.stdout).switchboard;
    assert.equal(verified.workflowRuntime, "active");
    assert.ok(verified.subgraphs.includes("privacy"));
    assert.ok(verified.subgraphs.includes("workflow-runtime"));
    assert.notEqual(check({ PH_SWITCHBOARD_AUTH_POLICY: "OPEN" }).status, 0);
    assert.notEqual(check({ PH_PRIVACY_DEPLOYMENT_SECRET: "" }).status, 0);
    protectedHost.host.runner.plugins.at(-1).config.demoKeyFile =
      "/tmp/untrusted";
    writeFileSync(file, JSON.stringify(protectedHost));
    assert.match(check().stderr, /unknown option demoKeyFile/);
    console.log(
      "PASS authenticated workflow and privacy plugins, AI configuration, conflicting policies and secret isolation",
    );
    const tmp = await launch(fixture("switchboard"), "--memory");
    tmp.child.kill("SIGKILL");
    await tmp.exited;
    assert.equal(ph("ps")[name].status, "stale");
    const next = await launch(fixture("switchboard"), "--memory");
    assert.notEqual(
      next.record.extra.rustSession,
      tmp.record.extra.rustSession,
    );
    await next.stop();
    assert.deepEqual(ph("ps"), {});
    console.log(
      "PASS duplicate and foreign owner refusal, persisted drive IDs, Rust stop and crash recovery",
    );
  } else {
    const combined = await launch(fixture("cli"), "--no-build");
    await checkServer(
      combined.url,
      combined.record.members["cli-switchboard"].outputs,
    );
    await checkBrowser(
      combined.url,
      combined.record.members["cli-connect"].outputs,
      "remote",
    );
    await combined.stop("ts");
    const site = await launch(fixture("connect"), "--no-build");
    await checkBrowser(site.url, site.record.outputs, "worker");
    assert.equal(
      (await fetch(site.url + "/graphql/r", { method: "POST" })).status,
      404,
    );
    await site.stop();
    console.log(
      "PASS compound and standalone browser records, original runner schemas and TypeScript stop",
    );
  }
} finally {
  for (const child of alive) child.kill("SIGKILL");
  for (let i = 0; i < 100 && alive.size; i++) await delay(30);
  rmSync(root, { recursive: true, force: true });
}
