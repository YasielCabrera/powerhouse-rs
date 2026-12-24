import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { requestStop } from "@powerhousedao/host-core";
import { createClient } from "graphql-sse";
import factory, { foundation } from "./plugin.ts";
import { until } from "./mesh-peer.mjs";

const core = await import(
  pathToFileURL(
    join(process.env.PH_TS_SOURCE, "packages/host-core/dist/index.mjs"),
  )
);
const run = promisify(execFile);
const server = resolve("target/debug/ph-switchboard");
const base = resolve("target/verification");
await mkdir(base, { recursive: true });
const root = await mkdtemp(join(base, "plugins-"));
const name = "@example/mailbox";
const settings = { journal: join(root, "events"), title: "Incoming items" };
const control = [factory(settings), foundation];
const expected = core.resolveOrder(control).map((p) => p.name);
const merged = core.mergeContributions(
  control.map((plugin) => ({ plugin, provenance: "dependency" })),
);
const command = (manifest) => [
  "--memory",
  "--port",
  "0",
  "--package",
  manifest,
];

async function build(id, overrides = {}) {
  const path = join(root, id);
  const recipe = path + ".json";
  await writeFile(
    recipe,
    JSON.stringify({
      name,
      models: [],
      extensions: [
        {
          kind: "plugin",
          export: "default",
          options: { config: { ...settings, ...overrides } },
        },
        { kind: "plugin", export: "foundation" },
      ],
    }),
  );
  await run(
    "target/debug/ph-rs",
    ["package", "import", "interop/plugin.ts", path, "--recipe", recipe],
    { timeout: 30000 },
  );
  return join(path, "powerhouse.json");
}

function listen(url, id) {
  const messages = [];
  const client = createClient({
    url: url + "/graphql/mailbox/stream",
    retryAttempts: 0,
  });
  let failure;
  const cancel = client.subscribe(
    {
      query: `subscription {inboxChanges(id:"${id}")}`,
    },
    {
      next(value) {
        if (value.errors) failure = Error(JSON.stringify(value.errors));
        else messages.push(value.data.inboxChanges);
      },
      complete() {},
      error(e) {
        failure = e;
      },
    },
  );
  return {
    async expect(...values) {
      await until(() => {
        if (failure) throw failure;
        assert.deepEqual(messages, values);
      }, "subscription " + id);
    },
    close() {
      cancel();
      client.dispose();
    },
  };
}

async function exercise(manifest) {
  // The documents of this test have the type of an example model.
  const proc = spawn(server, [...command(manifest), "--examples"], {
    stdio: ["ignore", "pipe", "inherit"],
  });
  const closed = once(proc, "exit");
  const lines = createInterface({ input: proc.stdout });
  const watchers = [];
  try {
    const first = await lines[Symbol.asyncIterator]().next();
    assert(!first.done, "Switchboard did not start");
    const { url, status } = JSON.parse(first.value);
    assert.deepEqual(
      status.plugins.filter((p) => expected.includes(p)),
      expected,
    );
    assert(status.subgraphs.includes("mailbox"));
    const query = async (text) => {
      const result = await (
        await fetch(url + "/graphql", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ query: text }),
          signal: AbortSignal.timeout(8000),
        })
      ).json();
      assert.equal(result.errors, undefined, JSON.stringify(result.errors));
      return result.data;
    };
    const inbox = await query("{inboxName slots}");
    assert.equal(inbox.inboxName, settings.title);
    assert.deepEqual(JSON.parse(inbox.slots), merged.slots);
    const response = await fetch(url + "/api/" + name + "/status");
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), [
      "transform",
      "models",
      "http",
      "reactor",
      "graphs",
      "drives",
    ]);
    const ids = [];
    for (const title of ["Left", "Right"]) {
      const result = await query(
        `mutation { Sprint{createDocument(name:"${title}"){id}} }`,
      );
      const id = result.Sprint.createDocument.id;
      ids.push(id);
      watchers.push(listen(url, id));
    }
    await Promise.all(watchers.map((w) => w.expect("ready")));
    const rename = async (i, title) =>
      query(
        `mutation{renameDocument(documentIdOrSlug:"${ids[i]}",name:"${title}"){id}}`,
      );
    await Promise.all([rename(0, "A"), rename(1, "B")]);
    await watchers[0].expect("ready", "A");
    await watchers[1].expect("ready", "B");
    watchers.shift().close();
    await rename(1, "C");
    await watchers[0].expect("ready", "B", "C");
    console.log(
      "PASS  TypeScript plugin order, contributions, drive, HTTP, subgraph and independent live subscriptions",
    );
  } finally {
    for (const w of watchers) w.close();
    lines.close();
    if (proc.exitCode === null && !(await requestStop(proc.pid))) proc.kill();
    const [code] = await closed;
    assert.equal(code, 0, "shutdown failed");
  }
}
async function journal() {
  return (await readFile(settings.journal, "utf8")).trim().split("\n");
}
async function deployment(manifest) {
  // Select plugins from the original host export shape. The module names
  // identify approved entries. They are never passed to import() by Rust.
  const file = join(root, "host.json"),
    output = join(root, "deployment");
  const entries = [
    {
      module: name,
      verbs: ["run"],
      config: {
        ...settings,
        title: "From host",
        journal: join(root, "deployed-journal"),
      },
    },
    name + "/foundation",
    { module: "unknown-disabled", enabled: false },
    { module: "unknown-dev-only", verbs: ["dev"] },
    { module: "@powerhousedao/switchboard/plugins/mcp", enabled: false },
  ];
  const source = {
    format: "ph-host-export",
    version: 1,
    name: "server",
    project: { name: "test", root },
    host: {
      name: "server",
      runner: {
        module: "@powerhousedao/ph-cli/runners/switchboard",
        plugins: entries,
      },
    },
    members: {},
  };
  const imported = async () => {
    await writeFile(file, JSON.stringify(source));
    return run("target/debug/ph-rs", [
      "--package",
      manifest,
      "host",
      "import",
      file,
      "-o",
      output,
    ]);
  };
  entries.push({ module: name, enabled: false });
  await assert.rejects(imported(), /duplicate plugin module/);
  entries.pop();
  await imported();
  const config = join(output, "switchboard.json");
  const options = JSON.parse(await readFile(config, "utf8"));
  const active = core
    .normalizePluginEntries(entries, "server")
    .filter((e) => core.entryActiveForVerb(e, "run"));
  assert.deepEqual(
    options.hostPlugins,
    active.map(({ module, config }) => ({ module, config })),
  );
  const args = ["--config", config, "--check"];
  const { stdout } = await run(server, args, { timeout: 30000 });
  const status = JSON.parse(stdout);
  assert(!status.plugins.includes("switchboard-mcp"));
  assert(status.drives.ids.incoming);
  assert.equal(
    (await readFile(entries[0].config.journal, "utf8"))
      .trim()
      .split("\n")
      .at(-1),
    "stop",
  );
  options.hostPlugins.push({ module: "unapproved" });
  await writeFile(config, JSON.stringify(options));
  await assert.rejects(
    run(server, args, { timeout: 20000 }),
    /missing approved plugin module/,
  );
  console.log(
    "PASS  Host declaration, explicit settings, verb filtering, disabled entries and missing approvals",
  );
}
try {
  const bad = await build("invalid", { title: "" });
  await assert.rejects(
    run(server, [...command(bad), "--check"], { timeout: 25000 }),
    /Invalid configuration for plugin inbox/,
  );
  const failing = await build("failing", { fail: true });
  await assert.rejects(
    run(server, [...command(failing), "--check"], { timeout: 25000 }),
    /Deliberate lifecycle failure/,
  );
  assert.deepEqual(await journal(), [
    "transform",
    "models",
    "http",
    "reactor",
    "graphs",
    "stop",
  ]);
  console.log(
    "PASS  Invalid plugin config rejected and failed startup cleaned up",
  );
  await rm(settings.journal);
  const working = await build("working");
  await exercise(working);
  await deployment(working);
  assert.deepEqual(await journal(), [
    "transform",
    "models",
    "http",
    "reactor",
    "graphs",
    "drives",
    "stop",
  ]);
  console.log("PASS  Each lifecycle hook ran once");
} finally {
  await rm(root, { recursive: true, force: true });
}
