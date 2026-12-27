// Code of packages that needs Node, in the companion of a Worker. The program
// runs beside the Worker on this computer, as it does in a container.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/companion.mjs [--no-build]
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { once } from "node:events";
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  statSync,
} from "node:fs";
import { createServer as createHttp } from "node:http";
import { connect, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { text as body } from "node:stream/consumers";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import WebSocket from "ws";
import { startCompanion } from "../../../interop/companion.mjs";
import { dialer } from "../../ph-extensions/companion-host.mjs";
import {
  check,
  CREATE,
  finish,
  flow,
  OPEN,
  pack,
  renown,
  step,
  until,
} from "./harness.mjs";

const root = fileURLToPath(new URL("../../../", import.meta.url));
if (!process.argv.includes("--no-build"))
  execFileSync(
    "cargo",
    ["build", "-q", "--locked", "-p", "ph-extensions", "--bins"],
    { cwd: root, stdio: "inherit" },
  );
const exe = process.platform === "win32" ? ".exe" : "";
const PROGRAM = join(root, "target/debug/ph-extension-host" + exe);
const COMPANION = { ...OPEN, extensions: { companion: true } };
const folder = mkdtempSync(join(tmpdir(), "ph-companion-"));

/** The program, behind an address that counts the connections. */
async function companion(run) {
  let program = await startCompanion(PROGRAM);
  const { address, token } = program;
  const [host, port] = address.split(":");
  const open = new Set();
  const own = { token, connections: 0, open };
  const server = createServer((client) => {
    own.connections++;
    open.add(client);
    const inner = connect(Number(port), host);
    client.on("close", () => {
      open.delete(client);
      inner.destroy();
    });
    inner.on("close", () => client.destroy());
    for (const socket of [client, inner]) socket.on("error", () => {});
    client.pipe(inner).pipe(client);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  own.address = `127.0.0.1:${server.address().port}`;
  own.direct = address;
  /** Ends it without a word, and starts it again for the next connection. */
  own.kill = async () => {
    await program.kill();
    program = await startCompanion(PROGRAM, { listen: address, token });
  };
  /** The same, as the platform ends a container. */
  own.stop = async () => {
    await program.stop();
    program = await startCompanion(PROGRAM, { listen: address, token });
  };
  try {
    await run(own);
    assert(!program.log().includes(token), "the log has the token");
  } finally {
    server.close();
    for (const socket of open) socket.destroy();
    await program.kill();
  }
}

const TOOLS = `
import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync } from "node:fs";
let calls = 0;
export const Tools = {
  name: "tools",
  sdl: "type Query { shell: String! calls: Int! wait(file: String!): Int token: String! }",
  resolvers: { Query: {
    shell: () => execFileSync(process.execPath, ["-p", "6 * 7"]).toString().trim(),
    calls: () => ++calls,
    wait: (_, { file }) => new Promise(() => appendFileSync(file, "x")),
    token: () => {
      if (process.env.PH_EXTENSION_HOST_TOKEN) return "in the environment";
      try {
        return readFileSync("/proc/" + process.ppid + "/environ", "utf8");
      } catch (error) {
        return error.code;
      }
    },
  } },
};
export const processorFactory = async () => async () => [{
  id: "record",
  filter: { documentId: ["*"], branch: ["main"], scope: ["global"], documentType: ["lab/sprint"] },
  processor: {
    async onOperations(operations) {
      appendFileSync(process.env.RECORDED, operations.length + " ");
    },
    async onDisconnect() {},
  },
}];`;
const recorded = join(folder, "recorded");
const tools = pack(
  "@team/tools",
  TOOLS,
  ["subgraph", "Tools"],
  ["processor", "processorFactory", { name: "record" }],
);
const started = (host) =>
  until("the start of the packages", async () => {
    const text = await host.text("/ready");
    return !text.includes("not started yet");
  });
const size = (file) => (existsSync(file) ? statSync(file).size : 0);

const settings = {
  ...COMPANION,
  extensionEnvironment: { "@team/tools": ["RECORDED"] },
};
const queries = companion((own) =>
  check(
    "Code that needs Node, over kills and pauses",
    settings,
    async (host) => {
      host.companion = own;
      await host.supply([tools]);
      await started(host);
      assert.equal(await host.text("/ready"), "OK");
      assert.deepEqual(await host.query("{ shell calls }"), {
        shell: "42",
        calls: 1,
      });
      assert.deepEqual(await host.query("{ calls }"), { calls: 2 });
      if (process.platform === "linux")
        assert.deepEqual(await host.query("{ token }"), { token: "EACCES" });

      // A container that ends takes the open calls with it, and the next one
      // finds another container.
      const file = join(folder, "waits");
      const waits = host.ask("query ($file: String!) { wait(file: $file) }", {
        file,
      });
      await until("the call", () => size(file) > 0);
      await own.kill();
      const { errors } = await waits;
      assert.match(errors[0].message, /the connection to the companion/);
      assert.deepEqual(await host.query("{ calls }"), { calls: 1 });

      // The connection ends by itself. A start, a look and a sleep of the server
      // need no process.
      const parent = await host.drive();
      const id = await host.create({ parent });
      await host.edit(id, "First");
      await until("the delivery", () => size(recorded) > 0);
      await until("the end of the connection", () => own.open.size === 0);
      const { connections } = own;
      await host.restart();
      await started(host);
      await host.fetch("/explorer");
      await delay(1500);
      assert.equal(
        own.connections,
        connections,
        "something woke the companion",
      );

      // Work wakes it.
      const before = size(recorded);
      await host.edit(id, "Next");
      await until("the next delivery", () => size(recorded) > before);
      assert.equal(own.connections, connections + 1);
      return `${own.connections} connections`;
    },
    { RECORDED: recorded },
  ),
);

const refused = companion((own) =>
  check("Without the setting nothing starts", OPEN, async (host) => {
    host.companion = own;
    await host.supply([tools]);
    await started(host);
    assert.match(await host.text("/ready"), /@team\/tools.*see the log/);
    assert(host.count(/needs node:child_process.*extensions\.companion/) > 0);
    assert.equal(own.connections, 0);
    // The setting alone is not enough either.
    host.settings.extensions = { companion: true };
    host.companion = undefined;
    await host.restart();
    await started(host);
    assert.match(await host.text("/ready"), /no binding COMPANION/);
  }),
);

// workerd needs an image from the internet for a real container, and
// container.mjs has that test. Here the program plays the container, and only
// the class Companion knows its token.
const containers = (async () => {
  const starts = [];
  let program;
  /** A container ends at its start as long as this is set. */
  let broken = false;
  const control = createHttp(async (request, response) => {
    const name = request.url.slice(1);
    let text = "";
    if (name === "start") {
      const { env, enableInternet } = JSON.parse(await body(request));
      assert(enableInternet);
      starts.push(env);
      await program?.kill();
      program = undefined;
      if (!broken)
        program = await startCompanion(PROGRAM, {
          token: env.PH_EXTENSION_HOST_TOKEN,
        });
    } else if (name === "destroy") {
      await program?.kill();
      program = undefined;
    } else if (name === "running") {
      text = String(!!program);
    } else {
      assert.equal(name, "port/8788");
      text = `http://${program?.address ?? "127.0.0.1:1"}/`;
    }
    response.end(text);
  });
  control.listen(0, "127.0.0.1");
  await once(control, "listening");
  const kill = async () => {
    await program.kill();
    program = undefined;
  };
  try {
    await check(
      "The class of the container",
      COMPANION,
      async (host) => {
        host.companion = {};
        await host.supply([tools]);
        await started(host);
        assert.equal(await host.text("/ready"), "OK");
        assert.deepEqual(await host.query("{ calls }"), { calls: 1 });
        assert.equal(starts.length, 1);
        assert.deepEqual(Object.keys(starts[0]).sort(), [
          "PH_EXTENSION_HOST_LISTEN",
          "PH_EXTENSION_HOST_TOKEN",
        ]);
        await kill();
        assert.deepEqual(await host.query("{ calls }"), { calls: 1 });
        // The object of the container starts again too.
        await host.restart();
        await started(host);
        assert.deepEqual(await host.query("{ calls }"), { calls: 1 });
        const tokens = starts.map((env) => env.PH_EXTENSION_HOST_TOKEN);
        assert.equal(new Set(tokens).size, tokens.length, "a token came again");

        // One that cannot start gives an error, and the server goes on.
        broken = true;
        await kill();
        const before = starts.length;
        const { errors } = await host.ask("{ calls }");
        assert.match(errors[0].message, /the container .* does not answer/);
        assert(starts.length - before <= 4, `${starts.length - before} starts`);
        broken = false;
        assert.deepEqual(await host.query("{ calls }"), { calls: 1 });
        const log = host.server.log();
        for (const { PH_EXTENSION_HOST_TOKEN: token } of starts)
          assert(!log.includes(token), "the log has a token");
        return `${starts.length} starts`;
      },
      {
        RECORDED: recorded,
        TEST_CONTAINER: `http://127.0.0.1:${control.address().port}`,
      },
    );
    await check("A class without a container", COMPANION, async (host) => {
      host.companion = {};
      await host.supply([tools]);
      await started(host);
      assert(host.count(/Add it to "containers" in wrangler\.jsonc/) > 0);
    });
  } finally {
    control.close();
    await program?.kill();
  }
})();

const PLUGIN = `
import { appendFileSync } from "node:fs";
const tell = (event) => appendFileSync(process.env.EVENTS, event + "\\n");
const graph = {
  name: "audit",
  typeDefs: "type Query { audit: String! }",
  resolvers: { Query: { audit: () => "process " + process.pid } },
};
export const audit = {
  name: "audit",
  appliesTo: "switchboard",
  hooks: {
    transformServerOptions(options) {
      tell("transform");
      return { ...options, mcp: true };
    },
    onReadModelsRegistering: () => tell("models"),
    onHttpMounting(ctx) {
      tell("http");
      ctx.api.app.get("/hello", (_, response) => response.end("hello"));
    },
    onReactorReady: () => tell("reactor"),
    onSubgraphsRegistering(ctx) {
      tell("graphs");
      ctx.graphqlManager.registerSubgraphInstance(graph, "graphql", false);
    },
    onDrivesReady: () => tell("ready"),
    onShutdown: () => tell("shutdown"),
  },
};`;
const START = ["transform", "models", "http", "reactor", "graphs", "ready"];
const plugins = (name, setting, run) => {
  const file = join(folder, name);
  const events = () =>
    existsSync(file) ? readFileSync(file, "utf8").trim().split("\n") : [];
  return companion((own) =>
    check(
      name,
      {
        ...OPEN,
        extensions: { companion: setting },
        extensionEnvironment: { "@team/audit": ["EVENTS"] },
      },
      async (host) => {
        host.companion = own;
        await host.supply([pack("@team/audit", PLUGIN, ["plugin", "audit"])]);
        // The object asks the plugin once, and starts again with its answers.
        await until("the answers of the plugin", async () => {
          const ready = await host.text("/ready").catch(() => "");
          return ready === "OK";
        });
        assert.deepEqual(events().slice(0, 7), [...START, "shutdown"]);
        return run(host, own, events);
      },
      { EVENTS: file },
    ),
  );
};
const plugin = plugins("A host plugin", true, async (host, own, events) => {
  // A start with the answers needs no process.
  const { connections } = own;
  await host.restart();
  assert.equal(await host.text("/ready"), "OK");
  const mcp = await host.fetch("/mcp", { method: "POST", body: "{}" });
  assert.notEqual(mcp.status, 404, "the plugin turned MCP on");
  assert.equal(own.connections, connections);
  assert.equal(events().length, 7);

  // The first call starts one, which runs the hooks first. On a slow computer
  // it can rest between two calls.
  const route = await host.fetch("/api/@team/audit/hello");
  assert.equal(await route.text(), "hello");
  const first = await host.query("{ audit }");
  const second = await host.query("{ audit }");
  if (events().length === 7 + START.length) assert.deepEqual(second, first);
  // It can clean up before the container stops, and before it rests.
  await own.stop();
  assert.notDeepEqual(await host.query("{ audit }"), second);
  await until("the end of the connection", () => own.open.size === 0);
  const starts = events().length / (START.length + 1);
  assert(starts >= 3, `${starts}`);
  assert.deepEqual(
    events(),
    Array.from({ length: starts }, () => [...START, "shutdown"]).flat(),
  );
});
const stays = plugins(
  "A plugin that always runs",
  "always",
  async (host, own, events) => {
    await until("the start of the plugin", () => events().length === 13);
    const first = await host.query("{ audit }");
    await delay(12_000);
    assert.deepEqual(await host.query("{ audit }"), first);
    assert.equal(own.open.size, 1);
  },
);

const clash = renown((url, address, token) =>
  companion((own) => {
    const names = ["@team/audit", "@team/clash"];
    const file = join(folder, "clash");
    return check(
      "Two plugins with the same graph",
      {
        ...COMPANION,
        node: { ...OPEN.node, renown: { source: "rest", url } },
        authorization: { policy: "ADMIN_ONLY", admins: [address] },
        hostPlugins: names.map((name) => ({ module: `${name}/audit` })),
        extensionEnvironment: Object.fromEntries(
          names.map((name) => [name, ["EVENTS"]]),
        ),
      },
      async (host) => {
        host.headers = { authorization: token };
        host.companion = own;
        await host.supply(
          names.map((name) => {
            const own = PLUGIN.replace(
              /name: "audit",(?=\s+appliesTo)/,
              `name: "${name}",`,
            );
            return pack(name, own, ["plugin", "audit"]);
          }),
        );
        // The second one does not stop the server.
        const out = "subgraph audit of @team/clash is left out";
        await until("the plugin that is left out", async () =>
          (await host.text("/ready").catch(() => "")).includes(out),
        );
        assert.match((await host.query("{ audit }")).audit, /^process/);

        // The server that waits for an archive runs no plugin.
        const put = async () => {
          const answer = await host.fetch("/operator/archive", {
            method: "PUT",
          });
          return { status: answer.status, ...(await answer.json()) };
        };
        const { errors } = await put();
        assert.equal(errors?.[0].extensions.code, "SERVER_RESTARTED");
        await until("the start for an archive", async () => {
          const { status, position } = await put().catch(() => ({}));
          return status === 200 && position === 0;
        });
      },
      { EVENTS: file },
    );
  }),
);

const broken = companion((own) => {
  const file = join(folder, "broken");
  const tries = () => readFileSync(file, "utf8").split("transform").length - 1;
  return check(
    "A plugin that fails waits for its next try",
    { ...COMPANION, extensionEnvironment: { "@team/audit": ["EVENTS"] } },
    async (host) => {
      host.companion = own;
      const source = PLUGIN.replace('tell("reactor")', "missing()");
      await host.supply([pack("@team/audit", source, ["plugin", "audit"])]);
      const fails = async () =>
        /code of the host plugins is set aside/.test(await host.text("/ready"));
      await until("the failure of the plugin", fails);
      await host.query(CREATE);
      await host.restart();
      await until("the note about the plugin", fails);
      await host.query(CREATE);
      assert.equal(tries(), 1);
    },
    { EVENTS: file },
  );
});

const PIECE = "@team/piece-shell";
const SHELL = `
import { spawn } from "node:child_process";
import { appendFileSync } from "node:fs";
const text = { type: "SHORT_TEXT", displayName: "Text", required: true };
export const shell = {
  displayName: "Shell",
  logoUrl: "",
  triggers: () => ({}),
  actions: () => ({
    work: {
      name: "work", displayName: "Work", description: "Work", requireAuth: false,
      props: { file: text, waits: text },
      run: async ({ propsValue: { file, waits } }) => {
        appendFileSync(file, "x");
        while (waits === "yes") {
          await new Promise((done) => setTimeout(done, 20));
          appendFileSync(file, "x");
        }
        return { shell: typeof spawn };
      },
    },
  }),
};`;
const steps = renown((url, address, token) =>
  companion((own) =>
    check(
      "A step whose container ends has no known end",
      {
        ...COMPANION,
        node: { ...OPEN.node, renown: { source: "rest", url } },
        authorization: { policy: "ADMIN_ONLY", admins: [address] },
        workflows: [
          flow(
            "shell",
            "manual",
            {},
            {
              ...step("work", "work", {
                file: "{{trigger.payload.file}}",
                waits: "{{trigger.payload.waits}}",
              }),
              ...{ pieceName: PIECE, pieceVersion: "1.0.0" },
            },
          ),
        ],
      },
      async (host) => {
        host.headers = { authorization: token };
        host.companion = own;
        await host.supply([
          pack("@team/shell", SHELL, [
            "piece",
            "shell",
            { name: PIECE, version: "1.0.0" },
          ]),
        ]);
        await started(host);
        const fire = async (file, waits) => {
          const answer = await host.query(
            `mutation ($payload: JSONObject) { workflowRuntime {
              fire(workflowId: "shell", payload: $payload) {
                status error steps { status error output } } } }`,
            { payload: { file: join(folder, file), waits } },
          );
          return answer.workflowRuntime.fire;
        };
        const good = await fire("good", "no");
        assert.equal(good.status, "SUCCEEDED", JSON.stringify(good));
        assert.deepEqual(good.steps.at(-1).output, { shell: "function" });
        const lost = fire("lost", "yes");
        await until("the step", () => size(join(folder, "lost")) > 0);
        await own.kill();
        const { status, steps } = await lost;
        assert.equal(status, "FAILED");
        assert.equal(steps.at(-1).status, "INDETERMINATE", steps.at(-1).error);
        assert.equal((await fire("again", "no")).status, "SUCCEEDED");

        // A server that is gone takes its processes with it, so the next one
        // never works beside them.
        const file = join(folder, "server");
        void fire("server", "yes").catch(() => {});
        await until("the step", () => size(file) > 0);
        await host.kill();
        await until("the end of the process", async () => {
          const before = size(file);
          await delay(300);
          return size(file) === before;
        });
      },
      { PH_WORKFLOWS_SECRETS_MASTER_KEY: "7".repeat(64) },
    ),
  ),
);

/** Opens a connection to the program, and tells the status of its answer. */
async function open(address, headers, protocol) {
  const socket = new WebSocket(`ws://${address}`, protocol, { headers });
  const status = await new Promise((done) => {
    socket.once("open", () => done(101));
    socket.once("unexpected-response", (_, { statusCode }) => done(statusCode));
  });
  return { status, socket };
}
const tokens = companion(async ({ direct, token }) => {
  let proof;
  const fetcher = {
    async fetch(_, { headers }) {
      proof = headers;
      return new Response("only the headers matter here", { status: 500 });
    },
  };
  const prove = async (token, version = "ph-extension-host.3") => {
    await assert.rejects(dialer(fetcher, token)(version));
    return [{ authorization: proof.authorization }, version];
  };
  const good = await prove(token);
  assert(!JSON.stringify(good).includes(token), "the token is sent");
  assert.equal((await open(direct, {}, good[1])).status, 401);
  const other = await prove("0".repeat(64));
  assert.equal((await open(direct, ...other)).status, 401);
  const first = await open(direct, ...good);
  assert.equal(first.status, 101);
  assert.equal((await open(direct, ...good)).status, 409);
  assert.equal(first.socket.readyState, WebSocket.OPEN);
  await delay(2);
  const old = await prove(token, "ph-extension-host.0");
  assert.equal((await open(direct, ...old)).status, 426);
  // A server that starts again takes the place of its earlier connection.
  await delay(2);
  const closed = once(first.socket, "close");
  const next = await open(direct, ...(await prove(token)));
  assert.equal(next.status, 101);
  await closed;
  next.socket.terminate();
  console.log("ok   Only the server with the token connects, once each time");
});

try {
  await Promise.all([
    queries,
    refused,
    containers,
    plugin,
    stays,
    clash,
    broken,
    steps,
    tokens,
  ]);
} finally {
  rmSync(folder, { recursive: true, force: true });
}
finish();
