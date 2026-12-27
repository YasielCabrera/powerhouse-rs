// The code of packages in the Worker, in isolates of the platform.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/packages.mjs [part of the name of a check]
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { createClient as eventStreams } from "graphql-sse";
import { createClient as webSockets } from "graphql-ws";
import { check as checked, finish, OPEN, until } from "./harness.mjs";

process.setMaxListeners(30);
const only = process.argv[2];
const checks = [];
const check = (name, ...rest) => {
  if (!only || name.includes(only)) checks.push(() => checked(name, ...rest));
};

/** A package with one file. Each part has its kind, export and options. */
function pack(name, source, ...parts) {
  const encode = (text) => Buffer.from(text).toString("base64");
  const path = "code.mjs";
  const sha256 = createHash("sha256").update(source).digest("hex");
  const manifest = {
    formatVersion: 1,
    hostApi: 1,
    name,
    artifacts: [{ path, sha256 }],
    extensions: parts.map(([kind, name, options = {}]) => ({
      kind,
      export: name,
      path,
      options,
    })),
  };
  return {
    manifest: encode(JSON.stringify(manifest)),
    files: { [path]: encode(source) },
  };
}
/** What `/ready` says, as soon as the code of each package has started. */
async function started(host) {
  let text;
  await until("the start of the packages", async () => {
    const answer = await host.fetch("/ready");
    text = await answer.text();
    assert.equal(answer.status, 200, text);
    return !text.includes("not started yet");
  });
  return text;
}
/** The answer of a route of a package. */
async function route(host, path, init) {
  const answer = await host.fetch("/api/" + path, init);
  const text = await answer.text();
  assert.equal(answer.status, 200, text);
  return JSON.parse(text);
}
/** The lines of the log that contain this. */
const lines = (host, part) =>
  host.server
    .log()
    .split("\n")
    .filter((line) => line.includes(part));

/** A graph and its routes. `calls` shows whether the code started again. */
const graph = (name) => `
let calls = 0;
export const Graph = ({ http }) => {
  http.get("hello/:id", { auth: "public" }, (_, { params }) =>
    Response.json({ id: params.id, calls: ++calls }));
  http.post("echo", { auth: "public", body: "stream" }, (request) =>
    new Response(request.body, { headers: { "x-from": "${name}" } }));
  return {
    name: "${name}",
    sdl: "type Query { ${name}: Int! } type Mutation { ${name}Rename(id: String!, to: String!): String! }",
    resolvers: {
      Query: { ${name}: () => ++calls },
      Mutation: {
        ${name}Rename: async (_, { id, to }, { clients }) => {
          const type = "RENAME_SPRINT";
          await clients.write.execute(id, "main", [{ type, scope: "global", input: { name: to } }]);
          return (await clients.read.get(id)).state.global.name;
        },
      },
    },
  };
};`;

check("Graphs and routes of 12 packages at once", OPEN, async (host) => {
  const names = Array.from({ length: 12 }, (_, n) => `graph${n}`);
  const packages = names.map((name) =>
    pack(`@team/${name}`, graph(name), ["subgraph", "Graph"]),
  );
  await host.supply(packages);
  assert.equal(await started(host), "OK");
  const all = async () => {
    const before = performance.now();
    const answers = await Promise.all(
      names.flatMap((name) => [
        route(host, `@team/${name}/hello/${name}`),
        host.query(`{ ${name} }`),
      ]),
    );
    const time = Math.round(performance.now() - before);
    names.forEach((name, n) => {
      const [{ id, calls }, data] = answers.slice(2 * n);
      assert.deepEqual([id, [calls, data[name]].sort()], [name, [1, 2]]);
    });
    return time;
  };
  const first = await all();
  const id = await host.create();
  const { graph0Rename } = await host.query(
    `mutation ($id: String!) { graph0Rename(id: $id, to: "New") }`,
    { id },
  );
  assert.equal(graph0Rename, "New");
  assert.equal((await host.read(id)).name, "New");
  const body = Buffer.alloc(300_000, "añ€");
  const echo = await host.fetch("/api/@team/graph1/echo", {
    method: "POST",
    body,
  });
  assert.equal(echo.headers.get("x-from"), "graph1");
  assert(body.equals(Buffer.from(await echo.arrayBuffer())));
  // The object now knows what each package offers, so nothing waits.
  await host.restart();
  return `${first} ms, and ${await all()} ms after a restart`;
});

/** Sends requests and tells the status, or why there is none. */
const REACH = `
import { connect } from "cloudflare:sockets";
import { connect as open } from "node:net";
import * as platform from "cloudflare:workers";
export const Reach = ({ http }) => {
  http.post("reach", { auth: "public" }, async (request) =>
    Response.json(await Promise.all((await request.json()).map(async (url) => {
      try {
        const answer = await fetch(url, { cf: { resolveOverride: "a.example.net" } });
        return answer.status + " " + (await answer.text());
      } catch (error) {
        return String(error.message);
      }
    }))));
  http.post("sockets", { auth: "public" }, async (request) => {
    const [hostname, port] = await request.json();
const ask = "GET /raw HTTP/1.1\\r\\nhost: raw\\r\\n\\r\\n";
    const first = connect({ hostname, port });
    const read = async () => {
      await first.writable.getWriter().write(new TextEncoder().encode(ask));
      const { value } = await first.readable.getReader().read();
      return value ? "answered" : "closed";
    };
    const second = open(port, hostname);
    second.write(ask);
    return Response.json(await Promise.all([
      read().catch((error) => String(error.message)),
      new Promise((done) => {
        second.once("data", () => done("answered"));
        second.once("close", () => done("closed"));
        second.once("error", (error) => done(String(error.message)));
      }),
    ]));
  });
  http.post("look", { auth: "public" }, async (request) => {
    const before = globalThis.kept;
    globalThis.kept = await request.json();
    return Response.json({
      before,
      caches: typeof caches,
      env: Object.keys(platform.env),
      process: Object.keys(process.env),
      // The classes of the server would be here.
      classes: ["Switchboard", "Gateway"].filter((name) => platform.exports[name]),
      self: Object.keys(globalThis).filter((name) => /switchboard|storage|loader/i.test(name)),
    });
  });
  return { name: "reach", sdl: "type Query { reach_field: Int }", resolvers: { Query: {} } };
};`;
const post = (host, path, body) =>
  route(host, path, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });

/** All names of the internet lead to this server. It tells what it got. */
async function internet(run) {
  const seen = [];
  const server = createServer((request, answer) => {
    const url = `http://${request.headers.host}${request.url}`;
    seen.push(url);
    const { pathname, searchParams } = new URL(url);
    if (pathname === "/move")
      answer.writeHead(302, { location: searchParams.get("to") });
    answer.end("hello");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  try {
    return await run(server.address().port, seen);
  } finally {
    server.closeAllConnections();
    server.close();
  }
}
const reach = (name) =>
  pack(name, REACH.replace(/reach_field|(?<=name: ")reach/g, name.slice(6)), [
    "subgraph",
    "Reach",
  ]);

check(
  "The network of a package",
  {
    ...OPEN,
    extensionNetwork: {
      "@team/some": ["api.example.com", "*.example.org", "10.1.2.3"],
      "@team/none": [],
    },
  },
  (host) =>
    internet(async (port, seen) => {
      host.internet = `external = (address = "127.0.0.1:${port}", http = ())`;
      const names = ["free", "some", "none"];
      await host.supply(names.map((name) => reach("@team/" + name)));
      await started(host);
      const move = (to) =>
        "http://api.example.com/move?to=" + encodeURIComponent(to);
      const urls = [
        "http://api.example.com/v1?key=secret",
        "http://a.example.org/",
        "http://other.example.net/",
        move("http://a.example.org/moved"),
        move("http://other.example.net/moved"),
      ];
      const closed = [
        // Its own server, which other settings may make reachable.
        host.server.url + "/ready",
        "http://localhost/",
        "http://10.1.2.3/",
        "http://169.254.169.254/latest",
        "http://[::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://2130706433/",
        "http://database.internal/",
        move("http://10.1.2.3/moved"),
      ];
      const [yes, no, private_] = ["200 hello", /extensionNetwork/, /denied/];
      for (const [name, ...wanted] of [
        ["free", yes, yes, yes, yes, yes],
        ["some", yes, yes, no, yes, no],
        ["none", no, no, no, no, no],
      ]) {
        const answers = await post(host, `@team/${name}/reach`, urls);
        answers.forEach((answer, n) => {
          const what = `${name} got ${answer} from ${urls[n]}`;
          if (wanted[n] === yes) assert.equal(answer, yes, what);
          else assert.match(answer, wanted[n], what);
        });
        for (const answer of await post(host, `@team/${name}/reach`, closed))
          assert.match(answer, private_, name);
        const target = ["127.0.0.1", port];
        for (const answer of await post(host, `@team/${name}/sockets`, target))
          assert.notEqual(answer, "answered");
      }
      for (const url of seen) assert.match(url, /example\.(com|org|net)/);
      // The log tells the host, but a query can have a secret.
      const log = host.server.log();
      assert.match(log, /@team\/free sent GET to api\.example\.com: 200/);
      assert.match(log, /@team\/none sent GET to api\.example\.com, refused/);
      assert(!/key=secret|options of the platform/.test(log), log);
    }),
);

check("A package sees nothing of the others", OPEN, async (host) => {
  await host.supply([reach("@team/one"), reach("@team/two")]);
  await started(host);
  const look = (name) => post(host, `@team/${name}/look`, name);
  const first = await look("one");
  assert.deepEqual(first, {
    caches: "undefined",
    env: [],
    process: [],
    classes: [],
    self: [],
  });
  assert.deepEqual(await look("two"), first);
  // The same isolate, so the first package did keep something.
  assert.equal((await look("one")).before, "one");
});

const TIRED = `
export const Tired = () => ({
  name: "tired",
  sdl: "type Query { tired: Int }",
  resolvers: { Query: { tired: () => new Promise(() => {}) } },
});`;
check(
  "A call that never ends",
  { ...OPEN, extensionLimits: { callSeconds: 3 } },
  async (host) => {
    await host.supply([
      pack("@team/tired", TIRED, ["subgraph", "Tired"]),
      pack("@team/other", graph("other"), ["subgraph", "Graph"]),
    ]);
    await started(host);
    const tired = assert.rejects(
      host.query("{ tired }"),
      /did not answer in 3 seconds/,
    );
    let ended = false;
    tired.finally(() => (ended = true)).catch(() => {});
    await delay(500);
    assert.equal((await host.query("{ other }")).other, 1);
    const id = await host.create();
    await host.edit(id, "Meanwhile");
    assert(!ended, "the call ended too early");
    await tired;
  },
);

const WORK = `
export const Slow = { name: "slow", run: () => console.log("the slow job ran") };
export const Fast = { name: "fast", run: () => console.log("the fast job ran") };
export const processorFactory = async (host) => async (drive) => [{
  id: "names",
  filter: { documentId: ["*"], branch: ["main"], scope: ["global"], documentType: ["lab/sprint"] },
  processor: {
    async onOperations(operations) {
      for (const { operation: { action }, context } of operations) {
        const { state } = await host.read.get(context.documentId);
        console.log("processed", action.input.name, state.global.name);
      }
    },
    async onDisconnect() {},
  },
}];`;
check("Jobs and processors after a restart", OPEN, async (host) => {
  await host.supply([
    pack(
      "@team/work",
      WORK,
      ["job", "Slow", { name: "slow", intervalMs: 3_600_000 }],
      ["job", "Fast", { name: "fast", intervalMs: 500 }],
      ["processor", "processorFactory", { name: "names" }],
    ),
  ]);
  await started(host);
  const parent = await host.drive();
  const id = await host.create({ parent });
  const both = async (name, count) => {
    await host.edit(id, name);
    // No request comes meanwhile, so the alarm does the work. The processor
    // stores its place after the line, and before the second job after it.
    const [line, job] = [`processed ${name} ${name}`, "the fast job ran"];
    const jobs = () => host.server.log().split(line)[1]?.split(job).length - 1;
    await until(name, () => jobs() > 1);
    assert.equal(lines(host, "the slow job ran").length, count);
  };
  await until("the first run", () => lines(host, "the slow job ran").length);
  await both("One", 1);
  await host.restart();
  // This starts the object.
  await both("Two", 0);
  assert.equal(lines(host, "processed One").length, 0);
});

const TICKS = `
export const Ticks = () => ({
  name: "ticks",
  sdl: "type Query { ticks: Int } type Subscription { tick(to: Int!): Int! }",
  resolvers: {
    Query: {},
    Subscription: { tick: { async *subscribe(_, { to }) {
      for (let tick = 1; tick <= to; tick++) {
        yield { tick };
        // The platform lets an idle object sleep after 10 seconds.
        if (tick === 1) await new Promise((done) => setTimeout(done, 13_000));
      }
    } } },
  },
});`;
check("Subscriptions of a package", OPEN, async (host) => {
  await host.supply([pack("@team/ticks", TICKS, ["subgraph", "Ticks"])]);
  await started(host);
  const { number } = await host.usage();
  const url = host.server.url + "/graphql";
  const socket = webSockets({
    url: url.replace("http", "ws") + "/subscriptions",
    webSocketImpl: WebSocket,
    retryAttempts: 0,
  });
  const stream = eventStreams({ url: url + "/stream", retryAttempts: 0 });
  await Promise.all(
    [socket, stream].map(async (client) => {
      const ticks = [];
      const query = "subscription { tick(to: 3) }";
      for await (const { data, errors } of client.iterate({ query })) {
        assert(!errors, JSON.stringify(errors));
        ticks.push(data.tick);
      }
      assert.deepEqual(ticks, [1, 2, 3]);
    }),
  );
  await socket.dispose();
  assert.equal((await host.usage()).number, number, "the object slept");
});

const HANGS = `
export const processorFactory = () => new Promise(() => {});`;
check("Packages that cannot run", OPEN, async (host) => {
  const changed = pack("@team/changed", graph("changed"), [
    "subgraph",
    "Graph",
  ]);
  changed.files["code.mjs"] = Buffer.from("export {}").toString("base64");
  const empty = "export const Graph = 1;";
  const disk = 'import { readFileSync } from "node:fs";\n' + graph("disk");
  await host.supply([
    changed,
    pack("@team/throws", 'throw Error("no luck")', ["subgraph", "Graph"]),
    pack("@team/empty", empty, ["subgraph", "Graph"]),
    pack("@team/piece", empty, ["piece", "Graph"]),
    pack("@team/hangs", HANGS, ["processor", "processorFactory"]),
    pack("@team/works", graph("works"), ["subgraph", "Graph"]),
    pack("@team/disk", disk, ["subgraph", "Graph"]),
  ]);
  // The one that hangs does not hold up the others.
  await until(
    "the start of the others",
    async () => {
      const answer = await host.fetch("/ready");
      return !/works has not started/.test(await answer.text());
    },
    10,
  );
  assert.equal((await host.query("{ works }")).works, 1);
  const text = await started(host);
  assert.equal((await host.query("{ works }")).works, 2);
  for (const name of ["changed", "throws", "empty", "piece", "hangs"])
    assert.match(text, new RegExp(`@team/${name}`));
  assert(!/@team\/(works|disk)/.test(text), text);
  const log = host.server.log();
  for (const reason of ["digest mismatch", "no luck", "a process of Node"])
    assert(log.includes(reason), log);
  // The next start knows what failed a moment ago, and does not try it again.
  await host.restart();
  const next = await (await host.fetch("/ready")).text();
  assert.match(next, /the code of @team\/hangs is set aside/);
  assert.equal((await host.query("{ works }")).works, 1);
});

// A few processes at once, so that a small computer can also run this.
const next = async () => {
  for (let run; (run = checks.shift());) await run();
};
await Promise.all([next(), next(), next()]);
finish();
