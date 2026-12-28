// The behavior that a Switchboard has on each host, as one list of tests with
// only HTTP and WebSocket. The files of the folder `switchboards` have them.
//   node interop/switchboards.mjs --kind native|worker|serve|fleet [part of a name]
//     `serve` is the Worker in `ph-rs cloud serve`
//     [--pooler pgbouncer|stand-in]   between a fleet and its PostgreSQL
//     [--image NAME]   the fleet of a new project for Vercel, with Docker
//     [--objects NUMBER]   the Durable Objects of a Worker
//     [--without "part of a name"]   leaves out these tests
//   PH_TOKEN=... node interop/switchboards.mjs --kind url --url http://...
// Each file exports `tests`: a name, options and the test. The options are
// - `own`: it needs a server of its own or a second account.
// - `only` and `because`: the one host that it is for, and the difference.
// - `not` and `because`: the one host that it is not for, and the difference.
// - `internet`: it plays services with other names on this computer.
// - `one`: why a Worker with several objects cannot pass it.
import assert from "node:assert/strict";
import { globSync } from "node:fs";
import { basename } from "node:path";
import { parseArgs } from "node:util";
import { fileURLToPath } from "node:url";
import { SECRETS, settings } from "./switchboards/settings.mjs";
import { allowed } from "./switchboards/differences.mjs";
import { host, start } from "./target.mjs";

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: {
    kind: { type: "string" },
    url: { type: "string" },
    pooler: { type: "string" },
    image: { type: "string" },
    objects: { type: "string" },
    without: { type: "string", multiple: true },
  },
});
const { kind, url } = values;
for (const [name, variable] of [
  ["pooler", "PH_TEST_POOLER"],
  ["image", "PH_TEST_IMAGE"],
])
  if (values[name]) {
    assert.equal(kind, "fleet", `only a fleet has --${name}`);
    process.env[variable] = values[name];
  }
const secrets = { ...SECRETS };
if (values.objects) {
  assert.equal(kind, "worker", "only a Worker has --objects");
  secrets.PH_SWITCHBOARD_OBJECTS = values.objects;
  process.env.PH_TEST_OBJECTS = values.objects;
}
const folder = fileURLToPath(new URL("switchboards/", import.meta.url));
const failures = [];
let [passed, skipped] = [0, 0];
const began = performance.now();

/** The end of a log. The tests share the server, so a line that tells why one
 * failed, for example that the server started again, can be far above it. */
const news = (log) => {
  const usual = /"level":"info","message":"(GET|POST|PUT|DELETE|OPTIONS) /;
  const others = log.split("\n").filter((line) => !usual.test(line));
  return `${others.join("\n").slice(-3000)}\n...\n${log.slice(-2000)}`;
};

/** For a test that waits for something that never comes. */
const LIMIT = 120_000;
const within = (work) => {
  let timer;
  const late = new Promise((_, fail) => {
    timer = setTimeout(() => fail(Error(`no end in ${LIMIT} ms`)), LIMIT);
  });
  return Promise.race([work, late]).finally(() => clearTimeout(timer));
};

const server = await start({
  kind,
  url,
  token: process.env.PH_TOKEN,
  settings: settings(host(kind)),
  secrets,
});
const run = async (name, { only, not, because, own, one, internet }, test) => {
  // This counts for all hosts, so a wrong reason is never seen on only one.
  for (const name of [only, not].filter(Boolean)) {
    const hosts = ["native", "worker", "fleet"];
    assert(hosts.includes(name), `no host is ${name}`);
    allowed(because);
  }
  if (one) allowed(one);
  if (positionals.length && !positionals.some((part) => name.includes(part)))
    return;
  if (values.without?.some((part) => name.includes(part))) return;
  const unable =
    (kind === "url" && own && "it needs more than this server and a token") ||
    (kind === "serve" && internet && "its server asks the real internet");
  if (unable || (only && only !== host(kind)) || not === host(kind)) {
    skipped++;
    return console.log(`skip ${name}: ${unable || because}`);
  }
  if (one && values.objects) {
    skipped++;
    return console.log(`skip ${name}: ${one}`);
  }
  const others = [];
  const context = {
    kind: host(kind),
    server,
    /** Another server of this kind, until the end of the test. */
    async start(settings, options) {
      const next = await start({
        kind,
        settings,
        secrets,
        ...options,
      });
      others.push(next);
      return next;
    },
  };
  const started = performance.now();
  try {
    await within(test(context));
    passed++;
    console.log(`ok   ${name} (${Math.round(performance.now() - started)} ms)`);
  } catch (error) {
    failures.push(name);
    const logs = [server, ...others].map((s) => news(s.server?.log() ?? ""));
    console.log(`FAIL ${name}`, error, "\nThe servers wrote:", logs.join("\n"));
  } finally {
    await Promise.all(others.map((other) => other.close()));
  }
};
try {
  const files = globSync("*.test.mjs", { cwd: folder }).sort();
  assert(files.length, "there are no tests");
  // The tests of one file run in order. The files share the server. A fleet of
  // a test has four processes, so only some of the files run at the same time.
  const lanes = kind === "fleet" ? 3 : files.length;
  const lane = async () => {
    for (let file; (file = files.shift());) {
      const { tests } = await import(`./switchboards/${file}`);
      for (const [name, options, test] of tests)
        await run(
          `${basename(file, ".test.mjs")}: ${name}`,
          options,
          test,
        ).catch((error) => {
          failures.push(name);
          console.log(`FAIL ${name}`, error);
        });
    }
  };
  await Promise.all(Array.from({ length: lanes }, lane));
} finally {
  await server.close();
}
const seconds = ((performance.now() - began) / 1000).toFixed(1);
console.log(
  `${kind}: ${passed} passed, ${skipped} skipped, ${failures.length} failed in ${seconds} s`,
);
if (failures.length) throw Error(`Failed: ${failures.join(", ")}`);
if (!passed) throw Error("No test has this name");
