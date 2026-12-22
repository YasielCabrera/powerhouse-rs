// Cross-language GraphQL compatibility controller. Drivers exchange ordinary
// product traffic through an HTTP proxy and answer a separate line protocol.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  readFileSync,
  mkdtempSync,
  mkdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { parseArgs } from "node:util";
import { fileURLToPath } from "node:url";
import { open, firstDiff } from "./driver.mjs";
import {
  expected,
  idle,
  compareCursors,
  transport,
  controls,
} from "./live/observations.mjs";
import { proxy } from "./live/relay.mjs";

const root = fileURLToPath(new URL("../", import.meta.url));
const bytes = readFileSync(new URL("./live/case.json", import.meta.url));
const fixture = JSON.parse(bytes);
const digest = createHash("sha256").update(bytes).digest("hex");
assert.equal(
  digest,
  "72450c4019b4239ca4e28a965c53868f203059eba67ee7e94c275144bd25e97c",
  "changed live fixture",
);
const negative = controls(fixture);
const { values } = parseArgs({
  options: {
    client: { type: "string", multiple: true },
    server: { type: "string", multiple: true },
    out: { type: "string", default: join(root, "target/conformance/live") },
    selftest: { type: "boolean" },
    graceful: { type: "boolean" },
  },
});
if (values.selftest) {
  console.log("PASS", Object.keys(negative).length, "live negative controls");
  process.exit(0);
}
const builtin = {
  typescript: [process.execPath, join(root, "interop/live-driver.mjs")],
  rust: [
    join(
      root,
      "target/debug/examples/contract_peer" +
        (process.platform === "win32" ? ".exe" : ""),
    ),
  ],
};
function drivers(names) {
  const result = new Map();
  for (const spec of names ?? Object.keys(builtin)) {
    const [, name, cmd] = /^([A-Za-z0-9_-]+)(?:=(.+))?$/.exec(spec) ?? [];
    assert.ok(
      name && !result.has(name),
      'expected a distinct peer name or name=["executable","arg"]',
    );
    const argv = cmd ? JSON.parse(cmd) : builtin[name];
    assert.ok(
      Array.isArray(argv) &&
        argv.length > 0 &&
        argv.every((a) => typeof a === "string"),
      "missing or invalid driver arguments",
    );
    result.set(name, argv);
  }
  return result;
}
const out = resolve(values.out);
mkdirSync(out, { recursive: true });
const requiredString = (v, name) => {
  assert.ok(typeof v === "string" && v.length > 0, "missing " + name);
  return v;
};
const crash = !values.graceful;
async function run(clientName, clientCmd, serverName, serverCmd) {
  const name = clientName + "-to-" + serverName;
  const dir = mkdtempSync(join(tmpdir(), "ph-live-"));
  const report = {
    format: fixture.format,
    revision: fixture.revision,
    case: fixture.case,
    seed: fixture.seed,
    digest,
    crash,
    roles: { client: clientName, server: serverName },
    controls: negative,
    participants: {},
    steps: [],
    status: "ERROR",
  };
  const started = performance.now();
  let step = 0;
  let rule = "live.start";
  let last = null;
  let wire, lateWire;
  const participants = new Map();
  const keys = {};
  const receipts = [];
  const stop = async (name, kill = false) => {
    const driver = participants.get(name);
    participants.delete(name);
    if (driver) await driver.close(kill);
  };
  const send = async (name, op, fields = {}) => {
    const driver = participants.get(name);
    const msg = await driver.call({ step: ++step, op, ...fields });
    delete msg.step;
    return msg;
  };
  async function start(name, argv, options, resume = false) {
    const store = join(dir, name);
    if (!resume) mkdirSync(store, { mode: 0o700 });
    participants.set(name, open(argv, store));
    const context = await send(name, resume ? "resume" : "start", {
      role: name === "server" ? "server" : "client",
      case: fixture.case,
      seed: fixture.seed,
      driveType: fixture.drive,
      model: fixture.model,
      version: fixture.version,
      branch: fixture.branch,
      ...options,
    });
    for (const k of ["implementation", "revision", "runtime", "backend", "key"])
      requiredString(context[k], k);
    assert.equal(context.signaturePolicy, "enforce");
    assert.match(context.key, /^did:key:/);
    if (resume)
      assert.deepEqual(
        context,
        report.participants[name],
        "restarted client must retain its key, implementation and backend",
      );
    else {
      assert.ok(
        !Object.values(keys).includes(context.key),
        "peers must have independent keys",
      );
      report.participants[name] = context;
      keys[name] = context.key;
    }
    return context;
  }
  let id;
  async function write(n) {
    const { peer, type, input } = fixture.writes[n];
    const { actionId } = await send(peer, "write", { id, type, input });
    assert.ok(!receipts.includes(actionId), "action id reused");
    receipts[n] = requiredString(actionId, "actionId");
  }
  async function check(
    index,
    targets,
    { poll = [], settle = false, late = false } = {},
  ) {
    const observation = fixture.observations[index];
    rule = late ? "live.late-join" : observation.rule;
    const document = expected(fixture, observation, id, keys, receipts);
    const deadline = performance.now() + 20000;
    let retry;
    let attempts = 0;
    do {
      attempts++;
      for (const node of poll) {
        const result = await send(node, "exchange");
        if (result.retry) retry = result.reason;
      }
      wire.check();
      lateWire?.check();
      const seen = {};
      last = null;
      for (const peer of targets) {
        const current = await send(peer, "observe", { id });
        seen[peer] = current;
        const diff =
          firstDiff(document, current.document) ??
          (settle
            ? idle(current.channels, late && peer === "server" ? 2 : 1)
            : null);
        if (diff && !last) last = { peer, ...diff };
      }
      const channels = Object.fromEntries(
        targets.map((p) => [p, seen[p].channels]),
      );
      if (!last && settle) {
        const diff = compareCursors(channels);
        if (diff) last = { peer: "channel", ...diff };
      }
      if (!last) {
        report.steps.push({ rule, attempts, document, channels });
        return;
      }
      await delay(75);
    } while (performance.now() < deadline);
    report.lastObservation = last;
    if (retry) report.lastRetry = retry;
    throw Error(
      rule + " did not converge on " + last.peer + " at " + last.path,
    );
  }
  try {
    const { drive, endpoint } = await start("server", serverCmd, {});
    requiredString(drive, "drive");
    wire = await proxy(endpoint);
    report.wire = wire.trace;
    id = requiredString(
      (await send("server", "create", { drive, model: fixture.model })).id,
      "id",
    );
    await write(0);
    const target = { endpoint: wire.endpoint, drive };
    await start("client", clientCmd, target);
    await check(0, ["client", "server"], { poll: ["client"], settle: true });
    wire.disconnect();
    await write(1);
    await check(1, ["client"]);
    const offlineDeadline = performance.now() + 5000;
    while (wire.trace.offline === 0 && performance.now() < offlineDeadline) {
      await send("client", "exchange");
      await delay(80);
    }
    assert.ok(wire.trace.offline > 0, "missing disconnected request");
    await stop("client", crash);
    await write(2);
    await check(2, ["server"]);
    rule = "live.reopen";
    wire.reconnect(receipts[1]);
    await start("client", clientCmd, target, true);
    await check(3, ["client", "server"], { poll: ["client"], settle: true });
    rule = "live.lost-reply";
    last = transport(wire.trace);
    if (last) throw Error("missing wire observation " + last.path);
    await write(3);
    await check(4, ["client", "server"], { poll: ["client"], settle: true });
    rule = "live.late-join";
    lateWire = await proxy(endpoint);
    report.lateWire = lateWire.trace;
    await start("late", clientCmd, { endpoint: lateWire.endpoint, drive });
    await check(4, ["late", "client", "server"], {
      poll: ["late", "client"],
      settle: true,
      late: true,
    });
    assert.ok(
      lateWire.trace.touch > 0 && lateWire.trace.poll > 0,
      "missing late bootstrap traffic",
    );
    const final = report.steps.at(-1).channels;
    assert.ok(
      final.client[0].received > 0 && final.client[0].acked > 0,
      "missing client progress",
    );
    assert.ok(
      final.server.some((ch) => ch.received > 0 && ch.acked > 0),
      "missing server progress",
    );
    assert.equal(report.steps.length, 6);
    report.status = "PASS";
  } catch (err) {
    report.status = last || err.code === "ERR_ASSERTION" ? "FAIL" : "ERROR";
    report.failure = {
      rule,
      step,
      message: err.message,
      firstDifference: last,
    };
  } finally {
    for (const name of ["late", "client", "server"]) {
      try {
        await stop(name);
      } catch (err) {
        report.status = "ERROR";
        report.shutdownErrors ??= [];
        report.shutdownErrors.push({ peer: name, message: err.message });
      }
    }
    await lateWire?.close();
    await wire?.close();
    rmSync(dir, { recursive: true, force: true });
    report.elapsedMs = Math.round(performance.now() - started);
    const path = join(out, name + ".json");
    writeFileSync(path, JSON.stringify(report, null, 2) + "\n");
    console.log(
      report.status,
      name,
      report.failure ?? report.shutdownErrors ?? "",
      path,
    );
    if (report.status !== "PASS") process.exitCode = 1;
  }
}
for (const [client, clientCmd] of drivers(values.client))
  for (const [server, serverCmd] of drivers(values.server))
    await run(client, clientCmd, server, serverCmd);
