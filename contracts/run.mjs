#!/usr/bin/env node
// Portable controller. It has no dependencies on an implementation or its store.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  readFileSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

import { firstDiff, open } from "./driver.mjs";
const root = fileURLToPath(new URL("../", import.meta.url));
const { values } = parseArgs({
  options: {
    driver: { type: "string", multiple: true },
    bundle: { type: "string", default: join(root, "contracts/v1") },
    reports: { type: "string", default: join(root, "target/conformance") },
    crash: { type: "boolean", default: false },
    paged: { type: "boolean", default: false },
    selftest: { type: "boolean", default: false },
  },
});
assert.ok(!(values.crash && values.paged), "choose one schedule");
const bundle = resolve(values.bundle);
const digest = (b) => createHash("sha256").update(b).digest("hex");
const manifestBytes = readFileSync(join(bundle, "manifest.json"));
const manifest = JSON.parse(manifestBytes);
assert.equal(manifest.format, "powerhouse.contract.v1");
assert.equal(manifest.case, "ledger-01");
function readFixture(name) {
  const input = readFileSync(join(bundle, name));
  assert.equal(
    digest(input),
    manifest.files[name],
    "changed contract artifact " + name,
  );
  return JSON.parse(input);
}
const page = readFixture("ledger.json");
const definition = readFixture("definition.json");
const expected = readFixture("expected.json");
const altered = structuredClone(page);
const changed = altered.envelopes.at(-1).operations.at(-1).operation.action;
assert.equal(changed.input.points, 2);
changed.input.points = 3;
expected.protected.history = expected.observed.history.slice(0, 2);
// The same signed operations in two pages. The second page depends on an
// envelope that only the first one has.
const pages = page.envelopes.map((envelope) => ({
  ...page,
  envelopes: [envelope],
}));
assert.equal(pages.length, 2);
assert.deepEqual(page.envelopes[1].dependsOn, [page.envelopes[0].key]);
expected.firstPage = {
  ...expected.valid,
  signatureChecks: expected.valid.signatureChecks.slice(0, 2),
};
expected.started = { ...expected.protected, received: 4 };
expected.secondPage = {
  ...expected.valid,
  signatureChecks: expected.valid.signatureChecks.slice(2),
};

function compare(rule, actual) {
  // Only the declared observation keys are normative. Values under them,
  // including all history and state members, must match in both directions.
  const selected = Object.fromEntries(
    Object.keys(rule).map((key) => [key, actual[key]]),
  );
  return firstDiff(rule, selected);
}
function controls() {
  const results = [];
  for (const [rule, key, bad, path] of [
    ["observed", "received", 3, "$.received"],
    ["observed", "acked", 6, "$.acked"],
    ["altered", "validation", "accepted", "$.validation"],
    ["altered", "signatureChecks", [true, true, true], "$.signatureChecks[2]"],
    [
      "observed",
      "history",
      expected.observed.history.slice(1),
      "$.history.length",
    ],
    [
      "observed",
      "state",
      { ...expected.observed.state, unexpected: true },
      "$.state.unexpected",
    ],
  ]) {
    const found = compare({ ...expected[rule], [key]: bad }, expected[rule]);
    assert.equal(found?.path, path);
    results.push({ rule, ...found });
  }
  return results;
}
const failingControls = controls();
if (values.selftest) {
  console.log(JSON.stringify(failingControls, null, 2));
  process.exit(0);
}

async function run(name, argv) {
  const report = {
    driver: name,
    case: manifest.case,
    revision: manifest.revision,
    rules: values.paged ? ["SYNC-PAGE-01"] : manifest.rules,
    seed: manifest.seed,
    input: manifest.files,
    manifest: digest(manifestBytes),
    protocols: manifest.protocols,
    capturedRevisions: [page.manifestRevision, page.peerManifestRevision],
    handshake: "renegotiate",
    schedule: [],
    observations: [],
    firstDifference: null,
    controls: failingControls,
    status: "ERROR",
  };
  const temp = mkdtempSync(join(tmpdir(), "ph-contract-"));
  let instance,
    step = 0;
  async function send(op, args = {}, rule) {
    const request = { step: ++step, op, ...args };
    const label = { step, op };
    if (args.store) label.store = args.store;
    if (op === "deliver")
      label.fixture =
        args.page === page
          ? "ledger.json"
          : args.page === altered
            ? "ledger.json/ADD_ENTRY.points=3"
            : "ledger.json/envelopes[" + pages.indexOf(args.page) + "]";
    if (rule) label.expectation = rule;
    report.schedule.push(label);
    const actual = await instance.call(request);
    const observation = { step, actual };
    report.observations.push(observation);
    if (rule) {
      observation.expected = expected[rule];
      const diff = compare(expected[rule], actual);
      if (diff) {
        report.firstDifference = { step, rule, ...diff };
        report.status = "FAIL";
        throw Error("step " + step + " failed at " + diff.path);
      }
    } else {
      assert.equal(actual.store, args.store);
      for (const field of [
        "implementation",
        "revision",
        "backend",
        "runtime",
        "signaturePolicy",
      ])
        assert.ok(actual[field], field + " missing");
      assert.equal(actual.signaturePolicy, "enforce");
    }
  }
  async function start(op, store) {
    const path = join(temp, store);
    if (op === "reset") mkdirSync(path);
    instance = open(argv, path);
    await send(op, {
      case: manifest.case,
      seed: manifest.seed,
      documentId: manifest.documentId,
      store,
      definition,
    });
  }
  async function stop(crash = false) {
    const old = instance;
    instance = undefined;
    report.schedule.push({ op: crash ? "SIGKILL" : "stop", after: step });
    await old.close(crash);
  }
  const observe = (rule) => send("observe", { scope: "global" }, rule);
  async function paged() {
    await start("reset", "paged");
    await send("deliver", { page: pages[0] }, "firstPage");
    await observe("started");
    await stop();
    await start("resume", "paged");
    await send("deliver", { page: pages[1] }, "secondPage");
    await observe("observed");
    await stop();
  }
  async function complete() {
    await start("reset", "original");
    await send("deliver", { page }, "valid");
    await observe("observed");
    await stop(values.crash);
    await start("resume", "original");
    await observe("observed");
    await send("deliver", { page }, "valid");
    await observe("observed");
    await stop();
    await start("reset", "tampered");
    await send("deliver", { page: altered }, "altered");
    await observe("protected");
    await stop(values.crash);
    await start("resume", "tampered");
    await observe("protected");
    await stop();
  }
  try {
    await (values.paged ? paged() : complete());
    report.status = "PASS";
  } catch (error) {
    report.failure = String(error);
    if (instance) await instance.close(true).catch(() => {});
  } finally {
    rmSync(temp, { recursive: true, force: true });
    mkdirSync(values.reports, { recursive: true });
    const destination = join(values.reports, name + ".json");
    writeFileSync(destination, JSON.stringify(report, null, 2) + "\n");
    console.log(name, report.status, report.failure ?? "", destination);
    if (report.status !== "PASS") process.exitCode = 1;
  }
}
const drivers = values.driver ?? [
  "rust=" + JSON.stringify([join(root, "target/debug/ph-conformance")]),
  "typescript=" +
    JSON.stringify([process.execPath, join(root, "interop/conformance.mjs")]),
];
const used = new Set();
for (const spec of drivers) {
  const match = /^([A-Za-z_0-9-]+)=(.+)$/.exec(spec);
  assert.ok(match, 'pass --driver \'name=["executable","arg"]\'');
  const [, name, command] = match;
  assert.ok(!used.has(name), "duplicate driver name");
  used.add(name);
  const argv = JSON.parse(command);
  assert.ok(
    Array.isArray(argv) &&
      argv.length > 0 &&
      argv.every((v) => typeof v === "string"),
  );
  await run(name, argv);
}
