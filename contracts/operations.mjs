// Language-neutral checks of stored operations. A real Reactor of the port
// signs, stores and replays them. This controller uses only the Node standard
// library and passes no expected result to the implementation under test.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { expand, firstDiff, open } from "./driver.mjs";

const root = resolve(import.meta.dirname, "..");
const { values } = parseArgs({
  options: {
    suite: { type: "string", multiple: true },
    driver: { type: "string", multiple: true },
    reports: {
      type: "string",
      default: join(root, "target/conformance/operations"),
    },
    selftest: { type: "boolean" },
    help: { type: "boolean" },
  },
});
if (values.help) {
  console.log(
    'node contracts/operations.mjs [--suite FILE]... [--driver \'name=["program","arg"]\']... [--reports DIR] [--selftest]',
  );
  process.exit(0);
}
const FIELDS = {
  open: ["documentType", "version"],
  execute: ["actions"],
  receive: ["actions"],
  submit: ["documentId", "documentType", "operation"],
  load: ["documentId", "documentType", "operation"],
  state: [],
  history: [],
  listing: [],
  replicate: [],
};
const NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
function suiteFrom(raw) {
  const suite = JSON.parse(raw);
  assert.equal(suite.format, "powerhouse.operation-cases/1");
  assert.match(suite.name, NAME, "invalid case name");
  assert(suite.steps.length, "a case needs steps");
  for (const { send, expect } of suite.steps) {
    const { op, repeat: _, ...fields } = send;
    assert(Object.hasOwn(FIELDS, op), "unknown request " + op);
    assert.deepEqual(Object.keys(fields).sort(), FIELDS[op].toSorted());
    assert(expect !== undefined, "a step without an expectation");
  }
  return { ...suite, sha256: createHash("sha256").update(raw).digest("hex") };
}
/** `{ "anyText": true }` accepts the words of another engine. */
function fill(expected, actual) {
  if (expected === null || typeof expected !== "object") return expected;
  if (expected.anyText === true)
    return typeof actual === "string" && actual ? actual : "<any text>";
  if (Array.isArray(expected))
    return expected.map((item, index) => fill(item, actual?.[index]));
  return Object.fromEntries(
    Object.entries(expected).map(([key, item]) => [
      key,
      fill(item, actual?.[key]),
    ]),
  );
}
function observe(step, expected, response) {
  assert.deepEqual(Object.keys(response).sort(), ["step", "value"]);
  assert.equal(response.step, step);
  return firstDiff(fill(expected, response.value), response.value);
}
function controls() {
  const value = {
    refused: null,
    error: { anyText: true },
    hash: "a",
    rows: [{ error: null }],
  };
  const good = { ...value, error: "some text" };
  assert.equal(observe(1, value, { step: 1, value: good }), null);
  const faults = [
    ["$.refused", { ...good, refused: "BAD_SIGNATURE" }],
    ["$.error", { ...good, error: null }],
    ["$.error", { ...good, error: "" }],
    ["$.hash", { ...good, hash: "b" }],
    ["$.rows[0].error", { ...good, rows: [{ error: "late" }] }],
    ["$.rows.length", { ...good, rows: [] }],
    ["$.extra", { ...good, extra: 1 }],
  ];
  for (const [path, bad] of faults)
    assert.equal(observe(1, value, { step: 1, value: bad })?.path, path);
  assert.throws(() => observe(1, value, { step: 2, value: good }));
  assert.throws(() => observe(1, value, { step: 1, driverError: "bad" }));
  return faults.map(([path]) => path).concat("step", "driverError");
}
const checked = controls();
if (values.selftest) {
  console.log("Detected all " + checked.length + " operation fixture controls");
  process.exit(0);
}
const suites = (
  values.suite ??
  ["operations", "drives"].flatMap((name) => {
    const dir = join(import.meta.dirname, name);
    return readdirSync(dir)
      .sort()
      .map((file) => join(dir, file));
  })
).map((file) => suiteFrom(readFileSync(file)));
assert.equal(
  new Set(suites.map((suite) => suite.name)).size,
  suites.length,
  "expected uniquely named cases",
);
const drivers = new Map();
for (const driver of values.driver ?? [
  "rust=" +
    JSON.stringify([
      join(root, "target/debug/examples/operations_driver") +
        (process.platform === "win32" ? ".exe" : ""),
    ]),
  "typescript=" +
    JSON.stringify([
      process.execPath,
      join(root, "interop/operations-driver.mjs"),
    ]),
]) {
  const index = driver.indexOf("=");
  const name = driver.slice(0, index);
  assert.match(name, NAME, "expected name=[program,...]");
  assert(!drivers.has(name), "duplicate driver");
  const argv = JSON.parse(driver.slice(index + 1));
  assert(argv.length && argv.every((item) => typeof item === "string"));
  drivers.set(name, argv);
}
async function run(name, argv, suite) {
  const report = {
    driver: name,
    name: suite.name,
    format: suite.format,
    sha256: suite.sha256,
    steps: suite.steps.length,
    controls: checked,
    completed: 0,
    status: "ERROR",
  };
  const store = mkdtempSync(join(tmpdir(), "ph-operations-"));
  let child;
  try {
    child = open(argv, store);
    for (const { send, expect } of suite.steps) {
      const step = report.completed + 1;
      const response = await child.call({ ...expand(send), step });
      const difference = observe(step, expect, response);
      if (difference) {
        report.status = "FAIL";
        report.difference = { step, send, ...difference };
        break;
      }
      report.completed = step;
    }
    await child.close(false);
    child = null;
    if (!report.difference) report.status = "PASS";
  } catch (error) {
    report.status = "ERROR";
    report.message = String(error?.message ?? error);
    if (child) await child.close(true).catch(() => {});
  } finally {
    rmSync(store, { recursive: true, force: true, maxRetries: 5 });
  }
  return report;
}
// Each driver has a store of its own, so a few can run side by side.
const waiting = [...drivers].flatMap(([name, argv]) =>
  suites.map((suite) => ({ name, argv, suite })),
);
await Promise.all(
  [1, 2, 3].map(async () => {
    while (waiting.length) {
      const { name, argv, suite } = waiting.shift();
      const result = await run(name, argv, suite);
      const out = resolve(values.reports, name);
      mkdirSync(out, { recursive: true });
      writeFileSync(
        join(out, suite.name + ".json"),
        JSON.stringify(result, null, 2) + "\n",
      );
      console.log(
        result.status,
        name,
        suite.name,
        result.completed + "/" + result.steps,
        result.message ?? result.difference ?? "",
      );
      if (result.status !== "PASS") process.exitCode = 1;
    }
  }),
);
