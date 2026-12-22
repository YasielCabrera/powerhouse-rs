// Language-neutral model checks. This controller uses only the Node standard
// library and passes no expected state to the implementation under test.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync, mkdirSync, readdirSync, writeFileSync } from "node:fs";
import { resolve, join } from "node:path";
import { parseArgs } from "node:util";
import { firstDiff, open } from "./driver.mjs";

const root = resolve(import.meta.dirname, "..");
const { values } = parseArgs({
  options: {
    suite: { type: "string", multiple: true },
    driver: { type: "string", multiple: true },
    reports: {
      type: "string",
      default: join(root, "target/conformance/models"),
    },
    selftest: { type: "boolean" },
    help: { type: "boolean" },
  },
});
if (values.help) {
  console.log(
    'node contracts/models.mjs [--suite FILE]... [--driver \'name=["program","arg"]\']... [--reports DIR] [--selftest]',
  );
  process.exit(0);
}
function keys(obj, expected) {
  assert(obj && typeof obj === "object" && !Array.isArray(obj));
  assert.deepEqual(Object.keys(obj).sort(), expected.toSorted());
}
function checkVersion(x) {
  assert(
    Number.isInteger(x) && x > 0 && x <= 4294967295,
    "expected a positive model version",
  );
}
function checkName(x) {
  assert(
    typeof x === "string" &&
      x.length <= 128 &&
      /^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(x),
    "invalid report name",
  );
}
function validString(x) {
  assert(typeof x === "string" && x.trim());
}
function suiteFrom(raw) {
  const suite = JSON.parse(raw);
  keys(suite, ["format", "name", "steps"]);
  assert.equal(suite.format, "powerhouse.model-cases/1");
  checkName(suite.name);
  assert(
    Array.isArray(suite.steps) &&
      suite.steps.length &&
      suite.steps[0].send.op === "open",
    "first request must open a model",
  );
  let version;
  for (const step of suite.steps) {
    keys(step, ["send", "expect"]);
    const { send, expect } = step;
    if (send.op === "open") {
      keys(send, ["op", "documentType", "version"]);
      validString(send.documentType);
      checkVersion(send.version);
      version = send.version;
    } else if (send.op === "apply") {
      keys(send, ["op", "action", "input"]);
      validString(send.action);
    } else {
      assert.equal(send.op, "upgrade");
      keys(send, ["op", "version"]);
      checkVersion(send.version);
      assert(send.version > version, "upgrade must increase the version");
      version = send.version;
    }
    keys(expect, ["version", "global", "local", "error", "dispatches"]);
    assert.equal(expect.version, version);
    assert(Array.isArray(expect.dispatches));
    if (expect.error !== null) {
      assert.equal(send.op, "apply");
      if (expect.error.kind === "domain") {
        keys(expect.error, ["kind", "code"]);
        validString(expect.error.code);
      } else assert.deepEqual(expect.error, { kind: "invalid" });
      assert.deepEqual(
        expect.dispatches,
        [],
        "rejected actions cannot emit dispatches",
      );
    }
  }
  return { ...suite, sha256: createHash("sha256").update(raw).digest("hex") };
}
function observe(step, expected, response) {
  keys(response, ["step", "value"]);
  assert.equal(response.step, step);
  return firstDiff(expected, response.value);
}
function controls() {
  const value = {
    version: 1,
    global: { label: "one" },
    local: { active: true },
    error: null,
    dispatches: [{ type: "sample" }],
  };
  assert.equal(
    observe(1, value, { step: 1, value: structuredClone(value) }),
    null,
  );
  const faults = [
    ["$.global.label", { ...value, global: { label: "two" } }],
    ["$.version", { ...value, version: 2 }],
    ["$.local", { ...value, local: undefined }],
    ["$.dispatches.length", { ...value, dispatches: [] }],
    ["$.error", { ...value, error: { kind: "invalid" } }],
  ];
  for (const [path, bad] of faults)
    assert.equal(observe(1, value, { step: 1, value: bad })?.path, path);
  assert.throws(() => observe(1, value, { step: 2, value }));
  assert.throws(() =>
    observe(1, value, { step: 1, value, driverError: "bad" }),
  );
  assert.throws(() =>
    suiteFrom(
      JSON.stringify({
        format: "powerhouse.model-cases/1",
        name: "empty",
        steps: [],
      }),
    ),
  );
  return faults.map(([path]) => path).concat("step", "driverError", "empty");
}
const checked = controls();
if (values.selftest) {
  console.log("Detected all " + checked.length + " model fixture controls");
  process.exit(0);
}
const dir = join(import.meta.dirname, "models");
const suites = (
  values.suite ??
  readdirSync(dir)
    .filter((n) => n.endsWith(".json"))
    .sort()
    .map((n) => join(dir, n))
).map((file) => suiteFrom(readFileSync(file)));
assert(
  suites.length && suites.length === new Set(suites.map((s) => s.name)).size,
  "expected uniquely named cases",
);
const drivers = new Map();
if (!values.driver) {
  drivers.set("rust", [
    join(
      root,
      "target/debug/examples/model_driver" +
        (process.platform === "win32" ? ".exe" : ""),
    ),
  ]);
  drivers.set("typescript", [
    process.execPath,
    join(root, "interop/model-driver.mjs"),
  ]);
}
for (const driver of values.driver ?? []) {
  const index = driver.indexOf("=");
  assert(index > 0, "expected name=[program,...]");
  const name = driver.slice(0, index);
  checkName(name);
  assert(!drivers.has(name), "duplicate driver");
  const argv = JSON.parse(driver.slice(index + 1));
  assert(
    Array.isArray(argv) &&
      argv.length &&
      argv.every((x) => typeof x === "string") &&
      argv[0],
  );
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
  let child;
  try {
    child = open(argv);
    for (const { send, expect } of suite.steps) {
      const step = report.completed + 1;
      const response = await child.call({ ...send, step });
      const diff = observe(step, expect, response);
      if (diff) {
        report.status = "FAIL";
        report.difference = { step, send, ...diff };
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
  }
  return report;
}
for (const [name, argv] of drivers) {
  const out = resolve(values.reports, name);
  mkdirSync(out, { recursive: true });
  for (const suite of suites) {
    const result = await run(name, argv, suite);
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
}
