#!/usr/bin/env node
// Release-independent test launcher. Dependencies are Node builtins. Every
// run starts with a new report directory so stale evidence cannot count.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { checkReport, hash as digest } from "./audit.mjs";
import { readFileSync, mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";

const here = import.meta.dirname;
const load = (file) => JSON.parse(readFileSync(file));
const catalogPath = join(here, "catalog.json");
const catalog = load(catalogPath);
assert.equal(catalog.format, "powerhouse.contract-set/1");
const { values } = parseArgs({
  options: {
    port: { type: "string", multiple: true },
    profile: { type: "string", multiple: true },
    out: { type: "string" },
    help: { type: "boolean" },
  },
});
if (values.help) {
  console.log(
    "Usage: node qualify.mjs --port FILE [--port FILE]... [--profile model|operations|drives|history|live]... [--out NEW_DIR]",
  );
  process.exit(0);
}
for (const [name, checksum] of Object.entries(catalog.inputs))
  assert.equal(
    digest(readFileSync(join(here, name))),
    checksum,
    "modified input " + name,
  );
const profiles = values.profile ?? Object.keys(catalog.profiles);
assert.deepEqual([...new Set(profiles)], profiles, "duplicate profile");
const ROLES = ["model", "operations", "history", "client", "server"];
const roles = new Set();
for (const profile of profiles) {
  assert(
    Object.hasOwn(catalog.profiles, profile),
    "unknown profile " + profile,
  );
  for (const role of catalog.profiles[profile].roles) roles.add(role);
}
const ports = new Map();
for (const file of values.port ?? []) {
  const port = load(resolve(file));
  assert.equal(port.format, "powerhouse.port/1");
  assert.match(port.name, /^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$/);
  assert(!ports.has(port.name), "duplicate driver name");
  for (const k of Object.keys(port))
    assert(["format", "name", ...ROLES].includes(k), "unknown port field " + k);
  for (const role of ROLES) {
    const cmd = port[role];
    if (cmd === undefined && !roles.has(role)) continue;
    assert(
      Array.isArray(cmd) &&
        cmd.length > 0 &&
        cmd.every(
          (arg) =>
            typeof arg === "string" && arg.length > 0 && !arg.includes("\0"),
        ),
      port.name + " missing/invalid " + role + " driver",
    );
  }
  ports.set(port.name, port);
}
assert(ports.size, "give at least one trusted --port FILE");
const names = [...ports.keys()];
const parent = values.out
  ? resolve(values.out, "..")
  : resolve("target/conformance");
mkdirSync(parent, { recursive: true });
const out = values.out
  ? resolve(values.out)
  : mkdtempSync(join(parent, "qualification-"));
if (values.out) mkdirSync(out);
const report = {
  format: "powerhouse.qualification/1",
  version: catalog.version,
  catalog: digest(readFileSync(catalogPath)),
  startedAt: new Date().toISOString(),
  ports: names,
  profiles,
  requiredRules: profiles.flatMap((p) => catalog.profiles[p].rules),
  status: "INCOMPLETE",
  checks: [],
};
const save = () =>
  writeFileSync(
    join(out, "result.json"),
    JSON.stringify(report, null, 2) + "\n",
  );
save();
console.log("Reports", out);
const argv = (role, option = "--driver") =>
  [...ports].flatMap(([name, p]) => [
    option,
    name + "=" + JSON.stringify(p[role]),
  ]);
async function run(name, program, args, expectations) {
  const record = { name, status: "INCOMPLETE", evidence: [] };
  report.checks.push(record);
  save();
  try {
    const proc = spawn(process.execPath, [join(here, program), ...args], {
      stdio: "inherit",
    });
    const [exit, signal] = await once(proc, "close");
    for (const path of expectations) {
      const item = { file: path, status: "ERROR" };
      record.evidence.push(item);
      try {
        const bytes = readFileSync(join(out, path));
        item.sha256 = digest(bytes);
        const result = JSON.parse(bytes);
        assert.equal(result.status, "PASS", "driver returned " + result.status);
        item.status = "PASS";
      } catch (error) {
        item.message = error.message;
      }
    }
    if (exit !== 0) throw Error(program + " exited with " + (signal ?? exit));
    assert(
      record.evidence.length > 0 &&
        record.evidence.every((e) => e.status === "PASS"),
      "missing or inconsistent results",
    );
    record.status = "PASS";
  } catch (e) {
    record.status = "FAIL";
    record.message = e.message;
    process.exitCode = 1;
  }
  save();
}

for (const [profile, role, program] of [
  ["model", "model", "models.mjs"],
  ["operations", "operations", "operations.mjs"],
  ["drives", "operations", "operations.mjs"],
]) {
  if (!profiles.includes(profile)) continue;
  const { cases } = catalog.profiles[profile];
  await run(
    profile,
    program,
    [
      ...argv(role),
      "--reports",
      join(out, profile),
      ...cases.flatMap((c) => ["--suite", join(here, c.path)]),
    ],
    names.flatMap((name) =>
      cases.map((c) => profile + "/" + name + "/" + c.name + ".json"),
    ),
  );
}
if (profiles.includes("history")) {
  for (const schedule of Object.keys(catalog.profiles.history.schedules)) {
    await run(
      "history-" + schedule,
      "run.mjs",
      [
        ...argv("history"),
        "--bundle",
        join(here, "v1"),
        "--reports",
        join(out, schedule),
        ...(schedule === "graceful" ? [] : ["--" + schedule]),
      ],
      names.map((name) => schedule + "/" + name + ".json"),
    );
  }
}
if (profiles.includes("live")) {
  const expected = names.flatMap((client) =>
    names.map((server) => "live/" + client + "-to-" + server + ".json"),
  );
  assert.equal(
    new Set(expected).size,
    expected.length,
    "ambiguous pairing names",
  );
  await run(
    "live",
    "live.mjs",
    [
      ...argv("client", "--client"),
      ...argv("server", "--server"),
      "--out",
      join(out, "live"),
    ],
    expected,
  );
}
report.status = report.checks.every((r) => r.status === "PASS")
  ? "PASS"
  : "FAIL";
report.finishedAt = new Date().toISOString();
save();
if (report.status === "PASS") {
  try {
    checkReport(join(out, "result.json"));
  } catch (err) {
    report.status = "FAIL";
    report.failure = err.message;
    save();
    throw err;
  }
}
console.log(report.status, join(out, "result.json"));
