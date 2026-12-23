// Offline evidence checks. This program never launches an implementation.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { lstatSync, readFileSync, readdirSync } from "node:fs";
import { dirname, join, resolve, relative, sep } from "node:path";
import { parseArgs } from "node:util";
import { compareCursors, idle, transport } from "./live/observations.mjs";

export function hash(bytes) {
  return createHash("sha256").update(bytes).digest("hex");
}
function read(dir, path) {
  const parts = path.split("/");
  let file = dir;
  for (const part of parts) {
    assert(
      part && part !== "." && part !== ".." && !/[\\:\0]/.test(part),
      "invalid evidence path",
    );
    file = join(file, part);
    assert(!lstatSync(file).isSymbolicLink(), "symlink in " + path);
  }
  assert(lstatSync(file).isFile(), "not a regular file " + path);
  return readFileSync(file);
}
export function inventory(dir) {
  const map = {};
  for (const entry of readdirSync(dir, {
    recursive: true,
    withFileTypes: true,
  })) {
    const name = relative(dir, join(entry.parentPath, entry.name))
      .split(sep)
      .join("/");
    if (entry.isDirectory() || name === "inventory.json") continue;
    assert(entry.isFile(), "unexpected entry " + name);
    map[name] = hash(read(dir, name));
  }
  return Object.fromEntries(
    Object.entries(map).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
  );
}
export function checkKit(dir, expected) {
  const bytes = read(dir, "inventory.json");
  const pin = hash(bytes);
  if (expected !== undefined) assert.equal(pin, expected, "wrong inventory");
  const index = JSON.parse(bytes);
  assert.equal(index.format, "powerhouse.kit/1");
  assert.deepEqual(
    inventory(dir),
    index.files,
    "kit contents differ from the inventory",
  );
  return pin;
}
export function checkReport(file, catalogDir = import.meta.dirname) {
  const index = JSON.parse(readFileSync(file));
  const catalogBytes = read(catalogDir, "catalog.json");
  const catalog = JSON.parse(catalogBytes);
  assert.equal(index.format, "powerhouse.qualification/1");
  assert.equal(index.status, "PASS");
  assert.equal(index.version, catalog.version);
  assert.equal(index.catalog, hash(catalogBytes));
  for (const [path, checksum] of Object.entries(catalog.inputs))
    assert.equal(
      hash(read(catalogDir, path)),
      checksum,
      "modified fixture " + path,
    );
  const { profiles, ports } = index;
  assert.equal(new Set(ports).size, ports.length);
  assert.equal(new Set(profiles).size, profiles.length);
  assert.ok(ports.length && profiles.length);
  for (const port of ports)
    assert.match(port, /^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$/);
  for (const profile of profiles)
    assert.ok(Object.hasOwn(catalog.profiles, profile));
  assert.deepEqual(
    index.requiredRules,
    profiles.flatMap((p) => catalog.profiles[p].rules),
  );
  const required = new Map();
  for (const profile of ["model", "operations", "drives"]) {
    if (!profiles.includes(profile)) continue;
    for (const port of ports)
      for (const c of catalog.profiles[profile].cases) {
        required.set(profile + "/" + port + "/" + c.name + ".json", (r) => {
          assert.equal(r.driver, port);
          assert.equal(r.name, c.name);
          assert.equal(r.sha256, catalog.inputs[c.path]);
          assert.equal(r.steps, c.steps);
          assert.equal(r.completed, c.steps);
          assert.ok(r.controls.length);
        });
      }
  }
  if (profiles.includes("history")) {
    const profile = catalog.profiles.history;
    for (const port of ports)
      for (const [name, expected] of Object.entries(profile.schedules)) {
        required.set(name + "/" + port + ".json", (r) => {
          assert.equal(r.driver, port);
          assert.equal(r.case, profile.case);
          assert.equal(r.manifest, catalog.inputs["v1/manifest.json"]);
          assert.equal(r.controls.length, 6);
          assert.equal(r.observations.length, expected.steps);
          assert.deepEqual(r.rules, expected.rules);
          assert.deepEqual(
            r.schedule.filter((s) => s.op === "SIGKILL").map((s) => s.after),
            name === "crash" ? [3, 10] : [],
          );
        });
      }
  }
  if (profiles.includes("live")) {
    const profile = catalog.profiles.live;
    for (const client of ports)
      for (const server of ports) {
        const name = "live/" + client + "-to-" + server + ".json";
        assert(!required.has(name), "ambiguous pairing");
        required.set(name, (r) => {
          assert.equal(r.case, profile.case);
          assert.equal(r.digest, catalog.inputs["live/case.json"]);
          assert.deepEqual(r.roles, { client, server });
          assert.equal(r.crash, true);
          assert.equal(r.steps.length, profile.steps);
          assert.equal(Object.keys(r.controls).length, 13);
          assert.equal(transport(r.wire), null);
          assert.equal(r.participants.client.signaturePolicy, "enforce");
          assert.equal(r.participants.server.signaturePolicy, "enforce");
          const final = r.steps.at(-1).channels;
          assert.equal(idle(final.client), null);
          assert.equal(idle(final.late), null);
          assert.equal(idle(final.server, 2), null);
          assert.equal(compareCursors(final), null);
        });
      }
  }
  const count = required.size;
  for (const check of index.checks) {
    assert.equal(check.status, "PASS");
    assert.ok(check.evidence.length);
    for (const e of check.evidence) {
      assert.equal(e.status, "PASS");
      const validate = required.get(e.file);
      assert.ok(validate, "unexpected evidence " + e.file);
      const data = read(dirname(file), e.file);
      assert.equal(hash(data), e.sha256, "changed evidence " + e.file);
      const result = JSON.parse(data);
      assert.equal(result.status, "PASS");
      validate(result);
      required.delete(e.file);
    }
  }
  assert.equal(
    required.size,
    0,
    "missing reports " + [...required.keys()].join(", "),
  );
  return count;
}

if (import.meta.main) {
  const { values } = parseArgs({
    options: {
      kit: { type: "string" },
      expected: { type: "string" },
      report: { type: "string" },
    },
  });
  assert.ok(
    values.kit || values.report,
    "provide --kit DIRECTORY or --report RESULT",
  );
  assert.ok(
    values.expected === undefined || values.kit,
    "--expected requires --kit",
  );
  if (values.kit)
    console.log("Verified kit", checkKit(resolve(values.kit), values.expected));
  if (values.report)
    console.log("Verified", checkReport(resolve(values.report)), "reports");
}
