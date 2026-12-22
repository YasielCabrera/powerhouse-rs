// Assemble a self-contained copy of the public cases. No dependency tree,
// store, peer executable, report or local key belongs in this archive.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve, dirname } from "node:path";
import { parseArgs } from "node:util";
import { zipSync, unzipSync } from "fflate";
import Ajv from "ajv/dist/2020.js";
import formats from "ajv-formats";
import { buildSchema, parse, validate } from "graphql";
import { inventory, checkKit, checkReport, hash } from "../contracts/audit.mjs";
import { documentModels } from "../crates/ph-model-js/tests/fixtures/family.ts";

const { values } = parseArgs({
  options: { test: { type: "boolean" }, output: { type: "string" } },
});
const root = resolve(import.meta.dirname, "..");
const directory = mkdtempSync(join(tmpdir(), "ph-kit-"));
const kit = join(directory, "kit");
const unpacked = join(directory, "unpacked");
const get = (path) => readFileSync(join(root, path));
const json = (path) => JSON.parse(get("contracts/" + path));
const catalog = json("catalog.json");
const name = "powerhouse-contracts-" + catalog.version;
const exec = (args, success = true) => {
  const result = spawnSync(process.execPath, args, {
    encoding: "utf8",
    cwd: root,
    timeout: 120000,
  });
  if (result.error) throw result.error;
  assert.equal(
    result.status === 0,
    success,
    [result.stdout, result.stderr].join("\n"),
  );
  return result.stdout;
};
function put(dir, path, value) {
  const file = join(dir, path);
  mkdirSync(dirname(file), { recursive: true });
  writeFileSync(file, value, { flag: "wx" });
}
function compareDefinitions() {
  assert.deepEqual(
    json("definitions/quota.json"),
    JSON.parse(JSON.stringify(documentModels[0].definition)),
  );
  assert.deepEqual(
    json("v1/definition.json"),
    JSON.parse(get("crates/ph-examples/definitions/ledger.definition.json")),
  );
}
function verifyInterface() {
  const ajv = new Ajv({ allErrors: true, strict: false });
  formats(ajv);
  const ok = (schema, items) => {
    const validate = ajv.compile(json("schemas/" + schema + ".json"));
    for (const item of items)
      assert.ok(validate(item), JSON.stringify(validate.errors));
    assert(!validate({}), "empty " + schema + " accepted");
    return validate;
  };
  ok(
    "port",
    ["rust", "typescript"].map((n) => json("ports/" + n + ".json")),
  );
  ok(
    "operation",
    json("v1/ledger.json").envelopes.flatMap((e) =>
      e.operations.map((r) => r.operation),
    ),
  );
  const schema = buildSchema(
    get("crates/ph-api/schema/reactor.graphql").toString(),
  );
  const host = get("crates/ph-sync-graphql/src/lib.rs").toString();
  const operations = ["TOUCH", "PUSH"].map(
    (k) =>
      host.match(new RegExp("pub const " + k + ': &str = "([^"]+)";'))?.[1],
  );
  assert.ok(operations.every(Boolean), "missing GraphQL document");
  operations.push(
    get("crates/ph-sync-graphql/src/operations.graphql").toString(),
  );
  const body = operations.join("\n\n");
  assert.deepEqual(
    validate(schema, parse(body)).map((err) => err.message),
    [],
  );
  put(kit, "schemas/channel.graphql", body);
  return ok("result", []);
}
function assemble() {
  for (const path of [
    "catalog.json",
    "KIT.md",
    "driver.mjs",
    "run.mjs",
    "models.mjs",
    "live.mjs",
    "audit.mjs",
    "qualify.mjs",
    "live/relay.mjs",
    "live/observations.mjs",
    "ports/rust.json",
    "ports/typescript.json",
    "schemas/port.json",
    "schemas/operation.json",
    "schemas/result.json",
    ...Object.keys(catalog.inputs),
    ...Object.keys(json("v1/manifest.json").files).map((p) => "v1/" + p),
  ])
    put(kit, path, get("contracts/" + path));
  put(
    kit,
    "schemas/reactor.graphql",
    get("crates/ph-api/schema/reactor.graphql"),
  );
  put(kit, "schemas/LICENSE", get("crates/ph-api/schema/LICENSE"));
  for (const id of ["drive", "sprint"])
    put(
      kit,
      "definitions/" + id + ".json",
      get("crates/ph-examples/definitions/" + id + ".definition.json"),
    );
  compareDefinitions();
  const validateResult = verifyInterface();
  const files = inventory(kit);
  const manifest = Buffer.from(
    JSON.stringify(
      { format: "powerhouse.kit/1", version: catalog.version, files },
      null,
      2,
    ) + "\n",
  );
  put(kit, "inventory.json", manifest);
  const pin = checkKit(kit);
  const members = Object.fromEntries(
    [...Object.keys(files), "inventory.json"].map((path) => [
      name + "/" + path,
      readFileSync(join(kit, path)),
    ]),
  );
  const zip = zipSync(members, { level: 9, mtime: new Date(2000, 0, 1) });
  const dir = join(unpacked, name);
  for (const [file, data] of Object.entries(unzipSync(zip)))
    put(unpacked, file, data);
  assert.equal(checkKit(dir, pin), pin);
  return { dir, pin, zip, validateResult };
}
function exercise({ dir, pin, validateResult }) {
  const out = join(directory, "evidence");
  for (const tool of ["models", "live", "run"])
    exec([
      join(dir, tool + ".mjs"),
      "--selftest",
      ...(tool === "run" ? ["--bundle", join(dir, "v1")] : []),
    ]);
  exec([
    join(dir, "qualify.mjs"),
    "--profile",
    "model",
    "--port",
    join(dir, "ports/rust.json"),
    "--port",
    join(dir, "ports/typescript.json"),
    "--out",
    out,
  ]);
  const report = join(out, "result.json");
  const evidence = JSON.parse(readFileSync(report));
  assert.ok(validateResult(evidence), JSON.stringify(validateResult.errors));
  assert.equal(checkReport(report, dir), 6);
  const verified = exec([
    join(dir, "audit.mjs"),
    "--report",
    report,
    "--kit",
    dir,
    "--expected",
    pin,
  ]);
  assert.ok(verified.includes("Verified kit " + pin));
  assert.ok(verified.includes("Verified 6 reports"));
  exec(
    [join(dir, "audit.mjs"), "--kit", dir, "--expected", "0".repeat(64)],
    false,
  );
  const first = join(out, evidence.checks[0].evidence[0].file);
  writeFileSync(first, "{}\n");
  assert.throws(() => checkReport(report, dir), /changed evidence/);
  evidence.checks[0].evidence.shift();
  writeFileSync(report, JSON.stringify(evidence));
  assert.throws(() => checkReport(report, dir), /missing reports/);
  put(dir, "extra.txt", "Handoff drift");
  assert.throws(() => checkKit(dir, pin), /differ/);
  rmSync(join(dir, "extra.txt"));
  const path = join(dir, "models", "quota.json");
  writeFileSync(path, "{}\n");
  assert.throws(() => checkKit(dir, pin), /differ/);
  exec(
    [
      join(dir, "qualify.mjs"),
      "--profile",
      "model",
      "--port",
      join(dir, "ports/rust.json"),
    ],
    false,
  );
  rmSync(path);
  assert.throws(() => checkKit(dir, pin), /differ/);
  console.log(
    "PASS  Unpacked controllers, JSON and GraphQL schemas, model verification and drift rejection",
  );
}
try {
  const result = assemble();
  if (values.test) exercise(result);
  if (!values.test || values.output) {
    const dest = resolve(
      values.output ?? join(root, "target", "bundles", name + ".zip"),
    );
    mkdirSync(dirname(dest), { recursive: true });
    writeFileSync(dest, result.zip, { flag: "wx" });
    console.log(
      JSON.stringify(
        { archive: dest, sha256: hash(result.zip), inventory: result.pin },
        null,
        2,
      ),
    );
  }
} finally {
  rmSync(directory, { recursive: true, force: true });
}
