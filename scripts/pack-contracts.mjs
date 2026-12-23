// Assemble a self-contained copy of the public cases. No dependency tree,
// store, peer executable, report or local key belongs in this archive. The
// same commit gives the same bytes on every system.
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { basename, join, resolve, dirname } from "node:path";
import { parseArgs } from "node:util";
import { zipSync, unzipSync } from "fflate";
import Ajv from "ajv/dist/2020.js";
import formats from "ajv-formats";
import { buildSchema, parse, validate } from "graphql";
import { inventory, checkKit, checkReport, hash } from "../contracts/audit.mjs";
import { documentModels } from "../crates/ph-model-js/tests/fixtures/family.ts";
import { Form } from "../interop/form.ts";
import { Reducers } from "../interop/reducers.ts";

const { values } = parseArgs({
  options: { test: { type: "boolean" }, output: { type: "string" } },
});
const root = resolve(import.meta.dirname, "..");
const directory = mkdtempSync(join(tmpdir(), "ph-kit-"));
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
  for (const [name, model] of Object.entries({
    form: Form,
    quota: documentModels[0],
    reducers: Reducers,
  }))
    assert.deepEqual(
      json("definitions/" + name + ".json"),
      JSON.parse(JSON.stringify(model.definition)),
    );
  assert.deepEqual(
    json("v1/definition.json"),
    JSON.parse(get("crates/ph-examples/definitions/ledger.definition.json")),
  );
}
function verifyInterface(kit) {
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
function assemble(work) {
  const kit = join(directory, work, "kit");
  const unpacked = join(directory, work, "unpacked");
  for (const path of [
    "catalog.json",
    "KIT.md",
    "driver.mjs",
    "run.mjs",
    "models.mjs",
    "operations.mjs",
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
  const validateResult = verifyInterface(kit);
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
  // The date has no time zone in a ZIP file, so every system writes this one.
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
  for (const tool of ["models", "operations", "live", "run"])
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
  const reports = catalog.profiles.model.cases.length * 2;
  assert.equal(checkReport(report, dir), reports);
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
  assert.ok(verified.includes("Verified " + reports + " reports"));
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
/** The digests in the form that `sha256sum --check` reads. */
const digests = ({ zip, pin }) =>
  `${hash(zip)}  ${name}.zip\n${pin}  ${name}/inventory.json\n`;

/** Two builds in other time zones, and no line ends of Windows. */
function rebuild({ zip }) {
  const zone = process.env.TZ;
  for (const [index, other] of [
    "Pacific/Kiritimati",
    "America/Los_Angeles",
  ].entries()) {
    process.env.TZ = other;
    const again = assemble("again-" + index);
    assert.equal(hash(again.zip), hash(zip), "another archive in " + other);
  }
  if (zone === undefined) delete process.env.TZ;
  else process.env.TZ = zone;
  for (const [file, data] of Object.entries(unzipSync(zip)))
    assert(!Buffer.from(data).includes("\r"), "CR in " + file);
  console.log("PASS  The same bytes in three builds");
}

function findBash() {
  if (process.platform !== "win32") return "bash";
  // The `bash` of Windows itself starts a Linux system. Use the one of Git.
  const git = spawnSync("git", ["--exec-path"], { encoding: "utf8" });
  return resolve(git.stdout.trim(), "../../../bin/bash.exe");
}
/** Run the commands of the guide against a local copy of the release. */
async function followGuide(result) {
  const guide = get("contracts/KIT.md").toString();
  const block = /<!-- download -->\n+```sh\n([^]+?)```/.exec(guide)?.[1];
  assert(block, "KIT.md has no download commands");
  const page = /^RELEASE=(https:\/\/\S+)$/m.exec(block)?.[1];
  assert(page, "KIT.md names no release page");
  assert(page.endsWith("/contracts-v" + catalog.version), "another tag");
  assert(block.includes("VERSION=" + catalog.version + "\n"));
  const files = {
    [name + ".zip"]: result.zip,
    [name + ".sha256"]: digests(result),
  };
  const server = createServer((request, response) => {
    const file = files[basename(request.url)];
    response.writeHead(file ? 200 : 404).end(file);
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  const local = `http://127.0.0.1:${server.address().port}`;
  // Older versions of macOS have only `shasum`, as the guide says.
  const shell = `command -v sha256sum > /dev/null || sha256sum() { shasum -a 256 "$@"; }
${block.replace(page, local)}`;
  const follow = async (folder) => {
    const cwd = join(directory, folder);
    mkdirSync(cwd);
    const child = spawn(findBash(), ["-c", shell], { cwd });
    let output = "";
    for (const stream of [child.stdout, child.stderr])
      stream.on("data", (data) => (output += data));
    const [code] = await once(child, "close");
    return { code, output };
  };
  try {
    const good = await follow("guide");
    assert.equal(good.code, 0, good.output);
    assert.match(good.output, new RegExp("Verified kit " + result.pin));
    // This archive unpacks, so only the digest can stop its code.
    files[name + ".zip"] = zipSync({
      ...unzipSync(result.zip),
      [name + "/audit.mjs"]: Buffer.from('console.log("changed code ran")'),
    });
    const refused = await follow("changed");
    assert.notEqual(refused.code, 0, refused.output);
    assert(!existsSync(join(directory, "changed", name)), "unpacked anyway");
    assert(!refused.output.includes("changed code ran"), refused.output);
  } finally {
    server.close();
  }
  console.log("PASS  The download and check commands of the guide");
}
/** Keep a file with the same bytes, and never replace another one. */
function save(file, data) {
  if (existsSync(file))
    assert(
      readFileSync(file).equals(Buffer.from(data)),
      file + " exists with other content. Select another --output",
    );
  else writeFileSync(file, data, { flag: "wx" });
}
try {
  const result = assemble("first");
  if (values.test) {
    rebuild(result);
    await followGuide(result);
    exercise(result);
  }
  if (!values.test || values.output) {
    assert(!values.output?.endsWith(".zip"), "--output names a folder");
    const folder = resolve(values.output ?? join(root, "target", "bundles"));
    mkdirSync(folder, { recursive: true });
    const archive = join(folder, name + ".zip");
    const checksums = join(folder, name + ".sha256");
    save(archive, result.zip);
    save(checksums, digests(result));
    console.log(
      JSON.stringify(
        {
          archive,
          sha256: hash(result.zip),
          inventory: result.pin,
          digests: checksums,
        },
        null,
        2,
      ),
    );
  }
} finally {
  rmSync(directory, { recursive: true, force: true });
}
