// The stores of a TypeScript server move to a Rust server. The original packages
// write them: two PGlite folders, or one PostgreSQL database when a URL is
// given. The Rust server then uses the same database.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { gunzipSync } from "node:zlib";
import { requestStop } from "@powerhousedao/host-core";
import { Kysely, PostgresDialect } from "kysely";
import pg from "pg";
import { fingerprint, inOrder } from "./earlier-desktop.mjs";
import { treeOf, treeQuery } from "./earlier-drive.mjs";
import {
  featureFlags,
  owner,
  reader,
  writeServerStore,
} from "./server-store.mjs";

const [url] = process.argv.slice(2);
const root = mkdtempSync(join(tmpdir(), "ph-server-import-"));
const folder = join(root, "old server", ".ph");
const data = join(root, "data");
const board = join(root, "board");
const settings = join(root, "team.json");
const env = { ...process.env, PH_OLD_DATABASE: url ?? "" };
const run = async (program, args) => {
  const { stdout, stderr } = await promisify(execFile)(program, args, {
    env,
    timeout: 60000,
    maxBuffer: 64 * 1024 * 1024,
  }).catch((error) => {
    throw Error(error.stderr || error.message);
  });
  // `doctor` compares the hashes of the imported operations.
  assert.doesNotMatch(stderr, /saved hash/);
  return JSON.parse(stdout);
};
const ph = (...args) => run("target/debug/ph-rs", args);
/** The records in the archive of a backup. */
const recordsOf = (backup) =>
  gunzipSync(readFileSync(join(backup, "store.jsonl.gz")))
    .toString()
    .trimEnd()
    .split("\n")
    .map((line) => JSON.parse(line).record)
    .filter(Boolean);
const server = [
  ...["--switchboard-config", settings, "--data-dir", data],
  ...["--package", join(board, "powerhouse.json")],
];
const source = url
  ? [
      "--from-env",
      "PH_OLD_DATABASE",
      "--attachments",
      join(folder, "attachments"),
    ]
  : ["--from", folder];
const command = ["import-server", ...source];
const move = (...args) => ph(...server, ...command, ...args);
const query = async (sql) => {
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  try {
    return (await client.query(sql)).rows;
  } finally {
    await client.end();
  }
};
const original = () =>
  url
    ? query(
        `SELECT (SELECT md5(string_agg(o::text,'' ORDER BY id)) FROM reactor."Operation" o) AS operations,
           (SELECT count(*) FROM reactor."DocumentSnapshot") AS documents`,
      )
    : fingerprint(folder);

let host;
try {
  let database;
  if (url) {
    const pool = new pg.Pool({ connectionString: url });
    database = new Kysely({ dialect: new PostgresDialect({ pool }) });
  }
  const store = await writeServerStore({ folder, database, count: 40 });
  await database?.destroy();
  const { ids, hashes } = store;
  const before = await original();
  writeFileSync(
    settings,
    JSON.stringify({
      node: {
        documentDrive: true,
        examples: true,
        leaseMs: 3000,
        protocol: { featureFlags },
        ...(url && {
          postgresEnv: "PH_OLD_DATABASE",
          allowTypescriptDatabase: true,
        }),
      },
      authorization: { policy: "OPEN" },
    }),
  );
  const wasm =
    "target/wasm32-unknown-unknown/release/examples/board_model.wasm";
  const name = ["--name", "@team/board", "--version", "1.0.0"];
  await ph("package", "export-npm", wasm, board, ...name);

  // The server still runs.
  if (url) {
    const client = new pg.Client({
      connectionString: url,
      application_name: "switchboard",
    });
    await client.connect();
    await assert.rejects(move(), /switchboard[^]*Stop the TypeScript server/);
    await client.end();
  } else {
    const lock = join(folder, "reactor-storage.lock");
    const running = { pid: process.pid, startedAt: "", command: "" };
    writeFileSync(lock, JSON.stringify(running));
    await assert.rejects(move(), /TypeScript server still runs/);
    rmSync(lock);
  }
  // A configured drive also turns on the model of the drives.
  const { node: options, ...others } = JSON.parse(readFileSync(settings));
  const { documentDrive, ...implied } = options;
  assert(documentDrive);
  const second = join(root, "implied.json");
  implied.drives = [{ slug: "home" }];
  writeFileSync(second, JSON.stringify({ ...others, node: implied }));
  const plan = await ph(
    ...server.map((value) => (value === settings ? second : value)),
    ...command,
    "--check",
  );
  const reasons = Object.fromEntries(
    plan.skipped.map((item) => [item.id, item.reason]),
  );
  assert.deepEqual(
    Object.keys(reasons).sort(),
    [
      ...[ids.memo, ids.earlier, ids.design, ids.broken, ids.dependent],
      ids.bare,
    ].sort(),
  );
  assert.match(reasons[ids.bare], /no files or folders[^]*relationships/);
  assert.match(reasons[ids.memo], /no document model/);
  assert.match(reasons[ids.design], /design of a document model/);
  const design = plan.skipped.find(({ id }) => id === ids.design);
  assert.deepEqual(
    [design.name, design.type],
    ["Invoice", "powerhouse/document-model"],
  );
  assert.match(reasons[ids.broken], /differs from the original/);
  assert.match(reasons[ids.dependent], /differs from the original/);
  assert.match(reasons[ids.earlier], /earlier document format/);
  const count = store.documents.length + 40 + 2;
  assert.deepEqual(
    [plan.written, plan.documents, plan.erased],
    [false, count, 1],
  );
  assert.match(plan.manual.join("\n"), /lab-reports[^]*lab_reports/);
  const remotes = Object.fromEntries(plan.remotes.map((r) => [r.name, r]));
  assert.deepEqual(remotes.partner.peer, {
    id: "typescript-channel-partner",
    url: "https://partner.example/graphql",
    drive: ids.team,
    branch: "main",
    documents: [ids.child],
    scopes: ["global", "document"],
    authenticated: false,
    audience: null,
    attachments: "auto",
    intervalMs: 9000,
    allowInsecureHttp: false,
  });
  assert.deepEqual(remotes.partner.notKept, [
    "user and password of url",
    "query of url",
    "headers",
    "requestTimeoutMs",
    "retryBaseDelayMs",
  ]);
  assert.equal(remotes.neighbor.peer.intervalMs, 2000);
  assert.match(
    remotes.neighbor.notKept.join("\n"),
    /pollIntervalMs[^]*allowInsecureHttp/,
  );
  assert(!remotes.branch.peer);
  assert.match(remotes.branch.reason, /did not move/);
  assert.doesNotMatch(JSON.stringify(plan), /hidden/);
  assert(!existsSync(data));
  if (url) {
    const tables = `SELECT count(*)::int AS n FROM pg_class WHERE relname LIKE 'ph\\_store%'`;
    assert.equal((await query(tables))[0].n, 0);
  }
  assert.deepEqual(await original(), before);
  console.log(
    "PASS the check named each document that cannot move, with its reason, and wrote nothing",
  );

  // The first run stops in the middle.
  const child = spawn("target/debug/ph-rs", [...server, ...command], {
    env,
    stdio: ["ignore", "ignore", "pipe"],
  });
  const ended = once(child, "close");
  for await (const line of createInterface({ input: child.stderr }))
    if (line.includes("documents")) {
      child.kill("SIGKILL");
      break;
    }
  await ended;
  assert.notEqual(child.exitCode, 0);
  const report = await move();
  assert.deepEqual(report.skipped, plan.skipped);
  assert.deepEqual(report.remotes, plan.remotes);
  assert.equal(report.documents + report.unchanged, count);
  assert(report.documents > 0 && report.unchanged > 0, JSON.stringify(report));
  assert.equal(report.rejectedOperations, 1);
  assert.deepEqual(
    report.attachments.missing.map(({ hash }) => hash),
    [hashes.lost],
  );
  // The settings accept the entry of a remote as it is.
  const connected = join(root, "connected.json");
  const peers = report.remotes.flatMap(({ peer }) => peer ?? []);
  peers[0].allowInsecureHttp = true;
  writeFileSync(
    connected,
    JSON.stringify({ ...JSON.parse(readFileSync(settings)), peers }),
  );
  const { head } = await ph(
    ...server.map((value) => (value === settings ? connected : value)),
    "doctor",
  );
  const again = await move();
  assert.deepEqual(
    ["documents", "erased", "permissions"].map((key) => again[key]),
    [0, 0, 0],
  );
  assert.equal(again.attachments.copied, 0);
  assert.equal(again.unchanged, count);
  assert.equal((await ph(...server, "doctor")).head, head);
  assert.deepEqual(await original(), before);
  console.log(
    "PASS a second run completed an import that stopped, a third one added nothing, and the TypeScript store did not change",
  );

  const file = join(data, "attachments/content", hashes.kept.slice(0, 2));
  assert.equal(
    createHash("sha256")
      .update(readFileSync(join(file, hashes.kept)))
      .digest("hex"),
    hashes.kept,
  );
  assert(
    !existsSync(
      join(
        data,
        "attachments/content",
        hashes.unused.slice(0, 2),
        hashes.unused,
      ),
    ),
  );
  mkdirSync(join(root, "backups"));
  const backup = join(root, "backups", "copy");
  assert.equal((await ph(...server, "backup", backup)).attachments, 1);
  const records = recordsOf(backup);
  const grants = Object.fromEntries(
    records
      .filter((row) => row.namespace === "switchboard.permissions")
      .map((row) => [row.key, row.value]),
  );
  const drives = Object.fromEntries(
    again.newDrives.map((drive) => [drive.earlierId, drive]),
  );
  const { office, studio } = drives;
  const granted = grants[ids.loose];
  assert.deepEqual(
    [granted.owner, granted.protected, granted.grants, granted.operations],
    [owner, true, { [reader]: "READ" }, { SET_GOAL: [reader] }],
  );
  assert.equal(granted.records[reader].grantedBy, owner);
  assert.deepEqual(grants[office.id].grants, { [reader]: "WRITE" });
  assert.equal(grants[ids.undone], undefined);
  console.log("PASS attachments and permissions arrived");

  host = spawn(
    "target/debug/ph-switchboard",
    [
      ...["--config", settings, "--data-dir", data],
      ...["--package", join(board, "powerhouse.json")],
      ...["--host", "127.0.0.1", "--port", "0"],
    ],
    { env, stdio: ["ignore", "pipe", "inherit"] },
  );
  const [line] = await once(createInterface({ input: host.stdout }), "line", {
    signal: AbortSignal.timeout(30000),
  });
  const ask = async (text, variables) => {
    const response = await fetch(JSON.parse(line).url + "/graphql/r", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query: text, variables }),
    });
    const { data: result, errors } = await response.json();
    assert(!errors, JSON.stringify(errors));
    return result;
  };
  const read = async (id) =>
    (
      await ask(
        "query($id:String!){document(identifier:$id){document{id name state} childIds}}",
        { id },
      )
    ).document;
  for (const { id, name: which, state } of store.documents)
    if (which !== "deleted") {
      const { document } = await read(id);
      assert.deepEqual(document.state.global, state, which);
    }
  assert.deepEqual((await read(ids.team)).childIds, [ids.child]);
  const nodes = (await read("office")).document.state.global.nodes;
  assert.deepEqual(
    nodes.map(({ id, name: title }) => [id, title]),
    [[ids.kept, "Kept"]],
  );
  const tree = await ask(treeQuery, { id: studio.id });
  assert.deepEqual(treeOf(tree), store.tree.nodes);
  // A server that ends by itself gives its lease back. Windows has no signal
  // for that.
  const closed = once(host, "close");
  assert(await requestStop(host.pid));
  assert.equal((await closed)[0], 0);
  host = undefined;

  for (const { id, name: which, history } of store.documents) {
    const rows = await ph(...server, "document", "history", id);
    if (which === "deleted") continue;
    assert.deepEqual(
      inOrder(rows.map((row) => row.operation ?? row)),
      history,
      which,
    );
  }
  assert(
    recordsOf(backup).some(
      (row) => row.namespace === "reactor.purged" && row.key === ids.erased,
    ),
  );
  console.log(
    "PASS drives, groups, undo, an upgrade, a protected document, links and an erased document have the same state hashes and signed history",
  );

  // A user deletes the new drive and gives its address to another document. A
  // later run names the drive and does the rest.
  await ph(...server, "document", "delete", office.id);
  for (const expected of [/was deleted/, /belongs to another document/]) {
    const last = await move();
    const { reason } = last.skipped.find(({ id }) => id === ids.office);
    assert.match(reason, expected);
    assert.deepEqual([last.documents, last.unchanged], [0, count - 1]);
    const slug = JSON.stringify({ slug: "office" });
    await ph(...server, "document", "apply", ids.undone, "SET_SLUG", slug);
  }
  console.log("PASS a drive that was deleted here did not stop a later import");
} finally {
  if (host) {
    const closed = once(host, "close");
    host.kill();
    await closed;
  }
  rmSync(root, { recursive: true, force: true, maxRetries: 5 });
}
process.exit(0);
