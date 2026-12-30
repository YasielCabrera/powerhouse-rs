import init, {
  WorkerReactor,
} from "../../../target/browser/ph_connect_worker.js";
import { ReactorHost } from "../js/host.mjs";
import { ProfilePorts } from "../js/profile.mjs";
import { renownWallet, signerCredentials } from "../js/renown.mjs";
import { Sprint } from "../../../interop/sprint.ts";
import { Reducers } from "../../../interop/reducers.ts";
import { Sprint as EditedSprint } from "./edited-sprint.ts";
import { Album } from "./files-model.ts";
import { labDrive } from "../../../interop/drive.ts";
import { processorFactory } from "../../../interop/connect-processor.ts";
import { goalsFactory } from "../../../interop/connect-relational.ts";
import { loadRustModels } from "../../ph-model-wasm/js/model.mjs";

const ready = init();
const { searchParams } = new URL(location.href);
const namespace = searchParams.get("namespace") ?? "test";
const approval = Promise.withResolvers();
// As in a site with `rustRenown`.
const team = namespace.startsWith("team-");
// Each account has a store of its own.
const partitioned = namespace.startsWith("accounts-");
const authority = new URL("/graphql/renown", location.href).href;
const host = new ReactorHost({
  WorkerReactor,
  profiles: "onconnect" in self ? new ProfilePorts() : undefined,
  namespace,
  allowLocalPeer: ({ peerId, channelName }) =>
    namespace.startsWith("broker-") &&
    peerId === "reference" &&
    ["local", "raw"].includes(channelName),
  portInterval: 100,
  localAttachments: namespace.startsWith("broker-"),
  packages: (searchParams.get("packages") ?? "sprint")
    .split(",")
    .filter(Boolean),
  catalog: {
    sprint: { load: async () => ({ Sprint, labDrive, Reducers }) },
    edited: { load: async () => ({ Sprint: EditedSprint, labDrive }) },
    album: { load: async () => ({ Album }) },
    guest: {
      load: async () => ({
        guest: loadRustModels(
          new Uint8Array(await (await fetch("./board.wasm")).arrayBuffer()),
        ),
      }),
    },
  },
  queries: ["SELECT count(*)::int AS n FROM ph_events"],
  ...(namespace.startsWith("processor-")
    ? {
        processors: ["reader", "writer"].map((source) => ({
          name: source,
          revision: "v1",
          create: processorFactory,
          config: { source },
          allowDispatch: source === "writer",
        })),
      }
    : {}),
  ...(namespace.startsWith("ph-queries-")
    ? { processors: [{ name: "goals", revision: "v1", create: goalsFactory }] }
    : {}),
  allowAdmin: (method) =>
    method === "repair.resetChannel" ||
    (namespace.startsWith("processor-") &&
      ["processors.rerun", "catchUp.setPriority", "catchUp.sweepNow"].includes(
        method,
      )),
  ...(partitioned || namespace.startsWith("wallet-")
    ? {
        wallet: {
          partitioned,
          peers: ["/graphql/r", "/redirect"].map((path) => ({
            url: new URL(path, location.href).href,
          })),
          resolve: async ({ user, appKey }) => {
            const response = await fetch("/credentials", {
              method: "POST",
              body: JSON.stringify({ user, appKey }),
              redirect: "error",
            });
            return response.ok ? response.json() : null;
          },
        },
      }
    : team
      ? {
          wallet: {
            ...renownWallet({
              authority,
              peers: [{ url: "${origin}/graphql/r" }],
            }),
            partitioned: false,
          },
          signerCredentials: searchParams.has("unasked")
            ? undefined
            : signerCredentials({ switchboardUrl: authority }),
        }
      : {
          verifyIdentity: (user) =>
            user.address === "0x123" &&
            user.chainId === 1 &&
            user.networkId === "eip155",
        }),
  autoSync: false,
  approve: async ({ args }) => {
    if (args[2]?.[0]?.input?.goal === "Slow approval") await approval.promise;
    if (args[0] === "delayed") await new Promise((r) => setTimeout(r, 180));
    return args[0] !== "forbidden";
  },
});
// Leaves the journal as a purge received from another host would, after this
// worker stopped its reactor and before the next worker reads the journal. So
// this is a restart between purge and delivery.
function purgeAtClose(id, type) {
  const { journal } = host;
  const close = journal.close;
  journal.close = async () => {
    await purge(journal, id, type);
    await close.call(journal);
  };
}
async function purge(journal, id, type) {
  const action = {
    id: "purge-" + id,
    type: "PURGE_DOCUMENT",
    scope: "document",
    timestampUtcMs: "2026-03-01T00:00:00.000Z",
    input: { documentId: id, documentType: type, requestId: "test" },
  };
  await journal.transaction(async (tx) => {
    const { rows } = await tx.query(
      "UPDATE ph_owner SET head=head+1 WHERE owner=$1 RETURNING head::int",
      [journal.owner],
    );
    const value = {
      ordinal: rows[0].head,
      marker: {
        id: action.id,
        index: 0,
        skip: 0,
        hash: "",
        timestampUtcMs: action.timestampUtcMs,
        action,
      },
      sourcePeer: "another-host",
      collections: [id],
    };
    const record = { namespace: "reactor.purged", key: id, revision: 1, value };
    const key =
      btoa("main").replace(/=+$/, "") +
      ":" +
      btoa(id).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
    await tx.query(
      "DELETE FROM ph_records WHERE namespace IN ('reactor.head','reactor.view') AND key=$1",
      [key],
    );
    await tx.query("INSERT INTO ph_records VALUES ($1,$2,$3)", [
      record.namespace,
      id,
      JSON.stringify(record),
    ]);
    await tx.query("DELETE FROM ph_events WHERE document_id=$1", [id]);
    await tx.query("INSERT INTO ph_purged VALUES ($1)", [id]);
  });
}
// Replaces one record again and again without a cleanup, as releases before
// the cleanup did. The last value stays and must be valid.
async function fill({ copies, size, broken, space }) {
  if (space !== undefined) limitSpace(space);
  const record = (value) =>
    JSON.stringify({ namespace: "test", key: "fill", revision: 1, value });
  await host.journal.transaction(async (tx) => {
    for (let i = 0; i < copies; i++) {
      let text = "";
      while (text.length < size)
        text += btoa(
          String.fromCharCode(...crypto.getRandomValues(new Uint8Array(3072))),
        );
      await tx.query(
        "INSERT INTO ph_records VALUES ('test','fill',$1) ON CONFLICT(namespace,key) DO UPDATE SET body=excluded.body",
        [record(i === copies - 1 ? "" : text)],
      );
    }
    if (broken)
      await tx.query("INSERT INTO ph_records VALUES ('test','broken','{')");
  });
}
// Events of about 1.5 KB, until their table has this size. Every edit adds to
// this table. No Reactor can read them, so `mib: 0` removes them again.
async function grow({ mib }) {
  const { db } = host.journal;
  const { rows } = await db.query(
    "SELECT count(*)::int AS n FROM ph_events WHERE ordinal<0",
  );
  if (mib)
    await db.query(
      `INSERT INTO ph_events SELECT -n,'test',repeat(md5(n::text),45)
       FROM generate_series($1::int+1,$2::int) n`,
      [rows[0].n, mib * 640],
    );
  else await db.query("DELETE FROM ph_events WHERE ordinal<0");
  // PostgreSQL marks each new row when somebody first reads it, and then writes
  // its page once more. That is a cost of these rows, and not of a later edit.
  await db.query("SELECT count(body) FROM ph_events WHERE ordinal<0");
  await db.exec("CHECKPOINT");
}
// The memory of the worker, and what it wrote since the last question.
let written = 0;
const { put: store } = IDBObjectStore.prototype;
IDBObjectStore.prototype.put = function (value, ...key) {
  written += value.contents?.byteLength ?? value.byteLength ?? 0;
  return store.call(this, value, ...key);
};
async function measure() {
  const { FS, HEAPU8 } = host.journal.db.Module;
  // Several files can be parts of one buffer.
  const buffers = new Set([HEAPU8.buffer]);
  const collect = ({ mode, contents, mounted }) => {
    if (mounted) collect(mounted.root);
    else if (FS.isDir(mode)) Object.values(contents ?? {}).forEach(collect);
    else if (contents?.buffer) buffers.add(contents.buffer);
  };
  collect(FS.lookupPath("/").node);
  const database = [...buffers].reduce((sum, b) => sum + b.byteLength, 0);
  const { memory } = await ready;
  const { rows } = await host.journal.db.query(
    `SELECT to_regclass('ph_binary') IS NOT NULL AS moving,
     current_setting('shared_buffers') AS buffers,
     (SELECT coalesce(sum(octet_length(body)),0) FROM ph_events)::float8 AS events`,
  );
  const numbers = {
    ...rows[0],
    reactor: memory.buffer.byteLength,
    pglite: HEAPU8.byteLength,
    database,
    written,
  };
  written = 0;
  return numbers;
}
// Puts the first files where releases before the store of files had them.
async function asEarlier({ files }) {
  const { journal } = host;
  await journal.db.exec(
    "CREATE TABLE ph_binary(hash text PRIMARY KEY, header jsonb NOT NULL, content bytea NOT NULL)",
  );
  const { rows } = await journal.db.query(
    "SELECT hash FROM ph_files ORDER BY hash LIMIT $1",
    [files],
  );
  for (const { hash } of rows) {
    const { header, content } = await journal.binary({ method: "get", hash });
    await journal.transaction(async (tx) => {
      // PGlite makes a text for each byte of an array. With that, WebKit needs
      // up to 6 GB here and then ends the worker without a word.
      await tx.query("INSERT INTO ph_binary VALUES ($1,$2,decode($3,'hex'))", [
        hash,
        JSON.stringify(header),
        content.toHex(),
      ]);
      await tx.query("DELETE FROM ph_files WHERE hash=$1", [hash]);
    });
  }
  await journal.db.exec("CHECKPOINT");
}
// The rows of a table. With `cut` it is new, and loses the ones at its end while
// the clock stands still. Only the last write makes the file shorter.
async function rows({ cut }) {
  const { db } = host.journal;
  const { now } = Date;
  const started = now();
  Date.now = () => started;
  try {
    if (cut)
      for (const change of [
        "CREATE TABLE cut AS SELECT n,repeat(md5(n::text),40) AS text FROM generate_series(1,500) n",
        "VACUUM cut",
        "CHECKPOINT",
        "DELETE FROM cut WHERE n>200",
        "VACUUM cut",
        "CHECKPOINT",
      ])
        await db.exec(change);
  } finally {
    Date.now = now;
  }
  const { rows } = await db.query("SELECT count(*)::int AS rows FROM cut");
  return rows[0];
}
// How often this worker asked the browser for all files of a database.
const lists = new Map();
const { openKeyCursor } = IDBIndex.prototype;
IDBIndex.prototype.openKeyCursor = function (...args) {
  const { name } = this.objectStore.transaction.db;
  lists.set(name, (lists.get(name) ?? 0) + 1);
  return openKeyCursor.apply(this, args);
};
// Creates, renames and deletes files of the database. After each flush, the
// browser must have the same files as the memory.
async function compareFiles() {
  const { db } = host.journal;
  const statements = [
    "CREATE TABLE made AS SELECT repeat(md5(n::text),45) AS text FROM generate_series(1,5000) n",
    "CREATE TABLE kept AS SELECT * FROM made",
    "VACUUM FULL made",
    "CREATE INDEX kept_text ON kept(md5(text))",
    "CHECKPOINT",
    "DROP TABLE made",
    "UPDATE kept SET text='short'",
    "CHECKPOINT",
    "COPY kept TO '/tmp/kept'",
    "COPY kept TO '/tmp/kept'",
  ];
  const { FS } = db.Module;
  const [[name, browser]] = Object.entries(FS.filesystems.IDBFS.dbs);
  const [made, renamed] = [name + "/made", name + "/renamed"];
  const different = [];
  for (const change of [
    ...statements.map((sql) => () => db.exec(sql)),
    () => FS.writeFile(made, "text"),
    () => FS.writeFile(made, "more"),
    () => FS.rename(made, renamed),
    () => FS.truncate(renamed, 2),
    () => FS.writeFile(made, "over it"),
    () => FS.rename(made, renamed),
    () => {
      FS.unlink(renamed);
      FS.writeFile(renamed, "again");
    },
    () => FS.unlink(renamed),
  ]) {
    await change();
    // No other query runs until the end.
    await db.runExclusive(compareAll);
  }
  return { different, lists: lists.get(name) };
  async function compareAll() {
    await db.syncToFs();
    const answer = (request) =>
      new Promise((resolve, reject) => {
        request.onsuccess = () => resolve(request.result);
        request.onerror = () => reject(request.error);
      });
    const files = () =>
      browser.transaction("FILE_DATA").objectStore("FILE_DATA");
    const paths = new Set(await answer(files().getAllKeys()));
    const compare = async (path, node) => {
      const entry = await answer(files().get(path));
      paths.delete(path);
      let same = Number(entry?.timestamp) === Number(node.mtime);
      if (same && FS.isFile(node.mode)) {
        const parts = [...paths].filter((key) => key.startsWith(path + "\n"));
        const values = entry.contents ? [entry.contents] : [];
        for (const key of parts.sort()) {
          values.push(await answer(files().get(key)));
          paths.delete(key);
        }
        const stored = new Uint8Array(await new Blob(values).arrayBuffer());
        const bytes = FS.readFile(path);
        same =
          stored.length === bytes.length &&
          stored.every((byte, i) => byte === bytes[i]);
      }
      if (!same) different.push(path);
      if (FS.isDir(node.mode))
        for (const [name, child] of Object.entries(node.contents))
          await compare(path + "/" + name, child);
    };
    const root = FS.lookupPath(name).node;
    for (const [child, node] of Object.entries(root.contents))
      await compare(name + "/" + child, node);
    different.push(...paths);
  }
}
// The rows of a processor table of this size. With `refuse`, the browser refuses
// one write in the middle of a change, and the next change comes after it.
async function projection({ mib, refuse }) {
  const { db } = host.processors;
  if (refuse) {
    const change = (rows) =>
      db.exec(
        `UPDATE large SET text='changed' WHERE ctid=ANY(ARRAY(SELECT ctid FROM large WHERE text<>'changed' LIMIT ${rows})); CHECKPOINT`,
      );
    const { put } = IDBObjectStore.prototype;
    limitSpace(3);
    const error = await change(5000).then(() => undefined, String);
    IDBObjectStore.prototype.put = put;
    await change(1);
    return { error };
  }
  await db.query(
    `CREATE TABLE IF NOT EXISTS large AS
     SELECT repeat(md5(n::text),45) AS text FROM generate_series(1,${mib * 640}) n`,
  );
  const { rows } = await db.query(
    "SELECT count(*)::int AS rows, count(*) FILTER (WHERE text='changed')::int AS changed, pg_relation_size('large')::float8 AS size FROM large",
  );
  return rows[0];
}
// Refuses values as a browser without space does, until this worker ends.
function limitSpace(values, table) {
  const { put } = IDBObjectStore.prototype;
  IDBObjectStore.prototype.put = function (...entry) {
    if ((table && this.name !== table) || values-- > 0)
      return put.apply(this, entry);
    throw new DOMException("no space", "QuotaExceededError");
  };
}
// Never lets the browser finish the write that `last` chooses. So the worker
// ends in the middle of the change when its page closes.
function neverFinish(last) {
  const { put } = IDBObjectStore.prototype;
  IDBObjectStore.prototype.put = function (value, key) {
    const request = put.call(this, value, key);
    if (!last(this.name, String(key))) return request;
    const more = () => (this.count().onsuccess = more);
    more();
    new BroadcastChannel("test-held").postMessage("held");
    return request;
  };
}
// The first write of this table after the bytes of a file arrived.
function holdFile(table) {
  let arrived = false;
  neverFinish((name) => {
    arrived ||= name === "bytes";
    return arrived && name === table;
  });
}
if (searchParams.has("space")) limitSpace(Number(searchParams.get("space")));
if (searchParams.has("full")) limitSpace(0, searchParams.get("full"));
if (searchParams.has("free")) {
  const quota = Number(searchParams.get("free"));
  StorageManager.prototype.estimate = async () => ({ quota, usage: 0 });
}
if (searchParams.has("hold")) {
  // This number of parts and one more.
  let parts = Number(searchParams.get("hold"));
  neverFinish((_, key) => key.includes("\n") && parts-- === 0);
}
if (searchParams.has("hold-file")) holdFile(searchParams.get("hold-file"));
// What the pages of a test asked the Reactor for, and the size of the answers.
let tally = { calls: {}, bytes: 0 };
if (searchParams.has("tally")) {
  const { call } = host;
  host.call = async (id, method, args) => {
    const value = await call.call(host, id, method, args);
    tally.calls[method] = (tally.calls[method] ?? 0) + 1;
    tally.bytes += JSON.stringify(value ?? null).length;
    return value;
  };
}
// The numbers since the last question, once nothing runs any more.
async function count() {
  for (let calm = 0; calm < 5; calm = host.inflight.size ? 0 : calm + 1)
    await new Promise((resolve) => setTimeout(resolve, 20));
  const counted = tally;
  tally = { calls: {}, bytes: 0 };
  return counted;
}
async function open(port) {
  port.addEventListener("message", async (e) => {
    if (e.data?.k === "test-tally")
      port.postMessage({ k: "test-tallied", ...(await count()) });
    if (e.data?.k === "test-approve") approval.resolve();
    if (e.data?.k === "test-fill")
      await fill(e.data).then(
        () => port.postMessage({ k: "test-filled" }),
        (error) => port.postMessage({ k: "test-filled", error: String(error) }),
      );
    if (e.data?.k === "test-grow") {
      await grow(e.data);
      port.postMessage({ k: "test-grown" });
    }
    if (e.data?.k === "test-earlier") {
      await asEarlier(e.data);
      port.postMessage({ k: "test-is-earlier" });
    }
    if (e.data?.k === "test-projection")
      port.postMessage({ k: "test-projected", ...(await projection(e.data)) });
    if (e.data?.k === "test-rows")
      port.postMessage({ k: "test-counted", ...(await rows(e.data)) });
    if (e.data?.k === "test-files")
      port.postMessage({ k: "test-compared", ...(await compareFiles()) });
    if (e.data?.k === "test-measure")
      port.postMessage({ k: "test-measured", ...(await measure()) });
    if (e.data?.k === "test-purge") {
      purgeAtClose(e.data.id, e.data.type);
      port.postMessage({ k: "test-purged" });
    }
    if (e.data?.k === "test-stop") {
      await host.close();
      self.close();
    }
  });
  await ready;
  host.connect(port);
}
if ("onconnect" in self) self.onconnect = (e) => open(e.ports[0]);
else
  self.onmessage = (e) => {
    if (e.ports[0]) open(e.ports[0]);
  };
