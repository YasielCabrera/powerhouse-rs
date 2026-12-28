import test from "node:test";
import assert from "node:assert/strict";
import { PGlite } from "@electric-sql/pglite";
import { memoryBytes } from "./bytes.mjs";
import { attachJournal, openJournal } from "./pglite.mjs";
import { appendFile, mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { randomBytes } from "node:crypto";
// The browser keeps the bytes in a database of its own.
const keptBytes = () => ({ ...memoryBytes(), volatile: false });
const load = async (session) => {
  const saved = await session.load();
  saved.data.records = await session.page("records", []);
  saved.data.events = await session.page("events", []);
  return saved;
};
test("PGlite commits are atomic, fenced and durable on reopen", async () => {
  const temp = await mkdtemp(join(tmpdir(), "ph-pglite-"));
  const directory = join(temp, "db");
  const bytes = keptBytes();
  let session;
  try {
    session = await openJournal({ directory, lock: false, bytes });
    const base = await session.load();
    assert.equal(base.position, "0");
    const body = '{"id":"d","n":1234567890123456789}';
    const delta = {
      head: "1",
      records: [["ns", "key", body]],
      events: [["1", "d", body]],
      forgotten: [],
      purged: [],
      validUntil: null,
    };
    assert.equal(await session.commit("0", delta), "1");
    await assert.rejects(session.commit("0", delta), /StorageFenceLost/);
    await assert.rejects(
      session.commit("1", { ...delta, validUntil: "1" }),
      /StorageFenceLost/,
    );
    await assert.rejects(
      session.commit("1", { ...delta, records: [["ns", "key", "wrong"]] }),
      /duplicate key/,
    );
    const saved = await load(session);
    // A load only has what is left.
    assert.deepEqual({ ...saved.data, forgotten: [] }, delta);
    const binary = {
      method: "store",
      hash: "test",
      header: { hash: "test", sizeBytes: 3 },
      content: new Uint8Array([22, 23, 24]),
    };
    await session.binary(binary);
    await assert.rejects(
      session.binary({ ...binary, hash: "corrupt" }),
      /InvalidAttachment/,
    );
    const controller = new AbortController();
    controller.abort();
    await assert.rejects(
      session.binary({ ...binary, signal: controller.signal }),
      /abort/i,
    );
    await assert.rejects(
      session.binary({ ...binary, validUntil: 1 }),
      /SessionExpired/,
    );
    assert.deepEqual(await bytes.keys(), ["test"]);
    await session.close();
    session = await openJournal({ directory, lock: false, bytes });
    assert.deepEqual(await load(session), saved);
    assert.deepEqual(await session.binary({ method: "info" }), {
      held: 1,
      bytesHeld: 3,
    });
    const file = await session.binary({ method: "get", hash: binary.hash });
    assert.deepEqual([...file.content], [22, 23, 24]);
    assert.deepEqual(file.header, binary.header);
    const replacement = await attachJournal(session.db);
    await assert.rejects(session.binary(binary), /StorageFenceLost/);
    await assert.rejects(
      session.commit("1", { ...delta, events: [] }),
      /StorageFenceLost/,
    );
    await replacement.commit("1", {
      ...delta,
      events: [],
      records: [],
      forgotten: [],
      purged: ["d"],
    });
    const after = await load(replacement);
    assert.deepEqual(after.data.events, []);
    assert.deepEqual(after.data.purged, ["d"]);
    replacement.detach();
  } finally {
    if (session && !session.db.closed) await session.close();
    await rm(temp, { recursive: true, force: true });
  }
});
test("the files of an earlier release move to their own store", async () => {
  const file = (n) => ({
    hash: "file-" + n,
    header: { hash: "file-" + n, sizeBytes: 2000 },
    content: new Uint8Array(randomBytes(2000)),
  });
  const earlier = [file(1), file(2), file(3)];
  const temp = await mkdtemp(join(tmpdir(), "ph-pglite-"));
  const directory = join(temp, "db");
  const bytes = keptBytes();
  const open = () => openJournal({ directory, lock: false, bytes });
  const has = async (session, file) => {
    const found = await session.binary({ method: "get", hash: file.hash });
    assert.deepEqual([...found.content], [...file.content]);
    assert.deepEqual(found.header, file.header);
  };
  let session;
  try {
    session = await open();
    await session.db.exec(
      "CREATE TABLE ph_binary(hash text PRIMARY KEY, header jsonb NOT NULL, content bytea NOT NULL)",
    );
    for (const { hash, header, content } of earlier)
      await session.db.query("INSERT INTO ph_binary VALUES ($1,$2,$3)", [
        hash,
        JSON.stringify(header),
        content,
      ]);
    await session.close();
    // The browser has space for one file.
    const { put } = bytes;
    let space = 1;
    const full = new Error("AttachmentStorageFull");
    bytes.put = async (...entry) => {
      if (space-- <= 0) throw full;
      return put(...entry);
    };
    const refused = Promise.withResolvers();
    const { warn } = console;
    console.warn = (text, error) => refused.resolve(error);
    session = await open();
    assert.equal(await refused.promise, full);
    console.warn = warn;
    assert.equal((await bytes.keys()).length, 1);
    for (const each of earlier) await has(session, each);
    assert.deepEqual(await session.binary({ method: "info" }), {
      held: 3,
      bytesHeld: 6000,
    });
    await assert.rejects(
      session.binary({ method: "store", ...file(4) }),
      /AttachmentStorageFull/,
    );
    // The browser needs no space for a file that it has.
    for (const each of earlier) {
      const kept = await session.binary({ method: "store", ...each });
      assert.deepEqual(kept.header, each.header);
    }
    await session.close();
    // Without a database for the bytes the table stays.
    session = await openJournal({ directory, lock: false });
    await session.moved;
    const count = "SELECT count(*)::int AS files FROM ph_binary";
    assert.equal((await session.db.query(count)).rows[0].files, 3);
    await session.close();
    // The next worker continues, and then the table is gone.
    bytes.put = put;
    session = await open();
    await session.moved;
    await session.close();
    session = await open();
    const { rows } = await session.db.query(
      "SELECT to_regclass('ph_binary') AS earlier",
    );
    assert.equal(rows[0].earlier, null);
    for (const each of earlier) await has(session, each);
  } finally {
    await session?.close();
    await rm(temp, { recursive: true, force: true });
  }
});
test("a file has its bytes and its header, or none of them", async () => {
  const temp = await mkdtemp(join(tmpdir(), "ph-pglite-"));
  const directory = join(temp, "db");
  const bytes = keptBytes();
  const open = () => openJournal({ directory, lock: false, bytes });
  const file = (hash) => ({
    method: "store",
    hash,
    header: { hash, sizeBytes: 3 },
    content: new Uint8Array(3),
  });
  let session;
  try {
    session = await open();
    await session.binary(file("complete"));
    await session.binary(file("without bytes"));
    await bytes.remove(["without bytes"]);
    await bytes.put("without header", new Uint8Array(3));
    await session.close();
    session = await open();
    assert.deepEqual(await bytes.keys(), ["complete"]);
    assert.equal((await session.binary({ method: "info" })).held, 1);
    const hash = "without bytes";
    assert.equal(await session.binary({ method: "stat", hash }), undefined);
  } finally {
    await session?.close();
    await rm(temp, { recursive: true, force: true });
  }
});
test("a removed file leaves no header and no bytes", async () => {
  const db = new PGlite();
  const bytes = keptBytes();
  const count = async (table) =>
    (await db.query(`SELECT count(*)::int AS n FROM ${table}`)).rows[0].n;
  const file = (hash) => ({
    method: "store",
    hash,
    header: { hash, sizeBytes: 3 },
    content: new Uint8Array(3),
  });
  // An earlier release kept the bytes in the database.
  await db.exec(
    "CREATE TABLE ph_binary(hash text PRIMARY KEY, header jsonb NOT NULL, content bytea NOT NULL)",
  );
  for (const hash of ["earlier", "earlier and kept"])
    await db.query("INSERT INTO ph_binary VALUES ($1,$2,$3)", [
      hash,
      JSON.stringify(file(hash).header),
      new Uint8Array(3),
    ]);
  const session = await attachJournal(db, undefined, bytes);
  try {
    for (const hash of ["gone", "again", "kept"])
      await session.binary(file(hash));
    const removed = ["gone", "again", "earlier", "never here"];
    const searching = Promise.withResolvers();
    const found = Promise.withResolvers();
    const removal = session.removeFiles(() => {
      searching.resolve();
      return found.promise;
    });
    await searching.promise;
    // Somebody attaches a file again during the search. It comes after it.
    const stat = { method: "stat", settled: true };
    const present = session.binary({ ...stat, hash: "gone" });
    const stored = session.binary(file("again"));
    found.resolve(removed);
    assert.deepEqual(await removal, removed);
    assert.equal(await present, undefined);
    await stored;
    assert.deepEqual((await bytes.keys()).sort(), ["again", "kept"]);
    assert.equal(await count("ph_files"), 2);
    assert.equal(await count("ph_binary"), 1);
    for (const hash of ["gone", "earlier"])
      assert.equal(await session.binary({ method: "get", hash }), undefined);
    // Its document can go while a file waits for its turn.
    const unwanted = new Error("AttachmentNotFound");
    const permit = async () => {
      throw unwanted;
    };
    await assert.rejects(session.binary({ ...file("gone"), permit }), unwanted);
    assert.equal(await count("ph_files"), 2);
    // A search that finds nothing or fails changes nothing.
    assert.deepEqual(await session.removeFiles(async () => []), []);
    const failure = new Error("StorageClosed");
    await assert.rejects(
      session.removeFiles(async () => {
        throw failure;
      }),
      failure,
    );
    await session.binary(file("after"));
    assert.equal(await count("ph_files"), 3);
    // A worker that lost the store removes nothing.
    const next = await attachJournal(db, undefined, bytes);
    await assert.rejects(
      session.removeFiles(async () => ["kept"]),
      /StorageFenceLost/,
    );
    assert.equal((await bytes.keys()).length, 3);
    next.detach();
  } finally {
    session.detach();
    await db.close();
  }
});
test("another copy of a file repairs one that nobody can read", async () => {
  const db = new PGlite();
  const bytes = keptBytes();
  const session = await attachJournal(db, undefined, bytes);
  const hash = "file";
  const header = { hash, sizeBytes: 3 };
  const content = new Uint8Array([1, 2, 3]);
  const { get } = bytes;
  const { warn } = console;
  console.warn = () => {};
  try {
    const store = () =>
      session.binary({ method: "store", hash, header, content });
    const read = () => session.binary({ method: "get", hash });
    await store();
    await bytes.remove([hash]);
    assert.equal(await read(), undefined);
    await store();
    assert.deepEqual((await read()).content, content);
    // The browser cannot read what it has.
    let damaged = true;
    const { put } = bytes;
    bytes.get = async (hash) => {
      if (damaged) throw new Error("NotReadableError");
      return get(hash);
    };
    bytes.put = async (...entry) => {
      damaged = false;
      return put(...entry);
    };
    assert.equal(await read(), undefined);
    await store();
    assert.deepEqual((await read()).content, content);
  } finally {
    console.warn = warn;
    session.detach();
    await db.close();
  }
});
test("unsupported schema fails without changing the owner", async () => {
  const db = new PGlite();
  try {
    const first = await attachJournal(db);
    await db.query("UPDATE ph_owner SET schema_version=77");
    await assert.rejects(attachJournal(db), /StorageSchemaMismatch/);
    assert.equal(
      (await db.query("SELECT owner FROM ph_owner")).rows[0].owner,
      first.owner,
    );
    first.detach();
  } finally {
    await db.close();
  }
});

test("the journal waits for the backing filesystem after SQL commit", async () => {
  const db = new PGlite();
  await db.waitReady;
  const session = await attachJournal(db);
  const original = db.fs.syncToFs.bind(db.fs);
  const transaction = db.transaction.bind(db);
  let changed = false,
    flushed = false;
  const barrier = Promise.withResolvers();
  const running = Promise.withResolvers();
  const completed = Promise.withResolvers();
  db.transaction = (callback) =>
    transaction(async (tx) => {
      const result = await callback(tx);
      changed = true;
      return result;
    });
  db.fs.syncToFs = async (...args) => {
    if (changed) {
      running.resolve("flushing");
      await barrier.promise;
      await original(...args);
      flushed = true;
      return;
    }
    return original(...args);
  };
  const delta = {
    head: "0",
    records: [["n", "key", "value"]],
    events: [],
    forgotten: [],
    purged: [],
  };
  const commit = session.commit("0", delta).then((position) => {
    completed.resolve("published");
    return position;
  });
  try {
    assert.equal(
      await Promise.race([running.promise, completed.promise, commit]),
      "flushing",
    );
    assert.equal(flushed, false);
    barrier.resolve();
    assert.equal(await commit, "1");
    assert.equal(flushed, true);
    changed = false;
    db.fs.syncToFs = async (...args) => {
      if (changed) throw new Error("storage interrupted");
      return original(...args);
    };
    await assert.rejects(session.commit("1", delta), /storage interrupted/);
  } finally {
    barrier.resolve();
    db.fs.syncToFs = original;
    await commit.catch(() => {});
    session.detach();
    await db.close();
  }
});
test("a receipt waits for a flush that starts after its commit", async () => {
  const db = new PGlite();
  await db.waitReady;
  const session = await attachJournal(db);
  const original = db.fs.syncToFs.bind(db.fs);
  const flushes = [];
  db.fs.syncToFs = () => {
    const flush = Promise.withResolvers();
    flushes.push(flush);
    return flush.promise;
  };
  const turn = () => new Promise((resolve) => setTimeout(resolve));
  try {
    const receipts = [];
    const receive = (name) => db.syncToFs().then(() => receipts.push(name));
    const running = receive("first");
    await turn();
    assert.equal(flushes.length, 1);
    // One more flush serves both of them.
    const waiting = [receive("second"), receive("third")];
    await turn();
    assert.deepEqual(receipts, []);
    flushes[0].resolve();
    await running;
    await turn();
    assert.deepEqual(receipts, ["first"]);
    assert.equal(flushes.length, 2);
    // A flush that fails is no receipt, and the next one runs again.
    flushes[1].reject(new Error("storage interrupted"));
    for (const receipt of waiting)
      await assert.rejects(receipt, /storage interrupted/);
    const again = receive("again");
    await turn();
    assert.equal(flushes.length, 3);
    flushes[2].resolve();
    await again;
    assert.deepEqual(receipts, ["first", "again"]);
  } finally {
    for (const flush of flushes) flush.resolve();
    db.fs.syncToFs = original;
    session.detach();
    await db.close();
  }
});
test("replaced copies of a record do not make its file grow", async () => {
  const session = await openJournal({ directory: "memory://", lock: false });
  try {
    // Random text, because the store compresses a record.
    const text = randomBytes(96 * 1024).toString("base64");
    for (let i = 0; i < 400; i++)
      await session.commit(String(i), {
        head: String(i + 1),
        records: [["ns", "key", JSON.stringify({ i, text })]],
        events: [],
        forgotten: [],
        purged: [],
        validUntil: null,
      });
    const { rows } = await session.db.query(
      "SELECT pg_relation_size(reltoastrelid)::int AS size FROM pg_class WHERE relname='ph_records'",
    );
    // 50 MiB were written. Between two cleanups, 16 MiB of them can stay.
    assert.ok(rows[0].size < 20 * 1024 * 1024, `${rows[0].size} bytes`);
  } finally {
    await session.close();
  }
});
test("a forgotten record leaves no row", async () => {
  const temp = await mkdtemp(join(tmpdir(), "ph-pglite-"));
  let session;
  try {
    session = await openJournal({ directory: join(temp, "db"), lock: false });
    await session.load();
    const names = [
      ["job", "a"],
      ["job", "b"],
      ["other", "a"],
    ];
    const delta = {
      head: "0",
      records: names.map((name) => [...name, "{}"]),
      forgotten: [],
      events: [],
      purged: [],
      validUntil: null,
    };
    await session.commit("0", delta);
    await session.commit("1", {
      ...delta,
      records: [["job", "c", "{}"]],
      forgotten: [
        ["job", "a"],
        ["job", "missing"],
      ],
    });
    const { data } = await load(session);
    assert.deepEqual(
      data.records.map(([namespace, key]) => [namespace, key]),
      [
        ["job", "b"],
        ["job", "c"],
        ["other", "a"],
      ],
    );
  } finally {
    await session?.close();
    await rm(temp, { recursive: true, force: true });
  }
});

test("records and history come in pages of a limited size", async () => {
  const session = await openJournal({ directory: "memory://", lock: false });
  try {
    const large = "x".repeat(9 * 1024 * 1024);
    const body = (i) => (i < 4 ? large + i : "small");
    const events = Array.from({ length: 5005 }, (_, i) => [
      String(i + 1),
      "d",
      body(i),
    ]);
    const records = events.map(([, , body], i) => [
      "ns" + (i % 2),
      String(i).padStart(5, "0"),
      body,
    ]);
    await session.commit("0", {
      head: String(events.length),
      records,
      events,
      forgotten: [],
      purged: [],
      validUntil: null,
    });
    const read = async (table, position) => {
      const pages = [];
      for (
        let page;
        (page = await session.page(
          table,
          pages.length ? position(pages.at(-1).at(-1)) : [],
        )).length;
      )
        pages.push(page);
      return [pages.map((page) => page.length), pages.flat()];
    };
    assert.deepEqual(await read("events", ([ordinal]) => [ordinal]), [
      [2, 2, 5000, 1],
      events,
    ]);
    records.sort(([a, x], [b, y]) => (a + x < b + y ? -1 : 1));
    // The large ones are the first two of each namespace.
    assert.deepEqual(
      await read("records", ([namespace, key]) => [namespace, key]),
      [[2, 2503, 2500], records],
    );
  } finally {
    await session.close();
  }
});
// A profile with 500 rows in this table. An earlier release deleted those from
// number 200 on, and did not store that the table became shorter.
async function withLostRows(table, { insert, deleted }, use) {
  const temp = await mkdtemp(join(tmpdir(), "ph-pglite-"));
  const directory = join(temp, "db");
  const text = randomBytes(1100).toString("base64");
  const inTable = `SELECT count(*)::int AS rows FROM ${table} TABLESAMPLE SYSTEM (100)`;
  const earlier = async (...commands) => {
    const db = new PGlite(directory);
    for (const command of commands) await db.exec(command);
    const { rows } = await db.query(
      `SELECT pg_relation_filepath('${table}') AS path, (${inTable}) AS rows`,
    );
    await db.close();
    return { rows: rows[0].rows, file: join(directory, rows[0].path) };
  };
  let session;
  try {
    session = await openJournal({ directory, lock: false });
    await session.close();
    const { file } = await earlier(
      `INSERT INTO ${table} SELECT ${insert},'${text}' FROM generate_series(0,499) n`,
      "CHECKPOINT",
    );
    const before = await readFile(file);
    await earlier(
      `DELETE FROM ${table} WHERE ${deleted}`,
      `VACUUM ${table}`,
      "CHECKPOINT",
    );
    const { size } = await stat(file);
    assert.ok(size < before.length);
    await appendFile(file, before.subarray(size));
    await use({
      earlier,
      async open(columns) {
        session = await openJournal({ directory, lock: false });
        const { rows } = await session.db.query(
          `SELECT ${columns} FROM ${table} TABLESAMPLE SYSTEM (100) ORDER BY 1`,
        );
        await session.close();
        return rows;
      },
    });
  } finally {
    if (session && !session.db.closed) await session.close();
    await rm(temp, { recursive: true, force: true });
  }
}
const records = {
  insert: "'ns','key-'||lpad(n::text,4,'0')",
  deleted: "key>='key-0200'",
  // One hundred of the deleted records are written again.
  again: `INSERT INTO ph_records
    SELECT 'ns','key-'||lpad(n::text,4,'0'),'new' FROM generate_series(200,299) n
    ON CONFLICT(namespace,key) DO UPDATE SET body=excluded.body`,
};
const names = (from, to) =>
  Array.from(
    { length: to - from },
    (_, n) => "key-" + String(from + n).padStart(4, "0"),
  );
const written = (rows) => rows.filter((row) => row.new).map(({ key }) => key);
test("deleted records that came back go again", () =>
  withLostRows("ph_records", records, async ({ earlier, open }) => {
    assert.ok((await earlier(records.again)).rows > 500);
    const found = await open("key,body='new' AS new");
    assert.deepEqual(
      found.map(({ key }) => key),
      names(0, 300),
    );
    assert.deepEqual(written(found), names(200, 300));
  }));
test("the later one of two records with the same key stays", () =>
  withLostRows("ph_records", records, async ({ earlier, open }) => {
    // The copy of the table has all rows in its primary key.
    const { rows } = await earlier(records.again, "VACUUM FULL ph_records");
    assert.ok(rows > 500);
    const found = await open("key,body='new' AS new");
    assert.equal(new Set(found.map(({ key }) => key)).size, found.length);
    assert.deepEqual(written(found), names(200, 300));
  }));
test("only the events of a purged document go when no index names them", () => {
  const events = {
    insert: "n,CASE WHEN n<200 THEN 'kept' ELSE 'other' END",
    deleted: "document_id='other'",
  };
  return withLostRows("ph_events", events, async ({ earlier, open }) => {
    // Nobody purged the document, so this is damage and stays as it is.
    const { rows } = await earlier();
    assert.ok(rows > 200);
    assert.equal((await open("ordinal")).length, rows);
    await earlier("INSERT INTO ph_purged VALUES ('other')");
    const found = await open("ordinal,document_id");
    assert.equal(found.length, 200);
    assert.ok(found.every((row) => row.document_id === "kept"));
  });
});
