// A store moves from a native server into a Worker and back, over the network
// and in parts. Kills, lost answers and wrong archives do not change what
// arrives, and nothing runs before the store is complete.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/archive.mjs
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import {
  cpSync,
  globSync,
  mkdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { gunzipSync, gzipSync } from "node:zlib";
import { report } from "../js/numbers.mjs";
import {
  check,
  EDIT,
  finish,
  Native,
  pack,
  rename,
  renown,
  until,
} from "./harness.mjs";

const ROUTE = "/operator/archive";
const root = fileURLToPath(new URL("../../../", import.meta.url));
const sha256 = (data) => createHash("sha256").update(data).digest();

/** Runs `ph-rs` for the administrator of a server, or without a server. */
async function command(server, ...args) {
  const env = { ...process.env, TOKEN: server?.headers.authorization };
  for (const name of Object.keys(env)) if (/^PH_/.test(name)) delete env[name];
  if (server) args.push("--url", server.url, "--token-env", "TOKEN");
  const program = join(root, "target/debug/ph-rs");
  const { stdout, stderr } = await promisify(execFile)(program, args, { env });
  return { ...JSON.parse(stdout), stderr };
}

/** The lines of an archive, without their ends. */
const lines = (file) =>
  gunzipSync(readFileSync(file)).toString().split("\n").slice(0, -1);
/** Parts with this many lines. Each one has the number of the lines before it
 * and their digest, as the documentation of the format says. */
function parts(all, count) {
  const found = [];
  let digest = Buffer.alloc(32);
  for (let position = 0; position < all.length; position += count) {
    const some = all.slice(position, position + count);
    const data = gzipSync(some.map((line) => line + "\n").join(""));
    found.push({ position, digest: digest.toString("hex"), data });
    for (const line of some)
      digest = sha256(Buffer.concat([digest, Buffer.from(line + "\n")]));
  }
  return found;
}
async function put(host, { position, digest, data } = {}, headers) {
  const query = data
    ? `?position=${position}&digest=${position ? digest : ""}`
    : "";
  const answer = await host.fetch(ROUTE + query, {
    method: "PUT",
    body: data,
    headers,
  });
  const body = await answer.json();
  const error = body.errors?.[0];
  return {
    ...{ status: answer.status, ...body },
    ...{ code: error?.extensions.code, message: error?.message },
  };
}
const ask = (host) => put(host).catch(() => ({}));
/** Makes a new Worker wait for its archive. */
async function begin(host) {
  const first = await put(host);
  assert.equal(first.code, "SERVER_RESTARTED", first.message);
  await until("the start for an archive", async () => {
    const { status, position } = await ask(host);
    return status === 200 && position === 0;
  });
}
/** Sends the parts from this position on, until the store is complete. */
async function send(host, all) {
  for (const part of all) {
    const answer = await put(host, part);
    assert.equal(answer.status, 200, answer.message);
    if (answer.head) return answer;
  }
  throw Error("the store is not complete");
}
/** An archive with more edits of this document. */
function longer(all, id, count) {
  const events = all.slice(0, -1).filter((line) => line.startsWith('{"event"'));
  const last = JSON.parse(
    events.findLast((line) => line.includes(id) && line.includes("RENAME_")),
  );
  const { end } = JSON.parse(all.at(-1));
  const more = Array.from({ length: count }, (_, n) => {
    const event = structuredClone(last.event);
    event.ordinal = end.head + n + 1;
    event.index += n + 1;
    event.operationId =
      n.toString(16).padStart(8, "0") + event.operationId.slice(8);
    return JSON.stringify({ event });
  });
  const at = all.findLastIndex((line) => line.startsWith('{"event"')) + 1;
  return closed([...all.slice(0, at), ...more, ...all.slice(at, -1)], {
    ...end,
    head: end.head + count,
    events: end.events + count,
  });
}
/** Adds the last line, with the digest of this content. */
function closed(all, end) {
  let digest = Buffer.alloc(32);
  for (const line of [...all, end.head])
    digest = sha256(Buffer.concat([digest, Buffer.from(line + "\n")]));
  return [
    ...all,
    JSON.stringify({ end: { ...end, sha256: digest.toString("hex") } }),
  ];
}

/** What each server writes for itself. */
const OWN = [
  "$ph/lease",
  "$ph/lease-length",
  "attachments.compared",
  "attachments.names",
  "attachments.names.position",
  "attachments.references",
  "host.secrets.v1.check",
  "runtime.checked",
  "runtime.duties",
  "runtime.segments",
  "runtime.used-models",
  "sync.drive",
  "sync.manifest",
  "sync.sweep",
];
/** Everything in an archive that a move must keep. */
function content(file, besides) {
  const all = lines(file)
    .slice(1, -1)
    .map((line) => JSON.parse(line));
  const ignored = [...OWN, ...besides];
  return all.filter(({ record }) => !ignored.includes(record?.namespace));
}

/** The text of each line in its order, so that a difference is short. */
function same(file, other, besides = []) {
  const [a, b] = [file, other].map((file) => content(file, besides));
  const texts = new Set(a.map((line) => JSON.stringify(line)));
  const others = new Set(b.map((line) => JSON.stringify(line)));
  const lost = [...texts].filter((line) => !others.has(line));
  // The end of a clean-up.
  const added = [...others].filter(
    (line) =>
      !texts.has(line) && !line.includes('"namespace":"reactor.settings"'),
  );
  const short = (lines) => lines.slice(0, 5).map((line) => line.slice(0, 300));
  assert.deepEqual(short(lost), [], "the move lost something");
  assert.deepEqual(short(added), [], "the move added something");
}
/** What a server of this store announces to its peers. */
const announced = (file) =>
  lines(file)
    .map((line) => JSON.parse(line).record)
    .find((record) => record?.namespace === "sync.manifest")?.value.sequence;
/** What the server tells about its documents. */
async function answers(server, ids) {
  const found = [];
  for (const id of ids) {
    const query = `query ($id: String!) {
      document(idOrSlug: $id) { document { id name state revisionsList { scope revision } } childIds }
      documentOperations(filter: { documentId: $id }) { items { index skip hash timestampUtcMs } }
    }`;
    found.push(await server.ask(query, { id }));
  }
  const find = `{ findDocuments(search: { type: "lab/sprint" }) { items { id name } } }`;
  found.push(await server.ask(find));
  return found;
}
/** The database of the object as one file. The server must not run. */
function stored(host) {
  // The first use takes in the changes that are in another file.
  host.databases(() => []);
  return globSync("**/*.sqlite", { cwd: host.disk })
    .map((name) => join(host.disk, name))
    .find((path) => !path.includes("metadata"));
}
/** Files in a folder with their path. A bucket has no other separator. */
const inside = (folder) =>
  globSync("**/*", { cwd: folder })
    .filter((name) => statSync(join(folder, name)).isFile())
    .map((name) => name.replaceAll("\\", "/"));

await renown(async (url, address, _, { first, second }) => {
  const settings = {
    node: { examples: true, renown: { source: "rest", url } },
    authorization: { policy: "DOCUMENT_PERMISSIONS", admins: [address] },
  };
  const headers = { authorization: await first.token(3600) };
  const native = new Native(settings);
  const file = join(native.disk, "store.jsonl.gz");
  const digest = (note) => sha256(note).toString("hex");
  /** Stores a file and names it in a document. */
  const attach = async (server, note) => {
    const reserved = await server.fetch("/attachments/reservations", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ fileName: "note.txt", mimeType: "text/plain" }),
    });
    const { reservationId } = await reserved.json();
    const path = `/attachments/reservations/${reservationId}`;
    const stored = await server.fetch(path, { method: "PUT", body: note });
    assert.equal(stored.status, 200, await stored.text());
    const { Files } = await server.query(
      `mutation { Files { createDocument(name: "Files") { id } } }`,
    );
    const { id } = Files.createDocument;
    const add = `mutation { Files { addFile(documentIdOrSlug: "${id}", input: { name: "note", attachment: "attachment://v1:${digest(note)}" }) { id } } }`;
    await server.query(add);
    return id;
  };
  const attached = async (server, id, note) => {
    const path = `/attachments/${digest(note)}?documentId=${id}`;
    const answer = await server.fetch(path);
    assert.equal(answer.status, 200, await answer.clone().text());
    assert.equal(await answer.text(), note);
  };
  try {
    native.headers = headers;
    await native.start();
    const drive = await native.drive();
    const id = await native.create({ parent: drive });
    for (let n = 0; n < 10; n++) {
      const names = Array.from({ length: 50 }, (_, m) => rename(`${n} ${m}`));
      await native.edit(id, "Before");
      await native.query(EDIT, { id, actions: names.flat() });
    }
    const gone = await native.create();
    const remove = `mutation ($id: String!) { deleteDocument(identifier: $id) }`;
    await native.query(remove, { id: gone });
    const paper = await attach(native, "A file");
    const ids = [drive, id, gone, paper];
    const expected = await answers(native, ids);
    const saved = await command(native, "backup", file);
    assert.match(saved.stderr, /keep it private/);
    assert.match(saved.stderr, /files of 1 attachments are not in/);
    const all = lines(file);

    await Promise.all([
      check("A store goes there and back", settings, async (host) => {
        host.headers = headers;
        const restored = await command(host, "restore", file);
        assert.equal(restored.head, saved.head);
        assert.deepEqual(await answers(host, ids), expected);
        // The person copies the files as the command says.
        const [, place] = restored.stderr.match(/to `(files\/\w+\/)`/);
        const { bucket } = host.server;
        const files = join(native.disk, "data/attachments/content");
        for (const name of inside(files))
          await bucket.put({ object: `${place}content/${name}` }, [
            readFileSync(join(files, name)),
          ]);
        const back = join(host.disk, "back");
        mkdirSync(join(back, "attachments/content"), { recursive: true });
        const archive = join(back, "store.jsonl.gz");
        assert.equal((await command(host, "backup", archive)).head, saved.head);
        same(file, archive);
        // Peers can know a later manifest than an older copy has.
        assert(announced(archive) > announced(file));
        rmSync(archive);
        await attached(host, paper, "A file");

        // It goes on where the native server was. This file has a name that the
        // Worker gave to it.
        await host.edit(id, "In the Worker");
        const other = await attach(host, "Another file");
        const now = await answers(host, [...ids, other]);
        const { stderr } = await command(host, "backup", archive);
        assert(stderr.includes(`Copy everything from \`${place}\``), stderr);
        for (const name of bucket.names()) {
          const target = join(back, "attachments", name.slice(place.length));
          mkdirSync(dirname(target), { recursive: true });
          cpSync(bucket.path(name), target);
        }
        await host.server.stop();
        const database = stored(host);
        // The names of the bucket stay in the bucket.
        const names = ["attachments.places", "attachments.orders"];
        const exported = join(host.disk, "exported");
        cpSync(join(back, "attachments"), join(exported, "attachments"), {
          recursive: true,
        });
        cpSync(database, join(exported, "store.sqlite3"));
        for (const [name, from, files] of [
          ["archive", back, 2],
          ["database", exported, 2],
          ["file", database, 0],
        ]) {
          const data = join(host.disk, name);
          const local = ["--data-dir", data, "--examples"];
          const told = await command(undefined, "restore", from, ...local);
          assert.equal(told.attachments, files, name);
          assert.equal(told.missingAttachments, 2 - files, name);
          if (!files) continue;
          const copy = join(host.disk, name + "-copy");
          await command(undefined, "backup", copy, ...local);
          same(archive, join(copy, "store.jsonl.gz"), names);
          assert.notEqual(
            announced(join(copy, "store.jsonl.gz")),
            announced(archive),
          );
        }
        const last = new Native(settings);
        try {
          last.headers = headers;
          cpSync(join(host.disk, "archive"), join(last.disk, "data"), {
            recursive: true,
          });
          await last.start();
          assert.deepEqual(await answers(last, [...ids, other]), now);
          await attached(last, paper, "A file");
          await attached(last, other, "Another file");
        } finally {
          await last.close();
        }
      }),

      check("Kills, lost answers and wrong parts", settings, async (host) => {
        host.headers = headers;
        await begin(host);
        const small = parts(all, Math.ceil(all.length / 8));
        // Another archive came first, and its operator gave up.
        await put(host, parts(longer(all, id, 200), 300)[0]);
        for (const [n, part] of small.entries()) {
          if (n === small.length - 1) break;
          const now = { position: part.position, digest: part.digest };
          if (n) {
            const { position, digest } = await ask(host);
            assert.deepEqual({ position, digest }, now);
            const wrong = [
              { ...part, position: part.position + 1 },
              { ...part, digest: small[0].digest },
              small[n + 1],
            ];
            for (const part of wrong)
              assert.equal((await put(host, part)).code, "ARCHIVE_POSITION");
            const cut = part.data.subarray(0, part.data.length / 2);
            for (const data of [cut, Buffer.from("no archive")]) {
              const answer = await put(host, { ...part, data });
              assert.equal(answer.code, "BAD_USER_INPUT", answer.message);
            }
          }
          if (n % 3 === 1) {
            // The answer to this one never arrives.
            const lost = put(host, part).catch(() => {});
            await delay(n * 5);
            await host.server.stop();
            await lost;
            await host.start();
            if ((await ask(host)).position !== part.position) {
              const again = await put(host, part);
              assert.equal(again.code, "ARCHIVE_POSITION");
              continue;
            }
          }
          const answer = await put(host, part);
          assert.equal(answer.status, 200, answer.message);
          assert.equal(answer.position, small[n + 1].position);
        }

        // Nothing else runs meanwhile, and everybody learns why.
        assert.equal(await host.text("/health"), "OK");
        for (const path of ["/ready", "/graphql", ROUTE]) {
          const answer = await host.fetch(path);
          assert.equal(answer.status, 503);
          const [{ message, extensions }] = (await answer.json()).errors;
          assert.equal(extensions.code, "RESTORE_NOT_COMPLETE");
          assert.match(message, /restores an archive and has \d+ lines/);
        }
        assert.equal(host.count("alarm set"), 0);
        for (const [authorization, status] of [
          ["Bearer broken", 401],
          [undefined, 403],
          [await second.token(), 403],
        ])
          assert.equal(
            (await put(host, small[0], { authorization })).status,
            status,
          );

        // The command goes on where the parts ended.
        const done = await command(host, "restore", file);
        assert.match(
          done.stderr,
          new RegExp(`has ${small.at(-1).position} lines already`),
        );
        assert.deepEqual(await answers(host, ids), expected);
        const back = join(host.disk, "back.jsonl.gz");
        await command(host, "backup", back);
        same(file, back);

        // Nothing replaces a store with data.
        const refused = await put(host, small[0]);
        assert.deepEqual(
          [refused.status, refused.code],
          [409, "ARCHIVE_NOT_ACCEPTED"],
        );
        assert.equal(refused.errors[0].extensions.head, saved.head);
        await assert.rejects(
          command(host, "restore", file),
          /has data already/,
        );
        assert.deepEqual(await answers(host, ids), expected);
      }),

      check(
        "An archive that is not the one of the server",
        settings,
        async (host) => {
          host.headers = headers;
          // The packages of the deployment are no data.
          await host.supply([pack("@team/plain", "export {}")]);
          await begin(host);
          const change = (from, to) => {
            const at = all.findLastIndex((line) => line.includes(from));
            return all.toSpliced(at, 1, all[at].replace(from, to));
          };
          const end = JSON.parse(all.at(-1)).end;
          const without = all.toSpliced(all.length - 2, 1);
          const wrong = {
            "a changed line": change("Before", "Behind"),
            "a line less": without,
            "a wrong count": closed(without.slice(0, -1), end),
            "a later format": change('"version":2', '"version":3'),
            "a line after the end": [...all, all.at(-2)],
          };
          for (const [name, lines] of Object.entries(wrong)) {
            const [part] = parts(lines, lines.length);
            const answer = await put(host, part);
            assert.equal(
              answer.code,
              "BAD_USER_INPUT",
              `${name}: ${answer.message}`,
            );
            assert.equal((await host.fetch("/ready")).status, 503, name);
            // The command does not even send it.
            const path = join(host.disk, "wrong.jsonl.gz");
            writeFileSync(path, part.data);
            await assert.rejects(command(host, "restore", path), name);
          }
          // Also the file of its database is no backup.
          await host.server.stop();
          const data = join(host.disk, "data");
          await assert.rejects(
            command(undefined, "restore", stored(host), "--data-dir", data),
            /did not end/,
          );
          await host.start();
          // The right one still gets in, in one part, and the alarm starts it.
          await send(host, parts(all, all.length));
          assert.deepEqual(await answers(host, ids), expected);
        },
      ),

      check(
        "The memory does not grow with the archive",
        settings,
        async (host) => {
          host.headers = headers;
          const large = join(host.disk, "large.jsonl.gz");
          const count = 40_000;
          writeFileSync(
            large,
            gzipSync(longer(all, id, count).join("\n") + "\n"),
          );
          // Other requests go on meanwhile.
          let longest = 0;
          const timed = async (...args) => {
            const [began, stop] = [performance.now(), new AbortController()];
            const asking = (async () => {
              while (!stop.signal.aborted) {
                const asked = performance.now();
                await host.text("/health").catch(() => {});
                longest = Math.max(longest, performance.now() - asked);
                await delay(5);
              }
            })();
            const told = await command(host, ...args).finally(() =>
              stop.abort(),
            );
            await asking;
            assert.equal(told.head, saved.head + count);
            return Math.round(performance.now() - began);
          };
          const restored = await timed("restore", large);
          const { memory: filled } = await host.usage();
          const read = await timed("backup", join(host.disk, "back.jsonl.gz"));
          const { memory, database } = await host.usage();
          same(large, join(host.disk, "back.jsonl.gz"));
          const mb = (bytes) => (bytes / 2 ** 20).toFixed(1) + " MB";
          report(
            `${count} operations, ${mb(database)}: restored in ${restored} ms, read in ${read} ms, memory ${mb(filled)} and ${mb(memory)}, longest other request ${Math.round(longest)} ms`,
          );
          assert(memory < 40 * 2 ** 20, mb(memory));
        },
      ),
    ]);
  } finally {
    await native.close();
  }
});
finish();
