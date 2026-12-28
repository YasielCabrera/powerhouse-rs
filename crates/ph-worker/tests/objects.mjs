// Several objects that are one server: where a drive lives, a search over all
// of them, the groups and packages of the first one, and ends of either one.
//   node crates/ph-worker/js/build.mjs --examples
//   node crates/ph-worker/tests/objects.mjs
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import {
  actionSignerIdentity,
  headNewDocument,
} from "@powerhousedao/shared/document-model";
import { reactorDriveDocumentModelModule } from "@powerhousedao/reactor-drive";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import WebSocket from "ws";
import { archive } from "../../../interop/archive.mjs";
import { check, finish, LATER, OPEN, renown, until } from "./harness.mjs";
import { script } from "./packed.mjs";

const TWO = { PH_SWITCHBOARD_OBJECTS: "2" };
/** The objects by their names, for the requests that look inside. */
const OBJECTS = ["switchboard", "switchboard-2"];
const at = (drive) => ({ headers: { "drive-id": drive } });
const FIND = `query ($cursor: String) {
  findDocuments(search: { type: "lab/sprint" },
    paging: { limit: 100, cursor: $cursor }) {
    items { id } hasNextPage cursor
  }
}`;
const READ = `query ($id: String!) {
  document(identifier: $id) { document { id } }
}`;
const code = ({ errors }) => errors?.[0].extensions?.code;

/** A drive in each object. */
async function drives(host) {
  const found = [];
  await until("no drive in each object", async () => {
    const id = await host.drive();
    // The first one also asks the others.
    const { data } = await host.ask(READ, { id }, { object: OBJECTS[1] });
    found[data?.document ? 1 : 0] ??= id;
    return found[0] && found[1];
  });
  return found;
}
/** The objects have nothing to do and nothing open. */
const quiet = (host) =>
  until("the objects do not come to rest", async () => {
    for (const object of OBJECTS) {
      const { timers, alarm } = await host.usage(object);
      if (timers || (alarm && alarm < Date.now() + 60_000)) return false;
    }
    return true;
  });

await check("The object of a drive answers for it", OPEN, async (host) => {
  // The server had one object before, and keeps what it has.
  const old = await host.drive();
  host.secrets = { ...host.secrets, ...TWO };
  await host.restart();
  assert((await host.query(READ, { id: old })).document);
  const [near, far] = await drives(host);

  for (const drive of [near, far]) {
    const id = await host.create({ parent: drive });
    for (const init of [
      undefined,
      at(drive),
      { path: `/graphql?drive-id=${drive}` },
    ]) {
      await host.edit(id, "Edited", init);
      assert.equal((await host.read(id, init)).name, "Edited");
    }
    const link = await host.json(`/d/${drive}`);
    assert.equal(link.id, drive);
    assert.equal(new URL(link.graphqlEndpoint).search, `?drive-id=${drive}`);
  }
  // The header tests of interop/balancer.mjs.
  const elsewhere = await host.ask(READ, { id: near }, { object: OBJECTS[1] });
  assert.equal(code(elsewhere), "WRONG_OBJECT");
  const wrong = await host.ask("{ __typename }", {}, at("no-such-drive"));
  assert.equal(wrong.status, 421);
  assert.equal(wrong.error, "wrong-shard");
  // The client chooses the ID, and the drive is where its header leads.
  const create = `mutation ($document: JSONObject!) {
    createDocument(document: $document) { id }
  }`;
  for (let n = 0; n < 6; n++) {
    const versions = { "base-reducer": 3 };
    const module = reactorDriveDocumentModelModule;
    const document = headNewDocument(module, {}, "v2-required", versions);
    const upgrade = document.operations.document[1];
    upgrade.input.toVersion = upgrade.action.input.toVersion = 1;
    const { id } = document.header;
    const made = await host.query(create, { document }, n % 2 ? at(id) : {});
    assert.equal(made.createDocument.id, id);
    assert.equal(
      (await host.query(READ, { id }, at(id))).document.document.id,
      id,
    );
  }

  // A connection cannot move, so it needs the drive.
  const query = "subscription { documentChanges { documents { name } } }";
  const listen = (headers) =>
    host.fetch("/graphql/stream", {
      method: "POST",
      headers: {
        ...headers,
        accept: "text/event-stream",
        "content-type": "application/json",
      },
      body: JSON.stringify({ query }),
    });
  assert.match(await (await listen({})).text(), /DRIVE_NEEDED/);
  for (const [n, drive] of [near, far].entries()) {
    const answer = await listen({ "drive-id": drive });
    const socket = new WebSocket(
      `${host.url.replace("http", "ws")}/graphql/subscriptions?drive-id=${drive}`,
      "graphql-transport-ws",
    );
    const heard = [];
    socket.on("message", (data) => heard.push(String(data)));
    await new Promise((open, fail) =>
      socket.on("open", open).on("error", fail),
    );
    socket.send('{"type":"connection_init"}');
    await until("no answer", () => heard.length > 0);
    socket.send(
      JSON.stringify({ id: "1", type: "subscribe", payload: { query } }),
    );
    const id = await host.create({ parent: drive });
    let text = "";
    const reading = (async () => {
      for await (const part of answer.body) {
        text += Buffer.from(part);
        if (text.includes("Release")) return;
      }
    })();
    await until("no change arrived", async () => {
      await host.edit(id, `Change ${n}`);
      return heard.some((line) => line.includes("Release"));
    });
    await reading;
    socket.close();
  }

  // A push that is too large for the memory finds the object of its channel.
  const channel = `test-${far}`;
  const input = {
    id: channel,
    name: "Test",
    collectionId: `drive.main.${far}`,
    filter: { documentId: [], scope: [], branch: "main" },
    sinceTimestampUtcMs: "0",
  };
  const touch = `mutation ($input: TouchChannelInput!) {
    touchChannel(input: $input) { success }
  }`;
  assert((await host.query(touch, { input })).touchChannel.success);
  const push = `mutation ($envelopes: [SyncEnvelopeInput!]!) {
    pushSyncEnvelopes(envelopes: $envelopes)
  }`;
  const envelope = (id, bytes) => {
    const [document, time] = ["not-signed", new Date().toISOString()];
    const input = { name: "x".repeat(bytes) };
    const action = {
      ...{ id: "1", type: "SET_NAME", scope: "global" },
      ...{ timestampUtcMs: time, input },
    };
    const operation = {
      ...{ id: "1", index: 0, skip: 0, hash: "" },
      ...{ timestampUtcMs: time, action },
    };
    const context = {
      ...{ documentId: document, documentType: "lab/sprint" },
      ...{ scope: "global", branch: "main", ordinal: 1 },
    };
    const operations = [{ operation, context }];
    return { type: "OPERATIONS", channelMeta: { id }, operations };
  };
  // Only the object with the channel looks at the operation, which is wrong.
  for (const bytes of [10, 2 ** 21]) {
    const send = async (id) => {
      const answer = await host.ask(push, { envelopes: [envelope(id, bytes)] });
      return JSON.stringify(answer);
    };
    assert.match(await send("nothing"), /Channel not found/);
    assert.match(await send(channel), /operation id mismatch/);
  }

  // Another drive can get a slug, and the Worker in front knew the old one.
  const slug = (id, slug) =>
    host.query(
      `mutation ($id: String!, $actions: [JSONObject!]!) {
        mutateDocument(documentIdentifier: $id, actions: $actions) { id }
      }`,
      { id, actions: [{ type: "SET_SLUG", scope: "header", input: { slug } }] },
    );
  const led = async () => (await host.fetch("/d/team")).json();
  await slug(near, "team");
  assert.equal((await led()).id, near);
  await slug(near, "");
  await until("the slug is not free", () =>
    slug(far, "team").then(
      () => true,
      () => false,
    ),
  );
  await until("the slug leads to the old drive", async () => {
    return (await led()).id === far;
  });

  // A backup of one object is not one of the server.
  const backup = await host.fetch("/operator/archive");
  assert.equal(code(await backup.json()), "OBJECT_NEEDED");
  const move = await host.fetch("/objects/2/operator/move");
  assert.equal(code(await move.json()), "CANNOT_MOVE");
  const init = { path: "/objects/2/graphql" };
  assert((await host.query(READ, { id: far }, init)).document);
  assert.equal(code(await host.ask(READ, { id: near }, init)), "WRONG_OBJECT");

  // With fewer objects, nobody would find some of the drives.
  host.secrets = { ...host.secrets, PH_SWITCHBOARD_OBJECTS: "1" };
  await host.restart().catch(() => {});
  assert.equal((await host.fetch("/ready")).status, 503);
  assert(host.count(/PH_SWITCHBOARD_OBJECTS is 1/));
});

await check(
  "A search has each document of all objects once",
  OPEN,
  async (host) => {
    const parents = await drives(host);
    const add = async (parent, count) => {
      const part = `Sprint { createDocument(name: "N", parentIdentifier: "${parent}") { id } }`;
      const ids = [];
      for (let left = count; left > 0; left -= 25) {
        const parts = Array.from({ length: Math.min(left, 25) }, (_, n) =>
          part.replace("createDocument", `d${n}: createDocument`),
        );
        const made = await host.query(`mutation { ${parts[0].slice(0, -1)}
          ${parts
            .slice(1)
            .map((part) => part.slice(9, -1))
            .join("\n")} } }`);
        ids.push(...Object.values(made.Sprint).map(({ id }) => id));
      }
      return ids;
    };
    const expected = (
      await Promise.all(parents.map((parent) => add(parent, 250)))
    ).flat();
    assert.equal(new Set(expected).size, 500);
    const [found, times] = [[], []];
    for (let cursor = null, more = true; more;) {
      const began = performance.now();
      const { findDocuments: page } = await host.query(FIND, { cursor });
      times.push(performance.now() - began);
      assert(page.items.length <= 100);
      found.push(...page.items.map(({ id }) => id));
      [cursor, more] = [page.cursor, page.hasNextPage];
      await Promise.all(parents.map((parent) => add(parent, 3)));
    }
    assert.equal(new Set(found).size, found.length);
    const all = new Set(found);
    assert.deepEqual(
      expected.filter((id) => !all.has(id)),
      [],
    );
    return `${times.length} pages, ${times.map(Math.round).join(", ")} ms`;
  },
  TWO,
);

await renown(async (url, _, authorization, { first }) => {
  const settings = {
    node: { examples: true, renown: { source: "rest", url } },
    server: { allowPublicOpen: true },
    authorization: { policy: "OPEN" },
  };
  await check(
    "The files of a document are in its object",
    settings,
    async (host) => {
      const [, far] = await drives(host);
      // The files of a document are in its object too.
      const made = await host.query(
        `mutation { Files { createDocument(name: "Files", parentIdOrSlug: "${far}") { id } } }`,
      );
      const document = made.Files.createDocument.id;
      const bytes = Buffer.from("a file of the far drive");
      const hash = createHash("sha256").update(bytes).digest("hex");
      const reserve = (body) =>
        host.fetch("/attachments/reservations", {
          method: "POST",
          headers: { authorization, "content-type": "application/json" },
          body: JSON.stringify({
            mimeType: "text/plain",
            fileName: "a.txt",
            ...body,
          }),
        });
      const refused = await reserve({});
      assert.equal(refused.status, 400);
      assert.equal(code(await refused.json()), "DRIVE_NEEDED");
      // More than the 16 KiB of an order, and less than the 64 KiB that the
      // server still reads of a refused body before it closes the connection.
      const large = await reserve({ rest: "x".repeat(2 ** 15) });
      assert.equal(code(await large.json()), "DRIVE_NEEDED");
      const reserved = await reserve({ documentId: document });
      assert.equal(reserved.status, 201);
      const { reservationId } = await reserved.json();
      const path = `/attachments/reservations/${reservationId}`;
      const stored = await host.fetch(path, {
        method: "PUT",
        body: bytes,
        headers: { authorization },
      });
      assert.equal(stored.status, 200, await (stored.ok || stored.text()));
      await host.query(
        `mutation { Files { addFile(documentIdOrSlug: "${document}", input: { name: "file", attachment: "attachment://v1:${hash}" }) { id } } }`,
      );
      const file = await host.fetch(
        `/attachments/${hash}?documentId=${document}`,
        { headers: { authorization } },
      );
      assert.equal(file.status, 200);
      assert.equal(await file.text(), String(bytes));
    },
    TWO,
  );
  await check(
    "A removed member loses access in both objects",
    settings,
    async (host) => {
      const [near, far] = await drives(host);
      const group = (
        await host.query(`mutation {
          createEmptyDocument(documentType: "powerhouse/reactor-group") { id }
        }`)
      ).createEmptyDocument.id;
      const member = (type) =>
        host.query(
          `mutation ($id: String!, $actions: [JSONObject!]!) {
            mutateDocument(documentIdentifier: $id, actions: $actions) { id }
          }`,
          {
            id: group,
            actions: [
              { type, scope: "global", input: { address: first.address } },
            ],
          },
        );
      await member("ADD_MEMBER");

      // The key of the server made the documents, so only it can protect them.
      const storage = new MemoryKeyStorage();
      await storage.saveKeyPair(JSON.parse(host.secrets.PH_RENOWN_PRIVATE_KEY));
      const keys = await new RenownCryptoBuilder()
        .withKeyPairStorage(storage)
        .build();
      const docs = [];
      for (const parent of [near, far]) {
        const id = await host.create({ parent });
        const [made] = await host.operations(id);
        const { user } = made.action.context.signer;
        const signer = new RenownCryptoSigner(keys, "Test", user);
        const grant = (id, principal, can, scope) => ({
          ...{ id, effect: "allow", description: "", principal },
          capability: { can, scope },
        });
        const own = {
          match: { eq: [{ attr: "subject.key" }, { lit: keys.did }] },
        };
        const action = {
          id: crypto.randomUUID(),
          type: "INITIALIZE_AUTH",
          scope: "auth",
          timestampUtcMs: new Date().toISOString(),
          input: {
            version: 1,
            grants: [
              grant("owner", own, "execute", "*"),
              grant("team", { group }, "read", "global"),
              grant("header", { group }, "read", "document"),
            ],
          },
        };
        const target = { documentId: id, branch: "main", scope: "auth" };
        const signature = await signer.signAction(action, target);
        action.context = {
          signer: { ...actionSignerIdentity(signer), signatures: [signature] },
        };
        // Nobody but the members can read the answer of the other mutation.
        await host.query(LATER, { id, actions: [action] });
        docs.push(id);
      }
      const reads = async (id) => {
        const init = { headers: { authorization } };
        const { data } = await host.ask(READ, { id }, init);
        return Boolean(data?.document);
      };
      for (const id of docs) {
        await until("still open", async () => {
          const { data } = await host.ask(READ, { id });
          return !data?.document;
        });
        assert(await reads(id));
      }

      const removal = async () => {
        const began = performance.now();
        await member("REMOVE_MEMBER");
        assert.equal(await reads(docs[0]), false);
        await until("still a member", async () => !(await reads(docs[1])), 5);
        const time = performance.now() - began;
        assert(time < 5000, `${time} ms`);
        await member("ADD_MEMBER");
        await until("no member again", () => reads(docs[1]), 5);
        return Math.round(time);
      };
      const times = [await removal()];
      for (const object of OBJECTS) {
        // The object ends right after the removal, and starts with old copies.
        await member("REMOVE_MEMBER");
        await host.fetch("/test/panic", { object });
        const began = performance.now();
        await until("still a member", async () => !(await reads(docs[1])), 5);
        assert.equal(await reads(docs[0]), false);
        times.push(Math.round(performance.now() - began));
        await member("ADD_MEMBER");
        await until("no member again", () => reads(docs[1]), 5);
      }

      // Without a request, no object asks another one, and both can sleep. The
      // timers of a program that ended would still count.
      await host.restart();
      for (const id of docs) assert(await reads(id));
      await quiet(host);
      const usage = () => Promise.all(OBJECTS.map((name) => host.usage(name)));
      const before = await usage();
      await delay(8000);
      for (const [n, { written, alarms }] of (await usage()).entries()) {
        assert.equal(written, before[n].written);
        assert.equal(alarms, before[n].alarms);
      }
      return `after ${times.join(", ")} ms, the last two with an end`;
    },
    TWO,
  );
});

const { manifest, files } = await script(
  "notes",
  "./interop/sprint.ts",
  "Sprint",
);
const { models } = JSON.parse(Buffer.from(manifest, "base64"));
const CODE = `export const Notes = () => ({
  name: "notes",
  sdl: "type Query { note(id: String!): String }",
  resolvers: { Query: { note: async (_, { id }, { clients }) =>
    (await clients.read.get(id)).state.global.name } },
});`;
const notes = archive(
  "@team/notes",
  {
    ...Object.fromEntries(
      Object.entries(files).map(([path, text]) => [
        path,
        Buffer.from(text, "base64"),
      ]),
    ),
    "code.mjs": CODE,
  },
  {
    models,
    extensions: [
      { kind: "subgraph", path: "code.mjs", export: "Notes", options: {} },
    ],
  },
);
await renown(async (url, admin, authorization) => {
  const settings = {
    node: { renown: { source: "rest", url } },
    authorization: { policy: "DOCUMENT_PERMISSIONS", admins: [admin] },
  };
  await check(
    "All objects have the packages of the first one",
    settings,
    async (host) => {
      host.headers = { authorization };
      const [near, far] = await drives(host);
      const uses = async (parent) => {
        const id = await host.create({ parent, ...at(parent) });
        await host.edit(id, "Shared");
        const query = "query ($id: String!) { note(id: $id) }";
        const init = { ...at(parent), path: "/graphql/notes" };
        await until("the package does not run", async () => {
          const { data } = await host.ask(query, { id }, init);
          return data?.note === "Shared";
        });
      };
      await assert.rejects(uses(far));
      await host.install(notes);
      await uses(near);
      await uses(far);
      await host.restart();
      await uses(far);
      await host.query(`mutation { Packages {
        uninstallPackage(name: "@team/notes")
      } }`);
      for (const parent of [near, far]) await assert.rejects(uses(parent));
      const backup = await host.fetch("/objects/2/operator/archive");
      assert.equal(backup.status, 200);
      assert((await backup.arrayBuffer()).byteLength > 1000);
      // An object that is new has them from its start.
      await host.install(notes);
      host.secrets = { ...host.secrets, PH_SWITCHBOARD_OBJECTS: "3" };
      await host.restart();
      const { extensions } = (
        await host.ask(READ, { id: near }, { object: "switchboard-3" })
      ).errors[0];
      assert.equal(extensions.code, "WRONG_OBJECT");
    },
    TWO,
  );
});
finish();
