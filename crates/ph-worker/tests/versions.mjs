// Two versions of the deployment at once, and the way back to an earlier one.
//   node crates/ph-worker/tests/versions.mjs
import assert from "node:assert/strict";
import { check, CREATE, finish, OPEN, renown, until } from "./harness.mjs";

const JSON_BODY = { "content-type": "application/json" };
const OLD = { "x-test-front": "0" };

await renown(async (url, address, _, { first }) => {
  const settings = {
    node: { examples: true, renown: { source: "rest", url } },
    authorization: { policy: "DOCUMENT_PERMISSIONS", admins: [address] },
  };
  const authorization = await first.token(3600);
  await check(
    "The Worker in front of the version before",
    settings,
    async (host) => {
      host.headers = { authorization, ...OLD };
      const id = await host.create();
      await host.edit(id, "Through the old one");

      // An event stream ends in the Worker in front.
      const stop = new AbortController();
      const stream = await host.fetch("/graphql/stream", {
        method: "POST",
        headers: { ...JSON_BODY, accept: "text/event-stream" },
        body: JSON.stringify({
          query: "subscription { documentChanges { documents { name } } }",
        }),
        signal: stop.signal,
      });
      assert.equal(stream.status, 200);
      let text = "";
      const reads = (async () => {
        const decoder = new TextDecoder();
        for await (const block of stream.body)
          text += decoder.decode(block, { stream: true });
      })().catch(() => {});
      await until("an event", async () => {
        await host.edit(id, "An event");
        return text.includes("documentChanges");
      });
      stop.abort();
      await reads;

      // The bytes of a file go through the Worker in front.
      const data = Buffer.alloc(100_000, "a file ");
      const reserved = await host.fetch("/attachments/reservations", {
        ...{ method: "POST", headers: JSON_BODY },
        body: JSON.stringify({ fileName: "a.txt", mimeType: "text/plain" }),
      });
      assert.equal(reserved.status, 201);
      const { reservationId } = await reserved.json();
      const path = `/attachments/reservations/${reservationId}`;
      const put = { method: "PUT", body: data };
      const stored = await host.fetch(path, put);
      assert.equal(stored.status, 200, await stored.clone().text());
      const { hash } = await stored.json();
      const made = await host.query(
        `mutation { Files { createDocument(name: "Files") { id } } }`,
      );
      const owner = made.Files.createDocument.id;
      await host.query(
        `mutation ($id: String!, $input: Files_AddFileInput!) {
          Files { addFile(documentIdOrSlug: $id, input: $input) { id } }
        }`,
        {
          id: owner,
          input: { name: "a.txt", attachment: `attachment://v1:${hash}` },
        },
      );
      const file = `/attachments/${hash}?documentId=${owner}`;
      const got = await host.fetch(file);
      assert.equal(got.status, 200, hash);
      assert.deepEqual(Buffer.from(await got.arrayBuffer()), data);

      // The new one finds everything, and shows nobody its own headers.
      host.headers = { authorization };
      assert.equal((await host.read(id)).name, "An event");
      const again = await host.fetch(file);
      assert.equal(again.status, 200);
      const own = [...again.headers.keys()].filter((name) =>
        /^ph-(calls|file|stream)$/.test(name),
      );
      assert.deepEqual(own, []);
      await again.arrayBuffer();

      // The old one passes this header on. An object refuses what it does not
      // know.
      const headers = { ...OLD, "ph-calls": "2" };
      const refused = await host.fetch("/ready", { headers });
      assert.equal(refused.status, 503);
      const { errors } = await refused.json();
      assert.equal(errors[0].extensions.code, "SERVER_UPDATES");
      // Nobody can send it through the new one.
      const ready = await host.fetch("/ready", {
        headers: { "ph-calls": "2" },
      });
      assert.equal(ready.status, 200);
    },
    first.secrets,
  );
});

await check("The store goes back", OPEN, async (host) => {
  const id = await host.create();
  await host.edit(id, "Kept");
  await host.server.stop();
  const disk = () =>
    host.databases((database) =>
      database.prepare("SELECT * FROM ph_store_kv").all(),
    );
  const before = disk();
  const to = Date.now();
  Object.assign(host.secrets, { PH_RETURN_TO: `${to}`, TEST_RECOVERY: "yes" });
  await host.start();
  for (const path of ["/ready", "/graphql", "/"]) {
    const answer = await host.fetch(path);
    assert.equal(answer.status, 503);
    const { extensions } = (await answer.json()).errors[0];
    assert.deepEqual(extensions, { code: "SERVER_RETURNS", to });
  }
  const { errors } = await host.ask(CREATE);
  assert.equal(errors[0].extensions.code, "SERVER_RETURNS");
  assert.equal(host.count(`next start: bookmark of ${to}`), 1);
  // The program never started, and nothing is different on the disk.
  assert.equal(host.count("start"), 0);
  await host.server.stop();
  assert.deepEqual(disk(), before);

  host.secrets.TEST_RECOVERY = "gone";
  await host.start();
  const answer = await host.fetch("/ready");
  const [{ message, extensions }] = (await answer.json()).errors;
  assert.equal(extensions.code, "SERVER_CANNOT_RETURN");
  assert.match(message, /no such moment/);
  await host.server.stop();

  // Another server has the store, so this one must not open its old state.
  const mark = (text) => host.databases((database) => database.exec(text));
  mark(
    `INSERT INTO ph_store_kv VALUES ('runtime.moved', 'store', 1, '{"to":"https://new.example"}')`,
  );
  host.secrets.TEST_RECOVERY = "yes";
  await host.start();
  const moved = await (await host.fetch("/ready")).json();
  assert.equal(moved.errors[0].extensions.code, "SERVER_CANNOT_RETURN");
  assert.match(moved.errors[0].message, /moved to https:\/\/new\.example/);
  await host.server.stop();
  mark("DELETE FROM ph_store_kv WHERE namespace='runtime.moved'");

  // The version that comes next has no such variable.
  delete host.secrets.PH_RETURN_TO;
  await host.start();
  assert.equal((await host.read(id)).name, "Kept");
});
finish();
