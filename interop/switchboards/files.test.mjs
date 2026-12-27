// Attached files, with plain requests and with the client of TypeScript.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { OPEN } from "../target.mjs";

const sha256 = (data) => createHash("sha256").update(data).digest("hex");
const root = fileURLToPath(new URL("../../", import.meta.url));
const send = (server, path, method, init) =>
  server.fetch("/attachments/" + path, { method, ...init });
async function reserve(server, { hash, size, ...init } = {}) {
  const answer = await send(server, "reservations", "POST", {
    ...init,
    headers: { "content-type": "application/json", ...init.headers },
    body: JSON.stringify({
      fileName: "résumé.bin",
      mimeType: "application/octet-stream",
      ...(hash && { clientHash: hash, sizeBytes: size }),
    }),
  });
  const text = await answer.text();
  return [
    answer.status,
    answer.status === 201 ? JSON.parse(text).reservationId : text,
  ];
}
const put = async (server, id, body) => {
  const answer = await send(server, `reservations/${id}`, "PUT", { body });
  return [answer.status, await answer.json().catch(() => ({}))];
};
/** A new document. */
const files = async (server, parent) =>
  (
    await server.query(
      `mutation ($parent: String) { Files { createDocument(name: "Files", parentIdentifier: $parent) { id } } }`,
      { parent },
    )
  ).Files.createDocument.id;
/** A script of the TypeScript packages, for this running server. */
async function script(name, running) {
  const child = spawn(
    process.execPath,
    [`interop/${name}`, JSON.stringify(running)],
    { cwd: root, stdio: ["ignore", "pipe", "pipe"], timeout: 100_000 },
  );
  let log = "";
  for (const stream of [child.stdout, child.stderr])
    stream.on("data", (data) => (log += data));
  const [code] = await once(child, "close");
  assert.equal(code, 0, log);
}
const attach = (server, id, hash) =>
  server.query(
    `mutation { Files { addFile(documentIdOrSlug: "${id}", input: { name: "file", attachment: "attachment://v1:${hash}" }) { id } } }`,
  );

export const tests = [
  [
    "A file from its upload to its readers",
    { own: true },
    async ({ server }) => {
      const data = randomBytes(100_000);
      const hash = sha256(data);
      const [status, id] = await reserve(server, { hash, size: data.length });
      assert.equal(status, 201);
      const wrong = Buffer.from(data).fill(0, 0, 10);
      for (const [body, error] of [
        [wrong, "hash_mismatch"],
        [data.subarray(1), "size_mismatch"],
        [Buffer.concat([data, wrong.subarray(0, 1)]), "size_mismatch"],
      ]) {
        const [refused, answer] = await put(server, id, body);
        assert.deepEqual([refused, answer.error], [422, error]);
      }
      // The right bytes are still welcome, and only once.
      const [stored, answer] = await put(server, id, data);
      assert.deepEqual([stored, answer.hash], [200, hash]);
      assert.equal((await put(server, id, data))[0], 404);

      const document = await files(server);
      const path = `${hash}?documentId=${document}`;
      const download = (init) => send(server, path, "GET", init);
      assert.equal((await download()).status, 404, "no document has the file");
      await attach(server, document, hash);
      const found = await download();
      assert.equal(found.status, 200);
      assert.match(
        found.headers.get("content-disposition"),
        /filename\*=.*r%C3%A9sum%C3%A9(\.|%2E)bin/i,
      );
      assert(data.equals(Buffer.from(await found.arrayBuffer())));
      const authorization = await server.people.second.token();
      for (const headers of [{ authorization }, { authorization: undefined }])
        assert.equal(
          (await download({ headers })).status,
          404,
          "not for others",
        );
    },
  ],
  [
    "A file of an unknown size",
    {},
    async ({ server }) => {
      const data = randomBytes(100_000);
      const [, id] = await reserve(server);
      const [status, { hash }] = await put(server, id, data);
      assert.deepEqual([status, hash], [200, sha256(data)]);
    },
  ],
  [
    "Who can upload",
    { own: true },
    async ({ server }) => {
      const authorization = await server.people.second.token();
      for (const [headers, status] of [
        [{ authorization: undefined }, 401],
        [{ authorization: "Bearer broken" }, 401],
        [{ authorization }, 201],
      ])
        assert.equal((await reserve(server, { headers }))[0], status);
    },
  ],
  [
    "The attachment client and the Reactor of TypeScript",
    { own: true },
    async ({ start }) => {
      const open = { ...OPEN, node: { ...OPEN.node, systemModels: true } };
      const server = await start(open);
      // The client follows the links in the answers.
      await server.publish();
      const { url, token } = server;
      const parent = await server.drive();
      const running = { url, token: token.slice("Bearer ".length) };
      const data = randomBytes(100_000);
      const hash = sha256(data);
      const [, id] = await reserve(server, { hash, size: data.length });
      await put(server, id, data);
      const document = await files(server, parent);
      await attach(server, document, hash);
      const { address, secrets } = server.people.first;
      const key = secrets.PH_RENOWN_PRIVATE_KEY;
      await Promise.all([
        script("attachments.ts", { ...running, id: await files(server) }),
        script("drive-files.ts", {
          ...running,
          address,
          key,
          drive: parent,
          document,
          hash,
        }),
      ]);
    },
  ],
];
