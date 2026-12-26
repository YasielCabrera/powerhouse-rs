// A TypeScript Reactor follows a drive of a running server and exchanges the
// files of its documents. The argument is the JSON
// {"url", "token", "address", "key", "drive", "document", "hash"}. The document
// has the file, and the account has the address and the key.
import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { createRemoteAttachmentService } from "@powerhousedao/reactor-attachments";
import type { AttachmentHash } from "@powerhousedao/reactor";
import { reactorDriveDocumentModelModule } from "@powerhousedao/reactor-drive";
import { MemoryKeyStorage, RenownCryptoBuilder } from "@renown/sdk/node";
import { defineDocumentModel, materialize, ph } from "document-model";
import { startConnect } from "./server.ts";

type Running = Record<
  "url" | "token" | "address" | "key" | "drive" | "document" | "hash",
  string
>;
const running: Running = JSON.parse(process.argv[2]);
const { url, token, address, drive, document } = running;
const Entry = ph.object("Entry", {
  fields: {
    name: ph.String({ required: true }),
    attachment: ph.AttachmentRef({ required: true }),
  },
});
/** The model `lab/files` of the example packages. */
const definition = defineDocumentModel({
  id: "lab/files",
  name: "Files",
  version: 1,
  description: "",
  extension: "files",
  author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("FilesState", {
        fields: {
          description: ph.String({ required: true }),
          entries: ph.list(ph.ref(Entry, { required: true }), {
            required: true,
          }),
        },
      }),
      initialValue: { description: "", entries: [] },
    },
    local: { schema: null, initialValue: {} },
  },
});
const module = definition.module("files", {
  operations: ({ global }) => ({
    addFile: global({
      input: ph.input({
        fields: {
          name: ph.String({ required: true }),
          attachment: ph.AttachmentRef({ required: true }),
        },
      }),
      reduce(state, input) {
        state.entries.push(input);
      },
    }),
  }),
});
const files = materialize(definition.version({ modules: [module] }));

async function eventually(check: () => Promise<void>) {
  const end = Date.now() + 40_000;
  for (;;)
    try {
      return await check();
    } catch (error) {
      if (Date.now() > end) throw error;
      await delay(50);
    }
}
const sha256 = (data: Uint8Array) =>
  createHash("sha256").update(data).digest("hex");

const remote = createRemoteAttachmentService({
  remoteUrl: url,
  jwtHandler: async () => token,
});
const read = async (hash: string) => {
  const ref = `attachment://v1:${hash}` as const;
  const { body } = await remote.get(ref, { documentId: document });
  return sha256(await new Response(body).bytes());
};
const models = [reactorDriveDocumentModelModule, files];
const storage = new MemoryKeyStorage();
await storage.saveKeyPair(JSON.parse(running.key));
const keys = await new RenownCryptoBuilder()
  .withKeyPairStorage(storage)
  .build();
const replica = await startConnect(`${url}/graphql/r`, drive, models, {
  keys,
  address,
  token: async () => token,
  trusted: { address, key: keys.did },
  trustEveryone: true,
});
try {
  // The operation arrives in the Reactor, and names the file of the server.
  await eventually(async () => {
    const { state } = await replica.read.get(document);
    assert.ok(JSON.stringify(state).includes(running.hash));
  });
  assert.equal(await read(running.hash), running.hash);
  // The client stores a file, and the Reactor sends the edit that names it.
  const bytes = randomBytes(1024 * 1024);
  const hash = sha256(bytes);
  const upload = await remote.reserve({
    fileName: "answer.bin",
    mimeType: "application/octet-stream",
    clientHash: hash as AttachmentHash,
    sizeBytes: bytes.length,
  });
  assert.equal((await upload.send(new Blob([bytes]))).hash, hash);
  await assert.rejects(read(hash), "no document names the file yet");
  const edit = files.actions.addFile({
    name: "answer",
    attachment: upload.ref!,
  });
  await (
    await replica.write.execute(document, "main", [edit])
  ).readable;
  await eventually(async () => assert.equal(await read(hash), hash));
  console.log("TypeScript Reactor ↔ files of a drive passed");
} finally {
  await replica.close();
}
