import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  ChannelScheme,
  ReactorBuilder,
  ReactorClientBuilder,
} from "@powerhousedao/reactor";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { ConsoleLogger, hashDocumentStateForScope } from "document-model";
import { labDrive } from "../../../interop/drive.ts";
import { loadRustModel } from "./model.mjs";

test("TypeScript Reactor signs, persists and retracts Rust model actions", async () => {
  const bytes = readFileSync(
    new URL(
      "../../../target/wasm32-unknown-unknown/release/ph_sprint_example.wasm",
      import.meta.url,
    ),
  );
  const model = loadRustModel(bytes);
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(new MemoryKeyStorage())
    .build();
  const signer = new RenownCryptoSigner(keys, "Rust model conformance", {
    address: "0xabc",
    networkId: "eip155",
    chainId: 1,
  });
  const logger = new ConsoleLogger(["wasm"]);
  logger.level = "warn";
  const builder = new ReactorBuilder()
    .withLogger(logger)
    .withChannelScheme(ChannelScheme.SWITCHBOARD)
    .withDriveContainerTypes([labDrive.definition.model.documentType])
    .withExecutorConfig({ signatureVerification: "enforce" })
    .withDocumentModelSources([labDrive, model]);
  const client = await new ReactorClientBuilder()
    .withReactorBuilder(builder)
    .withSigner(signer)
    .buildModule();
  const { read, write, reactor, reactorModule } = client;
  try {
    const create = await write.createEmpty(model.definition.model.documentType);
    const doc = await create.document();
    const id = doc.header.id;
    const task = model.actions.addTask({
      id: "verify",
      title: "Check interop",
    });
    const done = model.actions.completeTask({ id: "verify" });
    await (
      await write.execute(id, "main", [task])
    ).readable;
    await (
      await write.execute(id, "main", [done])
    ).readable;
    const completed = await read.get(id);
    assert.equal(completed.state.global.tasks[0].done, true);
    assert.deepEqual(completed.header.protocolVersions, {
      "base-reducer": 3,
      signature: 2,
    });
    const history = await reactor.getOperations(id);
    const row = history.global.results.at(-1);
    assert.equal(row.hash, hashDocumentStateForScope(completed));
    assert.ok(row.action.context.signer.signatures.length);
    await (
      await write.undo(id)
    ).readable;
    const undone = await read.get(id);
    assert.equal(undone.state.global.tasks[0].done, false);
    assert.equal(
      (await reactor.getOperations(id)).global.results.at(-1).action.type,
      "RETRACT",
    );
  } finally {
    await reactorModule.syncModule.syncManager.shutdown().completed;
    await reactorModule.shutdown();
  }
});
