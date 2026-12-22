// JSONL adapter for an independent, real TypeScript peer. Only the
// controller knows how to score the observations.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { PGlite } from "@electric-sql/pglite";
import {
  ChannelScheme,
  DriveCollectionId,
  ReactorBuilder,
  ReactorClientBuilder,
  verifyActionSignature,
} from "@powerhousedao/reactor";
import {
  RenownCryptoBuilder,
  NodeKeyStorage,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { hashDocumentStateForScope, ConsoleLogger } from "document-model";
import { positionalOperations } from "@powerhousedao/shared/document-model";
import { labDrive } from "./drive.ts";
import { Sprint } from "./sprint.ts";
import { startServer } from "./server.ts";

console.log = console.info = console.debug = console.error;
const revision = JSON.parse(
  readFileSync(
    new URL(
      "../node_modules/@powerhousedao/reactor/package.json",
      import.meta.url,
    ),
    "utf8",
  ),
).version;
let peer;
let fatal;
const store = process.env.PH_CASE_STORE;
if (!store) throw Error("missing PH_CASE_STORE");
const actions = {
  SET_GOAL: Sprint.actions.setGoal,
  ADD_TASK: Sprint.actions.addTask,
  COMPLETE_TASK: Sprint.actions.completeTask,
};
async function client(req) {
  const url = new URL(req.endpoint);
  if (url.hostname !== "127.0.0.1" || url.protocol !== "http:" || !url.port)
    throw Error("loopback endpoint required");
  delete process.env.PH_CONTRACT_DISPOSABLE_KEY;
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(
      new NodeKeyStorage(join(store, "app.json"), {
        envKeyName: "PH_CONTRACT_DISPOSABLE_KEY",
      }),
    )
    .build();
  const signer = new RenownCryptoSigner(keys, "Live peer", {
    address: "0xabc",
    networkId: "eip155",
    chainId: 1,
  });
  const logger = new ConsoleLogger(["peer"]);
  logger.level = "warn";
  const reactor = new ReactorBuilder()
    .withChannelScheme(ChannelScheme.CONNECT)
    .withLogger(logger)
    .withDocumentModelSources([labDrive, Sprint])
    .withDriveContainerTypes(["lab/drive"])
    .withExecutorConfig({ signatureVerification: "enforce" })
    .withGroupCommitPGlite({
      pg: new PGlite(join(store, "pg")),
      onUnrecoverable: (cause) => {
        fatal = cause;
      },
    });
  const created = await new ReactorClientBuilder()
    .withReactorBuilder(reactor)
    .withSigner(signer)
    .buildModule();
  const module = created.reactorModule;
  peer = {
    module,
    read: created.read,
    write: created.write,
    async close() {
      await module.syncModule.syncManager.shutdown().completed;
      await module.shutdown();
    },
  };
  if (req.op === "start") {
    await module.syncModule.syncManager.add(
      "contract",
      DriveCollectionId.forDrive(req.drive),
      {
        type: "gql",
        parameters: {
          url: req.endpoint,
          pollIntervalMs: 55,
          retryBaseDelayMs: 100,
        },
      },
      { documentId: [], scope: [], branch: "main" },
    );
  }
  return { key: keys.did };
}
async function start(req) {
  if (peer) throw Error("unexpected second start");
  const info = {
    implementation: "@powerhousedao/reactor",
    runtime: "typescript",
    revision,
    backend: "PGlite",
    signaturePolicy: "enforce",
  };
  if (req.role === "client") return { ...info, ...(await client(req)) };
  if (req.role !== "server" || req.op !== "start")
    throw Error("unexpected role or mode");
  peer = await startServer();
  const ops = await peer.reactor.getOperations(peer.driveId);
  const key = ops.document.results[0].action.context.signer.app.key;
  return { ...info, key, drive: peer.driveId, endpoint: peer.url };
}
async function channels() {
  const { syncManager, syncInspector } = peer.module.syncModule;
  const holds = await syncManager.listHolds();
  return (await syncInspector.inspectRemotes()).map((remote) => ({
    received: remote.inboxCursor.cursorOrdinal,
    acked: remote.outboxCursor.cursorOrdinal,
    pending: remote.mailboxDepths.outbox + remote.mailboxDepths.inbox,
    failed: remote.mailboxDepths.deadLetter,
    held: holds.filter((h) => h.remoteName === remote.remoteName).length,
  }));
}
async function observe(id) {
  const progress = await channels();
  let doc;
  try {
    doc = await peer.read.get(id);
  } catch (e) {
    if (!/not found|does not exist/i.test(String(e))) throw e;
  }
  if (!doc) return { document: null, channels: progress };
  const ops = await peer.module.reactor.getOperations(id);
  const history = [];
  // Physical rewind rows are legitimate. Compare the Reactor's ordered,
  // effective history without discarding duplicates by operation id.
  for (const op of positionalOperations(ops.global?.results ?? [])) {
    const action = op.action;
    const target = { documentId: id, branch: "main", policy: "v2-required" };
    if (!(await verifyActionSignature(action, target, "load", op)).ok)
      throw Error("invalid signature on " + op.id);
    history.push({
      operationId: op.id,
      actionId: action.id,
      signer: action.context.signer.app.key,
      type: action.type,
      input: action.input,
      error: op.error ?? null,
      denied: op.deniedReason ?? null,
    });
  }
  return {
    channels: progress,
    document: {
      id: doc.header.id,
      model: doc.header.documentType,
      branch: doc.header.branch,
      version: doc.state.document.version,
      state: doc.state.global,
      hash: hashDocumentStateForScope(doc),
      history,
    },
  };
}
async function handle(req) {
  if (fatal) throw fatal;
  switch (req.op) {
    case "start":
    case "resume":
      return start(req);
    case "create": {
      if (req.drive !== peer.driveId) throw Error("wrong drive");
      return { id: (await peer.create(req.model)).header.id };
    }
    case "write": {
      if (!Object.hasOwn(actions, req.type)) throw Error("unrecognized action");
      const action = actions[req.type](req.input);
      const job = await peer.write.execute(req.id, "main", [action]);
      await job.readable;
      return { actionId: action.id };
    }
    case "observe":
      return observe(req.id);
    case "exchange":
      return { retry: false }; // The Connect poller runs independently.
    default:
      throw Error("unknown operation");
  }
}
try {
  for await (const line of createInterface({
    input: process.stdin,
    terminal: false,
  })) {
    const req = JSON.parse(line);
    try {
      process.stdout.write(
        JSON.stringify({ step: req.step, ...(await handle(req)) }) + "\n",
      );
    } catch (err) {
      process.stdout.write(
        JSON.stringify({
          step: req.step,
          driverError: err.stack ?? String(err),
        }) + "\n",
      );
      process.exitCode = 1;
      break;
    }
  }
} finally {
  await peer?.close();
}
