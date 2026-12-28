import { createPortTransport, MessageRouter } from "@powerhousedao/reactor/rpc";
import {
  createWorkerReactorClientModule,
  buildWorkerVersion,
  buildWorkerConstruct,
} from "connect/worker-client";
import { createElement } from "react";
import { createRoot } from "react-dom/client";
import { useRelationalQuery } from "@powerhousedao/reactor-browser";
import { attachProfile } from "../../js/profile.mjs";
import { SprintGoals } from "../../../../interop/connect-relational.ts";
import { writeEarlierReactorDrive } from "../../../../interop/earlier-drive.mjs";
import { workerNameForGen, readWorkerGen } from "connect/worker-name";
import { DriveCollectionId } from "@powerhousedao/reactor";
import { Sprint, baseDocumentModels } from "./typescript-models.mjs";
globalThis.start = async function (mode, namespace) {
  const reloads = [];
  const events = new Map();
  const renown = {
    user: undefined,
    on: (event, listener) => events.set(event, listener),
  };
  const workerUrl =
    globalThis.workerUrl ??
    location.origin + "/" + mode + ".mjs?namespace=" + namespace;
  if (mode === "owner") {
    globalThis.retireProfile = await attachProfile({
      namespace,
      owner: new SharedWorker(workerUrl, {
        type: "module",
        name: workerNameForGen(namespace, readWorkerGen(namespace)),
      }),
      worker: new Worker("./key-worker.mjs", { type: "module" }),
    });
  }
  const options = {
    namespace,
    relationalNamespace: namespace + "-rel",
    cdnUrl: location.origin + "/",
    packageSpecs: [],
    featureFlags: {},
    multiReactor: namespace.startsWith("broker-"),
    storeInMemory: false,
    documentModelModules: baseDocumentModels,
    upgradeManifests: [],
    documentModelLoader: {
      load: async () => {
        throw new Error("Only pre-approved models are installed");
      },
    },
    renown,
    onReload: (reason) => reloads.push(reason),
    workerUrl,
  };
  const {
    reactorClientModule: m,
    syncManagerProxy: sync,
    dispose,
  } = createWorkerReactorClientModule(options);
  Object.assign(globalThis, {
    m,
    sync,
    client: m.client,
    dispose,
    reloads,
    events,
    Sprint,
    DriveCollectionId,
  });
  await sync.startup();
  if (options.multiReactor) {
    const peer = new SharedWorker(workerUrl, {
      type: "module",
      name: workerNameForGen(namespace, readWorkerGen(namespace)),
    });
    const router = new MessageRouter();
    router.attach(createPortTransport(peer.port));
    router.post({
      k: "hello",
      id: "ports-hello",
      version: buildWorkerVersion(options),
      construct: buildWorkerConstruct(options),
      packages: [],
    });
    router.post({ k: "identity", user: null });
    globalThis.broker = { peer, router, sync, client: m.client };
  }
  return {
    remotes: sync.list().map((r) => r.meta.name),
    info: await m.adminClient.info(),
  };
};
// An editor for each drive, with the hook that a project imports.
const goals = (db) =>
  db.selectFrom("goals").select("goal").orderBy("goal").compile();
function Goals({ drive }) {
  const { result, error } = useRelationalQuery(SprintGoals, drive, goals);
  const text = result?.rows.map((row) => row.goal).join(", ");
  return createElement("p", { id: "goals-" + drive }, error?.message ?? text);
}
globalThis.showGoals = (drives) => {
  const root = document.body.appendChild(document.createElement("div"));
  createRoot(root).render(
    drives.map((drive) => createElement(Goals, { key: drive, drive })),
  );
};
globalThis.addSprint = async (drive, goal) => {
  const { header } = await (
    await client.write.createEmpty("lab/sprint", { parentIdentifier: drive })
  ).document();
  await setGoal(header.id, goal);
  return header.id;
};
globalThis.setGoal = async (id, goal) => {
  const action = Sprint.actions.setGoal({ goal });
  await (
    await client.write.execute(id, "main", [action])
  ).readable;
};
globalThis.addRemote = async (drive) => {
  const target = DriveCollectionId.forDrive(drive);
  await sync.add(
    "hub",
    target,
    {
      type: "gql",
      parameters: {
        url: location.origin + "/graphql/r",
        pollIntervalMs: 120,
        retryBaseDelayMs: 200,
      },
    },
    { branch: "main", scope: [], documentId: [] },
  );
};
globalThis.snapshot = async (id) => {
  const doc = await client.read.get(id);
  const ops = await client.read.getOperations(id);
  return {
    state: doc.state.global,
    ops: ops.results.map((r) => r.id).sort(),
    revision: doc.header.revision,
  };
};

import { workerSwitch } from "../../js/handoff.mjs";

globalThis.handoff = async (namespace, known) => {
  await start("reference", namespace + "-ts");
  const ts = client;
  let id = known?.id,
    drive = known?.drive;
  if (!id) {
    drive = (
      await (await ts.write.createEmpty("powerhouse/reactor-drive")).document()
    ).header.id;
    id = (
      await (
        await ts.write.createEmpty("lab/sprint", { parentIdentifier: drive })
      ).document()
    ).header.id;
    await (
      await ts.write.execute(id, "main", [
        Sprint.actions.addTask({ id: "coffee", title: "Pending" }),
      ])
    ).readable;
  }
  await start("owner", namespace + "-rust");
  const rust = client;
  const config = {
    name: namespace,
    clients: { ts, rust },
    initial: "ts",
    documents: [{ id: drive }, { id }],
    models: { "powerhouse/reactor-drive": [1], "lab/sprint": [1] },
    pageSize: 1,
  };
  const gate = workerSwitch(config);
  Object.assign(globalThis, { ts, rust, gate, id, drive, config });
  return { drive, id, active: gate.active() };
};
globalThis.migrate = async (next) => gate.switchTo(next);
globalThis.activeRead = async () =>
  gate.run(async (client) => (await client.read.get(id)).state.global);
globalThis.offlineChange = async () =>
  gate.run(async (client, owner) => {
    const h = await client.write.execute(id, "main", [
      Sprint.actions.completeTask({ id: "coffee" }),
    ]);
    await h.readable;
    return owner;
  });
globalThis.refuseDivergent = async () => {
  await (
    await rust.write.execute(id, "main", [
      Sprint.actions.setGoal({ goal: "Other branch" }),
    ])
  ).readable;
  await gate.switchTo("rust");
};

import {
  sendAdoptSyncPeer,
  sendRemoveSyncPeer,
} from "@powerhousedao/reactor-browser/rpc";
const check = (ok, text) => {
  if (!ok) throw Error(text);
};
const eventual = async (check, message) => {
  for (let i = 0; i < 120; i++) {
    try {
      if (await check()) return;
    } catch {}
    await new Promise((r) => setTimeout(r, 50));
  }
  throw Error(message);
};
globalThis.portsJourney = async (namespace) => {
  await start("reference", namespace + "-ts");
  const left = broker;
  await start("owner", namespace + "-rust");
  const right = broker;
  const ts = left.client,
    rust = right.client;
  const drive = (
    await (await ts.write.createEmpty("powerhouse/reactor-drive")).document()
  ).header.id;
  const id = (
    await (
      await ts.write.createEmpty("lab/sprint", { parentIdentifier: drive })
    ).document()
  ).header.id;
  const collectionIdKey = DriveCollectionId.forDrive(drive).key;
  const params = {
    channelName: "local",
    collectionIdKey,
    filter: { branch: "", documentId: [], scope: [] },
  };
  const a = { ...params, peerId: "owner", remoteName: "rust" };
  const b = { ...params, peerId: "reference", remoteName: "typescript" };
  const denied = new MessageChannel();
  try {
    await sendAdoptSyncPeer(
      right.router,
      { ...b, peerId: "unknown" },
      denied.port1,
    );
    throw Error("Unapproved port accepted");
  } catch (error) {
    check(String(error).includes("LocalPeerDenied"), String(error));
  }
  denied.port2.close();
  const pair = new MessageChannel();
  await sendAdoptSyncPeer(left.router, a, pair.port1);
  await sendAdoptSyncPeer(right.router, b, pair.port2);
  const title = "Ship the release";
  await (
    await ts.write.execute(id, "main", [
      Sprint.actions.addTask({ id: "ship", title }),
    ])
  ).readable;
  await eventual(
    async () =>
      (await rust.read.get(id)).state.global.tasks[0]?.title === title,
    "Rust did not receive the TS draft",
  );
  await (
    await rust.write.execute(id, "main", [
      Sprint.actions.completeTask({ id: "ship" }),
    ])
  ).readable;
  await eventual(
    async () => (await ts.read.get(id)).state.global.tasks[0]?.done,
    "TS did not receive the Rust edit",
  );
  const log = async (c) =>
    (await c.read.getOperations(id)).results.map((op) => op.id).sort();
  check(
    JSON.stringify(await log(ts)) === JSON.stringify(await log(rust)),
    "Local operation ids differ",
  );
  check(
    right.sync
      .list()
      .some(
        (r) =>
          r.meta.name === b.remoteName && r.meta.channelConfig.type === "local",
      ),
    "missing local peer",
  );
  await sendRemoveSyncPeer(right.router, b);
  await sendRemoveSyncPeer(left.router, a);
  await eventual(
    () => !right.sync.list().some((r) => r.meta.name === b.remoteName),
    "Removed remote still listed",
  );
  await (
    await rust.write.execute(id, "main", [
      Sprint.actions.setGoal({ goal: "After disconnect" }),
    ])
  ).readable;
  await new Promise((r) => setTimeout(r, 450));
  check(
    (await ts.read.get(id)).state.global.goal !== "After disconnect",
    "Removed peer still transmitting",
  );
};

// The site that a packaged Rust site replaces. See ph-connect/tests/upgrade.mjs.
globalThis.seedPostgres16 = async (namespace) => {
  const { PGlite } = await import("pglite-legacy-02");
  const db = new PGlite("idb://" + namespace);
  await db.waitReady;
  await db.close();
};
// Connect creates a drive and its files with the same calls.
globalThis.addDrive = async (name) => {
  const handle = await client.write.drives.create({ global: { name } });
  return (await handle.document()).header.id;
};
globalThis.addFile = async (drive, type, name) => {
  const draft = await client.read.newDocument(type);
  draft.header.name = name;
  const handle = await client.write.drives.addFile(drive, draft);
  return (await handle.document()).header.id;
};
// Releases before the signed document protocol created documents like this.
globalThis.addOldFile = async (drive, name) => {
  const draft = Sprint.utils.createDocument();
  draft.header.name = name;
  await (await client.write.drives.addFile(drive, draft)).document();
};
// A drive from the configuration of a site has a chosen id. TypeScript gives it
// the earlier document format for that reason.
globalThis.addDefaultDrive = async (id, name) => {
  const draft = await client.read.newDocument("powerhouse/document-drive", {
    initialState: { global: { name, icon: null, nodes: [] } },
    signaturePolicy: "legacy",
    id,
  });
  draft.header.name = name;
  await (await client.write.create(draft)).document();
};
globalThis.addReactorDrive = (id) =>
  writeEarlierReactorDrive(client.read, client.write, id);
globalThis.addFolderFile = async (drive, folder, type, name) => {
  const { nodeId } = await client.write.drives.addFolder(drive, folder);
  const draft = await client.read.newDocument(type);
  draft.header.name = name;
  const handle = await client.write.drives.addFile(drive, draft, nodeId);
  return (await handle.document()).header.id;
};
globalThis.addTask = async (id, title) => {
  const action = Sprint.actions.addTask({ id: title, title });
  await (
    await client.write.execute(id, "main", [action])
  ).readable;
};
globalThis.operationsOf = async (id) =>
  (await client.read.getOperations(id)).results.map((op) => ({
    id: op.id,
    hash: op.hash,
    timestampUtcMs: op.timestampUtcMs,
    signatures: op.action.context.signer.signatures,
    key: op.action.context.signer.app.key,
  }));
