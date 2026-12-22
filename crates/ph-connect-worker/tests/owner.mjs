import init, {
  WorkerReactor,
} from "../../../target/browser/ph_connect_worker.js";
import { ReactorHost } from "../js/host.mjs";
import { ProfilePorts } from "../js/profile.mjs";
import { Sprint } from "../../../interop/sprint.ts";
import { Reducers } from "../../../interop/reducers.ts";
import { Sprint as EditedSprint } from "./edited-sprint.ts";
import { labDrive } from "../../../interop/drive.ts";
import {
  processorFactory,
  projectionQuery,
} from "../../../interop/connect-processor.ts";
import { loadRustModels } from "../../ph-model-wasm/js/model.mjs";

const ready = init();
const { searchParams } = new URL(location.href);
const namespace = searchParams.get("namespace") ?? "test";
const host = new ReactorHost({
  WorkerReactor,
  profiles: "onconnect" in self ? new ProfilePorts() : undefined,
  namespace,
  allowLocalPeer: ({ peerId, channelName }) =>
    namespace.startsWith("broker-") &&
    peerId === "reference" &&
    channelName === "local",
  portInterval: 100,
  packages: (searchParams.get("packages") ?? "sprint")
    .split(",")
    .filter(Boolean),
  catalog: {
    sprint: { load: async () => ({ Sprint, labDrive, Reducers }) },
    edited: { load: async () => ({ Sprint: EditedSprint, labDrive }) },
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
        relationalQueries: [projectionQuery],
      }
    : {}),
  allowAdmin: (method) =>
    ["restart", "repair.resetChannel"].includes(method) ||
    (namespace.startsWith("processor-") &&
      [
        "processors.rerun",
        "catchUp.setPriority",
        "catchUp.sweepNow",
        "clearStorage",
      ].includes(method)),
  ...(namespace.startsWith("wallet-")
    ? {
        wallet: {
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
    : {
        verifyIdentity: (user) =>
          user.address === "0x123" &&
          user.chainId === 1 &&
          user.networkId === "eip155",
      }),
  autoSync: false,
  approve: async ({ args }) => {
    if (args[0] === "delayed") await new Promise((r) => setTimeout(r, 180));
    return args[0] !== "forbidden";
  },
});
// Leaves the journal as a purge received from another host would, just before
// the worker reads it again. So this also restarts between purge and delivery.
let pending;
const journal = globalThis.phJournal;
globalThis.phJournal = async (handle, method, payload) => {
  if (method === "load" && pending) {
    const { id, type } = pending;
    pending = undefined;
    await purge(id, type);
  }
  return journal(handle, method, payload);
};
async function purge(id, type) {
  const action = {
    id: "purge-" + id,
    type: "PURGE_DOCUMENT",
    scope: "document",
    timestampUtcMs: "2026-03-01T00:00:00.000Z",
    input: { documentId: id, documentType: type, requestId: "test" },
  };
  await host.journal.transaction(async (tx) => {
    const { rows } = await tx.query(
      "UPDATE ph_owner SET head=head+1 WHERE owner=$1 RETURNING head::int",
      [host.journal.owner],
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
async function open(port) {
  port.addEventListener("message", async (e) => {
    if (e.data?.k === "test-purge") pending = e.data;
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
