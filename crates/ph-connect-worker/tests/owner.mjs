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
async function open(port) {
  port.addEventListener("message", async (e) => {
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
