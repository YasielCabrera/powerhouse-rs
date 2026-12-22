import { connect } from "../js/client.mjs";
import { attachProfile } from "../js/profile.mjs";
import { Sprint } from "../../../interop/sprint.ts";
const sql = "SELECT count(*)::int AS n FROM ph_events";
globalThis.boot = async (
  namespace,
  shared = true,
  version = 4,
  packages = "sprint",
) => {
  const url = `./owner.mjs?namespace=${namespace}&packages=${packages}`;
  const reloads = [];
  let port, worker;
  if (shared) {
    globalThis.retireProfile = await attachProfile({
      namespace,
      owner: new SharedWorker(url, {
        type: "module",
        name: "connect-" + namespace,
      }),
      worker: new Worker("./key-worker.mjs", { type: "module" }),
    });
    worker = new SharedWorker(url, {
      type: "module",
      name: "connect-" + namespace,
    });
    port = worker.port;
  } else {
    const channel = new MessageChannel();
    port = channel.port1;
    worker = new Worker(url, { type: "module" });
    worker.postMessage({ k: "port" }, [channel.port2]);
  }
  worker.onerror = (e) =>
    console.error("worker failed", e.message, e.filename, e.lineno);
  const session = await connect(port, {
    version,
    onReload: (reason) => reloads.push(reason),
  });
  Object.assign(globalThis, {
    session,
    client: session.client,
    port,
    worker,
    reloads,
    Sprint,
    sql,
  });
  return session.info;
};
