// Entry for a prebuilt Connect SharedWorker, independent of the test harness.
import { ReactorHost } from "./host.mjs";
import { ProfilePorts } from "./profile.mjs";

export function install({ initialized, WorkerReactor, configure }) {
  const match = /^ph-reactor:([A-Za-z0-9._-]{1,128})(?:#.+)?$/.exec(self.name);
  if (!match) throw new Error("Expected a named Connect worker");
  const namespace = match[1];
  const ready = Promise.resolve(initialized).then(async () => {
    const options = await configure({ namespace });
    return new ReactorHost({
      // A project can explicitly allow its own external Switchboards.
      allowRemote: (url) => url.origin === self.location.origin,
      ...options,
      WorkerReactor,
      namespace,
      profiles: options.keyProvider ? undefined : new ProfilePorts(),
    });
  });
  // A worker with an outstanding first connection must not issue an
  // unhandled rejection while the Wasm and project modules are starting.
  ready.catch((error) => console.error("Powerhouse worker startup", error));
  self.addEventListener("online", () => {
    ready.then(
      (host) => host.network.refresh(),
      () => {},
    );
  });
  self.onconnect = ({ ports: [port] }) => {
    ready.then(
      (host) => host.connect(port),
      (error) => {
        port.postMessage({ k: "boot-error", message: error.message });
        port.close();
      },
    );
  };
}
