// Entry for a prebuilt Connect SharedWorker, independent of the test harness.
import { ReactorHost } from "./host.mjs";
import { ProfilePorts } from "./profile.mjs";

// The settings that this deployment serves next to the worker. The page has
// the same ones. The service worker keeps a copy for a start without a server.
async function publicSettings() {
  const url = new URL("../powerhouse.config.json", self.location.href);
  const response = await fetch(url, { cache: "no-cache" });
  // A custom site can have no such file, and answer with its page instead.
  const type = response.headers.get("content-type") ?? "";
  if (response.status === 404 || (response.ok && !type.includes("json")))
    return {};
  if (!response.ok) throw Error("The settings of this site are unavailable");
  return response.json();
}
const driveOrigins = (settings) =>
  (settings.connect?.drives?.defaultDrives ?? []).flatMap(({ url }) =>
    URL.canParse(url) ? [new URL(url).origin] : [],
  );

export function install({ initialized, WorkerReactor, configure }) {
  const match = /^ph-reactor:([A-Za-z0-9._-]{1,128})(?:#.+)?$/.exec(self.name);
  if (!match) throw new Error("Expected a named Connect worker");
  const namespace = match[1];
  const ready = Promise.resolve(initialized).then(async () => {
    const settings = await publicSettings();
    const options = await configure({ namespace, settings });
    const own = [self.location.origin, ...driveOrigins(settings)];
    return new ReactorHost({
      // A project can explicitly allow its own external Switchboards.
      allowRemote: (url) => own.includes(url.origin),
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
