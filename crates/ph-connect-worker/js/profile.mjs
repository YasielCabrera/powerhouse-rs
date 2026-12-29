const LEAVING_MS = 500;

// WebKit's SharedWorker cannot round-trip an IndexedDB CryptoKey. A
// same-origin dedicated worker can. Send a private channel directly between
// the two workers. No signing bytes travel via the window or RPC transport.
//
// Use a separate connection to the same named SharedWorker, before opening
// any RPC session. The returned function retires this tab's provider.
export async function attachProfile({
  owner,
  worker,
  namespace,
  timeout = 10000,
}) {
  const channel = new MessageChannel();
  const port = owner.port;
  const close = () => {
    worker.postMessage({ type: "close" });
    port.close();
  };
  let timer;
  try {
    await new Promise((resolve, reject) => {
      timer = setTimeout(
        () => reject(new Error("Profile worker connection timed out")),
        timeout,
      );
      // WebKit cancels the script when the user leaves the page, and reports
      // that before `pagehide`. A page that leaves never runs this timer.
      owner.onerror = worker.onerror = (event) =>
        setTimeout(() => {
          const reason = event.message ? ": " + event.message : "";
          reject(new Error("Profile worker failed to start" + reason));
        }, LEAVING_MS);
      port.onmessage = ({ data }) =>
        data?.ok
          ? resolve()
          : reject(
              Object.assign(
                new Error(data?.message ?? "Profile worker refused"),
                {
                  workerGen: data?.workerGen,
                },
              ),
            );
      worker.postMessage({ type: "profile", namespace }, [channel.port1]);
      port.postMessage({ k: "ph-profile", namespace }, [channel.port2]);
    });
    port.close();
    globalThis.addEventListener("pagehide", (e) => {
      if (!e.persisted) close();
    });
    return close;
  } catch (error) {
    close();
    throw error;
  } finally {
    clearTimeout(timer);
  }
}

// Construct only in an owner that explicitly trusts its same-origin tabs
// to supply the application identity. Keep keyProvider separate for apps
// with a custom vault. Fetch a fresh buffer on each restart, then erase it.
export class ProfilePorts {
  constructor({ timeout = 4000 } = {}) {
    this.timeout = timeout;
    this.providers = new Set();
  }
  add(port) {
    this.providers.add(port);
    const remove = () => {
      this.providers.delete(port);
      port.close();
    };
    port.onmessage = (e) => {
      if (e.data?.type === "close") remove();
    };
    port.onmessageerror = remove;
    port.addEventListener?.("close", remove, { once: true });
  }
  async load(namespace) {
    for (const provider of [...this.providers].reverse()) {
      const { port1, port2 } = new MessageChannel();
      let timer;
      try {
        const message = await new Promise((resolve) => {
          timer = setTimeout(() => resolve(null), this.timeout);
          port1.onmessage = (e) => resolve(e.data);
          port1.onmessageerror = () => resolve(null);
          provider.postMessage({ type: "load", namespace }, [port2]);
        });
        if (!message) {
          this.providers.delete(provider);
          provider.close();
          continue;
        }
        if (!(message.key instanceof Uint8Array))
          throw new Error(message.error ?? "Invalid profile response");
        return message.key;
      } finally {
        clearTimeout(timer);
        port1.close();
      }
    }
    throw new Error("No active profile worker");
  }
  close() {
    for (const provider of this.providers) provider.close();
    this.providers.clear();
  }
}
