// A small entrypoint for applications that already use the TS RPC client.
import {
  createReactorClientProxy,
  createPortTransport,
  MessageRouter,
  RPC_PROTOCOL_VERSION,
} from "@powerhousedao/reactor/rpc";
import { presence } from "./presence.mjs";
export async function connect(
  port,
  {
    registry,
    onReload,
    onIdentityRejected,
    onBootError,
    appBuildId = "powerhouse-rs",
    models = [],
    packages = [],
    featureFlags,
    version = RPC_PROTOCOL_VERSION,
  } = {},
) {
  const transport = createPortTransport(port);
  const router = new MessageRouter(crypto.randomUUID());
  router.attach(transport);
  // The worker removes this connection when the page is gone.
  presence().then((message) => message && port.postMessage(message));
  // The worker name that comes with a reload is the one to connect to next.
  const moved = Promise.withResolvers();
  const client = createReactorClientProxy(router, {
    registry,
    onReload: (reason, workerGen) => {
      onReload?.(reason, workerGen);
      moved.resolve();
    },
  });
  // Neither of these is a reason to reload. The same page gets them again.
  router.on("identity-rejected", (msg) => onIdentityRejected?.(msg.reason));
  router.on("boot-error", (msg) => onBootError?.(msg.message));
  const request = (message) => router.request((id) => ({ ...message, id }));
  const call = (k, method, ...args) => request({ k, method, args });
  // The worker holds events back while the page stands still.
  const alive = setInterval(() => transport.post({ k: "ping" }), 2000);
  const close = () => {
    clearInterval(alive);
    transport.post({ k: "disconnect" });
    router.detach();
    transport.close();
  };
  try {
    const info = await request({
      k: "hello",
      version: {
        rpcProtocolVersion: version,
        appBuildId,
        featureFlags,
        models,
      },
      packages,
    });
    if (info?.ok === false) {
      // The old worker finishes its writes before it names the new one.
      await Promise.race([
        moved.promise,
        new Promise((resolve) => setTimeout(resolve, 15000)),
      ]);
      throw new Error("Reactor version mismatch");
    }
    return {
      client,
      info,
      router,
      request,
      close,
      sync: (method, ...args) => call("sync-op", method, ...args),
      admin: (method) => call("admin", method),
      query: (sql, params = []) => call("db-op", "query", sql, params),
      packages: (specs, sources) =>
        request({ k: "register-packages", specs, sources }),
      remove: (names) => request({ k: "unregister-packages", names }),
      identity: (user) => transport.post({ k: "identity", user }),
    };
  } catch (error) {
    close();
    throw error;
  }
}

// Deletes the profile of a worker that `connect` could not open. It takes a new
// port, because a failed connection closes its own. A worker with a wallet
// needs the `user` that selects the profile, or null for the guest.
export async function clearStorage(port, user) {
  const transport = createPortTransport(port);
  const router = new MessageRouter(crypto.randomUUID());
  router.attach(transport);
  try {
    if (user !== undefined) router.post({ k: "identity", user });
    await router.request((id) => ({ k: "admin", id, method: "clearStorage" }));
  } finally {
    router.detach();
    transport.close();
  }
}
