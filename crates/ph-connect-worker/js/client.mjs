// A small entrypoint for applications that already use the TS RPC client.
import {
  createReactorClientProxy,
  createPortTransport,
  MessageRouter,
  RPC_PROTOCOL_VERSION,
} from "@powerhousedao/reactor/rpc";
export async function connect(
  port,
  {
    registry,
    onReload,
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
  const client = createReactorClientProxy(router, { registry, onReload });
  const request = (message) => router.request((id) => ({ ...message, id }));
  const call = (k, method, ...args) => request({ k, method, args });
  const close = () => {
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
    if (info?.ok === false) throw new Error("Reactor version mismatch");
    return {
      client,
      info,
      router,
      request,
      close,
      sync: (method, ...args) => call("sync-op", method, ...args),
      admin: (method) => call("admin", method),
      query: (sql, params = []) => call("db-op", "query", sql, params),
      packages: (specs) => request({ k: "register-packages", specs }),
      remove: (names) => request({ k: "unregister-packages", names }),
      identity: (user) => transport.post({ k: "identity", user }),
    };
  } catch (error) {
    close();
    throw error;
  }
}
