// Injected only by the explicit desktop acceptance command.
(async (options) => {
  if (window !== top) return;
  const send = (data) => window.ipc.postMessage(JSON.stringify(data));
  const failures = [];
  const record = (error) => {
    if (failures.length < 3) failures.push(String(error).slice(0, 200));
  };
  addEventListener("error", (e) => record(e.message));
  addEventListener("unhandledrejection", (e) => record(e.reason));
  try {
    const start = performance.now();
    while (!window.ph?.reactorClient?.read || !document.body) {
      if (performance.now() - start > 60000) {
        throw new Error(
          ["Connect did not initialize", ...failures].join(" | "),
        );
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    const { read, write } = window.ph.reactorClient;
    let documentId = options.read;
    if (options.create) {
      const handle = await write.createEmpty(options.create, {
        name: "Desktop field notes",
      });
      documentId = (await handle.document()).header.id;
    }
    const doc = documentId && (await read.get(documentId));
    const result = await (async () => {
      __PH_SCRIPT__;
    })();
    send({
      ready: true,
      result,
      id: doc?.header.id,
      model: doc?.header.documentType,
      name: doc?.header.name,
      did: window.ph.renown?.did,
      origin: location.origin,
      title: document.title,
      workers: typeof Worker === "function",
    });
  } catch (e) {
    send({ ready: false, error: String(e).slice(0, 900) });
  }
})(__PH_WINDOW_OPTIONS__);
