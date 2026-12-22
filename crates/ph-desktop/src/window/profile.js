// Install before the site's first script. Only the fixed, trusted worker
// receives a copy. There is no native RPC or key endpoint on the HTTP server.
((origin, bytes) => {
  if (window !== top || location.origin !== origin) return;
  const NativeWorker = Worker;
  const post = Function.prototype.call.bind(NativeWorker.prototype.postMessage);
  const url = origin + "/__reactor_worker__/key-worker.js";
  Object.defineProperty(window, "__phProfileWorker", {
    value() {
      const worker = new NativeWorker(url, { type: "module" });
      post(worker, { type: "desktop-profile", bytes });
      return worker;
    },
  });
})(__PH_ORIGIN__, new Uint8Array(__PH_PROFILE__));
