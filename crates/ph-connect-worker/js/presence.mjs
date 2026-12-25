// No browser tells a SharedWorker that the page behind a port is gone. So each
// page holds a lock, and the worker asks for the same one. The browser gives it
// to the worker when the page is closed, reloads or crashes. A page that only
// stands still keeps it.
const TAB = "ph-tab";
// Messages that the page sent before its end can still be on the way.
const LEAVING_MS = 2000;

let own;
// The message that names this page to a worker, once the page has its lock.
export function presence() {
  own ??= new Promise((resolve) => {
    const lock = `${TAB}:${crypto.randomUUID()}`;
    const held = () => {
      resolve({ k: TAB, lock });
      return new Promise(() => {});
    };
    // Without locks the worker keeps the port until its own end, as before.
    if (!navigator.locks) resolve();
    else navigator.locks.request(lock, held).catch(() => resolve());
  });
  return own;
}

// Connect opens its port itself. This page names itself on each port to a
// worker with this name.
export async function announce(name) {
  const message = await presence();
  const { SharedWorker } = globalThis;
  if (!message || SharedWorker.announces?.(name)) return;
  globalThis.SharedWorker = class extends SharedWorker {
    static announces = (other) =>
      other === name || Boolean(SharedWorker.announces?.(other));
    constructor(url, options) {
      super(url, options);
      const given = typeof options === "string" ? options : options?.name;
      if (given === name || given?.startsWith(name + "#"))
        this.port.postMessage(message);
    }
  };
}

export const isPresence = (message) =>
  message?.k === TAB &&
  typeof message.lock === "string" &&
  message.lock.startsWith(TAB + ":");

// Calls `leave` after the end of the page. The result stops the wait.
export function whenGone({ lock }, leave) {
  const stop = new AbortController();
  const { signal } = stop;
  const gone = () => {
    const timer = setTimeout(leave, LEAVING_MS);
    signal.addEventListener("abort", () => clearTimeout(timer));
  };
  navigator.locks?.request(lock, { signal }, gone).catch(() => {});
  return () => stop.abort();
}
