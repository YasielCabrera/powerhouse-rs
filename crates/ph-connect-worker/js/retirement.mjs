// The part of the Connect worker protocol that replaces one worker with
// another. The names and reasons are those of the TypeScript worker, because
// the tab counts its reloads by reason.
export const POISONED = "storage session poisoned";
export const VERSION_MISMATCH = "reactor version mismatch";
const FLAGS = "reactor enforcement flags changed";

// The reason why a tab cannot use this worker, or undefined.
export function mismatchReason(worker, tab) {
  if ((worker.featureFlags ?? "") !== (tab.featureFlags ?? ""))
    return `${FLAGS} (worker: ${worker.featureFlags || "none"}, tab: ${tab.featureFlags || "none"})`;
  if (
    worker.appBuildId !== tab.appBuildId ||
    worker.rpcProtocolVersion !== tab.rpcProtocolVersion
  )
    return VERSION_MISMATCH;
}

// One name for each version. The owner makes it different from the name of the
// worker that retires, which can be the same version after a rollback.
export function workerGeneration(version, owner) {
  let hash = 0;
  const flags = version?.featureFlags ?? "";
  for (const unit of flags.split(""))
    hash = (hash * 31 + unit.charCodeAt(0)) | 0;
  const suffix = flags && "-" + (hash >>> 0).toString(36);
  return `v${version?.rpcProtocolVersion}-${version?.appBuildId}${suffix}-${owner.slice(0, 8)}`;
}

export const retiredError = (reason) =>
  new Error(
    `WorkerRetiredError: reopen the workspace, this worker stopped (${reason})`,
  );

// Waits for `task`, but not longer than `ms`.
export async function within(task, ms) {
  let timer;
  try {
    return await Promise.race([
      task,
      new Promise((resolve) => (timer = setTimeout(resolve, ms))),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

// Connect asks the browser every second if a request for this lock is waiting,
// and then shows "Waiting for another Connect tab". The profile has a lock with
// another name, so the TypeScript worker can keep its own store next to it.
export function announceWait(namespace) {
  const stop = new AbortController();
  const held = Promise.withResolvers();
  for (let i = 0; i < 2; i++)
    navigator.locks
      .request(
        "ph-connect:pglite:" + namespace,
        { signal: stop.signal },
        () => held.promise,
      )
      .catch(() => {});
  return () => {
    held.resolve();
    stop.abort();
  };
}
