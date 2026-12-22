import { browserName } from "../launch.mjs";

// One point-in-time sample after the same offline write. Limit CDP to the
// selected SharedWorker and detach before testing last-tab termination.
// Report V8 backing storage separately from used JS heap. Neither is RSS.
export async function sample(browser, page, namespace) {
  const { usage: originBytes } = await page.evaluate(() =>
    navigator.storage.estimate(),
  );
  if (browserName !== "chromium") return { originBytes };
  const root = await browser.newBrowserCDPSession();
  let sessionId;
  try {
    const { targetInfos } = await root.send("Target.getTargets");
    const worker = targetInfos.find(
      (t) =>
        t.type === "shared_worker" &&
        new URL(t.url).searchParams.get("namespace") === namespace,
    );
    if (!worker) throw Error("Failed to locate the active browser worker");
    ({ sessionId } = await root.send("Target.attachToTarget", {
      targetId: worker.targetId,
      flatten: false,
    }));
    const heap = await new Promise((resolve, reject) => {
      const id = 1;
      const timer = setTimeout(
        () => reject(Error("Timed out sampling worker memory")),
        5000,
      );
      root.on("Target.receivedMessageFromTarget", (e) => {
        if (e.sessionId !== sessionId) return;
        const msg = JSON.parse(e.message);
        if (msg.id !== id) return;
        clearTimeout(timer);
        if (msg.error) reject(Error(msg.error.message));
        else resolve(msg.result);
      });
      root
        .send("Target.sendMessageToTarget", {
          sessionId,
          message: JSON.stringify({ id, method: "Runtime.getHeapUsage" }),
        })
        .catch(reject);
    });
    return {
      originBytes,
      heapBytes: heap.usedSize,
      backingBytes: heap.backingStorageSize,
    };
  } finally {
    if (sessionId) await root.send("Target.detachFromTarget", { sessionId });
    await root.detach();
  }
}
