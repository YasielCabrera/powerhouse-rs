// The time until an edit is confirmed and the page shows it, with many documents in the
// profile: node edits.mjs owner|reference 20|1000
import { launch } from "../launch.mjs";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, readFileSync } from "node:fs";
import { createServer } from "node:http";
import { basename, extname } from "node:path";

const [mode = "owner", count = "20"] = process.argv.slice(2);
const types = { ".mjs": "text/javascript", ".wasm": "application/wasm" };
const server = createServer((req, res) => {
  const name = basename(new URL(req.url, "http://localhost").pathname);
  if (!name) {
    res.writeHead(200, { "content-type": "text/html" });
    return res.end(
      '<!doctype html><meta charset="utf-8"><link rel="icon" href="data:,"><script type="module" src="/connect-tab.mjs"></script>',
    );
  }
  const path = "target/browser/" + name;
  if (!existsSync(path)) return res.writeHead(404).end();
  const type = types[extname(name)] ?? "application/octet-stream";
  res.writeHead(200, { "content-type": type });
  res.end(readFileSync(path));
});
server.listen(0, "127.0.0.1");
await once(server, "listening");
const browser = await launch();
try {
  const page = await (await browser.newContext()).newPage();
  page.on("pageerror", (e) => console.error(e.message));
  await page.goto("http://127.0.0.1:" + server.address().port);
  await page.waitForFunction(() => typeof start === "function");
  await page.evaluate(
    ([mode, namespace]) => start(mode, namespace),
    [mode, "edits-" + randomUUID()],
  );
  const times = await page.evaluate(async (count) => {
    const create = async (...input) =>
      (await (await client.write.createEmpty(...input)).document()).header.id;
    const drive = await create("powerhouse/reactor-drive");
    const ids = [];
    while (ids.length < count) {
      const some = Array.from({ length: Math.min(10, count - ids.length) });
      const sprint = () => create("lab/sprint", { parentIdentifier: drive });
      ids.push(...(await Promise.all(some.map(sprint))));
    }
    let waiting;
    client.read.subscribe({ ids: [ids[0]] }, ({ documents }) => {
      if (documents?.[0]?.state?.global?.goal === waiting?.goal)
        waiting?.shown();
    });
    const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
    // The worker still has work after the last new document.
    await pause(1500);
    const times = [];
    for (let i = 0; i < 40; i++) {
      const { promise, resolve } = Promise.withResolvers();
      waiting = { goal: "Goal " + i, shown: resolve };
      const began = performance.now();
      await setGoal(ids[0], waiting.goal);
      await promise;
      times.push(performance.now() - began);
      await pause(60);
    }
    return times.sort((a, b) => a - b);
  }, Number(count));
  const [half, most] = [0.5, 0.9].map((part) =>
    times[Math.floor(times.length * part)].toFixed(0),
  );
  console.log(
    `${mode} with ${count} documents: half of the edits show after ${half} ms, 90 % after ${most} ms`,
  );
} finally {
  await browser.close();
  server.close();
}
