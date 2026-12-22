import { readFileSync } from "node:fs";
export function serveFixtures(req, res) {
  const name = req.url.split("?")[0].slice(1);
  if (!name) {
    res.writeHead(200, { "Content-Type": "text/html" });
    return res.end(
      '<!doctype html><meta charset="utf-8"><link rel="icon" href="data:,"><script type="module" src="/tab.mjs"></script>',
    );
  }
  if (
    ![
      "owner.mjs",
      "key-worker.mjs",
      "tab.mjs",
      "ph_connect_worker_bg.wasm",
      "pglite.wasm",
      "pglite.data",
      "board.wasm",
    ].includes(name)
  ) {
    if (process.env.PH_DEBUG_BROWSER)
      console.log("Missing browser asset", name);
    res.writeHead(404);
    return res.end();
  }
  res.writeHead(200, {
    "Content-Type": name.endsWith(".wasm")
      ? "application/wasm"
      : name.endsWith(".mjs")
        ? "text/javascript"
        : "application/octet-stream",
  });
  res.end(readFileSync("target/browser/" + name));
}
