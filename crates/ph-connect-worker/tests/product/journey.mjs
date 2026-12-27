// Exercise the actual Connect project entry, route tree and UI against a
// fresh native Switchboard and, beside it, against a Worker. The proxy can sever
// all peer traffic across reload.
//   node crates/ph-connect-worker/tests/product/journey.mjs [mode] [host]
import { launch, browserName } from "../launch.mjs";
import { randomUUID, createHash } from "node:crypto";
import { readFileSync, readdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createServer, request } from "node:http";
import { once } from "node:events";
import assert from "node:assert/strict";
import { agree } from "../../../../interop/histories.mjs";
import { rust, until } from "../../../../interop/mesh-peer.mjs";
import { worker as hosted } from "../../../../interop/worker-peer.mjs";
import { hashDocumentStateForScope } from "document-model";
import { packWorker } from "../../js/package.mjs";
import { assistant, composition, features } from "./features.mjs";
const debug = !!process.env.PH_DEBUG_BROWSER;
const root = "target/browser/";
const dir = root + "product/";
const files = new Set(readdirSync(dir));
const mime = {
  js: "text/javascript",
  css: "text/css",
  html: "text/html",
  png: "image/png",
  svg: "image/svg+xml",
  woff2: "font/woff2",
  wasm: "application/wasm",
};
const mode = process.argv[2] ?? "reference";
assert.ok(["reference", "owner", "remote", "router"].includes(mode));
const online = mode === "remote" || mode === "router";
const nodeList = mode === "reference";
const HOSTS = {
  native: () => rust("--document-drive"),
  worker: (publicUrl) =>
    hosted({ node: { documentDrive: nodeList }, server: { publicUrl } }),
};
const worker = readFileSync(root + "reference.mjs");
const sourceDigest = createHash("sha256").update(worker).digest("hex");
async function journey(kind) {
  const namespace = "ph-" + mode + "-" + randomUUID();
  const profile = mkdtempSync(join(tmpdir(), "ph-connect-"));
  let offline = false,
    browser,
    server,
    page,
    native,
    hub;
  try {
    const product =
      mode === "owner" || mode === "router"
        ? await packWorker(
            join(import.meta.dirname, "project.mjs"),
            join(profile, "__reactor_worker__"),
          )
        : null;
    const approved = new Set(product?.files.map((item) => item.path));
    approved.add("worker-meta.json");
    let drive, api;
    let origin;
    server = createServer((req, res) => {
      const path = new URL(req.url, "http://localhost").pathname;
      const asset = path.slice(1);
      const json = (obj) => {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify(obj));
      };
      const send = (body, type) => {
        res.writeHead(200, {
          "content-type": type ?? "application/octet-stream",
          "content-length": body.length,
        });
        res.end(body);
      };
      if (path === "/powerhouse.config.json")
        return json({
          packages: [],
          packageRegistryUrl: null,
          connect: {
            composition,
            instance: {
              namespace,
              reactorWorker: mode !== "remote",
              reactorClient: online ? mode : "worker",
              multiReactor: mode === "router",
              ...(online
                ? {
                    remoteBackends: [
                      { name: "rust", url: origin + "/d/" + drive },
                    ],
                  }
                : {}),
            },
            app: {
              offline: false,
              studioMode: false,
              workflowsEnabled: false,
              cookieBanner: false,
            },
            renown: { url: origin },
            drives: {
              defaultDrives: [
                {
                  url: origin + "/d/" + drive,
                  ...(online ? { backend: "rust", sync: false } : {}),
                },
              ],
            },
            packages: { externalEnabled: false, liveReload: false },
            ai: { assistantEnabled: false },
          },
        });
      if (product && path.startsWith("/__reactor_worker__/")) {
        const part = path.slice("/__reactor_worker__/".length);
        if (approved.has(part))
          return send(
            readFileSync(join(product.directory, part)),
            part.endsWith(".json")
              ? "application/json"
              : mime[part.split(".").at(-1)],
          );
      }
      if (assistant(req, res)) return;
      if (path === "/__reactor_worker__/worker-meta.json")
        return json({ sourceDigest });
      if (path === "/__reactor_worker__/packages/manifest.json")
        return json([]);
      if (path === "/__vendor__/shared-deps.js")
        return send(Buffer.from("export default null"), mime.js);
      if (path === "/dist/browser/document-models/index.js")
        return send(Buffer.from(""), mime.html);
      if (path === "/api/switchboard") return json({ url: origin });
      if (path === "/__reactor_worker__/reactor.worker.js")
        return send(worker, mime.js);
      const name = path.split("/").at(-1);
      if (
        ["pglite.wasm", "pglite.data", "ph_connect_worker_bg.wasm"].includes(
          name,
        )
      )
        return send(readFileSync(root + name), mime[name.split(".").at(-1)]);
      if (files.has(asset))
        return send(readFileSync(dir + asset), mime[asset.split(".").at(-1)]);
      if (req.headers.accept?.includes("text/html")) {
        let html = readFileSync(dir + "index.html", "utf8");
        if (product)
          html = html.replace(
            '<script type="module" src="/main.js"></script>',
            `<script type="module">import {prepareConnect} from "/__reactor_worker__/prepare.js";await prepareConnect({namespace:${JSON.stringify(namespace)}});await import("/main.js");</script>`,
          );
        return send(Buffer.from(html), mime.html);
      }
      if (/^\/(d\/|graphql|attachments)/.test(path)) {
        if (offline) {
          res.writeHead(503);
          res.end();
          return;
        }
        const q = request(
          new URL(req.url, api.origin),
          { method: req.method, headers: req.headers },
          (response) => {
            res.writeHead(response.statusCode, response.headers);
            response.pipe(res);
          },
        );
        q.on("error", () => {
          res.writeHead(502);
          res.end();
        });
        res.on("close", () => q.destroy());
        req.pipe(q);
        return;
      }
      if (debug) console.log("unhandled", asset);
      res.writeHead(404);
      res.end();
    });
    // Keep the browser on one origin and pass WebSocket handshakes, headers
    // and bytes through unchanged. Rust Switchboard terminates graphql-ws.
    server.on("upgrade", (req, socket, head) => {
      if (!/^\/(graphql|subscriptions)/.test(req.url) || offline) {
        socket.destroy();
        return;
      }
      const tunnel = request({
        hostname: api.hostname,
        port: api.port,
        path: req.url,
        headers: req.headers,
      });
      socket.on("error", () => tunnel.destroy());
      tunnel.on("error", () => socket.destroy());
      tunnel.on("response", () => socket.destroy());
      tunnel.on("upgrade", (response, peer, first) => {
        peer.on("error", () => socket.destroy());
        socket.on("close", () => peer.destroy());
        peer.on("close", () => socket.destroy());
        const lines = ["HTTP/1.1 101 Switching Protocols"];
        for (let i = 0; i < response.rawHeaders.length; i += 2)
          lines.push(
            response.rawHeaders[i] + ": " + response.rawHeaders[i + 1],
          );
        socket.write(lines.join("\r\n") + "\r\n\r\n");
        if (head.length) peer.write(head);
        if (first.length) socket.write(first);
        socket.pipe(peer).pipe(socket);
      });
      tunnel.end();
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    origin = "http://127.0.0.1:" + server.address().port;
    hub = await HOSTS[kind](origin);
    drive = await hub.create(
      nodeList ? "powerhouse/document-drive" : "powerhouse/reactor-drive",
      "Trip planning",
    );
    const id = await hub.call("file", {
      id: drive,
      type: "lab/sprint",
      name: "Field notes",
    });
    await hub.apply(id, "ADD_TASK", { id: "coffee", title: "Get coffee" });
    api = new URL(hub.url);
    const errors = [],
      warnings = [];
    async function open() {
      const ctx = await launch(browserName, profile);
      browser = ctx;
      await ctx.route("**/*", (r) =>
        new URL(r.request().url()).origin === origin ? r.continue() : r.abort(),
      );
      ctx.on("page", (p) => {
        if (debug)
          p.on("response", async (r) => {
            const q = r.request().postData() ?? "";
            if (q.includes("driveNodes") || q.includes("driveNode("))
              console.log(
                "nodes",
                q.slice(0, 670),
                (await r.text().catch(() => "?")).slice(0, 650),
              );
          });
        p.on("pageerror", (err) => {
          errors.push(err.message);
          console.log("exception", err.stack?.slice(0, 670) ?? err.message);
        });
        p.on("console", (m) => {
          if (m.type() === "warning") warnings.push(m.text());
          if (debug || m.type() === "error")
            console.log(m.type(), m.text().slice(0, 430));
        });
        p.on("requestfailed", (r) => {
          if (debug) console.log("blocked", r.url().slice(0, 102));
        });
      });
      return ctx.newPage();
    }
    page = await open();
    await page.goto(origin + "/");
    await page
      .getByText("Trip planning", { exact: true })
      .first()
      .waitFor({ timeout: 15000 });
    console.log(
      "Connect opened",
      page.url(),
      (await page.locator("body").innerText()).slice(-420),
    );
    await page.getByText("Trip planning", { exact: true }).first().click();
    await page
      .getByText("Field notes", { exact: true })
      .first()
      .click({ timeout: 9000 });
    await page
      .getByText("Get coffee", { exact: true })
      .first()
      .waitFor({ timeout: 9000 });
    console.log(
      "Editor opened",
      page.url(),
      (await page.locator("body").innerText()).slice(-420),
    );
    await page.screenshot({
      path: `target/connect-ui-${browserName}-${mode}-${kind}.png`,
    });
    const route = page.url();
    const second = await browser.newPage();
    await second.goto(route);
    const task = (p, title) =>
      p.getByText(title, { exact: true }).first().waitFor({ timeout: 24000 });
    await task(second, "Get coffee");
    native = await rust("--document-drive");
    const sync = () => native.sync("native", hub, drive);
    await sync();
    offline = !online;
    await page.getByLabel("New task").fill("Meet the team");
    await page.getByRole("button", { name: "Add task", exact: true }).click();
    await task(page, "Meet the team");
    if (online)
      await until(
        async () => assert.equal((await hub.get(id)).state.tasks.length, 2),
        "direct Switchboard write",
      );
    await task(second, "Meet the team");
    assert.equal((await hub.get(id)).state.tasks.length, online ? 2 : 1);
    if (online) {
      // The pages keep their sockets while the object sleeps.
      await hub.sleep?.();
      await hub.apply(id, "SET_GOAL", { goal: "Choose a date" });
      await Promise.all([page, second].map((p) => task(p, "Choose a date")));
    }
    await browser.close();
    console.log(
      "Closed browser",
      online ? "after a direct write" : "with an unsent edit",
    );
    if (!online) await hub.sleep?.();
    await native.apply(id, "SET_GOAL", { goal: "Present the release" });
    await sync();
    page = await open();
    await page.goto(route);
    await task(page, "Meet the team");
    assert.equal((await hub.get(id)).state.tasks.length, online ? 2 : 1);
    offline = false;
    await task(page, "Present the release");
    await until(
      async () => assert.equal((await hub.get(id)).state.tasks.length, 2),
      "offline submission",
    );
    await sync();
    const saved = await hub.get(id);
    const copy = await native.get(id);
    assert.deepEqual(saved.state, copy.state);
    assert.equal(saved.hash, copy.hash);
    const visible = await page.evaluate(async (id) => {
      const r = window.ph.reactorClient.read;
      return {
        doc: await r.get(id),
        operations: (await r.getOperations(id)).results,
      };
    }, id);
    assert.deepEqual(visible.doc.state.global, copy.state);
    assert.equal(hashDocumentStateForScope(visible.doc), copy.hash);
    await agree(id, hub, native, { operations: () => visible.operations });
    await features({ page, origin, id, warnings, temp: profile, online });
    assert.deepEqual(errors, []);
    console.log(
      "PASS Connect UI",
      browserName,
      mode,
      kind,
      "two tabs ·",
      online ? "remote write" : "offline edit",
      "· cold restart · native edit · converged",
      saved.operations.length,
    );
  } catch (error) {
    if (page && !page.isClosed()) {
      console.error(
        "Failed route",
        page.url(),
        (
          await page
            .locator("body")
            .innerText({ timeout: 2500 })
            .catch(() => "?")
        ).slice(0, 500),
      );
      await page
        .screenshot({
          path: `target/connect-failure-${browserName}-${mode}-${kind}.png`,
          timeout: 2500,
        })
        .catch(() => {});
    }
    throw error;
  } finally {
    await browser?.close();
    await native?.close();
    server?.closeAllConnections();
    server?.close();
    await hub?.close();
    rmSync(profile, { recursive: true, force: true });
  }
}
const kinds = process.argv[3] ? [process.argv[3]] : Object.keys(HOSTS);
const ends = await Promise.allSettled(kinds.map(journey));
const failed = ends.filter(({ status }) => status === "rejected");
if (failed.length) throw new AggregateError(failed.map(({ reason }) => reason));
