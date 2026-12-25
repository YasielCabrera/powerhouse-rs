// The settings of a site: its base path, images and installed-app settings.
// The server and the browser are the ones that a user runs.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:http";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { crc32, deflateSync } from "node:zlib";
import { launch, browserName } from "../../ph-connect-worker/tests/launch.mjs";
import { stopServer } from "./stop.mjs";

const temp = mkdtempSync(join(tmpdir(), "ph-settings-"));
// The bundler finds the packages of a project above its folder.
mkdirSync("target", { recursive: true });
const project = mkdtempSync(resolve("target/connect-settings-"));
const archive = join(temp, "site.zip");
const env = { ...process.env, RUST_LOG: "error" };
for (const key of Object.keys(env))
  if (/^PH_(SWITCHBOARD|REACTOR|RENOWN|CONNECT|DATA_DIR)/.test(key))
    delete env[key];
const at = process.argv.indexOf("--shell");
const kit = at < 0 ? [] : ["--shell", process.argv[at + 1]];
if (kit.length) delete env.PH_TS_SOURCE;

function build(config, output = archive) {
  const settings = join(temp, "powerhouse.config.json");
  writeFileSync(settings, JSON.stringify(config));
  const args = ["connect", "build", project, "--no-build", ...kit];
  return JSON.parse(
    execFileSync(
      "target/debug/ph-rs",
      [...args, "--settings", settings, "-o", output],
      { env, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] },
    ),
  );
}

let server;
async function start(settings, port = 0, policy) {
  const args = ["--host", "127.0.0.1", "--port", String(port), "--examples"];
  args.push("--data-dir", join(temp, "store"), "--connect", archive);
  const child = spawn("target/debug/ph-switchboard", args, {
    env: {
      ...env,
      ...(settings && { PH_CONNECT_CONFIG_JSON: JSON.stringify(settings) }),
      ...(policy && {
        PH_CONNECT_CONTENT_SECURITY_POLICY: JSON.stringify(policy),
      }),
    },
    stdio: ["ignore", "pipe", "inherit"],
  });
  server = { child, done: once(child, "close") };
  const [line] = await Promise.race([
    once(createInterface({ input: child.stdout }), "line"),
    server.done.then(([code]) => {
      throw Error("Switchboard exited with " + code);
    }),
  ]);
  return JSON.parse(line).url;
}
async function stop() {
  if (!server) return;
  const { child } = server;
  server = undefined;
  await stopServer(child);
}

function png(size) {
  const chunk = (name, data) => {
    const body = Buffer.concat([Buffer.from(name), data]);
    const bytes = Buffer.alloc(body.length + 8);
    bytes.writeUInt32BE(data.length, 0);
    body.copy(bytes, 4);
    bytes.writeUInt32BE(crc32(body), body.length + 4);
    return bytes;
  };
  const header = Buffer.from([0, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0]);
  header.writeUInt32BE(size, 0);
  header.writeUInt32BE(size, 4);
  return Buffer.concat([
    Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
    chunk("IHDR", header),
    chunk("IDAT", deflateSync(Buffer.alloc(size * (size + 1), 120))),
    chunk("IEND", Buffer.alloc(0)),
  ]);
}

let context;
let studio;
async function open(profile) {
  context = await launch(browserName, join(temp, profile), {
    loopbackOnly: true,
  });
  await context.route("https://**", (route) => route.abort());
  const page = await context.newPage();
  page.setDefaultTimeout(30000);
  return page;
}

const example = resolve("examples/field-notes");
writeFileSync(
  join(project, "models.mjs"),
  `export * from ${JSON.stringify(join(example, "models.mjs"))};`,
);
writeFileSync(
  join(project, "app.tsx"),
  `export * from ${JSON.stringify(join(example, "app.tsx"))};`,
);
mkdirSync(join(project, "public"));
for (const [name, size] of [
  ["logo.png", 256],
  ["logo_16x16.png", 16],
  ["logo_64x64.png", 64],
  ["logo_192x192.png", 192],
  ["public/sheet.png", 48],
])
  writeFileSync(join(project, name), png(size));
writeFileSync(
  join(project, "loader.svg"),
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1 1"/>',
);

try {
  const config = {
    connect: {
      app: { basePath: "/connect", cookieBanner: false },
      branding: {
        appName: "Field desk",
        icon: "logo.png",
        loader: { src: "loader.svg", animation: "spin", size: 40 },
      },
      home: { background: "loader.svg" },
      drives: { icons: { folder: "logo_16x16.png" } },
      instance: { namespace: "settings-test", reactorWorker: true },
      pwa: {
        manifest: {
          theme_color: "#123456",
          file_handlers: [
            { accept: { "text/csv": [".csv"] }, icons: [{ src: "sheet.png" }] },
          ],
        },
        globIgnores: ["**/THIRD-PARTY-*"],
        navigateFallbackDenylist: ["/connect/settings/about"],
        runtimeCaching: [{ urlPattern: "/ready", handler: "NetworkFirst" }],
      },
    },
  };
  // A setting that cannot be applied stops the build and is named.
  for (const [key, change] of Object.entries({
    "connect.app.studioMode": { app: { studioMode: true } },
    "connect.branding.icon": { branding: { icon: "missing.png" } },
    "connect.branding.favicon": { branding: { favicon: "models.mjs" } },
    "connect.drives.icons.folder": { drives: { icons: { folder: "no.png" } } },
    "connect.pwa.manifest": {
      pwa: { manifest: { icons: [{ src: "no.png" }] } },
    },
    // Permissions are on by default.
    "connect.renown.url": { renown: { url: "" } },
  })) {
    const output = join(temp, "refused.zip");
    const connect = { ...config.connect, ...change };
    assert.throws(
      () => build({ connect }, output),
      (error) => error.stderr.includes(key + ":"),
      key,
    );
    assert(!existsSync(output));
  }
  console.log("PASS each setting without support stops the build by name");

  build(config);
  const origin = await start();
  const home = origin + "/connect/";
  const get = (path) => fetch(new URL(path, home), { redirect: "manual" });
  const html = { headers: { accept: "text/html" }, redirect: "manual" };
  for (const path of ["/", "/connect"])
    assert.equal(
      (await fetch(origin + path, html)).headers.get("location"),
      "/connect/",
    );
  const manifest = await (await get("manifest.webmanifest")).json();
  assert.equal(manifest.name, "Field desk");
  assert.equal(manifest.theme_color, "#123456");
  assert.equal(new URL(manifest.start_url, home).href, home);
  assert.deepEqual(
    manifest.file_handlers.flatMap(({ accept }) => Object.values(accept)),
    [[".phd"], [".phdm"], [".csv"]],
  );
  const images = [
    ...manifest.icons,
    ...manifest.file_handlers.flatMap((handler) => handler.icons),
  ].map((icon) => icon.src);
  assert.deepEqual(images, [
    "pwa-app-192x192.png",
    "pwa-app-256x256.png",
    "document-icon-192x192.png",
    "document-icon-512x512.png",
    "sheet.png",
  ]);
  const document = await (await get("./")).text();
  const links = [...document.matchAll(/(?:href|src)="([^"]+)"/g)].map(
    ([, link]) => link,
  );
  assert(links.includes("/connect/favicon-16x16.png"));
  assert.match(
    document,
    /name="ph-loader" content="\/connect\/ph-loader\.svg"/,
  );
  for (const link of [...images, ...links, "/connect/ph-loader.svg"]) {
    assert(new URL(link, home).href.startsWith(home), link);
    assert.equal((await get(link)).status, 200, link);
  }
  const visible = await (await get("powerhouse.config.json")).json();
  assert.equal(visible.connect.app.basePath, "/connect/");
  for (const image of [
    visible.connect.branding.icon,
    visible.connect.home.background,
    visible.connect.drives.icons.folder,
  ])
    assert.match(image, /^data:image\//);
  console.log("PASS one base path for all files, with the images and manifest");

  let page = await open("profile");
  const lost = [];
  page.on("response", (response) => {
    if (response.status() >= 400) lost.push(response.url());
  });
  await page.goto(home);
  await page.getByRole("heading", { name: "Create New Drive" }).click();
  await page.getByRole("textbox", { name: "Drive name" }).fill("Research");
  await page.getByRole("button", { name: "Create new drive" }).click();
  await page.getByRole("button", { name: "Add new", exact: true }).click();
  await page.getByRole("button", { name: "Create New Document" }).click();
  await page.getByRole("textbox", { name: "Document name" }).fill("Samples");
  await page.getByText("Select document type…").first().click();
  await page.getByText("Sprint", { exact: true }).first().click();
  await page.getByRole("button", { name: "Create", exact: true }).click();
  const task = async (title) => {
    await page.getByLabel("New task").fill(title);
    await page.getByRole("button", { name: "Add task", exact: true }).click();
    await page.getByText(title, { exact: true }).first().waitFor();
  };
  await task("Label the first jar");
  const route = page.url();
  assert(route.startsWith(home + "d/"), route);
  await page.reload();
  await page.getByText("Label the first jar").first().waitFor();
  await page.waitForFunction(() => !!navigator.serviceWorker.controller);
  const stored = await page.evaluate(async () => {
    const names = await caches.keys();
    const caches_ = await Promise.all(names.map((name) => caches.open(name)));
    const keys = await Promise.all(caches_.map((cache) => cache.keys()));
    return keys.flat().map((request) => new URL(request.url).pathname);
  });
  assert(stored.includes("/connect/__reactor_worker__/reactor.worker.js"));
  assert(!stored.some((path) => path.includes("THIRD-PARTY")));
  assert.deepEqual(lost, []);
  await stop();
  await page.reload();
  await page.getByText("Label the first jar").first().waitFor();
  await task("Label the second jar");
  await context.close();
  page = await open("profile");
  await page.goto(route);
  await page.getByText("Label the second jar").first().waitFor();
  await context.close();
  console.log(
    "PASS the site below /connect opened, reloaded a document address and worked without the server, also in a new browser process",
  );

  // The same archive with the settings of one deployment.
  const deployed = {
    connect: {
      branding: { appName: "Harbor desk", icon: null },
      app: { logLevel: "warn" },
      drives: { sections: { local: { allowDelete: false } } },
    },
  };
  await start(deployed, Number(new URL(origin).port));
  const changed = await (await get("powerhouse.config.json")).json();
  assert.equal(changed.connect.branding.appName, "Harbor desk");
  assert.equal(changed.connect.app.logLevel, "warn");
  // The rest stays, and null keeps the packaged value.
  changed.connect.branding.appName = visible.connect.branding.appName;
  delete changed.connect.app.logLevel;
  delete changed.connect.drives.sections;
  assert.deepEqual(changed, visible);
  page = await open("second");
  await page.goto(home);
  await page.getByRole("heading", { name: "Create New Drive" }).waitFor();
  await page.waitForFunction(() => !!navigator.serviceWorker.controller);
  // A browser can lose the copies of the visited pages. The one of the
  // installation must have the settings of the deployment too.
  await page.evaluate(() =>
    Promise.all(["ph-runtime-config", "ph-shell"].map((c) => caches.delete(c))),
  );
  await context.close();
  await stop();
  page = await open("second");
  await page.goto(home);
  await page.getByRole("heading", { name: "Create New Drive" }).waitFor();
  assert.deepEqual(
    await page.evaluate(async () => {
      const file = await (await fetch("powerhouse.config.json")).json();
      return [file.connect.branding.appName, document.title.trim()];
    }),
    ["Harbor desk", "Harbor desk"],
  );
  await context.close();
  for (const [key, connect] of Object.entries({
    "connect.instance.namespace": { instance: { namespace: "other" } },
    "connect.reactor.featureFlags.authGroups": {
      reactor: { featureFlags: { authGroups: false } },
    },
  }))
    await assert.rejects(start({ connect }), /Switchboard exited with 1/, key);
  server = undefined;
  console.log(
    "PASS a deployment changed the settings of the same archive, also after a cold start without the server",
  );

  // Another site that shows Connect in a frame, as Vetra Studio does.
  studio = createServer((request, response) => {
    response.setHeader("content-type", "text/html");
    const to = new URL(request.url, "http://studio").searchParams.get("site");
    response.end(`<iframe src="${to}"></iframe>`);
  });
  studio.listen(0, "127.0.0.1");
  await once(studio, "listening");
  const outside = `http://127.0.0.1:${studio.address().port}`;
  for (const [profile, policy] of [
    ["framed", undefined],
    ["studio", { "frame-ancestors": [outside] }],
  ]) {
    const home = (await start(undefined, 0, policy)) + "/connect/";
    page = await open(profile);
    const reply = await page.goto(home + "?embed=1");
    const [name] = await Promise.all([
      reply.headerValue("content-security-policy"),
      page.getByRole("heading", { name: "Create New Drive" }).waitFor(),
    ]);
    assert(name.includes("frame-ancestors 'self'"), name);
    assert(!(await reply.text()).includes("data-ph-policy"));
    // The page has inline scripts of its own. A foreign one does not run.
    const ran = await page.evaluate(() => {
      const script = document.createElement("script");
      script.textContent = "window.foreign = true";
      document.head.append(script);
      return !!window.foreign;
    });
    assert.equal(ran, false);
    const refused =
      !policy &&
      page.waitForEvent("requestfailed", (request) => request.url() === home);
    await page.goto(outside + "/?site=" + encodeURIComponent(home));
    const frame = page
      .frameLocator("iframe")
      .getByRole("heading", { name: "Create New Drive" });
    if (policy) await frame.waitFor();
    else {
      await refused;
      // The browser shows its own error page instead of the site. WebKit shows
      // an empty page and leaves the address of the site on it.
      const inner = () =>
        browserName === "webkit"
          ? undefined
          : page.frames().find((f) => f.parentFrame());
      await page.waitForFunction(() => document.readyState === "complete");
      assert(!inner()?.url().startsWith(home), inner()?.url());
      // Firefox never answers a question about its error page, so the question
      // needs a limit of its own.
      await assert.rejects(frame.waitFor({ timeout: 3000 }), /Timeout/);
    }
    await context.close();
    await stop();
  }
  console.log(
    "PASS the site refused foreign scripts and frames, and a deployment permitted one more site to frame it",
  );
} finally {
  await context?.close();
  studio?.close();
  await stop();
  rmSync(temp, { recursive: true, force: true });
  rmSync(project, { recursive: true, force: true });
}
