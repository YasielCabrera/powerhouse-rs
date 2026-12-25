// Pictures of the native desktop app next to the same screens of Connect, in
// each theme. Look at them after a change of the theme or of a control.
//
//   PH_TS_SOURCE=... node interop/look.mjs --site SITE.zip --output DIR
//
// `ph-rs connect build examples/field-notes -o SITE.zip` packages the site.
// It and `ph-switchboard` must be built. PH_TS_SOURCE is the built TypeScript checkout. The script needs a display.
import { build } from "esbuild";
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { builtinModules } from "node:module";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { stopServer } from "../crates/ph-connect/tests/stop.mjs";
import { launch } from "../crates/ph-connect-worker/tests/launch.mjs";

const { values: options } = parseArgs({
  options: {
    site: { type: "string" },
    output: { type: "string", default: "target/look" },
    screen: { type: "string", multiple: true },
  },
});
const source = process.env.PH_TS_SOURCE;
if (!source) throw Error("set PH_TS_SOURCE to the built TypeScript checkout");
if (!options.site) throw Error("set --site to a packaged Connect site");
const root = fileURLToPath(new URL("../", import.meta.url));
const output = resolve(options.output);
mkdirSync(output, { recursive: true });
const temp = mkdtempSync(join(tmpdir(), "ph-look-"));
const exe = (name) =>
  join(root, name + (process.platform === "win32" ? ".exe" : ""));

execFileSync(
  "cargo",
  ["build", "--quiet", "--locked", "-p", "ph-desktop", "--example", "look"],
  { cwd: root, stdio: "inherit" },
);
const drives = [
  "Product studio",
  "Research",
  "A drive with a very long name",
  ...Array.from({ length: 11 }, (_, i) => `Drive ${i + 4}`),
];
const [wide, narrow] = [
  [1200, 780],
  [480, 700],
];
/** Each screen has the size of its window. The ones of the whole window also
 * have the number of drives, and can have the page and the place of the
 * pointer. The workspace of Connect gets its drives one after the other, so
 * these are in the order of that number. */
const screens = {
  controls: { size: [1100, 880] },
  dialog: { size: [900, 560] },
  icons: { size: [1200, 560] },
  "start-no-drives": { size: wide, drives: 0 },
  "start-no-drives-narrow": { size: narrow, drives: 0 },
  start: { size: wide, drives: 3 },
  "start-narrow": { size: narrow, drives: 3 },
  "start-tooltip": { size: wide, drives: 3, pointer: [29, 96] },
  "start-tile": { size: wide, drives: 3, pointer: [541, 128] },
  "start-login": { size: wide, drives: 3, pointer: [29, 701] },
  "drive-rail": { size: wide, drives: 3, page: "Research" },
  settings: { size: wide, drives: 3, page: "settings" },
  "start-many-drives": { size: wide, drives: drives.length },
  "start-many-drives-narrow": { size: narrow, drives: drives.length },
};
const chosen = Object.keys(screens).filter(
  (name) => options.screen?.includes(name) ?? true,
);

/** The names of the components, in the order of the native icons. */
const shapes = join(
  source,
  "packages/design-system/src/powerhouse/components/icon-components",
);
const names = readdirSync(shapes).map((file) => file.replace(".tsx", ""));
const plain = (name) => name.replace(/[^A-Za-z0-9]/g, "").toLowerCase();
const icons = [
  ...readFileSync(
    join(root, "crates/ph-desktop/src/icons.rs"),
    "utf8",
  ).matchAll(/pub const ([A-Z_0-9]+): &str/g),
].map(
  ([, name]) => names.find((other) => plain(other) === plain(name)) ?? name,
);
const [, check] = [
  ...readFileSync(
    join(
      source,
      "packages/design-system/src/ui/components/checkbox/checkbox-base.tsx",
    ),
    "utf8",
  ).matchAll(/ d="([^"]+)"/g),
].at(-1);
/** Scripts and styles as Connect loads them, with only its shared controls. */
async function bundle() {
  const { outputFiles } = await build({
    entryPoints: [join(root, "interop/look/connect.jsx")],
    nodePaths: [
      join(source, "apps/connect/node_modules"),
      join(source, "packages/design-system/node_modules"),
      join(source, "node_modules"),
    ],
    // This repository has other releases of these, and two Reacts do not work.
    alias: Object.fromEntries(
      ["react", "react-dom", "lucide-react"].map((name) => [
        name,
        join(source, "packages/design-system/node_modules", name),
      ]),
    ),
    bundle: true,
    write: false,
    format: "esm",
    jsx: "automatic",
    outdir: temp,
    loader: { ".css": "empty", ".svg": "dataurl", ".png": "dataurl" },
    define: {
      "process.env.NODE_ENV": '"production"',
      ICONS: JSON.stringify(JSON.stringify(icons)),
      CHECK: JSON.stringify(check),
    },
    logLevel: "error",
    plugins: [
      {
        // Packages that the controls name but never use in a browser.
        name: "node",
        setup({ onResolve, onLoad }) {
          const filter = new RegExp(`^(node:)?(${builtinModules.join("|")})$`);
          onResolve({ filter }, ({ path }) => ({ path, namespace: "none" }));
          onLoad({ filter: /./, namespace: "none" }, () => ({ contents: "" }));
        },
      },
    ],
  });
  return outputFiles.find((file) => file.path.endsWith(".js")).text;
}
let script;
async function gallery(page, origin, _screen, name) {
  script ??= await bundle();
  const html = await (await fetch(origin)).text();
  const styles = html.match(/<link[^>]+stylesheet[^>]*>/g).join("");
  await page.route(origin + "/look", (route) =>
    route.fulfill({
      contentType: "text/html",
      body: `<!doctype html>${styles}<body class="bg-background text-foreground">
<div id="gallery"></div><script type="module" src="/look.js"></script>`,
    }),
  );
  await page.route(origin + "/look.js", (route) =>
    route.fulfill({ contentType: "text/javascript", body: script }),
  );
  await page.goto(`${origin}/look#${name}`);
  await page.waitForSelector("#ready", { state: "attached", timeout: 10000 });
}
/** The whole window, in the same browser profile as the screens before it. */
async function start(page, origin, { drives: count, page: place, pointer }) {
  await page.goto(origin);
  const tile = (name) => page.getByRole("heading", { name, exact: true });
  await tile("Create New Drive").waitFor();
  for (const name of drives.slice(await page.locator("a h3").count(), count)) {
    await tile("Create New Drive").click();
    const field = page.getByRole("textbox", { name: "Drive name" });
    await field.pressSequentially(name);
    await page.getByRole("button", { name: "Create new drive" }).click();
    await page.waitForURL((url) => url.pathname !== "/");
    await page.goto(origin);
    await tile(name).waitFor();
  }
  if (place === "settings")
    await page.getByRole("link", { name: "Settings" }).click();
  else if (place) await tile(place).click();
  await page.evaluate(() => document.activeElement?.blur());
  return pointer;
}

let server, browser;
try {
  const archive = readFileSync(options.site);
  const env = Object.fromEntries(
    Object.entries(process.env).filter(([key]) => !key.startsWith("PH_")),
  );
  server = spawn(
    exe("target/debug/ph-switchboard"),
    [
      ...["--host", "127.0.0.1", "--port", "0"],
      ...["--data-dir", join(temp, "store"), "--connect", options.site],
      "--connect-sha256",
      createHash("sha256").update(archive).digest("hex"),
    ],
    {
      env: { ...env, RUST_LOG: "error" },
      stdio: ["ignore", "pipe", "inherit"],
    },
  );
  const lines = createInterface({ input: server.stdout });
  const signal = AbortSignal.timeout(30000);
  const [line] = await once(lines, "line", { signal });
  const origin = JSON.parse(line).url.replace(/\/$/, "");
  browser = await launch("chromium", undefined, { loopbackOnly: true });
  for (const theme of ["light", "dark"]) {
    let context, page;
    for (const name of chosen) {
      const screen = screens[name];
      const [width, height] = screen.size;
      const file = (side) => join(output, `${name}-${theme}-${side}.png`);
      const app = [screen.drives === undefined ? name : "window"];
      app.push("--size", ...screen.size.map(String));
      for (const drive of drives.slice(0, screen.drives ?? 0))
        app.push("--drive", drive);
      if (screen.page) app.push("--page", screen.page);
      if (screen.pointer) app.push("--pointer", ...screen.pointer.map(String));
      if (theme === "dark") app.push("--dark");
      execFileSync(
        exe("target/debug/examples/look"),
        [...app, "--output", file("native")],
        { env, stdio: ["ignore", "ignore", "inherit"], timeout: 60000 },
      );
      if (!context) {
        const picture = readFileSync(file("native"));
        context = await browser.newContext({
          deviceScaleFactor: picture.readUInt32BE(16) / width,
          colorScheme: theme,
          serviceWorkers: "block",
        });
        await context.addInitScript(
          (theme) => localStorage.setItem("ph:theme", theme),
          theme,
        );
        page = await context.newPage();
        page.on("pageerror", (error) => console.error(error));
      }
      await page.setViewportSize({ width, height });
      // The corner of the settings page, where nothing reacts.
      await page.mouse.move(width - 1, height - 1);
      const open = screen.drives === undefined ? gallery : start;
      const pointer = await open(page, origin, screen, name);
      await page.evaluate(() => document.fonts.ready);
      if (pointer) await page.mouse.move(...pointer);
      // Let the animations of the last step end.
      await page.waitForTimeout(pointer ? 1500 : 700);
      await page.screenshot({ path: file("connect") });
      await pair(context, file, screen.size, `${name}, ${theme}`);
      console.log(`${name} ${theme}: ${file("pair")}`);
    }
    await context?.close();
  }
} finally {
  await browser?.close();
  if (server) await stopServer(server);
  rmSync(temp, { recursive: true, force: true });
}

async function pair(context, file, [width, height], title) {
  const page = await context.newPage();
  const picture = (side) =>
    `<figure><figcaption>${side}</figcaption><img width="${width}" src="data:image/png;base64,${readFileSync(file(side.toLowerCase())).toString("base64")}"></figure>`;
  await page.setViewportSize({ width: 2 * width + 60, height: height + 60 });
  await page.setContent(
    `<title>${title}</title><style>body{margin:20px;display:flex;gap:20px;background:#888;font:600 14px system-ui;color:#fff}figure{margin:0}img{display:block;margin-top:6px}</style>
${picture("Connect")}${picture("Native")}`,
  );
  await page.screenshot({ path: file("pair") });
  await page.close();
}
