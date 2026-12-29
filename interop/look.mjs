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
  writeFileSync,
} from "node:fs";
import { zipSync } from "fflate";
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
    theme: { type: "string", multiple: true, default: ["light", "dark"] },
    // An earlier build of the example `look`, to see what a change did.
    program: { type: "string" },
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

if (!options.program)
  execFileSync(
    "cargo",
    ["build", "--quiet", "--locked", "-p", "ph-desktop", "--example", "look"],
    { cwd: root, stdio: "inherit" },
  );
const program = resolve(options.program ?? exe("target/debug/examples/look"));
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
/** What is in the drives, as the native example reads it. */
const long = "that is much too long for its tile";
const entries = {
  "Product studio": [
    ...["Reports/", "Reports/2026/", "Research/", "Archive/"],
    "Reports/2026/First quarter|lab/sprint",
    ...["Release plan", "Budget", "Team notes", "Interviews", "Roadmap"].map(
      (name) => `${name}|lab/sprint`,
    ),
    ...["Photos", "Contracts"].map((name) => `${name}|lab/files`),
  ],
  "A drive with a very long name": [
    `A folder with a name ${long}/`,
    `A folder with a name ${long}/And another one below it with a long name/`,
    `A folder with a name ${long}/And another one below it with a long name/Third/`,
    `A document with a name ${long}|lab/sprint`,
  ],
  "Drive 4": ["Release plan|lab/sprint"],
  "Drive 5": ["Release plan|lab/sprint"],
};
/** Files for a drop. The first one is in the drive already. */
const files = ["Release plan.sprint.phd", "Weather report.phd", "Broken.phd"];
/** Documents with operations. The native window imports what Connect made. */
const documents = {
  "Launch plan": "Launch plan.sprint.phd",
  "Long history": "Long history.sprint.phd",
};
const text = "Ship the first offline workspace to the pilot team";
const goals = (count) =>
  Array.from({ length: count }, (_, i) => ["SET_GOAL", { goal: `Goal ${i}` }]);
const edits = {
  "Launch plan": [
    ["SET_GOAL", { goal: text }],
    ["ADD_TASK", { id: "map", title: "Draw the map of the workspace" }],
    ["ADD_TASK", { id: "invite", title: "Invite the pilot team" }],
    ["COMPLETE_TASK", { id: "map" }],
    // This one has an error.
    ["COMPLETE_TASK", { id: "none" }],
  ],
  "Long history": goals(230),
};
/** The steps for a click at this place. */
const click = (x, y) => [`move ${x} ${y}`, "down", "up"];
const studio = { drives: 3, page: "Product studio" };
const account = click(29, 701);
const wallet = "0x52908400098527886E0F7030069857D2E4169EE7";
const plan = { drives: 3, document: "Launch plan", page: "Research" };
/** `face` is a part of the design system that Connect shows only in a certain
 * state. `interop/look/connect.jsx` draws it over the page of the document. */
const developer = { ...plan, face: "state", pretend: ["--developer"] };
const history = [...click(955, 48), "wait 700"];
/** Connect opens `modal` by its type. `pretend` does it in the native window
 * where no click leads to it. */
const three = { size: wide, drives: 3 };
const settings = { ...three, page: "settings" };
/** `face` is a page of the inspector, whose tab is at `x`. */
const inspectors = (all, face = "inspector", x = 204) =>
  Object.fromEntries(
    Object.entries(all).map(([name, steps]) => [
      name,
      {
        ...{ ...three, over: face },
        pretend: ["--dialog", "inspector", "--stored", "--remote"],
        steps: ["wait 500", ...click(x, 98), "wait 500", ...steps, "wait 700"],
      },
    ]),
  );
/** The dead letters are the last table of a channel. */
const letters = [...click(930, 236), "wait 500", "move 600 600", "wheel 2000"];
const silent = "http://127.0.0.1:9/d/team";
const address = (text) => [
  ...[...click(29, 224), ...click(689, 164), ...click(598, 232)],
  ...(text ? [`type ${text}`] : []),
  "wait 3000",
];
const installs = (flag) =>
  Object.keys(packages).flatMap((name) => [flag, manifest(name)]);
const packages = {
  "example/board": ["2.1.0", "A board for each sprint", "Planning"],
  "example/reports": ["1.4.0", "Reports with charts for a team", "Reports"],
};
const manifest = (name) => join(temp, name.split("/")[1], "powerhouse.json");
/** Each screen has the size of its window. The ones of the whole window also
 * have the number of drives, and can have the page and what the person does
 * there. The workspace of Connect gets its drives one after the other, so
 * these are in the order of that number. */
const screens = {
  controls: { size: [1100, 880] },
  dialog: { size: [900, 560] },
  icons: { size: [1200, 560] },
  "start-no-drives": { size: wide, drives: 0 },
  "start-no-drives-narrow": { size: narrow, drives: 0 },
  start: { size: wide, drives: 3 },
  "start-narrow": { size: narrow, drives: 3 },
  "start-tooltip": { size: wide, drives: 3, steps: ["move 29 96"] },
  "start-tile": { size: wide, drives: 3, steps: ["move 541 128"] },
  "start-login": { size: wide, drives: 3, steps: ["move 29 701"] },
  account: { size: wide, drives: 3, steps: account },
  "account-person": { size: wide, drives: 3, steps: account, person: "Ada" },
  "account-address": { size: wide, drives: 3, steps: account, person: "" },
  "account-copied": {
    ...{ size: wide, drives: 3, person: "Ada" },
    steps: [...account, ...click(120, 588), "move 700 700"],
  },
  ...Object.fromEntries(
    ["lost", "held", "unusable"].map((state) => [
      "connection-" + state,
      {
        ...{ size: wide, drives: 3, over: state },
        pretend: ["--connection", state, "--stored"],
      },
    ]),
  ),
  "connection-narrow": {
    ...{ size: narrow, drives: 3, over: "unusable" },
    pretend: ["--connection", "unusable", "--stored"],
  },
  "drive-empty": { size: wide, drives: 3, page: "Research" },
  drive: { size: wide, ...studio },
  "drive-narrow": { size: narrow, ...studio },
  "drive-folder": {
    size: wide,
    drives: 3,
    page: "Product studio/Reports/2026",
  },
  "drive-long-names": {
    size: wide,
    drives: 3,
    page: "A drive with a very long name",
  },
  "drive-long-path": {
    size: narrow,
    drives: 3,
    page: entries["A drive with a very long name"][2]
      .replace(/^/, "A drive with a very long name/")
      .slice(0, -1),
  },
  "drive-hover-file": { size: wide, ...studio, steps: ["move 200 230"] },
  "drive-folder-menu": { size: wide, ...studio, steps: click(320, 122) },
  "drive-file-menu": { size: wide, ...studio, steps: click(326, 234) },
  "drive-rename-folder": {
    size: wide,
    ...studio,
    steps: [...click(320, 122), ...click(320, 229)],
  },
  "drive-rename-file": {
    size: wide,
    ...studio,
    steps: [...click(326, 234), ...click(326, 341)],
  },
  "drive-new-folder": { size: wide, ...studio, steps: click(300, 24) },
  "drive-new-document": { size: wide, ...studio, steps: click(1100, 178) },
  "drive-delete-folder": {
    size: wide,
    ...studio,
    steps: [...click(320, 122), ...click(320, 266)],
  },
  "drive-delete-file": {
    size: wide,
    ...studio,
    steps: [...click(326, 234), ...click(326, 378)],
  },
  "drive-hover-folder": { size: wide, ...studio, steps: ["move 200 122"] },
  "drive-new-document-type": {
    size: wide,
    ...studio,
    steps: [...click(1100, 178), ...click(600, 420)],
  },
  "drive-refused": {
    ...three,
    page: "Product studio",
    over: "refused-guest",
    pretend: ["--dialog", "refused-drive"],
  },
  "drive-refused-person": {
    ...three,
    page: "Product studio",
    over: "refused-person",
    pretend: ["--dialog", "refused-drive"],
    person: "Ada",
  },
  "document-erased": {
    ...three,
    page: "Product studio",
    over: "erased",
    pretend: ["--dialog", "erased"],
  },
  "drive-drag": {
    size: wide,
    ...studio,
    steps: [
      "move 200 234",
      "down",
      "move 260 200",
      "move 460 130",
      "move 470 125",
    ],
  },
  settings: { size: wide, drives: 3, page: "settings" },
  "drive-drop-zone": {
    size: wide,
    drives: 4,
    page: "Drive 4",
    steps: [`hold ${files.join("|")}`],
  },
  "drive-uploads": {
    size: wide,
    drives: 4,
    page: "Drive 4",
    steps: [`drop ${files.join("|")}`, "wait 1500"],
  },
  "drive-upload-exists": {
    size: wide,
    drives: 5,
    page: "Drive 5",
    steps: [`drop ${files[0]}`, "wait 1500", ...click(1110, 721)],
  },
  "document-toolbar": {
    size: wide,
    ...developer,
    native: [...click(911, 119), "move 1199 779"],
  },
  "document-toolbar-narrow": {
    size: [600, 700],
    ...developer,
    native: [...click(480, 119), "move 599 699"],
  },
  "document-old-version": {
    size: wide,
    ...developer,
    face: "old",
    pretend: ["--developer", "--model", "lab/sprint=2"],
    native: [...click(911, 119), "move 1199 779"],
  },
  "document-update": {
    size: wide,
    ...developer,
    face: "update",
    pretend: ["--developer", "--model", "lab/sprint=2"],
    native: [...click(911, 119), ...click(879, 48), "move 1199 779"],
  },
  "document-no-editor": {
    size: wide,
    ...plan,
    face: "no-editor",
    pretend: ["--without-editors"],
  },
  "document-no-model": {
    size: wide,
    ...plan,
    face: "no-model",
    pretend: ["--model", "lab/sprint=none"],
  },
  "document-no-version": {
    size: wide,
    ...plan,
    face: "no-version",
    pretend: ["--model", "lab/sprint=0"],
  },
  "document-missing-models": {
    size: wide,
    ...plan,
    face: "missing",
    pretend: ["--model", "lab/sprint=none"],
    native: [...click(1140, 23), "move 1199 779"],
  },
  "document-stopped-editor": {
    size: wide,
    ...plan,
    face: "stopped",
    pretend: ["--broken", "Cannot read properties of undefined"],
  },
  "document-history": { size: wide, ...plan, native: history, history: true },
  "document-history-narrow": {
    size: narrow,
    ...plan,
    native: [...click(358, 48), "wait 700"],
    history: true,
  },
  "document-history-scopes": {
    size: wide,
    ...plan,
    native: history,
    history: true,
    steps: click(1110, 41),
  },
  "document-history-details": {
    size: wide,
    ...plan,
    native: history,
    history: true,
    steps: ["move 215 201"],
  },
  "document-history-signature": {
    size: wide,
    ...plan,
    native: history,
    history: true,
    steps: ["move 975 201"],
  },
  "document-history-pages": {
    size: wide,
    ...plan,
    document: "Long history",
    native: history,
    history: true,
  },
  "dialog-add-drive": { ...three, steps: click(29, 224) },
  "dialog-add-drive-address": { ...three, steps: address("") },
  "dialog-add-drive-wrong-address": { ...three, steps: address("team drive") },
  "dialog-add-drive-no-answer": { ...three, steps: address(silent) },
  "dialog-drive-settings": {
    ...three,
    page: "Product studio",
    modal: "driveSettings",
    pretend: ["--dialog", "drive-settings"],
  },
  "dialog-delete-drive": {
    ...three,
    page: "Product studio",
    modal: "deleteDrive",
    pretend: ["--dialog", "delete-drive"],
  },
  "dialog-no-access": {
    ...three,
    modal: "driveAuthRequired",
    pretend: ["--dialog", "no-access"],
  },
  ...inspectors({
    "inspector-tables": [],
    "inspector-rows": click(200, 227),
    "inspector-filter": [
      ...[...click(200, 227), "wait 700", ...click(1058, 179)],
    ],
  }),
  ...inspectors({ "inspector-remotes": [] }, "inspector-remotes", 468),
  ...inspectors(
    { "inspector-channel": click(930, 236), "inspector-letters": letters },
    "inspector-remotes",
    468,
  ),
  ...inspectors({ "inspector-queue": [] }, "inspector-queue", 732),
  ...inspectors({ "inspector-integrity": [] }, "inspector-integrity", 996),
  "dialog-newer-version": {
    ...three,
    modal: "documentVersionUnsupported",
    pretend: ["--dialog", "newer"],
  },
  "dialog-open-file": {
    ...three,
    opens: files.slice(0, 1),
    steps: ["wait 700"],
  },
  "dialog-open-files": { ...three, opens: files, steps: ["wait 700"] },
  "dialog-clear-storage": {
    ...settings,
    pretend: ["--stored"],
    steps: [...click(180, 183), ...click(379, 409)],
  },
  "settings-packages": {
    ...settings,
    face: "packages",
    pretend: installs("--package"),
  },
  "settings-packages-newer": {
    ...settings,
    face: "newer-package",
    pretend: [...installs("--package"), "--dialog", "newer-package"],
  },
  "settings-packages-menu": {
    ...settings,
    face: "newer-package",
    pretend: [...installs("--package"), "--dialog", "newer-package"],
    steps: click(1031, 300),
  },
  "settings-packages-none": {
    ...settings,
    face: "packages",
    pretend: installs("--package"),
    steps: [...click(500, 221), "type xyz"],
  },
  "settings-packages-available": {
    ...settings,
    face: "available",
    pretend: installs("--offer"),
    steps: click(868, 161),
  },
  // It is the first page of a site that packages cannot change.
  "settings-editors": {
    ...settings,
    pretend: installs("--package"),
    native: click(180, 143),
  },
  "settings-danger": {
    ...settings,
    pretend: ["--stored"],
    steps: click(180, 183),
  },
  "settings-narrow": { size: narrow, drives: 3, page: "settings" },
  "settings-danger-narrow": {
    ...{ size: narrow, drives: 3, page: "settings" },
    pretend: ["--stored"],
    steps: click(180, 183),
  },
  "account-narrow": {
    ...{ size: narrow, drives: 3, person: "Ada" },
    steps: click(416, 668),
  },
  "dialog-add-drive-narrow": {
    ...{ size: narrow, drives: 3 },
    steps: click(196, 668),
  },
  "start-focus": {
    ...three,
    steps: ["key Tab", "key Tab", "key Tab"],
  },
  "settings-about": { ...settings, steps: click(180, 223) },
  "start-many-drives": { size: wide, drives: drives.length },
  "start-many-drives-end": {
    size: wide,
    drives: drives.length,
    steps: ["move 700 500", "wheel 3000", "wait 700"],
  },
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
async function serve(page, origin) {
  script ??= await bundle();
  await page.unroute(origin + "/look.js*");
  await page.route(origin + "/look.js*", (route) =>
    route.fulfill({ contentType: "text/javascript", body: script }),
  );
}
/** Draw a part of the design system in the place of the editor. */
async function draw(page, origin, face, packages) {
  await serve(page, origin);
  await page.evaluate(
    async ([face, packages]) => {
      const { read } = window.ph.reactorClient;
      const id = window.ph.selectedNodeId;
      window.LOOK = { face, packages };
      if (id && !packages) {
        const { results: rows } = await read.getOperations(id);
        const operations = rows.filter(
          ({ action }) => action.scope === "global",
        );
        window.LOOK = { face, document: await read.get(id), operations };
      }
      const over = document.createElement("div");
      over.id = "gallery";
      over.className = "bg-background";
      const frame = document
        .querySelector(
          packages
            ? "nav[aria-label=Settings] + main"
            : "#document-editor-container",
        )
        .getBoundingClientRect();
      const { left, bottom } = frame;
      // The page of a document goes to the edges, and a tab has a frame.
      const [top, right, inset] = packages
        ? [frame.top, innerWidth - frame.right, 1]
        : [0, 0, 0];
      over.style.cssText = `position:fixed;display:${packages ? "flex" : "block"};left:${left + inset}px;right:${right + inset}px;top:${top + inset}px;bottom:${innerHeight - bottom + inset}px;overflow:auto`;
      document.body.append(over);
      const script = document.createElement("script");
      script.type = "module";
      script.src = "/look.js?" + face;
      document.head.append(script);
    },
    [face, packages],
  );
  await page.waitForSelector("#ready", { state: "attached", timeout: 10000 });
}
/** Draw a part of Connect over a page that stays as it is. */
async function cover(page, origin, face) {
  await serve(page, origin);
  await page.evaluate((face) => {
    window.LOOK = { face };
    const over = document.createElement("div");
    over.id = "gallery";
    document.body.append(over);
    const script = document.createElement("script");
    script.type = "module";
    script.src = "/look.js?" + face;
    document.head.append(script);
  }, face);
  await page.waitForSelector("#ready", { state: "attached", timeout: 10000 });
}
async function gallery(page, origin, _screen, name) {
  script ??= await bundle();
  const html = await (await fetch(origin)).text();
  const styles = html.match(/<link[^>]+stylesheet[^>]*>/g).join("");
  await page.route(
    ({ pathname }) => pathname === "/look",
    (route) =>
      route.fulfill({
        contentType: "text/html",
        body: `<!doctype html>${styles}<body class="bg-background text-foreground">
<div id="gallery"></div><script type="module" src="/look.js"></script>`,
      }),
  );
  await serve(page, origin);
  // Only another query makes the browser load the page again.
  await page.goto(`${origin}/look?${name}#${name}`);
  await page.waitForSelector("#ready", { state: "attached", timeout: 10000 });
}
const filled = new Set();
/** Connect makes the documents, and the native window reads the same files. */
async function makeFiles(page, origin) {
  await page.goto(origin);
  await page.waitForFunction(() => window.ph?.reactorClient);
  for (const file of [...files, ...Object.values(documents)]) {
    const name = file.split(".")[0];
    const doc = await page.evaluate(
      async ([name, edits]) => {
        const { read, write } = window.ph.reactorClient;
        const draft = await read.newDocument("lab/sprint");
        draft.header.name = name;
        await (
          await write.create(draft)
        ).readable;
        const { results } = await read.find({ type: "lab/sprint" });
        const { id } = results.find(
          ({ header }) => header.name === name,
        ).header;
        const actions = edits.map(([type, input], i) => ({
          id: crypto.randomUUID(),
          type,
          input,
          scope: "global",
          timestampUtcMs: new Date(Date.now() + i).toISOString(),
        }));
        // An operation with an error makes the handle fail, not the write.
        const job =
          actions.length && (await write.execute(id, "main", actions));
        await job?.readable?.catch(() => undefined);
        const doc = await read.get(id);
        const rows = [];
        for (let cursor = ""; cursor !== undefined;) {
          const page = await read.getOperations(id, undefined, undefined, {
            cursor,
            limit: 100,
          });
          rows.push(...page.results);
          cursor = page.nextCursor || undefined;
        }
        const operations = Object.groupBy(rows, ({ action }) => action.scope);
        return JSON.parse(JSON.stringify({ ...doc, operations }));
      },
      [name, edits[name] ?? []],
    );
    const parts = {
      "header.json": doc.header,
      "state.json": doc.initialState,
      "current-state.json": doc.state,
      "operations.json": doc.operations,
    };
    for (const [name, part] of Object.entries(parts))
      parts[name] = Buffer.from(JSON.stringify(part));
    const bytes = file === "Broken.phd" ? "no document" : zipSync(parts);
    writeFileSync(join(temp, file), bytes);
  }
}
/** The same content as in the native window. */
async function fill(page, drive) {
  if (filled.has(drive) || !entries[drive]) return;
  filled.add(drive);
  await page.evaluate(
    async ([drive, entries]) => {
      const { read, write } = window.ph.reactorClient;
      const type = "powerhouse/document-drive";
      const { results } = await read.find({ type });
      const { id } = results.find(({ header }) => header.name === drive).header;
      const folders = new Map();
      for (const entry of entries) {
        const [path, model] = entry.replace(/\/$/, "").split("|");
        const at = path.lastIndexOf("/");
        const [above, name] = [
          path.slice(0, Math.max(at, 0)),
          path.slice(at + 1),
        ];
        const parent = folders.get(above);
        if (!model) {
          const folder = await write.drives.addFolder(id, name, parent);
          await folder.readable;
          folders.set(path, folder.nodeId);
          continue;
        }
        const draft = await read.newDocument(model);
        draft.header.name = name;
        await (
          await write.drives.addFile(id, draft, parent)
        ).readable;
      }
    },
    [drive, entries[drive]],
  );
}
const read = (file) => [file, [...readFileSync(join(temp, file))]];
/** Open a modal of Connect by its type, for the drive that is open. */
async function show(page, type, drive) {
  await page.evaluate(
    async ([type, name]) => {
      const { results } = await window.ph.reactorClient.read.find({
        type: "powerhouse/document-drive",
      });
      const drive = results.find(({ header }) => header.name === name);
      const modal = {
        type,
        driveId: drive?.header.id,
        documentType: "lab/sprint",
        requiredVersion: 2,
        availableVersions: [1],
      };
      dispatchEvent(new CustomEvent("ph:setModal", { detail: { modal } }));
    },
    [type, drive],
  );
}
/** Show the window as this person sees it after the sign-in. */
async function signIn(page, username) {
  await page.waitForFunction(() => window.ph?.renown?.on);
  await page.evaluate(
    ([address, username]) => {
      const user = { address, profile: { username } };
      const renown = Object.create(window.ph.renown, {
        user: { value: user },
        status: { value: "authorized" },
        on: { value: () => () => {} },
      });
      dispatchEvent(new CustomEvent("ph:setRenown", { detail: { renown } }));
    },
    [wallet, username],
  );
  await page.waitForTimeout(300);
}
async function act(page, step) {
  const [name, ...rest] = step.split(" ");
  const value = rest.join(" ");
  if (name === "move") await page.mouse.move(...rest.map(Number));
  if (name === "down") await page.mouse.down();
  if (name === "up") await page.mouse.up();
  if (name === "wheel") await page.mouse.wheel(0, Number(rest[0]));
  if (name === "key") await page.keyboard.press(value);
  if (name === "type") await page.keyboard.type(value);
  if (name === "wait") await page.waitForTimeout(Number(value));
  if (name === "hold" || name === "drop") {
    await page.evaluate(
      ([type, files]) => {
        const dataTransfer = new DataTransfer();
        for (const [name, bytes] of files)
          dataTransfer.items.add(new File([new Uint8Array(bytes)], name));
        const event = { bubbles: true, cancelable: true, dataTransfer };
        const at = document.elementFromPoint(700, 600);
        at.dispatchEvent(new DragEvent(type, event));
      },
      [name === "hold" ? "dragover" : name, value.split("|").map(read)],
    );
  }
  await page.waitForTimeout(200);
}
/** The whole window, in the same browser profile as the screens before it. */
async function start(page, origin, screen) {
  const { drives: count, page: place, document: doc } = screen;
  await page.goto(origin);
  const tile = (name) => page.getByRole("heading", { name, exact: true });
  await tile("Create New Drive").waitFor();
  for (const name of drives.slice(await page.locator("a h3").count(), count)) {
    await tile("Create New Drive").click();
    const field = page.getByRole("textbox", { name: "Drive name" });
    await field.pressSequentially(name);
    await page.getByRole("button", { name: "Create new drive" }).click();
    await page.waitForURL((url) => url.pathname !== "/");
    await fill(page, name);
    await page.goto(origin);
    await tile(name).waitFor();
  }
  if (place === "settings") {
    await page.getByRole("link", { name: "Settings" }).click();
    await page.locator("nav[aria-label=Settings] + main").waitFor();
  } else if (place) {
    const [drive, ...folders] = place.split("/");
    await tile(drive).click();
    for (const folder of folders)
      await page.getByText(folder, { exact: true }).first().click();
  }
  if (doc) {
    const tile = page.getByText(doc, { exact: true }).first();
    if (!filled.has(doc)) {
      filled.add(doc);
      await act(page, `drop ${documents[doc]}`);
      await tile.waitFor();
      await page.getByText("Upload successful").waitFor();
      // The message stays there after a new start.
      await page.getByLabel("Close", { exact: true }).first().click();
      // The next start sorts the drives by their last changes. The native
      // window starts with all of its content.
      await page.goto(origin);
      await page.getByRole("heading", { name: place, exact: true }).click();
      await tile.waitFor();
    }
    await tile.click();
    await page.locator("#document-editor-container").waitFor();
    if (screen.face) await draw(page, origin, screen.face);
    if (screen.history) {
      await page.goto(page.url().split("?")[0] + "?history");
      await page.getByText("Revision ").first().waitFor();
      await page.waitForTimeout(500);
    }
  }
  if (place === "settings" && screen.face)
    await draw(page, origin, screen.face, packages);
  await page.evaluate(() => document.activeElement?.blur());
  if (screen.person !== undefined) await signIn(page, screen.person);
  if (screen.over) await cover(page, origin, screen.over);
  if (screen.modal) await show(page, screen.modal, place);
  if (screen.opens)
    await page.evaluate(
      (files) =>
        window.LAUNCH({
          files: files.map(([name, bytes]) => ({
            kind: "file",
            name,
            getFile: () => new File([new Uint8Array(bytes)], name),
          })),
        }),
      screen.opens.map(read),
    );
  const { width, height } = page.viewportSize();
  await page.mouse.move(width - 1, height - 1);
}

/** The packages of the native window. Connect gets the same facts. */
function makePackages() {
  for (const [name, [version, description, category]] of Object.entries(
    packages,
  )) {
    const folder = join(manifest(name), "..");
    mkdirSync(folder);
    const about = {
      ...{ name, version, description, category },
      publisher: { name: "Example", url: "https://example.com" },
    };
    const files = {
      "package.json": JSON.stringify(about),
      "editor.js": `void "${name}"`,
    };
    const artifacts = Object.entries(files).map(([path, text]) => {
      writeFileSync(join(folder, path), text);
      const sha256 = createHash("sha256").update(text).digest("hex");
      return { path, sha256 };
    });
    const editor = {
      ...{ kind: "editor", path: "editor.js", export: "Board" },
      options: { documentTypes: ["lab/sprint"], editorId: about.category },
    };
    const facts = { formatVersion: 1, hostApi: 1, name, artifacts };
    writeFileSync(
      manifest(name),
      JSON.stringify({ ...facts, extensions: [editor] }),
    );
  }
}
let service, browser;
try {
  makePackages();
  const archive = readFileSync(options.site);
  const env = Object.fromEntries(
    Object.entries(process.env).filter(([key]) => !key.startsWith("PH_")),
  );
  service = spawn(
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
  const lines = createInterface({ input: service.stdout });
  const signal = AbortSignal.timeout(30000);
  const [line] = await once(lines, "line", { signal });
  const origin = JSON.parse(line).url.replace(/\/$/, "");
  browser = await launch("chromium", undefined, { loopbackOnly: true });
  const needs = ({ page, document, opens }) =>
    document || opens || page?.match(/^Drive [45]$/);
  if (chosen.some((name) => needs(screens[name]))) {
    const context = await browser.newContext({
      serviceWorkers: "block",
      timezoneId: "UTC",
    });
    await makeFiles(await context.newPage(), origin);
    await context.close();
  }
  for (const theme of options.theme) {
    let context, page;
    // What the profile of the browser has.
    let known = { drives: 0, document: false };
    for (const name of chosen) {
      const screen = screens[name];
      const [width, height] = screen.size;
      const own = Boolean(screen.document);
      // The drives and documents of an earlier screen would change this one.
      if (context && (screen.drives < known.drives || own !== known.document)) {
        await context.close();
        context = undefined;
      }
      if (!context) known = { drives: 0, document: own };
      known.drives = Math.max(known.drives, screen.drives ?? 0);
      const file = (side) => join(output, `${name}-${theme}-${side}.png`);
      const app = [screen.drives === undefined ? name : "window"];
      app.push("--size", ...screen.size.map(String));
      for (const drive of drives.slice(0, screen.drives ?? 0)) {
        app.push("--drive", drive);
        for (const entry of entries[drive] ?? [])
          app.push("--entry", `${drive}/${entry}`);
      }
      const { page: place, document: doc, pretend = [] } = screen;
      if (doc) {
        const path = `${place}/${doc}`;
        app.push("--entry", `${path}|${join(temp, documents[doc])}`);
        app.push("--page", path);
      } else if (place) app.push("--page", place);
      app.push(...pretend);
      if (screen.person !== undefined)
        app.push("--person", `${screen.person}=${wallet}`);
      for (const file of screen.opens ?? [])
        app.push("--open", join(temp, file));
      for (const step of [...(screen.native ?? []), ...(screen.steps ?? [])]) {
        const [, does, held] = step.match(/^(hold|drop) (.+)$/) ?? [];
        const paths = held?.split("|").map((file) => join(temp, file));
        app.push("--step", does ? `${does} ${paths.join("|")}` : step);
      }
      if (theme === "dark") app.push("--dark");
      execFileSync(program, [...app, "--output", file("native")], {
        env,
        stdio: ["ignore", "ignore", "inherit"],
        timeout: 60000,
      });
      if (!context) {
        filled.clear();
        const picture = readFileSync(file("native"));
        context = await browser.newContext({
          deviceScaleFactor: picture.readUInt32BE(16) / width,
          colorScheme: theme,
          serviceWorkers: "block",
          // The native window has the times of UTC. Connect writes "UTC" next
          // to the times of the computer.
          timezoneId: "UTC",
        });
        await context.addInitScript(
          (theme) => localStorage.setItem("ph:theme", theme),
          theme,
        );
        // The browser gives files only to an installed app.
        await context.addInitScript(() => {
          const setConsumer = (consumer) => (window.LAUNCH = consumer);
          Object.defineProperty(window, "launchQueue", {
            value: { setConsumer },
          });
        });
        page = await context.newPage();
        page.on("pageerror", (error) => console.error(error));
      }
      await page.setViewportSize({ width, height });
      // The corner of the settings page, where nothing reacts.
      await page.mouse.move(width - 1, height - 1);
      const open = screen.drives === undefined ? gallery : start;
      await open(page, origin, screen, name);
      await page.evaluate(() => document.fonts.ready);
      await page.waitForTimeout(300);
      for (const step of screen.steps ?? []) await act(page, step);
      // Let the animations of the last step end.
      await page.waitForTimeout(screen.steps ? 1500 : 400);
      await page.screenshot({ path: file("connect"), caret: "initial" });
      await page.mouse.up();
      await pair(context, file, screen.size, `${name}, ${theme}`);
      console.log(`${name} ${theme}: ${file("pair")}`);
    }
    await context?.close();
  }
} finally {
  await browser?.close();
  if (service) await stopServer(service);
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
