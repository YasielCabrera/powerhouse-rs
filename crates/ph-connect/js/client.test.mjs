// The build stops if Connect has no place for one of its changes. A small copy
// of the parts that it changes stands for the source of Connect.
import assert from "node:assert/strict";
import {
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import test from "node:test";
import { brand, defaultIcons } from "./brand.mjs";
import { buildClient, changes, HASHED } from "./client.mjs";

const { version } = JSON.parse(
  readFileSync("node_modules/@powerhousedao/reactor-browser/package.json"),
);
const page = `<html><head><link rel="icon" href="%BASE_URL%icon.ico" />
<link href="/style.css" rel="stylesheet" /></head>
<body><script type="module" src="/main.tsx"></script></body></html>`;
const files = {
  "package.json": JSON.stringify({ name: "connect", version }),
  "index.html": page,
  "style.css": "",
  "dist/style.css": "",
  "main.tsx": [
    ...Object.keys(changes).map((name) => `import "./src/${name}";`),
    'import "./src/store/reactor.ts";',
    'import "./src/reactor-worker-client.ts";',
    'import "@powerhousedao/powerhouse-vetra-packages/editors";',
  ].join("\n"),
  "src/store/reactor.ts": `
    import { setAttachmentService } from "@powerhousedao/reactor-browser";
    import { BrowserKeyStorage } from "@renown/sdk";
    import { BrowserPackageManager } from "../package-manager.js";
    console.log(setAttachmentService, BrowserKeyStorage, BrowserPackageManager);
    console.log(import.meta.env.BASE_URL, import("ph-bundled-packages-virtual"));
  `,
  "src/package-manager.ts": `
    import * as common from "@powerhousedao/powerhouse-vetra-packages";
    export class BrowserPackageManager { init() { return common; } }
  `,
  "src/reactor-worker-client.ts": `
    import { connectReactorClient } from "@powerhousedao/reactor-browser/rpc";
    console.log(connectReactorClient);
  `,
  "../../packages/powerhouse-vetra-packages/editors/generic-drive-explorer/module.ts":
    'import "./components/file-content-view.tsx"; export const explorer = 1;',
  "node_modules/@powerhousedao/design-system/package.json":
    '{"name":"@powerhousedao/design-system","version":"1.0.0"}',
  "node_modules/@powerhousedao/design-system/connect.js":
    "export const ConnectTooltip=1, ConnectTooltipProvider=2, Modal=3;",
};
for (const [name, texts] of Object.entries(changes))
  files["src/" + name] =
    texts.map(([from]) => `/* ${from} */`).join("\n") + "\nexport {};";
for (const name of defaultIcons) files["assets/" + name] = "";

function write(folder, files) {
  for (const [name, text] of Object.entries(files)) {
    const file = join(folder, name);
    mkdirSync(dirname(file), { recursive: true });
    writeFileSync(file, text);
  }
}

test("a build stops when Connect has no place for a change", async (t) => {
  const work = mkdtempSync(join(tmpdir(), "ph-connect-client-"));
  t.after(() => rmSync(work, { recursive: true, force: true }));
  const root = join(work, "source");
  const app = join(root, "apps/connect");
  const input = (name) => join(work, name + ".mjs");
  write(app, files);
  write(work, {
    "app.mjs": "export const app = 1;",
    "models.mjs": "export const models = 1;",
    "register.mjs": "export default () => {};",
  });
  const out = join(work, "out");
  const site = (more) =>
    buildClient({
      root,
      out,
      common: input("app"),
      models: input("models"),
      bundled: input("register"),
      localAttachments: true,
      production: true,
      base: "/team/",
      ...more,
    });
  const start = () => readFileSync(join(out, "index.html"), "utf8");
  // A browser keeps the files in this list for good.
  const listed = () => {
    const names = JSON.parse(readFileSync(join(out, HASHED), "utf8"));
    const kinds = readdirSync(out).filter((name) =>
      /^(chunk|asset)-/.test(name),
    );
    assert.deepEqual(names, kinds.sort());
    return names;
  };

  await site();
  listed();
  assert.match(start(), /href="\/team\/icon.ico"/);
  assert.match(start(), /src="\/team\/bootstrap.js"/);

  const shell = join(work, "shell");
  await buildClient({
    root,
    out: shell,
    production: true,
    capture: true,
    bundled: "ph-bundled-packages-virtual",
  });
  write(shell, {
    "ph-shell.json": JSON.stringify({ version }),
    "asset-BROOM567.woff2": "font",
  });
  rmSync(out, { recursive: true });
  await site({ root: undefined, shell, profileNamespace: "test" });
  assert(listed().includes("asset-BROOM567.woff2"));
  assert.match(start(), /src="\/team\/bootstrap.js"/);

  // The program that imports the file knows its new name, as after a change
  // in Connect. So only the build can miss it.
  for (const name of ["reactor-worker-client.ts", "generic/ui.tsx"]) {
    const [old, main] = [join(app, "src", name), join(app, "main.tsx")];
    const moved = name.replace(".", "-new.");
    renameSync(old, join(app, "src", moved));
    writeFileSync(main, files["main.tsx"].replace(name, moved));
    await assert.rejects(site(), (error) => error.message.includes(name));
    renameSync(join(app, "src", moved), old);
    writeFileSync(main, files["main.tsx"]);
  }

  // Another import from the same package does not set the file service.
  const store = join(app, "src/store/reactor.ts");
  const text = files["src/store/reactor.ts"];
  writeFileSync(store, text.replaceAll("setAttachmentService", "addDrive"));
  await assert.rejects(site(), /the file service in src\/store\/reactor\.ts/);
  writeFileSync(store, text);

  writeFileSync(join(app, "index.html"), page.replace("%BASE_URL%", "/"));
  await assert.rejects(site(), /index\.html: expected %BASE_URL%/);
  const { page: change } = brand({
    project: work,
    config: { connect: {} },
    assets: join(app, "assets"),
    path: "/",
  });
  assert.throws(
    () => change("<html></html>"),
    /index\.html: expected <\/head>/,
  );
});
