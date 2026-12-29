// The document toolbar of the design system in an editor of a package. Each of
// its buttons must reach the native app, which has no other way to do the work.
import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { bundleEditor } from "../crates/ph-desktop/js/bundle.mjs";
import { launch } from "../crates/ph-connect-worker/tests/launch.mjs";

const source = process.env.PH_TS_SOURCE;
if (!source) throw new Error("PH_TS_SOURCE must have the TypeScript checkout");
const design = join(source, "packages/design-system/dist/connect/index.js");
const definition = JSON.parse(
  await readFile("crates/ph-examples/definitions/sprint.definition.json"),
);
// The page of the app, as crates/ph-desktop/src/web.rs puts it together.
const part = (name) => readFile(join("crates/ph-desktop/js", name), "utf8");
const boot = `${await part("page.html")}<script>${await part("page.js")}</script>`;
const dir = await mkdtemp(join(tmpdir(), "ph-toolbar-"));
let browser;
try {
  const entry = join(dir, "editor.jsx");
  await writeFile(
    entry,
    `import { DocumentToolbar } from ${JSON.stringify(resolve(design))};
export const Editor = {
  config: { id: "toolbar", name: "Toolbar" },
  documentTypes: ["lab/sprint"],
  Component: ({ document }) => <DocumentToolbar document={document} />,
};
`,
  );
  await bundleEditor(entry, "Editor", ["lab/sprint"], dir, {
    editorId: "toolbar",
    readDrive: true,
  });
  const script = await readFile(join(dir, "editor.js"), "utf8");

  const doc = (id, name, documentType, state, version = 1) => ({
    header: {
      id,
      name,
      documentType,
      slug: id,
      branch: "main",
      revision: { document: 1, global: 2 },
      createdAtUtcIso: "2026-01-01T00:00:00.000Z",
      lastModifiedAtUtcIso: "2026-01-01T00:00:00.000Z",
      sig: { publicKey: {}, nonce: "" },
      protocolVersions: { "base-reducer": 3 },
    },
    state: {
      auth: {},
      document: { version },
      global: state,
      local: {},
    },
    initialState: { auth: {}, document: { version }, global: {}, local: {} },
    operations: {},
    clipboard: [],
  });
  const node = { id: "plan", name: "Plan", kind: "file", parentFolder: null };
  const sprint = { name: "", goal: "", tasks: [] };
  const model = (version, from) => {
    const copy = structuredClone(definition);
    copy.specifications[0].version = version;
    return { version, definition: copy, from };
  };
  const packet = {
    document: doc("plan", "Plan", "lab/sprint", sprint),
    drive: doc("studio", "Studio", "powerhouse/document-drive", {
      name: "Studio",
      icon: null,
      nodes: [{ ...node, documentType: "lab/sprint" }],
    }),
    nodes: [{ ...node, documentType: "lab/sprint" }],
    models: [model(1, null), model(2, 1)],
    switchboard: true,
  };

  browser = await launch("chromium", undefined, { loopbackOnly: true });
  const page = await browser.newPage();
  const errors = [];
  page.on("console", (line) => {
    if (line.type() === "error") errors.push(line.text());
  });
  page.on("pageerror", (error) => errors.push(error.stack));
  const requests = [];
  const available = { undo: true, redo: false };
  await page.exposeFunction("sent", async (text) => {
    const message = JSON.parse(text);
    if (message.type === "error") errors.push(message.message);
    if (message.type === "host") requests.push(message.request);
    if (message.type === "query") {
      const { method } = message.query;
      const result =
        method === "undoRedo"
          ? { canUndo: available.undo, canRedo: available.redo }
          : { results: [], totalCount: 0 };
      await run("reply", [message.id, { result }]);
    }
    if (message.type === "dispatch") {
      const [action] = message.actions;
      const document = structuredClone(packet.document);
      document.header.name = action.input.name;
      requests.push(action.type);
      const receipt = { job: { id: "1" } };
      await run("reply", [message.id, { receipt, document }]);
    }
  });
  await page.addInitScript(() => {
    window.ipc = { postMessage: (text) => void window.sent(text) };
  });
  await page.goto("about:blank");
  await page.setContent(boot);
  // The app runs its code in this way too, so that the rules of the page
  // apply to it. Zod looks for `eval` at its first use.
  const run = (code, value) =>
    page.evaluate(
      ([code, value]) =>
        void setTimeout(() => window.powerhouse[code](...value)),
      [code, value],
    );
  await page.evaluate((source) => {
    const script = document.createElement("script");
    script.textContent = source;
    setTimeout(() => document.head.append(script));
  }, script);
  await page.waitForFunction(() => window.powerhouse);
  const show = () => run("render", [packet]);
  await show();
  const first = page.getByRole("button").first();
  await first.waitFor({ timeout: 5000 }).catch(() => {
    throw new Error("No toolbar: " + errors.join("\n"));
  });

  const press = async (name) => {
    await page.getByRole("button", { name, exact: true }).click();
    await page.waitForTimeout(150);
    return requests.splice(0);
  };
  const buttons = await page
    .getByRole("button")
    .evaluateAll((all) => all.map((b) => b.getAttribute("aria-label")));
  assert.deepEqual(buttons, [
    "Undo",
    "Redo",
    "Download",
    "Update document",
    "Open document revision history",
    "Open link in Switchboard",
    "Close document",
  ]);
  const redo = page.getByRole("button", { name: "Redo" });
  assert(await redo.isDisabled());
  assert.deepEqual(await press("Undo"), [{ undo: "global" }]);
  Object.assign(available, { undo: false, redo: true });
  packet.document.header.revision.global += 1;
  await show();
  await page.waitForTimeout(150);
  assert(await page.getByRole("button", { name: "Undo" }).isDisabled());
  assert.deepEqual(await press("Redo"), [{ redo: "global" }]);
  assert.deepEqual(
    await press("Download"),
    [{ download: "plan" }],
    errors.join("\n"),
  );
  assert.deepEqual(await press("Update document"), ["upgrade"]);
  assert.deepEqual(await press("Open document revision history"), ["history"]);
  assert.deepEqual(await press("Open link in Switchboard"), ["switchboard"]);
  assert.deepEqual(await press("Close document"), ["close"]);
  await page.getByText("Plan", { exact: true }).click();
  await page.getByLabel("Document name").fill("Road map");
  await page.keyboard.press("Enter");
  await page.waitForTimeout(300);
  // The toolbar renames the document once more for each drive that has it.
  const renamed = new Set(requests.splice(0).map((r) => JSON.stringify(r)));
  assert.deepEqual([...renamed], ['"SET_NAME"', '"rename"']);
  // Without a server the button does nothing, as in Connect.
  delete packet.switchboard;
  await show();
  assert.deepEqual(await press("Open link in Switchboard"), []);
  assert.deepEqual(errors, []);
  console.log("PASS  Toolbar of the design system in a package editor");
} finally {
  await browser?.close();
  await rm(dir, { recursive: true, force: true });
}
