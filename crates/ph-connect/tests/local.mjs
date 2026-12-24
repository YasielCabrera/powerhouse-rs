import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { randomBytes } from "node:crypto";
import { join } from "node:path";
import { summaryQuery } from "../../../examples/field-notes/processor.ts";
import { setTimeout as delay } from "node:timers/promises";
import { download } from "../../ph-connect-worker/tests/launch.mjs";

// The service worker stores every file of the site before it takes the page.
// WebKit needs a minute for that when other tests use the same processors. If
// it fails, the page does not try again before the next visit. The first two
// pages below leave as soon as they show something. A site that installs at
// once loses its worker in WebKit there, as js/quiet.mjs explains.
async function controlled(page, errors) {
  try {
    await page.waitForFunction(
      () => !!navigator.serviceWorker.controller,
      undefined,
      { timeout: 240000 },
    );
  } catch (cause) {
    const found = await page.evaluate(async () => {
      const registration = await navigator.serviceWorker.getRegistration();
      const state = (worker) => worker?.state ?? null;
      const stored = {};
      for (const name of await caches.keys())
        stored[name] = (await (await caches.open(name)).keys()).length;
      return {
        registered: !!registration,
        installing: state(registration?.installing),
        waiting: state(registration?.waiting),
        active: state(registration?.active),
        stored,
      };
    });
    const details = JSON.stringify({ ...found, errors });
    throw new Error("The service worker did not take the page: " + details, {
      cause,
    });
  }
}

// No seed, injected document, registry patch or sync service. Create everything
// from the official drive explorer as a user with a new profile would.
export async function author({
  open,
  origin,
  temp,
  importFile,
  stop,
  checkTools,
  checkProcessor,
}) {
  const page = await open();
  const serviceWorkerErrors = [];
  page.on("console", (message) => {
    if (message.type() === "error" && /service\s?worker/i.test(message.text()))
      serviceWorkerErrors.push(message.text());
  });
  const button = (name) => page.getByRole("button", { name, exact: true });
  const textbox = (name) => page.getByRole("textbox", { name });
  const find = (name) => page.getByText(name, { exact: true }).first();
  const link = (name) => page.getByRole("link", { name, exact: true }).first();
  // Over WebDriver BiDi, which drives a released Firefox, React does not see
  // `fill` in some fields. Keys work in every browser.
  const type = async (field, text) => {
    await field.press("ControlOrMeta+A");
    await field.pressSequentially(text);
  };
  // The page selects the name 100 ms after the field appears. A person is not
  // faster, but the test can be.
  const rename = async (field, text) => {
    await field.waitFor();
    await page.waitForFunction(() => {
      const { selectionStart, selectionEnd, value } = document.activeElement;
      return selectionStart === 0 && value && selectionEnd === value.length;
    });
    await type(field, text);
  };
  const menu = async (name, action) => {
    const node = link(name + " lab/sprint");
    await node.hover();
    await node.getByRole("button").click();
    await page.getByRole("menuitem", { name: action, exact: true }).click();
  };
  // The packages are fixed at build time. No screen may offer to install one.
  await page.goto(origin + "/settings/packages");
  await page.getByRole("listitem", { name: "@lab/" }).first().waitFor();
  assert.equal(await find("Package Manager").count(), 0);
  await page.goto(origin + "/settings/package-manager");
  await find("Default Editor Selection").waitFor();
  await page.goto(origin);
  await page.getByRole("heading", { name: "Create New Drive" }).click();
  if (checkTools) {
    const summary = await page.evaluate(async () => {
      const tool = (await window.ph.aiTools()).find(
        (t) => t.name === "summarizeFieldTasks",
      );
      const tasks = tool.inputSchema.tasks.parse([
        { title: "Name sample", done: true },
        { title: "Upload log", done: false },
      ]);
      const result = await tool.callback({ tasks });
      return JSON.parse(result.content[0].text);
    });
    assert.deepEqual(summary, { total: 2, open: ["Upload log"] });
    console.log(
      "PASS Connect called the package tool using its original Zod schema",
    );
  }
  await type(textbox("Drive name"), "Research");
  await button("Create new drive").click();
  await link("Research").waitFor();
  await button("Add new").click();
  await rename(textbox("New Folder"), "Expedition");
  await textbox("New Folder").press("Enter");
  await link("Expedition").waitFor();
  await button("Create New Document").click();
  await type(textbox("Document name"), "Seasonal field notes");
  await find("Select document type…").click();
  await find("Sprint").click();
  await button("Create").click();
  await type(textbox("New task"), "Record first sample");
  await button("Add task").click();
  await find("Record first sample").waitFor();
  await link("Research").click();
  await find("Expedition").click();
  // The list has another layout in the narrow window of a phone.
  const size = page.viewportSize();
  await page.setViewportSize({ width: 390, height: 844 });
  await page.reload();
  await link("Seasonal field notes lab/sprint").waitFor();
  await page.setViewportSize(size);
  await menu("Seasonal field notes", "Rename");
  await rename(page.getByRole("textbox"), "Rainfall log");
  await page.getByRole("textbox").press("Enter");
  const original = await link("Rainfall log lab/sprint").getAttribute("href");
  await menu("Rainfall log", "Duplicate");
  const copy = "Rainfall log (copy) 1";
  const copied = await link(copy + " lab/sprint").getAttribute("href");
  assert.notEqual(copied, original);
  // Headless Chrome cannot operate an OS save dialog. Select Connect's
  // standard download fallback, as used on browsers without the picker.
  await page.evaluate(() => {
    delete window.showSaveFilePicker;
  });
  const saved = await download(page, "Rainfall log.sprint.phd", () =>
    menu("Rainfall log", "Download"),
  );
  const archive = join(temp, "sample.phd");
  await saved.saveAs(archive);
  const doc = importFile(archive);
  assert(original.endsWith(doc.header.id));
  assert.equal(doc.header.name, "Rainfall log");
  assert.equal(doc.state.global.tasks[0].title, "Record first sample");
  if (checkProcessor) {
    const deadline = Date.now() + 20000;
    for (;;) {
      const result = await page.evaluate(
        ([sql, id]) =>
          window.ph.reactorClientModule.inspector.queryDb(sql, [id]),
        [summaryQuery, doc.header.id],
      );
      if (result.length && result[0].total === 1) {
        assert.deepEqual(result, [{ total: 1, done: 0 }]);
        break;
      }
      if (Date.now() > deadline)
        throw Error("Missing read model " + JSON.stringify(result));
      await delay(150);
    }
    console.log(
      "PASS Connect queried the approved processor projection through the original inspector proxy",
    );
  }
  console.log(
    "PASS created a local drive, nested a Sprint in a folder, renamed it and imported the download in a native Rust profile",
  );
  await find(copy).click();
  await find("Record first sample").waitFor();
  await button("Complete Record first sample").click();
  await find("1 of 1 complete").waitFor();
  await link("Research").click();
  await button("Create New Document").click();
  await type(textbox("Document name"), "Offline samples");
  await find("Select document type…").click();
  await find("Files").click();
  await button("Create").click();
  const file = {
    name: "Blue Hill.dat",
    mimeType: "application/octet-stream",
    buffer: randomBytes(4097),
  };
  let remoteRequests = 0;
  page.on("request", (req) => {
    if (new URL(req.url()).pathname.startsWith("/attachments/"))
      remoteRequests++;
  });
  await page.getByLabel("Add a file").waitFor();
  await controlled(page, serviceWorkerErrors);
  await page.reload();
  await page.getByLabel("Add a file").waitFor();
  await stop();
  await page.getByLabel("Add a file").setInputFiles(file);
  await find(file.name).waitFor();
  assert.equal(remoteRequests, 0);
  const fileRoute = page.url();
  // A second process must reconstruct the folder and both independent states.
  await page.context().close();
  const next = await open();
  await next.goto(origin);
  await next
    .getByRole("link", { name: "Research", exact: true })
    .first()
    .click();
  await next.getByText("Expedition", { exact: true }).first().click();
  await next.getByText(copy, { exact: true }).click();
  await next.getByText("1 of 1 complete", { exact: true }).waitFor();
  await next.goto(new URL(original, origin).href);
  await next.getByText("Record first sample", { exact: true }).waitFor();
  await next.getByText("0 of 1 complete", { exact: true }).waitFor();
  await next.goto(fileRoute);
  const [binaryDownload] = await Promise.all([
    next.waitForEvent("download"),
    next.getByRole("button", { name: "Download " + file.name }).click(),
  ]);
  assert.deepEqual(readFileSync(await binaryDownload.path()), file.buffer);
  console.log(
    "PASS created a Rust file document and restored local bytes after a cold restart",
  );
  console.log(
    "PASS restarted the browser, opened the copy with the task completed and the original with the task still open",
  );
}
