// Test the shipped Rust template end to end. The CLI seeds via the exported
// Wasm model. Switchboard hosts the native model and Rust subgraph. The
// browser runs its own Reactor, Wasm model and a lazily mounted Yew editor.
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { once } from "node:events";
import { randomBytes } from "node:crypto";
import {
  copyFileSync,
  mkdtempSync,
  readFileSync,
  writeFileSync,
  rmSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";
import {
  browserName,
  download,
  launch,
  openDrive,
} from "../../ph-connect-worker/tests/launch.mjs";
import { stopServer } from "./stop.mjs";

const root = mkdtempSync(join(tmpdir(), "ph-ed-")),
  project = join(root, "team-notes");
const target = resolve("target"),
  store = join(root, "server"),
  site = join(root, "site.zip");
const env = { ...process.env, CARGO_TARGET_DIR: target };
const ph = (...args) =>
  JSON.parse(
    execFileSync(join(target, "debug/ph-rs"), args, {
      env,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "inherit"],
    }),
  );
function cargo(...args) {
  execFileSync("cargo", args, { cwd: project, env, stdio: "inherit" });
}
async function until(check, message, tries = 140) {
  for (let i = 0; i < tries; i++) {
    if (await check()) return;
    await wait(200);
  }
  throw Error(message);
}
let server, browser, page;
/// Change the source of an editor while a page shows a document in it.
async function edit(address, log) {
  browser = await launch(
    browserName.split(",")[0],
    join(root, "profile-watch"),
  );
  page = await browser.newPage();
  page.setDefaultTimeout(30000);
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.goto(address);
  await openDrive(page, "Desk");
  await button("Create New Document").click();
  await page.getByRole("textbox", { name: "Document name" }).fill("Packing");
  await page.getByText("Select document type…").first().click();
  await page.getByText("Note", { exact: true }).first().click();
  await button("Create").click();
  await page.getByLabel("Note text", { exact: true }).fill("Two ropes");
  await button("Save note").click();
  await button("Pin note").click();
  await button("Unpin").waitFor();
  const source = join(project, "web/src/editors/note.rs");
  const text = readFileSync(source, "utf8");
  assert(text.includes('"Save note"'));
  writeFileSync(source, text.replace('"Save note"', "missing"));
  await until(
    () => log().includes("the previous version keeps running"),
    "the compile error was not printed",
    600,
  );
  assert.match(log(), /cannot find value `missing`/);
  assert.equal(await button("Save note").count(), 1);
  // Nobody touches the page. It loads the new editor and still has the note.
  writeFileSync(source, text.replace('"Save note"', '"Keep note"'));
  await button("Keep note").waitFor({ timeout: 240000 });
  await button("Unpin").waitFor();
  const input = page.getByLabel("Note text", { exact: true });
  await until(
    async () => (await input.inputValue()) === "Two ropes",
    "the note is gone after the reload",
  );
  writeFileSync(source, text);
  await button("Save note").waitFor({ timeout: 240000 });
  await browser.close();
  browser = null;
  console.log("PASS an open page follows the source of its editor");
}
try {
  ph("init", project);
  ph("generate", "document-model", "task", "--project", project);
  // Two more components use the rest of what the page offers: an editor with
  // attached files and a drive app. The last one uses nothing of it.
  const add = (kind, name, source, ...args) => {
    ph("generate", kind, name, "--project", project, ...args);
    const directory =
      kind === "document-model" ? "src/models" : "web/src/editors";
    copyFileSync(
      join(import.meta.dirname, "web", source),
      join(project, directory, name + ".rs"),
    );
  };
  add("document-model", "files", "model.rs");
  add("web-editor", "files", "files.rs", "--model", "files");
  add("web-editor", "home", "home.rs", "--model", "note");
  add("web-editor", "task", "plain.rs", "--model", "task");
  ph("generate", "app", "overview", "--project", project);
  const manifest = join(project, "web/Cargo.toml");
  writeFileSync(
    manifest,
    readFileSync(manifest, "utf8").replace(
      '["HtmlTextAreaElement"]',
      '["File", "FileList", "HtmlInputElement", "HtmlTextAreaElement"]',
    ),
  );

  cargo("build", "--bin", "switchboard", "--features", "server");
  cargo(
    "build",
    "--lib",
    "--no-default-features",
    "--features",
    "ph-model/guest",
    "--release",
    "--target",
    "wasm32-unknown-unknown",
    "--locked",
    "--target-dir",
    "target",
  );
  const release = join(root, "guest");
  ph(
    "package",
    "export-npm",
    join(project, "target/wasm32-unknown-unknown/release/team_notes.wasm"),
    release,
    "--name",
    "team-notes",
    "--case",
    join(project, "cases/note.json"),
  );
  const config = join(root, "seed.json");
  writeFileSync(
    config,
    JSON.stringify({
      dataDir: store,
      examples: false,
      documentDrive: true,
      packages: [join(release, "powerhouse.json")],
    }),
  );
  const seed = (...args) => ph("--config", config, ...args);
  const drive = seed("drive", "create", "Notebook").header.id;
  const create = (name, type = "note") =>
    seed("document", "create", "team-notes/" + type, name, "--drive", drive)
      .header.id;
  const id = create("Launch checklist");
  create("Meeting agenda");
  create("Flight papers", "files");
  create("Fuel order", "task");
  seed(
    "document",
    "apply",
    id,
    "SET_TEXT",
    JSON.stringify({ text: "Coordinate the test flight." }),
  );
  const file = join(project, "powerhouse.config.json"),
    settings = JSON.parse(readFileSync(file));
  // The app of the project runs without a server first.
  settings.connect.drives.defaultDrives = [
    { local: true, id: "desk", name: "Desk" },
  ];
  settings.connect.renown = {
    url: "${origin}",
    switchboardUrl: "${origin}/graphql",
  };
  // Connect applies its own plugins, and reports and skips the last one.
  settings.connect.composition = [
    { module: "@powerhousedao/connect/plugins/generic" },
    { module: "@powerhousedao/connect/plugins/assistant" },
    { module: "@lab/sample-plugin" },
  ];
  writeFileSync(file, JSON.stringify(settings));
  // The app of the project has its own site, and builds it only once.
  for (const watch of [false, true]) {
    const args = ["run", "connect", "--project", project, "--port", "0"];
    if (watch) args.push("--watch");
    const child = spawn(join(target, "debug/ph-rs"), args, {
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    const ended = once(child, "exit");
    let log = "";
    child.stderr.on("data", (text) => (log += text));
    try {
      const output = createInterface({ input: child.stdout });
      const [line] = await Promise.race([
        once(output, "line", { signal: AbortSignal.timeout(600000) }),
        ended.then(() => {
          throw Error("the browser app did not start: " + log);
        }),
      ]);
      const address = JSON.parse(line).url;
      const answer = await fetch(address);
      assert.equal(answer.status, 200);
      const html = await answer.text();
      assert.match(html, /<script/);
      assert.equal(html.includes("__ph-reload"), watch);
      assert.equal(log.includes("Building the browser app"), !watch, log);
      if (watch) await edit(address, () => log);
    } finally {
      if (child.exitCode === null) ph("stop", "connect", "--project", project);
      await ended;
    }
    assert.equal(child.exitCode, 0);
  }
  console.log("PASS ph-rs run connect built the site once and served it");
  settings.connect.drives.defaultDrives = [{ url: "${origin}/d/" + drive }];
  writeFileSync(file, JSON.stringify(settings));
  const { sha256 } = ph("connect", "build", project, "-o", site);
  server = spawn(join(target, "debug/switchboard"), [], {
    cwd: project,
    env: {
      ...env,
      PH_CONNECT_BUNDLE: site,
      PH_CONNECT_SHA256: sha256,
      PH_DATA_DIR: store,
      PORT: "0",
    },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const done = once(server, "exit");
  const lines = createInterface({ input: server.stdout });
  const [line] = await Promise.race([
    once(lines, "line", { signal: AbortSignal.timeout(20000) }),
    done.then(() => {
      throw Error("Notes server did not start");
    }),
  ]);
  const origin = new URL(line.split(" ")[1]).origin;
  const query = async (query, path = "") => {
    const { data, errors } = await (
      await fetch(origin + "/graphql" + path, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ query }),
      })
    ).json();
    assert(!errors, JSON.stringify(errors));
    return data;
  };
  const stats = async () =>
    (await query("{noteStats{count pinned}}", "/notes")).noteStats;
  const state = async () =>
    (await query(`{document(idOrSlug:"${id}"){document{state}}}`, "/r"))
      .document.document.state.global;
  const prefer = (editor) =>
    query(
      `mutation{setPreferredEditor(documentIdOrSlug:"${drive}",preferredEditor:${JSON.stringify(editor)}){id}}`,
      "/r",
    );
  assert.deepEqual(await stats(), { count: 2, pinned: 0 });
  console.log(
    "PASS new Rust project deployed with Wasm models, a native subgraph, a web editor and two shared documents",
  );
  for (const engine of browserName.split(",")) {
    await query(
      `mutation{Note{setText(docId:"${id}",input:{text:"Coordinate the test flight."}){id} setPinned(docId:"${id}",input:{pinned:false}){id}}}`,
    );
    browser = await launch(engine, join(root, "profile-" + engine));
    page = await browser.newPage();
    page.setDefaultTimeout(26000);
    page.on("pageerror", (e) => console.error(e.message));
    await page.addInitScript(() =>
      localStorage.setItem("ph-ai-chat-settings", '{"enabled":true}'),
    );
    const skipped = page.waitForEvent("console", (message) =>
      /@lab\/sample-plugin .*SKIPPED/.test(message.text()),
    );
    if (process.env.PH_DEBUG_BROWSER)
      page.on("console", (m) => console.log(m.type(), m.text().slice(0, 300)));
    const find = (name) => page.getByText(name, { exact: true }).first();
    const button = (name) => page.getByRole("button", { name, exact: true });
    const input = page.getByLabel("Note text", { exact: true });
    const value = async (expected) =>
      until(
        async () => (await input.inputValue()) === expected,
        "expected " + expected + ", got " + (await input.inputValue()),
      );
    const status = page.getByRole("status");
    const says = (text) => status.filter({ hasText: text }).waitFor();
    // Lets only these users edit.
    const allow = (list) =>
      page.evaluate((list) => {
        window.ph.allowList = list;
      }, list);
    await page.goto(origin);
    await skipped;
    await page.getByRole("button", { name: "Open AI chat" }).waitFor();
    await openDrive(page, "Notebook");
    await find("Launch checklist").click();
    await value("Coordinate the test flight.");
    await input.fill("x".repeat(8193));
    await find("Shorten the note by 1 character.").waitFor();
    assert(await button("Save note").isDisabled());
    await input.fill("Check wind speed before takeoff.");
    await query(
      `mutation{Note{setText(docId:"${id}",input:{text:"Ask the tower for clearance."}){id}}}`,
    );
    await find("Ask the tower for clearance.").waitFor();
    assert.equal(await input.inputValue(), "Check wind speed before takeoff.");
    await button("Use incoming text").click();
    await value("Ask the tower for clearance.");
    await input.fill(
      "Confirm runway clearance.\nCheck wind speed.\nNotify the flight crew.",
    );
    await button("Save note").click();
    await until(
      async () => (await state()).text.endsWith("Notify the flight crew."),
      "Rust edit did not reach Switchboard",
    );
    await button("Pin note").click();
    await button("Unpin").waitFor();
    await until(
      async () => (await stats()).pinned === 1,
      "server subgraph missed pin",
    );
    await page.screenshot({ path: join(target, "notes-" + engine + ".png") });
    await openDrive(page, "Notebook");
    await find("Meeting agenda").click();
    await value("");
    await button("Pin note").waitFor();
    await openDrive(page, "Notebook");
    await find("Launch checklist").click();
    await value((await state()).text);
    await button("Unpin").waitFor();

    // Undo the pin and then the text. A new edit leaves nothing to redo.
    assert(await button("Redo").isDisabled());
    await button("Undo").click();
    await button("Pin note").waitFor();
    await until(
      async () => (await stats()).pinned === 0,
      "undo did not reach Switchboard",
    );
    await button("Undo").click();
    await value("Ask the tower for clearance.");
    await button("Redo").click();
    await until(
      async () =>
        (await input.inputValue()).endsWith("Notify the flight crew."),
      "the page did not show the restored text",
    );
    await button("Redo").click();
    await button("Unpin").waitFor();
    await until(
      async () =>
        (await state()).text.endsWith("Notify the flight crew.") &&
        (await stats()).pinned === 1,
      "redo did not reach Switchboard",
    );
    await until(
      () => button("Redo").isDisabled(),
      "redo stayed on with nothing to restore",
    );
    console.log("PASS", engine, "undo and redo in the generated Rust editor");

    // Only another user may edit on this site.
    await allow(["0x1"]);
    await until(() => button("Unpin").isDisabled(), "the editor stayed open");
    assert(await button("Undo").isDisabled());
    assert.equal(await input.isEditable(), false);
    await allow(undefined);
    await until(() => button("Unpin").isEnabled(), "the editor stayed closed");

    // A generated app works as it is.
    await prefer("team-notes-overview");
    await openDrive(page, "Notebook");
    await page
      .getByRole("heading", { name: "Overview of Notebook", exact: true })
      .waitFor();
    await button("Meeting agenda").click();
    await value("");
    console.log("PASS", engine, "generated Rust drive app opened a note");

    // Connect shows the app of the drive in place of its explorer.
    await prefer("team-home");
    await openDrive(page, "Notebook");
    await page
      .getByRole("heading", { name: "Team home of Notebook", exact: true })
      .waitFor();
    await find("Guest, Light theme").waitFor();
    await button("Open Meeting agenda").waitFor();
    await button("Read Launch checklist").click();
    await page
      .getByRole("status")
      .filter({ hasText: "Notify the flight crew." })
      .waitFor();
    await page.screenshot({ path: join(target, "home-" + engine + ".png") });

    // The app changes the drive, and its list shows each step.
    const plans = "Plans " + engine,
      ideas = "Ideas " + engine,
      draft = "Draft " + engine,
      sketch = "Sketch " + engine;
    const change = async (action, result, name = "") => {
      await page.getByLabel("Name of the change").fill(name);
      await button(action).click();
      await says(result);
    };
    // The page can still show the note of a deleted folder for a moment.
    const shows = (text) =>
      until(
        async () => (await page.getByText(text, { exact: true }).count()) === 1,
        "expected once: " + text,
      );
    const lost = (text) =>
      page.getByText(text, { exact: true }).waitFor({ state: "detached" });
    await change("Add folder", "Added " + plans, plans);
    await shows(plans + " in the drive");
    await change("Add note", "Added " + draft, draft);
    await shows(draft + " in the drive");
    // The drive already has this name, and the app gets the one that it gave.
    await change("Add note", "Added " + draft + " (", draft);
    await change("Delete " + draft + " (2)", "Deleted");
    await lost(draft + " (2) in the drive");
    await change("Rename " + draft, "Renamed to " + sketch, sketch);
    await shows(sketch + " in the drive");
    await change("Rename " + plans, "Renamed to " + ideas, ideas);
    await shows(ideas + " in the drive");
    await change("Move " + sketch, "Moved");
    await shows(sketch + " in " + ideas);
    await change("Move " + ideas, "Failed: ");
    await allow(["0x1"]);
    await change("Delete " + sketch, "Failed: User is not allowed to delete");
    await change("Add note", "Failed: User is not allowed to create", draft);
    await allow(undefined);
    await shows(sketch + " in " + ideas);
    await change("Copy " + sketch, "Copied");
    await shows(sketch + " in the drive");
    await change("Delete " + ideas, "Deleted");
    await lost(sketch + " in " + ideas);
    await lost(ideas + " in the drive");
    await shows(sketch + " in the drive");
    // A copied folder has copies of its documents.
    await change("Add folder", "Added " + plans, plans);
    await shows(plans + " in the drive");
    await change("Move " + sketch, "Moved");
    await shows(sketch + " in " + plans);
    await change("Copy " + plans, "Copied");
    // The drive numbers a second entry with this name, as for the note above.
    const copy = plans + " (2)";
    await shows(copy + " in the drive");
    await shows(sketch + " in " + copy);
    await shows(sketch + " in " + plans);
    for (const folder of [plans, copy]) {
      await change("Delete " + folder, "Deleted");
      await lost(folder + " in the drive");
      await lost(sketch + " in " + folder);
    }
    console.log("PASS", engine, "Rust drive app changed the drive");

    await button("Open Launch checklist").click();
    await value((await state()).text);
    assert(await button("Open Launch checklist").isHidden());
    await openDrive(page, "Notebook");
    await button("Open Flight papers").click();
    console.log("PASS", engine, "Rust drive app listed, read and opened notes");

    const paper = {
      name: "Route " + engine + ".bin",
      mimeType: "application/octet-stream",
      buffer: randomBytes(4097),
    };
    await page.getByLabel("Add a file").setInputFiles(paper);
    await says("Added " + paper.name);
    const row = page.getByRole("listitem").filter({ hasText: paper.name });
    await row.getByRole("button", { name: "Measure" }).click();
    await says("4097 bytes");
    // Headless browsers cannot operate the save dialog of the system.
    await page.evaluate(() => {
      delete window.showSaveFilePicker;
    });
    const save = () => row.getByRole("button", { name: "Save" }).click();
    const saved = await download(page, paper.name, save, engine);
    assert.deepEqual(readFileSync(await saved.path()), paper.buffer);
    // The page asks the worker, as useCanExecute of a React editor does.
    await button("Ask for permission").click();
    await says("Allowed: Some([true])");
    console.log("PASS", engine, "Rust editor uploaded and downloaded a file");

    // The page changes, and an editor without the context stays as it is. The
    // app around it shows that the change arrived.
    await openDrive(page, "Notebook");
    await button("Open Fuel order").click();
    await says("0 changes");
    await allow(["0x1"]);
    await page.emulateMedia({ colorScheme: "dark" });
    await page
      .getByText("Guest, Dark theme", { exact: true })
      .waitFor({ state: "attached" });
    await says("0 changes");
    await prefer(null);
    await browser.close();
    browser = null;
    console.log(
      "PASS",
      engine,
      "typed Rust UI, incoming edit during draft, save, pin, GraphQL totals and navigation",
    );
  }
} catch (e) {
  if (page && !page.isClosed()) {
    console.error(
      page.url(),
      (
        await page
          .locator("body")
          .innerText()
          .catch(() => "")
      ).slice(0, 600),
    );
    await page
      .screenshot({ path: join(target, "notes-failure.png") })
      .catch(() => {});
  }
  throw e;
} finally {
  await browser?.close();
  if (server?.pid) await stopServer(server);
  rmSync(root, { recursive: true, force: true });
}
