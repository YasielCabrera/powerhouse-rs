// Test the shipped Rust template end to end. The CLI seeds via the exported
// Wasm model. Switchboard hosts the native model and Rust subgraph. The
// browser runs its own Reactor, Wasm model and a lazily mounted Yew editor.
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, readFileSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";
import { launch, browserName } from "../../ph-connect-worker/tests/launch.mjs";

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
async function until(check, message) {
  for (let i = 0; i < 140; i++) {
    if (await check()) return;
    await wait(200);
  }
  throw Error(message);
}
let server, done, browser, page;
try {
  ph("new", project);
  // A second model has no web editor. The site must still carry it.
  ph("generate", "model", "task", "--project", project);

  cargo("build", "--bin", "switchboard", "--features", "server");
  cargo(
    "build",
    "--lib",
    "--no-default-features",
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
  const create = (name) =>
    seed("create", "team-notes/note", name, "--drive", drive).header.id;
  const id = create("Launch checklist");
  create("Meeting agenda");
  seed(
    "apply",
    id,
    "SET_TEXT",
    JSON.stringify({ text: "Coordinate the test flight." }),
  );
  const file = join(project, "powerhouse.config.json"),
    settings = JSON.parse(readFileSync(file));
  settings.connect.drives.defaultDrives = [{ url: "${origin}/d/" + drive }];
  settings.connect.renown = {
    url: "${origin}",
    switchboardUrl: "${origin}/graphql",
  };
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
  done = once(server, "exit");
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
    await page.goto(origin);
    await page
      .getByRole("link", { name: "Notebook", exact: true })
      .first()
      .click();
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
    await page
      .getByRole("link", { name: "Notebook", exact: true })
      .first()
      .click();
    await find("Meeting agenda").click();
    await value("");
    await button("Pin note").waitFor();
    await page
      .getByRole("link", { name: "Notebook", exact: true })
      .first()
      .click();
    await find("Launch checklist").click();
    await value((await state()).text);
    await button("Unpin").waitFor();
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
  if (server?.pid && server.exitCode === null) {
    server.kill("SIGINT");
    const timer = setTimeout(() => server.kill("SIGKILL"), 15000);
    try {
      await done;
    } finally {
      clearTimeout(timer);
    }
  }
  rmSync(root, { recursive: true, force: true });
}
