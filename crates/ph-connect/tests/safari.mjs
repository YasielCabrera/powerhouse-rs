// What a person does with a packaged site, in the Safari that people have.
//   node crates/ph-connect/tests/safari.mjs --build target/safari.zip
//   node crates/ph-connect/tests/safari.mjs --site target/safari.zip
// The driver of Safari clicks and types, and has a new profile each time. With
// --window the site opens in a normal window with the profile that stays, and
// Safari quits in between. --iphone does the same in an iPhone simulator. It is
// too slow for the driver there, whose taps become long presses.
// --playwright helps to work on this file, with the browser of PH_BROWSER, and
// with --iphone in a window of the size of a phone.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";
import { parseArgs } from "node:util";
import { unzipSync, zipSync } from "fflate";
import { generatePrivateKey, privateKeyToAccount } from "viem/accounts";
import { driven, guided, guides, iphone, playwright, script } from "./tabs.mjs";

const { values } = parseArgs({
  options: {
    build: { type: "string" },
    site: { type: "string" },
    window: { type: "boolean" },
    iphone: { type: "boolean" },
    playwright: { type: "boolean" },
  },
});
const temp = mkdtempSync(join(tmpdir(), "ph-safari-"));
process.on("exit", () => rmSync(temp, { recursive: true, force: true }));
if (values.build) {
  const settings = JSON.parse(
    readFileSync("examples/field-notes/powerhouse.config.json"),
  );
  // The server replaces these addresses with its own.
  settings.connect.renown = {
    url: "https://build.invalid",
    switchboardUrl: "https://build.invalid/graphql",
  };
  settings.rustRenown = { offlineSeconds: 3600 };
  const path = join(temp, "settings.json");
  writeFileSync(path, JSON.stringify(settings));
  execFileSync(
    "target/debug/ph-rs",
    [
      ...["connect", "build", "examples/field-notes"],
      ...["--settings", path, "-o", values.build],
    ],
    { stdio: "inherit" },
  );
  process.exit();
}
const store = join(temp, "store");
if (values.window && !process.env.CI)
  throw Error(
    "--window ends the Safari of this computer and uses its profile. It is only for a computer for tests, where CI is set.",
  );
const guide =
  !values.playwright && (values.window || values.iphone)
    ? await guides()
    : undefined;
let archive = resolve(values.site);
if (guide) {
  const files = unzipSync(readFileSync(archive));
  const page = Buffer.from(files["index.html"]).toString();
  files["index.html"] = Buffer.from(
    page.replace(/<head[^>]*>/, (head) => head + script(guide.address)),
  );
  archive = join(temp, "connect.zip");
  writeFileSync(archive, zipSync(files, { level: 0 }));
}
const env = { ...process.env };
for (const key of Object.keys(env))
  if (/^PH_(SWITCHBOARD|REACTOR|RENOWN|CONNECT|DATA_DIR)/.test(key))
    delete env[key];
const ph = (...args) =>
  JSON.parse(
    execFileSync("target/debug/ph-rs", args, {
      env,
      encoding: "utf8",
      timeout: 60000,
    }),
  );
const wallet = privateKeyToAccount(generatePrivateKey());
const authority = join(temp, "directory.json");
writeFileSync(
  authority,
  JSON.stringify({
    node: { renownDirectory: { chainId: 1, accounts: [wallet.address] } },
  }),
);
const { sha256 } = ph("connect", "inspect", archive);
let server, done, origin;
async function start() {
  server = spawn(
    "target/debug/ph-switchboard",
    [
      ...["--host", "127.0.0.1", "--data-dir", store, "--examples"],
      ...["--port", origin ? new URL(origin).port : "0"],
      ...["--config", authority],
      ...["--connect", archive, "--connect-sha256", sha256],
    ],
    {
      env: { ...env, RUST_LOG: "error" },
      stdio: ["ignore", "pipe", "inherit"],
    },
  );
  done = once(server, "close");
  const [line] = await Promise.race([
    once(createInterface({ input: server.stdout }), "line"),
    done.then(() => Promise.reject(Error("Switchboard exited at startup"))),
  ]);
  origin = JSON.parse(line).url;
}
async function stop() {
  server?.kill("SIGTERM");
  await done;
  server = undefined;
}

const drive = ph("--data-dir", store, "drive", "create", "Trip planning").header
  .id;
const shared = ph(
  ...["--data-dir", store, "document", "create", "lab/sprint", "Field notes"],
  ...["--drive", drive],
).header.id;
env.PH_CONNECT_CONFIG_JSON = JSON.stringify({
  connect: {
    drives: { defaultDrives: [{ url: "${origin}/d/" + drive }] },
    renown: { url: "${origin}", switchboardUrl: "${origin}/graphql/renown" },
  },
});
const tasks = async () => {
  const response = await fetch(origin + "/graphql/r", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      query: "query($id:String!){document(idOrSlug:$id){document{state}}}",
      variables: { id: shared },
    }),
  });
  const { data, errors } = await response.json();
  assert(!errors, JSON.stringify(errors));
  return data.document.document.state.global.tasks.map((task) => task.title);
};

let simulator, browser, tab;
const offlineCopy = async () => {
  const found = await navigator.serviceWorker.getRegistration();
  const states = ["installing", "waiting", "active"].filter((s) => found?.[s]);
  const files = [];
  for (const name of await caches.keys())
    files.push((await (await caches.open(name)).keys()).length);
  const state = found ? states.join() || "not started" : "not registered";
  return `${state}, files: ${files.join() || 0}`;
};
// The list can show a drive some time after the others.
async function absent(name) {
  for (const end = Date.now() + 3000; Date.now() < end; await wait(200))
    assert(!(await tab.has("link", name)), "The list shows " + name);
}
const results = [];
async function step(name, run) {
  const from = Date.now();
  try {
    await run();
  } catch (error) {
    results.push([name, "Failed"]);
    throw error;
  }
  results.push([name, "Passed"]);
  console.log("PASS", name, Math.round((Date.now() - from) / 1000) + " s");
}
const add = async (title) => {
  await tab.type("New task", title);
  await tab.click("button", "Add task");
  await tab.find("text", title);
};
const create = async (type, name) => {
  await tab.click("button", "Create New Document");
  await tab.type("Document name", name);
  await tab.click("text", "Select document type…");
  await tab.click("text", type);
  await tab.click("button", "Create");
};
const ready = (page = tab) =>
  page.until(() => !!window.ph?.renown?.did && !!window.ph.reactorClient?.read);
const account = () => window.ph.renown.user?.address ?? "guest";

const open = () =>
  values.playwright
    ? playwright(
        process.env.PH_BROWSER ?? "webkit",
        join(temp, "profile"),
        values.iphone,
      )
    : guide
      ? guided(guide, simulator)
      : driven();

try {
  await start();
  if (values.iphone && !values.playwright) simulator = await iphone();
  browser = await open();
  console.log(browser.version, JSON.stringify(browser.capabilities ?? {}));
  let route;
  let retries = 0;
  await step("Create a drive and a document, and edit it", async () => {
    tab = await browser.tab(origin);
    // A simulator can be slower than the page expects. A person tries again.
    while (
      (await tab.until(() => {
        if (document.getElementById("ph-boot-error")) return "failed";
        return document.querySelector("a[href*='/d/']") && "open";
      })) === "failed"
    ) {
      if (!simulator || ++retries > 3) throw Error("The site did not start");
      console.log("The site did not start. Pressed Retry", retries);
      await tab.reload();
    }
    await tab.find("link", "Trip planning");
    await tab.click("heading", "Create New Drive");
    await tab.type("Drive name", "Safari test");
    await tab.click("button", "Create new drive");
    await tab.find("link", "Safari test");
    await create("Sprint", "Plan");
    await add("One");
    route = await tab.url();
    // WebKit can lose the offline copy when the person leaves the page while
    // it starts. That moment is long in a simulator.
    for (let turn = 0; simulator; turn++) {
      const stored = () => !!navigator.serviceWorker.controller;
      if (await tab.evaluate(stored)) break;
      if (turn % 6 === 0)
        console.log("Offline copy:", await tab.evaluate(offlineCopy));
      if (turn === 60) throw Error("The site did not store its files");
      await wait(5000);
    }
  });
  await step("Reload the page", async () => {
    await tab.reload();
    await tab.find("text", "One");
  });
  await step("Edit without the server, and reload", async () => {
    await tab.until(() => !!navigator.serviceWorker.controller);
    await tab.goto(origin + "/d/" + drive);
    await tab.click("text", "Field notes");
    await tab.find("field", "New task");
    const other = await tab.url();
    await stop();
    await tab.reload();
    await add("Offline");
    await tab.goto(route);
    await add("Two");
    await tab.reload();
    await tab.find("text", "Two");
    await tab.goto(other);
    await tab.find("text", "Offline");
  });
  if (browser.keeps)
    await step("Quit the browser and open it without the server", async () => {
      await browser.quit();
      browser = await open();
      tab = await browser.tab(route);
      for (const title of ["One", "Two"]) await tab.find("text", title);
    });
  await step("Send the edits after the server starts again", async () => {
    await start();
    const end = Date.now() + 90000;
    while (!(await tasks()).includes("Offline")) {
      assert(Date.now() < end, "The server did not get the edit");
      await wait(250);
    }
    assert.deepEqual(await tasks(), ["Offline"]);
  });
  await step("Attach a file, reload and download it", async () => {
    const name = "Blue Hill.txt";
    const path = join(temp, name);
    const bytes = Buffer.from("Samples #1, #3\n京都\n".repeat(200));
    writeFileSync(path, bytes);
    await tab.goto(route);
    await tab.click("link", "Safari test");
    await create("Files", "Photos");
    await tab.upload(await tab.find("field", "Add a file"), path);
    await tab.find("button", "Download " + name);
    await tab.reload();
    await tab.find("button", "Download " + name);
    // The driver cannot see a download. Read what the page gives to Safari.
    await tab.evaluate(() => {
      HTMLAnchorElement.prototype.click = async function () {
        const data = await (await fetch(this.href)).arrayBuffer();
        const hash = await crypto.subtle.digest("SHA-256", data);
        window.downloaded = [
          this.download,
          [...new Uint8Array(hash)]
            .map((byte) => byte.toString(16).padStart(2, "0"))
            .join(""),
        ];
      };
    });
    await tab.click("button", "Download " + name);
    assert.deepEqual(await tab.until(() => window.downloaded), [
      name,
      createHash("sha256").update(bytes).digest("hex"),
    ]);
  });
  await step("Show a change in a second tab", async () => {
    const second = await browser.tab(route);
    await second.find("text", "Two");
    await tab.goto(route);
    await add("Three");
    await second.find("text", "Three");
    await second.close();
  });
  await step("Sign in", async () => {
    await ready();
    await tab.evaluate((address) => {
      // A stand-in for the wallet: this process signs the request.
      window.ph.renown
        .signIn({
          address,
          chainId: 1,
          signTypedData: (data) =>
            new Promise((signed) => Object.assign(window, { signed, data })),
        })
        .catch((error) => (window.data = { error: String(error) }));
    }, wallet.address);
    const data = await tab.until(() => window.data);
    assert(!data.error, data.error);
    assert.equal(data.message.issuer.ethereumAddress, wallet.address);
    const signature = await wallet.signTypedData(data);
    await tab.evaluate((signature) => {
      setTimeout(() => window.signed(signature));
    }, signature);
    await tab.until((address) => {
      const { renown } = window.ph ?? {};
      return !window.data && renown?.user?.address === address;
    }, wallet.address);
    await tab.goto(origin);
    await tab.find("link", "Trip planning");
    await absent("Safari test");
    await tab.click("heading", "Create New Drive");
    await tab.type("Drive name", "Signed in");
    await tab.click("button", "Create new drive");
    await tab.find("link", "Signed in");
    await absent("Safari test");
    await create("Sprint", "Account plan");
    await add("Mine");
    await tab.reload();
    await tab.find("text", "Mine");
    await ready();
    assert.equal(await tab.evaluate(account), wallet.address);
  });
  await step("Sign out", async () => {
    await tab.evaluate(() => {
      window.data = "before";
      setTimeout(() => window.ph.renown.logout());
    });
    await tab.until(() => !window.data);
    await ready();
    assert.equal(await tab.evaluate(account), "guest");
    await tab.goto(route);
    for (const title of ["One", "Two", "Three"]) await tab.find("text", title);
    await tab.goto(origin);
    await tab.find("link", "Safari test");
    await absent("Signed in");
  });
} catch (error) {
  const page = await tab
    ?.evaluate(() => location.href + "\n" + document.body.innerText)
    .catch(String);
  console.error("Offline copy", await tab?.evaluate(offlineCopy).catch(String));
  console.error("On", page?.slice(0, 900));
  const image = await tab?.screenshot().catch(() => {});
  const kind = values.iphone ? "iphone" : values.window ? "window" : "driver";
  if (image) writeFileSync(`target/safari-${kind}-failure.png`, image);
  throw error;
} finally {
  await browser?.quit().catch((error) => console.error(error.message));
  if (server) await stop();
  guide?.close();
  simulator?.close();
  console.table(results);
}
