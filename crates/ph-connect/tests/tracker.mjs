// One board shared by a native Switchboard process and the Rust Connect editor.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { mkdtempSync, readFileSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { setTimeout as wait } from "node:timers/promises";
import { launch, browserName } from "../../ph-connect-worker/tests/launch.mjs";

const tmp = mkdtempSync(join(tmpdir(), "tracker-web-"));
const site = join(tmp, "tracker.zip"),
  settings = join(tmp, "public.json");
let server, closed, origin, drive, browser, page;
async function start(sha) {
  const options = ["--data-dir", join(tmp, "node"), "--port", "0", "--starter"];
  if (sha) options.push("--connect", site, "--connect-sha256", sha);
  server = spawn("target/debug/service", options, {
    stdio: ["ignore", "pipe", "inherit"],
  });
  closed = once(server, "exit");
  const lines = createInterface({ input: server.stdout });
  const [cmd] = await Promise.race([
    once(lines, "line", { signal: AbortSignal.timeout(30000) }),
    closed.then(() => {
      throw Error("Project service could not start");
    }),
  ]);
  const [, url, id] = cmd.match(/--url (\S+) --drive (\S+)/);
  drive ??= id;
  assert.equal(id, drive);
  origin = new URL(url).origin;
}
async function stop() {
  if (!server || server.exitCode !== null) return;
  server.kill("SIGINT");
  const timer = setTimeout(() => server.kill("SIGKILL"), 15000);
  try {
    assert.equal((await closed)[0], 0);
  } finally {
    clearTimeout(timer);
    server = null;
  }
}
async function graph(query, variables = {}) {
  const { errors, data } = await (
    await fetch(origin + "/graphql", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ query, variables }),
    })
  ).json();
  assert(!errors, JSON.stringify(errors));
  return data;
}
async function cards() {
  return (
    await graph(
      "{searchCards{total results{boardId card{id title stage notes owner area priority}}}}",
    )
  ).searchCards.results;
}
async function waitFor(check, label) {
  for (let n = 0; n < 160; n++) {
    if (await check()) return;
    await wait(220);
  }
  throw Error("No update from " + label);
}
try {
  await start();
  const seed = await cards();
  assert.equal(seed.length, 7);
  const boardId = seed[0].boardId;
  await stop();
  const config = JSON.parse(
    readFileSync("crates/ph-tracker/powerhouse.config.json"),
  );
  config.connect.drives.defaultDrives = [{ url: "${origin}/d/" + drive }];
  config.connect.renown = {
    url: "${origin}",
    switchboardUrl: "${origin}/graphql",
  };
  writeFileSync(settings, JSON.stringify(config));
  const { sha256 } = JSON.parse(
    execFileSync(
      "target/debug/ph-rs",
      [
        "connect",
        "build",
        "crates/ph-tracker",
        "--no-build",
        "--settings",
        settings,
        "-o",
        site,
      ],
      { encoding: "utf8", stdio: ["ignore", "pipe", "inherit"] },
    ),
  );
  await start(sha256);
  for (const engine of browserName.split(",")) {
    browser = await launch(engine, join(tmp, engine));
    page = await browser.newPage();
    page.setDefaultTimeout(22000);
    if (process.env.PH_DEBUG_BROWSER)
      page.on("console", (m) => console.log(m.type(), m.text().slice(0, 220)));
    page.on("pageerror", (e) => console.error(e.message));
    await page.goto(origin);
    await page
      .getByRole("link", { name: "Tracker sample", exact: true })
      .first()
      .click();
    await page.getByText("Launch readiness", { exact: true }).first().click();
    const btn = (name) => page.getByRole("button", { name, exact: true });
    const card = (title) => btn("Edit " + title);
    const field = (name) =>
      ["Priority", "Status", "Position"].includes(name)
        ? page.getByRole("combobox", { name, exact: true })
        : page.getByLabel(name, { exact: true });
    const lane = (name) => page.getByRole("region", { name, exact: true });
    const shots = (name) =>
      page.screenshot({
        path: "target/tracker-" + name + "-" + engine + ".png",
      });
    await card("Map the first session").waitFor();
    await shots("site");
    await btn("High priority").click();
    const verifyList = async (expected) =>
      assert.deepEqual(
        (await page.locator(".ph-card strong").allTextContents()).sort(),
        expected.map((row) => row.card.title).sort(),
      );
    const urgent = seed.filter((row) => row.card.priority === "HIGH");
    assert.equal(urgent.length, 3);
    await verifyList(urgent);
    await field("Filter by owner").selectOption({ label: "Kai Morgan" });
    await verifyList(urgent.filter((row) => row.card.owner === "Kai Morgan"));
    await btn("Clear").click();
    await field("Search cards").fill("checklist");
    assert.equal(await page.locator(".ph-card").count(), 2);
    await btn("Clear").click();
    await btn("New card").click();
    const title = "Check network handover";
    await field("Title").fill(title);
    await field("Area").fill("Delivery");
    await field("Owner").fill("Joan Lin");
    await field("Priority").selectOption({ label: "High" });
    await field("Notes").fill("Test the edit queue with two clients.");
    await btn("Add card").click();
    await card(title).waitFor();
    const lookup = async () =>
      (await cards()).find((x) => x.card.title === title)?.card;
    await waitFor(
      async () => (await lookup())?.priority === "HIGH",
      "card insertion",
    );
    const id = (await lookup()).id;
    if (engine === "chromium") {
      await card(title).dragTo(card("Test offline recovery"));
      await waitFor(
        async () => (await lookup())?.stage === "ACTIVE",
        "drag to Active",
      );
      assert.equal(
        await lane("Active")
          .locator(".ph-card")
          .first()
          .getAttribute("aria-label"),
        "Edit " + title,
      );
    }
    await card(title).click();
    await field("Notes").fill("Local draft");
    await graph(
      `mutation{ProjectBoard{changeDetails(docId:"${boardId}",input:{id:"${id}",title:"${title}",owner:"Joan Lin",area:"QA",priority:HIGH,notes:"Incoming details"}){id}}}`,
    );
    await btn("Reload card").waitFor();
    assert(await btn("Save changes").isDisabled());
    assert.equal(await field("Notes").inputValue(), "Local draft");
    await btn("Reload card").click();
    assert.equal(await field("Notes").inputValue(), "Incoming details");
    await field("Status").selectOption({ label: "Done" });
    await field("Position").selectOption({
      label: "Before Publish the setup guide",
    });
    await field("Area").fill("Quality");
    await shots("dialog");
    await btn("Save changes").click();
    await waitFor(async () => {
      const c = await lookup();
      return c?.stage === "DONE" && c.area === "Quality";
    }, "ordered batch");
    await lane("Done")
      .getByRole("button", { name: "Edit " + title })
      .waitFor();
    assert.equal(
      await lane("Done").locator(".ph-card").first().getAttribute("aria-label"),
      "Edit " + title,
    );
    await page.setViewportSize({ width: 390, height: 844 });
    await lane("Done").scrollIntoViewIfNeeded();
    assert(
      await page
        .locator(".ph-board")
        .evaluate((e) => e.scrollWidth <= e.clientWidth + 1),
    );
    await shots("mobile");
    await card(title).click();
    await btn("Delete").click();
    await btn("Keep card").click();
    await btn("Delete").click();
    await btn("Confirm deletion").click();
    await card(title).waitFor({ state: "detached" });
    await waitFor(async () => !(await lookup()), "deletion");
    assert.equal((await cards()).length, 7);
    await browser.close();
    browser = null;
    console.log(
      "PASS",
      engine,
      "Project Tracker filters, create, concurrent draft, details, reorder, mobile and deletion in Rust and GraphQL",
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
      ).slice(0, 680),
    );
    await page.screenshot({ path: "target/board-failure.png" }).catch(() => {});
  }
  throw e;
} finally {
  await browser?.close();
  await stop();
  rmSync(tmp, { recursive: true, force: true });
}
