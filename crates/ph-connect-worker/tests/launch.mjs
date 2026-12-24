import { chromium, firefox, webkit } from "playwright-core";
import { existsSync } from "node:fs";
import { createServer } from "node:net";
import { once } from "node:events";
import assert from "node:assert/strict";
const engines = { chromium, firefox, webkit };
export const browserName = process.env.PH_BROWSER ?? "chromium";
export async function launch(
  name = browserName,
  profile,
  { loopbackOnly = false, serviceWorkers } = {},
) {
  const engine = engines[name];
  if (!Object.hasOwn(engines, name))
    throw Error("PH_BROWSER must be chromium, firefox or webkit");
  const installed =
    name === "chromium"
      ? [
          process.env.CHROME_PATH,
          "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
          "/usr/bin/google-chrome",
          "/usr/bin/chromium",
          "/usr/bin/chromium-browser",
        ].find((p) => p && existsSync(p))
      : undefined;
  const options = {
    executablePath: installed,
    headless: true,
  };
  // Playwright brings a Firefox of its own. A released one has no support for
  // that protocol, so Playwright drives it over WebDriver BiDi.
  if (name === "firefox" && process.env.FIREFOX_PATH)
    Object.assign(options, {
      executablePath: process.env.FIREFOX_PATH,
      channel: "moz-firefox",
    });
  // Page routes alone do not intercept the service worker's requests.
  // Reject external connections here, including ENS lookups for test wallets.
  const sink = loopbackOnly
    ? createServer((socket) => socket.destroy())
    : undefined;
  if (sink) {
    sink.listen(0, "127.0.0.1");
    await once(sink, "listening");
    sink.unref();
    options.proxy = {
      server: "http://127.0.0.1:" + sink.address().port,
      bypass: "127.0.0.1,localhost",
    };
  }
  try {
    const client = profile
      ? await engine.launchPersistentContext(profile, {
          ...options,
          viewport: { width: 1240, height: 825 },
          serviceWorkers,
        })
      : await engine.launch(options);
    if (sink)
      client.once(profile ? "close" : "disconnected", () => sink.close());
    if (!profile) console.log("Browser", name, client.version());
    return client;
  } catch (error) {
    sink?.close();
    throw error;
  }
}

/** Starts a download with `click` and checks its name. */
export async function download(page, name, click, engine = browserName) {
  await page.evaluate(() => {
    const { prototype } = HTMLAnchorElement;
    const { click } = prototype;
    prototype.click = function () {
      globalThis.downloadName = this.download;
      prototype.click = click;
      return click.call(this);
    };
  });
  const [download] = await Promise.all([
    page.waitForEvent("download"),
    click(),
  ]);
  assert.equal(await page.evaluate(() => globalThis.downloadName), name);
  // WebKit reports each space as "_", also for a plain link of any page. The
  // one of macOS does not.
  const replaces = engine === "webkit" && process.platform !== "darwin";
  const reported = replaces ? name.replaceAll(" ", "_") : name;
  assert.equal(download.suggestedFilename(), reported);
  return download;
}

/** Opens a drive of a server from the sidebar. */
export async function openDrive(page, name) {
  const drive = page.getByRole("link", { name, exact: true }).first();
  // Its icon loads after the link, unlike the one of a local drive. A browser
  // drops a click when the page replaces the element below the pointer before
  // the button is up.
  await drive.locator("svg, img").waitFor();
  await drive.click();
}
