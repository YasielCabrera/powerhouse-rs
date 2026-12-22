// Use a real offline browser. Only the disposable loopback Switchboard is
// reachable. No header value is printed or written to screenshots.
import { withSwitchboard } from "./managed.mjs";
import { chromium } from "playwright-core";
import { existsSync } from "node:fs";
import assert from "node:assert/strict";
import LZString from "lz-string";

const executablePath = [
  process.env.CHROME_PATH,
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  "/usr/bin/google-chrome",
  "/usr/bin/chromium",
  "/usr/bin/chromium-browser",
].find((path) => path && existsSync(path));
await withSwitchboard(
  async ({ url, authorization }) => {
    const browser = await chromium.launch({ executablePath, headless: true });
    const page = await browser.newPage({
      viewport: { width: 1280, height: 840 },
    });
    const blocked = [],
      errors = [];
    page.setDefaultTimeout(9000);
    page.on("pageerror", (err) => errors.push(err.message.substring(0, 140)));
    page.on("console", (msg) => {
      if (msg.type() === "error") errors.push(msg.text().slice(0, 130));
    });
    await page.route("**/*", (route) => {
      const u = route.request().url();
      if (u.startsWith(url + "/")) return route.continue();
      blocked.push(new URL(u).origin);
      return route.abort();
    });
    try {
      const operation =
        "query Inspect($limit:Int!){inspection{drives(limit:$limit){results{name}} queueState{totalPending}}}";
      const state = LZString.compressToEncodedURIComponent(
        JSON.stringify({
          document: operation,
          variables: '{"limit":3}',
          headers: JSON.stringify({
            Authorization: authorization,
            "X-Check": "yes",
            "Not-Approved": "omit",
          }),
        }),
      );
      const response = await page.goto(
        url +
          "/explorer/inspection?explorerURLState=" +
          encodeURIComponent(state),
      );
      assert.equal(response.status(), 200);
      const html = await response.text();
      assert(!html.includes("unpkg.com"));
      assert(!html.includes(authorization));
      await page.locator(".graphiql-execute-button").waitFor();
      assert.equal(page.url(), url + "/explorer/inspection");
      const replied = page.waitForResponse(
        (res) =>
          res.url() === url + "/graphql/inspection" &&
          res.request().postData()?.includes("query Inspect("),
      );
      await page.locator(".graphiql-execute-button").click();
      const res = await replied;
      const req = res.request();
      assert(
        req.headers().authorization === authorization,
        "missing scoped authorization",
      );
      assert.equal(req.headers()["x-check"], "yes");
      assert(!req.headers()["not-approved"]);
      assert.deepEqual(req.postDataJSON().variables, { limit: 3 });
      const result = await res.json();
      assert.equal(
        result.data?.inspection?.drives.results[0].name,
        "Quarterly planning",
        JSON.stringify(result),
      );
      assert(
        !(
          await page.evaluate(() =>
            JSON.stringify({ ...localStorage, ...sessionStorage }),
          )
        ).includes(authorization),
      );
      await page.goto(
        url +
          "/graphql/system?query=" +
          encodeURIComponent("{system{version}}"),
      );
      await page.locator(".graphiql-execute-button").waitFor();
      const system = page.waitForResponse(
        (r) =>
          r.url() === url + "/graphql/system" &&
          r.request().postData()?.includes("system{version}"),
      );
      await page.locator(".graphiql-execute-button").click();
      assert((await (await system).json()).data.system.version);
      assert.deepEqual(blocked, []);
      assert.deepEqual(errors, []);
      console.log(
        "PASS  Bundled GraphiQL + Explorer, compressed Connect query, variables, ephemeral credentials, prefixed routes and no CDN",
      );
    } catch (e) {
      console.log(
        "Explorer diagnostics",
        errors,
        blocked,
        await page
          .locator("button")
          .evaluateAll((nodes) =>
            nodes.slice(0, 8).map((n) => n.getAttribute("aria-label")),
          ),
      );
      throw e;
    } finally {
      await browser.close();
    }
  },
  ["--sample-ops"],
);
