import assert from "node:assert/strict";
import { chromium } from "playwright-core";
import { existsSync, mkdirSync } from "node:fs";
import { withSwitchboard } from "./managed.mjs";

const executablePath = [
  process.env.CHROME_PATH,
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  "/usr/bin/google-chrome",
  "/usr/bin/chromium",
  "/usr/bin/chromium-browser",
].find((path) => path && existsSync(path));
mkdirSync("target/verification", { recursive: true });
await withSwitchboard(
  async ({ url, authorization, revoke }) => {
    const browser = await chromium.launch({ executablePath, headless: true });
    const errors = [];
    try {
      const page = await browser.newPage({
        viewport: { width: 1330, height: 950 },
      });
      page.on("pageerror", (e) => errors.push(e.message));
      page.on("request", (req) => {
        assert.ok(
          req.url().startsWith(url + "/"),
          "dashboard contacted an external service",
        );
      });
      page.setDefaultTimeout(8000);
      await page.goto(url + "/admin");
      await page.locator("#login").waitFor();
      await page.locator("#token").fill("unaccepted");
      await page.getByText("Open dashboard").click();
      await page.getByText(/Access denied/).waitFor();
      await page.locator("#token").fill(authorization);
      await page.getByText("Open dashboard").click();
      await page.locator("#small-channels").getByText("Held").waitFor();
      await page.screenshot({
        path: "target/verification/operations.png",
        fullPage: true,
      });
      assert.equal(await page.locator("#small-channels tbody tr").count(), 3);
      assert.equal(
        await page.evaluate(() => localStorage.length + sessionStorage.length),
        0,
      );
      assert.equal(await page.locator("#token").inputValue(), "");
      await page.getByRole("link", { name: "Channels", exact: true }).click();
      await page
        .locator("#channels")
        .getByText("signature", { exact: true })
        .first()
        .waitFor();
      await page.locator("#issues").check();
      assert.equal(
        await page
          .locator("#channels section")
          .first()
          .locator("tbody tr")
          .count(),
        1,
      );
      await page.locator("#search").fill("nonexistent");
      await page
        .locator("#channels")
        .getByText("No matching channels")
        .waitFor();
      await page.locator("#search").fill("");
      await page.locator("#pause").click();
      await page.getByText("Paused", { exact: true }).waitFor();
      await page.getByRole("link", { name: "Processors", exact: true }).click();
      await page.getByText("Background jobs").waitFor();
      await page.getByRole("link", { name: "Models & packages" }).click();
      await page.locator("#catalog").getByText("lab/sprint").waitFor();
      await page.locator("#search").fill("sprint");
      assert.equal(await page.locator("#catalog tbody tr").count(), 1);
      for (const width of [375, 320, 768, 1024]) {
        await page.setViewportSize({ width, height: 820 });
        for (const id of ["overview", "channels", "catalog", "processors"]) {
          await page.locator('nav a[href="#' + id + '"]').click();
          await page.locator("#" + id).waitFor();
          assert.ok(
            await page.evaluate(
              () => document.documentElement.scrollWidth <= innerWidth,
            ),
            "overflow in " + id + " at " + width,
          );
          if (width === 375 && id === "overview")
            await page.screenshot({
              path: "target/verification/operations-mobile.png",
              fullPage: true,
            });
        }
      }
      await revoke();
      await page.locator("#refresh").click();
      await page.locator("#login").waitFor();
      assert.equal(await page.locator("#app").isVisible(), false);
      assert.equal(
        await page.locator("#app").getByText("Research laptop").count(),
        0,
      );
      assert.deepEqual(errors, []);
      console.log(
        "PASS  Dashboard prefix, operator challenge, live holds, filtering, pause, jobs, models, credential revocation, 320–1330px layouts",
      );
    } finally {
      await browser.close();
    }
  },
  ["--sample-ops"],
);
