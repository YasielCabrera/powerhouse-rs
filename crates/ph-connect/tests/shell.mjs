// Exercise a real application after removing checkout access from the
// builder. Use a fresh compiler archive and independently pin its digest.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync, readFileSync, existsSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import assert from "node:assert/strict";
import { unzipSync } from "fflate";

const work = mkdtempSync(join(tmpdir(), "ph-connect-shell-"));
const shell = join(work, "shell.zip"),
  output = join(work, "broken.zip");
const { PH_TS_SOURCE, ...env } = process.env;
delete env.PH_CONNECT_SHELL;
delete env.PH_CONNECT_SHELL_SHA256;
const command = (args, options = {}) =>
  JSON.parse(
    execFileSync("target/debug/ph-rs", ["connect", ...args], {
      stdio: ["ignore", "pipe", "pipe"],
      encoding: "utf8",
      env,
      ...options,
    }),
  );
try {
  const kit = command(["shell", "--source", PH_TS_SOURCE, "-o", shell]);
  const archive = readFileSync(shell);
  const digest = createHash("sha256").update(archive).digest("hex");
  assert.equal(digest, kit.sha256);
  const files = unzipSync(archive);
  for (const [name, bytes] of Object.entries(files)) {
    assert(
      !Buffer.from(bytes).includes(PH_TS_SOURCE),
      name + " contains checkout path",
    );
  }
  assert(!files["powerhouse.config.json"]);
  assert(!files["index.html"]);
  const data = command(["inspect", "--shell", shell, "--sha256", digest]);
  assert.equal(data.manifest.rpc, 4);
  assert.deepEqual(data.inventory, kit);
  assert.throws(() => command(["inspect", shell]), /not a public site/);
  assert.throws(
    () =>
      command([
        "build",
        "examples/field-notes",
        "--no-build",
        "--shell",
        shell,
        "--shell-sha256",
        "0".repeat(64),
        "-o",
        output,
      ]),
    /digest mismatch/,
  );
  assert(!existsSync(output));
  console.log(
    "PASS reusable Connect shell, release metadata and refusals",
    digest,
  );
  const browsers = (env.PH_BROWSER ?? "chromium").split(",");
  for (const browser of browsers) {
    const tests = ["site.mjs", "settings.mjs"];
    // The browsers differ in the page and not in how the shell gave it.
    if (browser === browsers[0]) tests.push("workflows.mjs");
    for (const test of tests)
      execFileSync(
        process.execPath,
        ["crates/ph-connect/tests/" + test, "--shell", shell],
        {
          env: { ...env, PH_BROWSER: browser },
          stdio: "inherit",
          // The workflow test builds two sites and waits for slow engines.
          timeout: test === "workflows.mjs" ? 1500000 : 240000,
        },
      );
  }
} catch (error) {
  // Let Node drain its worker threads after a child reports a failure.
  console.error(error);
  process.exitCode = 1;
} finally {
  rmSync(work, { recursive: true, force: true });
}
