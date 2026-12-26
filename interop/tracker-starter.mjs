import { strict as assert } from "node:assert";
import { execFileSync, execFile, spawn, spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { once } from "node:events";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { runWorkflow } from "./generated-project.mjs";
import { loadRustModel } from "../crates/ph-model-wasm/js/model.mjs";
const target = resolve(process.env.CARGO_TARGET_DIR ?? "target");
const root = mkdtempSync(join(tmpdir(), "ph-board-"));
const project = join(root, "team-planner");
const exe = (name) =>
  join(target, "debug", name + (process.platform === "win32" ? ".exe" : ""));
const cargo = (...args) =>
  execFileSync("cargo", args, {
    cwd: project,
    env: { ...process.env, CARGO_TARGET_DIR: target },
    stdio: "inherit",
  });
const env = { ...process.env, CARGO_TARGET_DIR: target };
const run = (app, ...args) => ["run", app, "--project", project, ...args];
let proc, closed;
try {
  if (!process.env.PH_STARTER_BUILT) {
    execFileSync(exe("ph-rs"), ["init", "--template", "tracker", project], {
      stdio: "inherit",
    });
    cargo("generate-lockfile");
    runWorkflow(project, target);
    const desktop = ["--no-default-features", "--features", "desktop"];
    cargo("build", "--bin", "team-planner", ...desktop);
    execFileSync(exe("ph-rs"), run("switchboard", "build"), {
      env,
      stdio: ["ignore", "ignore", "inherit"],
    });
    cargo(
      "build",
      "--release",
      "--lib",
      "--no-default-features",
      "--features",
      "ph-model/guest",
      "--target",
      "wasm32-unknown-unknown",
    );
  }
  if (!process.env.PH_STARTER_BUILT) {
    const checked = JSON.parse(
      execFileSync(exe("ph-rs"), ["model", "check", "--project", project], {
        env,
        stdio: ["ignore", "pipe", "inherit"],
      }),
    );
    assert.deepEqual(
      checked.models.map(({ type, status }) => [type, status]),
      [["team-planner/project-board", "ok"]],
    );
  }
  const m = loadRustModel(
    readFileSync(
      join(target, "wasm32-unknown-unknown/release/team_planner.wasm"),
    ),
  );
  assert.equal(m.definition.model.documentType, "team-planner/project-board");
  if (!process.env.PH_STARTER_BUILT) {
    const artifact = join(
      target,
      "wasm32-unknown-unknown/release/team_planner.wasm",
    );
    const suite = join(project, "cases/board.json");
    execFileSync(
      process.execPath,
      [
        "contracts/models.mjs",
        "--suite",
        suite,
        "--driver",
        "wasm=" +
          JSON.stringify([
            process.execPath,
            "interop/model-driver.mjs",
            artifact,
          ]),
      ],
      { stdio: "inherit" },
    );
  }
  for (const name of [
    "addCard",
    "changeDetails",
    "moveCard",
    "removeCard",
    "undo",
    "redo",
  ]) {
    assert.equal(typeof m.actions[name], "function");
  }
  const server = run("switchboard", "--port", "0", "--starter");
  proc = spawn(exe("ph-rs"), server, {
    env,
    stdio: ["ignore", "pipe", "inherit"],
  });
  closed = once(proc, "exit");
  const lines = createInterface({ input: proc.stdout });
  const [cmd] = await Promise.race([
    // Cargo first waits for other builds.
    once(lines, "line", { signal: AbortSignal.timeout(300000) }),
    closed.then(() => {
      throw new Error("Generated service did not start");
    }),
  ]);
  assert(cmd.startsWith("ph-rs run desktop --url "), cmd);
  const [, url, drive] = cmd.match(/--url (\S+) --drive (\S+)/);
  const search = async () => {
    const reply = await fetch(url.replace(/\/r$/, ""), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        query: "{ searchCards { total results { card { title owner } } } }",
      }),
      signal: AbortSignal.timeout(10000),
    });
    const result = await reply.json();
    assert.equal(result.errors, undefined, JSON.stringify(result.errors));
    return result.data.searchCards;
  };
  const hits = await search();
  assert.equal(hits.total, 7);
  assert(
    hits.results.some((hit) => hit.card.title === "Test offline recovery"),
  );
  console.log(
    "PASS  Generated tracker serves a seeded drive and authorized Rust search subgraph, with an independent Wasm build for TypeScript",
  );
  if (process.argv.includes("--desktop")) {
    const { stdout } = await promisify(execFile)(
      exe("ph-rs"),
      run(
        "desktop",
        ...["--url", url, "--drive", drive],
        ...["--capture", join(root, "board.png")],
      ),
      // The program can still need a build with the features of its app.
      { env, timeout: 300000 },
    );
    const [ready, view] = stdout
      .trim()
      .split("\n")
      .filter((l) => l.startsWith("{"))
      .map((l) => JSON.parse(l));
    assert.equal(ready.drive, drive);
    assert.equal(view.state.cards.length, hits.total);
    assert.equal(view.holds, 0);
    console.log(
      "PASS  Generated native desktop window joined the generated Rust service",
    );
  }
  const stop = ["stop", "switchboard", "--project", project];
  execFileSync(exe("ph-rs"), stop, { stdio: "ignore" });
  assert.deepEqual(await closed, [0, null]);
} catch (error) {
  // An error of the cleanup would hide this one.
  console.error(error);
  throw error;
} finally {
  if (proc?.pid && proc.exitCode === null) {
    spawnSync(exe("ph-rs"), ["stop", "switchboard", "--project", project]);
    proc.kill();
    await closed;
  }
  rmSync(root, { recursive: true, force: true });
}
