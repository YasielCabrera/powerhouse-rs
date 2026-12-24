// What the tests of generated projects share.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
} from "node:fs";
import { homedir } from "node:os";
import { basename, dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";

/// Run the commands that the workflow of the project runs on GitHub.
export function runWorkflow(project, target) {
  const read = (file) => readFileSync(join(project, file), "utf8");
  const workflow = read(".github/workflows/ci.yml");
  const commands = [...workflow.matchAll(/^ +- run: (cargo .+)$/gm)];
  assert.equal(commands.length, 5);
  const guide = read("AGENTS.md");
  for (const [, command] of commands) {
    assert(guide.includes(`\n${command}\n`), "AGENTS.md misses " + command);
    execFileSync("cargo", command.split(" ").slice(1), {
      cwd: project,
      env: { ...process.env, CARGO_TARGET_DIR: target },
      stdio: "inherit",
    });
  }
  console.log("PASS the commands of the generated workflow");
}

/// A Git repository with the files of this checkout as one tagged commit, also
/// the ones that are not committed. `folder` must have a unique name.
export function sdkRepository(folder, tag) {
  const git = (cwd, ...args) =>
    execFileSync("git", args, { cwd, encoding: "utf8", maxBuffer: 1 << 26 });
  const listed = ["--cached", "--others", "--exclude-standard", "-z"];
  for (const file of git(".", "ls-files", ...listed).split("\0")) {
    if (!file || !existsSync(file)) continue;
    mkdirSync(join(folder, dirname(file)), { recursive: true });
    copyFileSync(file, join(folder, file));
  }
  git(folder, "init", "--quiet");
  git(folder, "add", "--all");
  const settings = [
    "user.name=Test",
    "user.email=test@example.org",
    "commit.gpgsign=false",
  ];
  git(
    folder,
    ...settings.flatMap((setting) => ["-c", setting]),
    ...["commit", "--quiet", "--message", "SDK"],
  );
  git(folder, "tag", "--no-sign", tag);
  return pathToFileURL(folder).href;
}

/// Remove what Cargo keeps of the repository above.
export function forgetRepository(folder) {
  const home = process.env.CARGO_HOME ?? join(homedir(), ".cargo");
  for (const part of ["db", "checkouts"]) {
    const cache = join(home, "git", part);
    if (!existsSync(cache)) continue;
    for (const name of readdirSync(cache))
      if (name.startsWith(basename(folder) + "-"))
        rmSync(join(cache, name), { recursive: true, force: true });
  }
}

/// Become the writer of the SQLite store in `folder`. A server that was away
/// for longer than its lease finds this when it comes back.
export function takeStore(folder) {
  const db = new DatabaseSync(join(folder, "reactor.sqlite3"));
  try {
    db.exec("PRAGMA busy_timeout = 10000; BEGIN IMMEDIATE");
    const row = "namespace = '$ph/lease' AND entry_key = 'runtime/writer'";
    const { revision, payload } = db
      .prepare(`SELECT revision, payload FROM ph_store_kv WHERE ${row}`)
      .get();
    const lease = {
      ...JSON.parse(payload),
      owner: "another server",
      fence: revision + 1,
      expiresAtMs: Date.now() + 600000,
    };
    db.prepare(
      `UPDATE ph_store_kv SET revision = ?, payload = ? WHERE ${row}`,
    ).run(lease.fence, JSON.stringify(lease));
    db.exec("COMMIT");
  } finally {
    db.close();
  }
}
