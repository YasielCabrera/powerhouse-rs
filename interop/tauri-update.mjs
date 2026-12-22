// Install a signed update over an older installed app: refuse a changed
// archive, install the original in place, restart and keep the documents.
// The feed and the archive come from this process on loopback.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createServer } from "node:http";
import { once } from "node:events";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
} from "node:fs";
import { join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { setTimeout as delay } from "node:timers/promises";

const [older, newer] = process.argv
  .slice(2, 4)
  .map((directory) => realpathSync(resolve(directory)));
const feedPort = Number(process.argv[4]);
const read = (file) => JSON.parse(readFileSync(file));
const from = read(join(older, "release.json"));
const to = read(join(newer, "release.json"));
assert.notEqual(from.version, to.version);
const app = join(older, from.shell.installer);
const origin = "http://127.0.0.1:" + from.shell.connectPort;
const root = realpathSync(mkdtempSync(join(tmpdir(), "ph-update-")));
const property = (name) =>
  execFileSync(
    "/usr/bin/plutil",
    ["-extract", name, "raw", join(app, "Contents/Info.plist")],
    { encoding: "utf8" },
  ).trim();
const installedVersion = () => property("CFBundleShortVersionString");
// macOS opens the updated app through LaunchServices, which passes on the
// environment and drops the output. The app's own log covers both launches.
const logs = join(root, "Library/Logs", property("CFBundleIdentifier"));
const log = () =>
  existsSync(logs)
    ? readdirSync(logs)
        .sort()
        .reverse()
        .map((name) => readFileSync(join(logs, name), "utf8"))
        .join("")
    : "";
const logged = (text) => log().includes(text);
const running = () => {
  try {
    return execFileSync("/usr/bin/pgrep", ["-f", app + "/Contents/"], {
      encoding: "utf8",
    })
      .trim()
      .split("\n")
      .map(Number);
  } catch {
    return [];
  }
};
async function until(label, check, seconds = 60) {
  for (let i = 0; i < seconds * 10; i++) {
    if (await check()) return;
    await delay(100);
  }
  throw Error(label + "\n" + log().slice(-3000));
}
const ready = () =>
  fetch(origin + "/ready", { signal: AbortSignal.timeout(1500) }).then(
    (response) => response.ok,
    () => false,
  );
async function graphql(query) {
  const response = await fetch(origin + "/graphql/r", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ query }),
  });
  const body = await response.json();
  assert(response.ok && !body.errors, JSON.stringify(body));
  return body.data;
}

let offered = "nothing";
const downloads = { changed: 0, original: 0 };
const feed = createServer((request, response) => {
  const name = decodeURIComponent(request.url.split("/").at(-1));
  if (offered === "nothing") return response.writeHead(404).end();
  if (name === to.shell.feed) {
    const release = read(join(newer, "updates", name));
    for (const item of Object.values(release.platforms))
      item.url = `http://127.0.0.1:${feedPort}/${item.url.split("/").at(-1)}`;
    return response.end(JSON.stringify(release));
  }
  const archive = readFileSync(join(newer, "updates", name));
  if (offered === "changed") archive[archive.length >> 1] ^= 1;
  downloads[offered]++;
  response.end(archive);
});
try {
  assert.equal(installedVersion(), from.version);
  assert(!(await ready()), "The update test needs an unused port");
  feed.listen(feedPort, "127.0.0.1");
  await once(feed, "listening");
  mkdirSync(join(root, "local"), { recursive: true });
  spawn(join(app, "Contents/MacOS", from.shell.binary), [], {
    cwd: root,
    env: {
      PATH: "/usr/bin:/bin",
      HOME: root,
      TMPDIR: root,
      PH_DESKTOP_ROOT: root,
      PH_WIN_DATA_DIR: join(root, "local/pglite"),
      PH_WIN_CONNECT_PORT: String(from.shell.connectPort),
      PH_UPDATE_AUTO_INSTALL: "1",
      PH_UPDATE_FIRST_CHECK_SECS: "2",
      PH_UPDATE_CHECK_EVERY_SECS: "3",
    },
    stdio: "ignore",
  });
  await until("the older app was not ready", ready);
  const { renameDocument } = await graphql(
    'mutation{renameDocument(documentIdOrSlug:"powerhouse",name:"Travel log"){id name}}',
  );

  offered = "changed";
  await until("the changed archive was not refused", () =>
    logged(`${to.version} not installed`),
  );
  assert(downloads.changed > 0);
  assert.equal(installedVersion(), from.version);
  assert(await ready());
  console.log("PASS refused a changed archive and kept the older app running");

  offered = "original";
  await until("the update was not installed", () =>
    logged(`${to.version} installed, restarting`),
  );
  await until("the newer app did not start", () =>
    logged(`on, running ${to.version}`),
  );
  await until("the newer app was not ready", ready);
  await until("the newer app did not settle", () => logged("up to date"));
  assert.equal(downloads.original, 1);
  assert.equal(installedVersion(), to.version);
  execFileSync("codesign", ["--verify", "--strict", "--deep", app]);
  const { document } = await graphql(
    '{document(idOrSlug:"powerhouse"){document{id name}}}',
  );
  assert.deepEqual(document.document, renameDocument);
  console.log(
    `PASS installed ${to.version} over ${from.version}, restarted and kept the documents`,
  );
  execFileSync("/usr/bin/pkill", [
    "-TERM",
    "-f",
    join(app, "Contents/MacOS", from.shell.binary),
  ]);
  await until("the newer app kept running", () => running().length === 0);
} finally {
  // Only processes started from this temporary installation can match.
  for (const pid of running())
    try {
      process.kill(pid, "SIGKILL");
    } catch {}
  feed.closeAllConnections();
  feed.close();
  rmSync(root, { recursive: true, force: true });
}
