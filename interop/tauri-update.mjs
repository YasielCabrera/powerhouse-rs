// Install a signed update over an older installed app. The feed and the archive
// come from this process over HTTPS on loopback. First everything that must not
// be installed: an older version, a changed archive, another key, an old archive
// under a new version number and a download that stops in the middle. The app
// keeps running. Then the original goes in, and the app restarts with the
// documents from before.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createServer } from "node:https";
import { once } from "node:events";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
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
async function until(label, check, seconds = 180) {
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

let document, kept, started;
const hasEnded = ({ exitCode, signalCode }) =>
  exitCode !== null || signalCode !== null;
/** The document with its history, as the running service returns it. */
const stored = async () => {
  const { document: found } = await graphql(
    `{document(idOrSlug:"${document}"){document{id name state revisionsList{scope revision}}}}`,
  );
  return found.document;
};
// The app accepts this certificate only because its test configuration says so.
const [key, cert] = ["feed.key", "feed.crt"].map((name) => join(root, name));
execFileSync(
  "/usr/bin/openssl",
  `req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=127.0.0.1 -keyout ${key} -out ${cert}`.split(
    " ",
  ),
  { stdio: "ignore" },
);
const otherKey = join(root, "other.key");
const signer = (...args) =>
  execFileSync("node_modules/.bin/tauri", ["signer", ...args], {
    stdio: "ignore",
    env: { ...process.env, TAURI_SIGNING_PRIVATE_KEY_PASSWORD: "" },
  });
/** The signature of somebody else for this archive and version. */
function signedByAnother(name) {
  if (!existsSync(otherKey)) signer("generate", "--ci", "-w", otherKey);
  const copy = join(root, name);
  writeFileSync(copy, readFileSync(join(newer, "updates", name)));
  signer("sign", "-f", otherKey, "--app-version", to.version, copy);
  return readFileSync(copy + ".sig", "utf8").trim();
}

let offered = "nothing";
const downloads = {};
const feed = createServer(
  { key: readFileSync(key), cert: readFileSync(cert) },
  (request, response) => {
    const [name, state] = decodeURIComponent(request.url).split("/").reverse();
    if (offered === "nothing") return response.writeHead(404).end();
    if (name === to.shell.feed) {
      const release = read(join(newer, "updates", name));
      if (offered === "older") release.version = "0.0.1";
      if (offered === "relabelled") release.version = "9.0.0";
      for (const item of Object.values(release.platforms)) {
        const archive = decodeURIComponent(item.url.split("/").at(-1));
        if (offered === "other key") item.signature = signedByAnother(archive);
        item.url = `https://127.0.0.1:${feedPort}/${encodeURIComponent(offered)}/${encodeURIComponent(archive)}`;
      }
      return response.end(JSON.stringify(release));
    }
    downloads[state] = (downloads[state] ?? 0) + 1;
    const archive = readFileSync(join(newer, "updates", name));
    if (state === "changed") archive[archive.length >> 1] ^= 1;
    response.setHeader("content-length", archive.length);
    if (state !== "cut") return response.end(archive);
    response.write(archive.subarray(0, archive.length >> 1), () =>
      response.destroy(),
    );
  },
);
/** Offer something that the older app must refuse, and look at the app then. */
async function refused(state, version, reason) {
  const before = log().length;
  offered = state;
  const said = () => log().slice(before);
  await until(`the older app accepted: ${state}`, () =>
    reason.test(
      said()
        .split("\n")
        .find((line) => line.includes(`${version} not installed: `)) ?? "",
    ),
  );
  offered = "nothing";
  assert(downloads[state] > 0);
  assert.equal(installedVersion(), from.version);
  // The check of an update can keep a slow computer busy for seconds.
  await until("the older app was not ready", ready);
  assert(!hasEnded(started), "the older app started again");
  assert.deepEqual(await stored(), kept);
  console.log(
    `PASS refused an update (${state}) and kept the older app running`,
  );
}
try {
  assert.equal(installedVersion(), from.version);
  assert(!(await ready()), "The update test needs an unused port");
  feed.listen(feedPort, "127.0.0.1");
  await once(feed, "listening");
  mkdirSync(join(root, "local"), { recursive: true });
  started = spawn(join(app, "Contents/MacOS", from.shell.binary), [], {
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
  const { createEmptyDocument } = await graphql(
    'mutation{createEmptyDocument(documentType:"powerhouse/workflow"){id}}',
  );
  document = createEmptyDocument.id;
  await graphql(
    `mutation{renameDocument(documentIdOrSlug:"${document}",name:"Travel log"){id}}`,
  );
  kept = await stored();
  assert.equal(kept.name, "Travel log");

  const before = log().length;
  offered = "older";
  await until("the older version was not compared", () =>
    log().slice(before).includes("up to date"),
  );
  assert.equal(downloads.older, undefined);
  console.log("PASS ignored a feed with an older version");
  await refused("changed", to.version, /signature/i);
  await refused("other key", to.version, /key|signature/i);
  await refused("relabelled", "9.0.0", /version/i);
  await refused("cut", to.version, /body|request|connection|decod/i);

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
  assert.deepEqual(await stored(), kept);
  console.log(
    `PASS installed ${to.version} over ${from.version}, restarted and kept the document`,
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
