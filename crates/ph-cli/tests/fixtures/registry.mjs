// A local npm registry. It serves the packages of a test, only with a token,
// and the modules of this checkout for their dependencies. It downloads nothing.
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { dirname, basename, join, resolve } from "node:path";

const [folder, token] = process.argv.slice(2);
const read = (path) => JSON.parse(readFileSync(path, "utf8"));
const places = Object.keys(read("package-lock.json").packages).filter(
  (path) => path && existsSync(join(path, "package.json")),
);

// `folder/packages.json` lists the packages of the test as they are now.
const versions = (name) => {
  const own = read(join(folder, "packages.json"))
    .map((path) => ({ path: join(folder, path), secret: true }))
    .filter(({ path }) => read(join(path, "package.json")).name === name);
  if (own.length) return own;
  const found = new Map();
  for (const path of places)
    if (path.endsWith("node_modules/" + name)) {
      const { name: actual, version } = read(join(path, "package.json"));
      if (actual === name) found.set(version, { path: resolve(path) });
    }
  return [...found.values()];
};
// This checkout overrides some versions, so name the ones that it has.
// Packages of other platforms are not here.
function installed(path, wanted = {}, kind) {
  const found = {};
  for (const [name, range] of Object.entries(wanted)) {
    let folder = path;
    while (
      !existsSync(join(folder, "node_modules", name, "package.json")) &&
      folder !== dirname(folder)
    )
      folder = dirname(folder);
    const meta = join(folder, "node_modules", name, "package.json");
    if (existsSync(meta)) found[name] = read(meta).version;
    else if (kind !== "optionalDependencies") found[name] = range;
  }
  return found;
}
const archives = new Map();
function archive(path) {
  if (!archives.has(path))
    archives.set(
      path,
      new Promise((done, failed) => {
        // Run in the parent folder, because tar takes C: for another host.
        const args = ["-czf", "-", "--exclude=node_modules", basename(path)];
        const tar = spawn("tar", args, {
          // macOS otherwise adds files for its own metadata.
          env: { ...process.env, COPYFILE_DISABLE: "1" },
          cwd: dirname(path),
          stdio: ["ignore", "pipe", "inherit"],
        });
        const chunks = [];
        tar.stdout.on("data", (chunk) => chunks.push(chunk));
        tar.on("error", failed);
        tar.on("close", (code) =>
          code ? failed(Error("tar " + code)) : done(Buffer.concat(chunks)),
        );
      }),
    );
  return archives.get(path);
}

let url;
const server = createServer(async (req, res) => {
  try {
    const path = decodeURIComponent(req.url.split("?")[0]).slice(1);
    const [name, wanted] = path.split("/-/");
    const list = versions(name);
    const allowed = req.headers.authorization === "Bearer " + token;
    if (list.some((v) => v.secret) && !allowed) return res.writeHead(401).end();
    if (!list.length) return res.writeHead(404).end("{}");
    if (wanted) {
      const { path } = list.find(
        (v) => read(join(v.path, "package.json")).version + ".tgz" === wanted,
      );
      return res.end(await archive(path));
    }
    const all = {};
    let latest;
    for (const { path } of list) {
      const meta = read(join(path, "package.json"));
      const bytes = await archive(path);
      // A test can publish an archive that does not match its hash.
      const hash = createHash("sha512").update(bytes).digest("base64");
      const integrity = meta.testIntegrity ?? "sha512-" + hash;
      const tarball = `${url}/${name}/-/${meta.version}.tgz`;
      for (const kind of [
        "dependencies",
        "peerDependencies",
        "optionalDependencies",
      ])
        meta[kind] = installed(path, meta[kind], kind);
      all[meta.version] = { ...meta, dist: { tarball, integrity } };
      latest = meta.version;
    }
    res.setHeader("content-type", "application/json");
    res.end(JSON.stringify({ name, "dist-tags": { latest }, versions: all }));
  } catch (error) {
    console.error(error);
    res.writeHead(500).end();
  }
});
server.listen(0, "127.0.0.1", () => {
  url = "http://127.0.0.1:" + server.address().port;
  writeFileSync(join(folder, "registry.url"), url);
});
// The test ends, or fails, and its pipe closes.
process.stdin.resume().on("close", () => process.exit());
