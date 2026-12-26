// A local npm registry. It serves the packages of a test, only with a token,
// and the modules of this checkout for their dependencies. It downloads nothing.
// It also takes a package from npm, and then serves it as a Powerhouse registry
// does, with the files of the package below `/-/cdn/`.
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import {
  cpSync,
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:http";
import { dirname, basename, join, resolve } from "node:path";

const [folder, token] = process.argv.slice(2);
const read = (path) => JSON.parse(readFileSync(path, "utf8"));
const places = Object.keys(read("package-lock.json").packages).filter(
  (path) => path && existsSync(join(path, "package.json")),
);

// `document-model` loads only these packages. The rest of what this package
// names is for tools, and would add 70 packages to each installation of a test.
const shared = "@powerhousedao/shared";
const loaded = [
  "@noble/hashes",
  "change-case",
  "fflate",
  "mutative",
  "safe-stable-stringify",
  "sha1-uint8array",
  "zod",
];
const small = new Map();
function withoutTools(path) {
  if (!small.has(path)) {
    const copy = join(folder, "without-tools-" + small.size, "package");
    const filter = (from) => basename(from) !== "node_modules";
    cpSync(path, copy, { recursive: true, filter });
    const meta = read(join(path, "package.json"));
    const all = Object.entries(installed(path, meta.dependencies));
    meta.dependencies = Object.fromEntries(
      all.filter(([name]) => loaded.includes(name)),
    );
    delete meta.peerDependencies;
    delete meta.peerDependenciesMeta;
    writeFileSync(join(copy, "package.json"), JSON.stringify(meta));
    small.set(path, copy);
  }
  return small.get(path);
}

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
      if (actual !== name) continue;
      const real = resolve(path);
      found.set(version, {
        path: name === shared ? withoutTools(real) : real,
      });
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
// What npm published here: a document for each name, as npm reads it.
const published = new Map();
const place = (name, version) =>
  join(folder, "published", name.replace("/", "-") + "-" + version);
// The token of the test, or one that a sign-in made for this registry.
function allowed(req) {
  const [kind, given] = (req.headers.authorization ?? "").split(" ");
  if (kind !== "Bearer") return false;
  if (given === token) return true;
  try {
    const claims = Buffer.from(given.split(".")[1], "base64url").toString();
    return JSON.parse(claims).aud === url;
  } catch {
    return false;
  }
}
async function body(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}
async function publish(name, sent) {
  const old = published.get(name);
  // `npm unpublish NAME@VERSION` sends the versions that stay.
  if (!sent._attachments) {
    const { versions, "dist-tags": tags } = sent;
    published.set(name, { ...old, versions, "dist-tags": tags });
    return 201;
  }
  const [version] = Object.keys(sent.versions);
  if (old?.versions[version]) return 409;
  const [{ data }] = Object.values(sent._attachments);
  const path = place(name, version);
  mkdirSync(path, { recursive: true });
  writeFileSync(join(path, "package.tgz"), Buffer.from(data, "base64"));
  await new Promise((done, failed) => {
    const tar = spawn("tar", ["-xzf", "package.tgz"], { cwd: path });
    tar.on("error", failed);
    tar.on("close", (code) => (code ? failed(Error("tar " + code)) : done()));
  });
  const meta = sent.versions[version];
  meta.dist.tarball = `${url}/${name}/-/${version}.tgz`;
  published.set(name, {
    _id: name,
    _rev: "1",
    name,
    versions: { ...old?.versions, [version]: meta },
    "dist-tags": { ...old?.["dist-tags"], ...sent["dist-tags"] },
  });
  return 201;
}
// The routes for packages that npm published, and undefined for all others.
async function answer(req, path) {
  const json = (value, status = 200) => ({
    status,
    type: "application/json",
    data: JSON.stringify(value),
  });
  const refused = json({ error: "authentication required" }, 401);
  if (path === "-/whoami")
    return allowed(req) ? json({ username: "team" }) : refused;
  if (path.startsWith("-/cdn/")) {
    const [, name, spec, file] =
      /^-\/cdn\/(@[^/]+\/[^/@]+|[^/@]+)(?:@([^/]+))?\/(.+)$/.exec(path) ?? [];
    const meta = published.get(name);
    const version = meta?.["dist-tags"][spec ?? "latest"] ?? spec;
    if (!meta?.versions[version]) return json({}, 404);
    const found = join(place(name, version), "package", file);
    if (!existsSync(found) || !statSync(found).isFile()) return json({}, 404);
    const type = /\.m?js$/.test(file) ? "text/javascript" : "application/json";
    return { status: 200, type, data: readFileSync(found) };
  }
  if (path.startsWith("packages/")) {
    const meta = published.get(path.slice(9));
    if (!meta) return json({}, 404);
    const tags = meta["dist-tags"];
    const manifest = join(
      place(meta.name, tags.latest),
      "package/powerhouse.manifest.json",
    );
    return json({
      name: meta.name,
      latestVersion: tags.latest,
      distTags: tags,
      versions: Object.keys(meta.versions),
      manifest: read(manifest),
    });
  }
  const [name] = path.split(/\/-(?:rev)?\//);
  if (req.method === "PUT") {
    if (!allowed(req)) return refused;
    return json({ ok: true }, await publish(name, await body(req)));
  }
  if (req.method === "DELETE") {
    if (!allowed(req)) return refused;
    // The tarball of one version has a path of its own.
    if (!path.includes("/-/")) published.delete(name);
    else rmSync(place(name, /([^/]+)\.tgz/.exec(path)[1]), { recursive: true });
    return json({ ok: true });
  }
  const meta = published.get(name);
  if (!meta) return;
  if (path === name) return json(meta);
  const version = /\/-\/([^/]+)\.tgz$/.exec(path)?.[1];
  const file = join(place(name, version), "package.tgz");
  return existsSync(file)
    ? { status: 200, type: "", data: readFileSync(file) }
    : json({}, 404);
}
const archives = new Map();
// Nothing reads the types and the source maps of a module of this checkout,
// and they are half of its files.
const unread = ["map", "ts", "cts", "mts"].map((end) => `--exclude=*.${end}`);
function archive({ path, secret }) {
  if (!archives.has(path))
    archives.set(
      path,
      new Promise((done, failed) => {
        // Run in the parent folder, because tar takes C: for another host.
        const skip = ["--exclude=node_modules", ...(secret ? [] : unread)];
        const args = ["-czf", "-", ...skip, basename(path)];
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
    const reply = await answer(req, path);
    if (reply) {
      res.writeHead(reply.status, { "content-type": reply.type });
      return res.end(reply.data);
    }
    const [name, wanted] = path.split("/-/");
    const list = versions(name);
    if (list.some((v) => v.secret) && !allowed(req))
      return res.writeHead(401).end();
    if (!list.length) return res.writeHead(404).end("{}");
    if (wanted) {
      const found = list.find(
        (v) => read(join(v.path, "package.json")).version + ".tgz" === wanted,
      );
      return res.end(await archive(found));
    }
    const all = {};
    let latest;
    for (const found of list) {
      const { path } = found;
      const meta = read(join(path, "package.json"));
      const bytes = await archive(found);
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
