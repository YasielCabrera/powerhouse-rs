// Appended to import.mjs by the Rust CLI. npm chooses the transitive closure
// and checks registry integrity from its cache. Do not copy a developer's
// node_modules, npmrc, scripts, workspace links or registry credentials.
// Only a project that npm prepared for this one build gives its modules away:
// writing the many small files again takes as long as the installation.
import { isBuiltin } from "node:module";
import { execFileSync } from "node:child_process";
import { mkdirSync, readdirSync, renameSync, rmdirSync } from "node:fs";
import { devNull } from "node:os";

// Move the modules of the project, so that npm only has to remove some.
function takeModules(from, to, lock) {
  // Code of the package can have changed a file, or still use one.
  if (!request.takeModules || packageCodeRan) return false;
  // npm removes modules that an archive brings without saying so.
  for (const path of Object.keys(lock.packages)) {
    const folder = join(dirname(from), path, "node_modules");
    if (!path || !existsSync(folder)) continue;
    for (const name of readdirSync(folder)) {
      const names = name.startsWith("@")
        ? readdirSync(join(folder, name)).map((part) => name + "/" + part)
        : [name];
      if (names.some((n) => !lock.packages[path + "/node_modules/" + n]))
        return false;
    }
  }
  try {
    renameSync(from, to);
    return true;
  } catch {
    // On Windows another program can have a file open.
    return false;
  }
}
function removeEmpty(folder) {
  for (const entry of readdirSync(folder, { withFileTypes: true }))
    if (entry.isDirectory()) removeEmpty(join(folder, entry.name));
  if (!readdirSync(folder).length) rmdirSync(folder);
}

function installOffline(result, candidates) {
  const projectDir = resolve(request.project ?? ".");
  const source = read(join(projectDir, "package.json"));
  const lock = read(join(projectDir, "package-lock.json"));
  if (
    !source ||
    !lock?.packages?.[""] ||
    ![2, 3].includes(lock.lockfileVersion)
  )
    throw Error(
      "Standalone builds need a locked npm project (lockfileVersion 2 or 3). Use --node-project DIR.",
    );
  for (const [path, pkg] of Object.entries(lock.packages)) {
    if (!path) continue;
    if (
      !path.startsWith("node_modules/") ||
      path.split("/").includes("..") ||
      path.includes("\\") ||
      pkg.link
    )
      throw Error(
        "Use a registry-only runtime lockfile without workspace links: " + path,
      );
    if (pkg.inBundle) continue;
    if (!pkg.resolved || !pkg.integrity)
      throw Error("Missing registry location or integrity for " + path);
    const url = new URL(pkg.resolved);
    const local =
      url.protocol === "http:" &&
      ["127.0.0.1", "[::1]", "localhost"].includes(url.hostname);
    if (
      (url.protocol !== "https:" && !local) ||
      url.username ||
      url.password ||
      url.search ||
      url.hash
    )
      throw Error(
        "Expected an HTTPS registry URL without credentials for " + path,
      );
  }
  const external = new Set(request.dependencies);
  for (const spec of result.external) {
    if (isBuiltin(spec)) continue;
    const parts = spec.split("/");
    external.add(parts.slice(0, spec.startsWith("@") ? 2 : 1).join("/"));
  }
  const roles = new Set(
    [...result.extensions, ...candidates].map((e) => e.kind),
  );
  if (
    result.models.length ||
    ["job", "subgraph", "processor", "piece"].some((k) => roles.has(k))
  ) {
    external.add("document-model");
    external.add("zod");
  }
  if (result.extensions.some((e) => e.options?.database === "memory")) {
    for (const name of [
      "kysely",
      "@powerhousedao/reactor",
      "@electric-sql/pglite",
    ])
      external.add(name);
  }
  const dependencies = Object.create(null);
  for (const name of [...external].sort()) {
    if (!/^(?:@[\w.-]+\/)?[\w-][\w.-]*$/.test(name))
      throw Error("Invalid npm dependency name " + name);
    const entry = lock.packages["node_modules/" + name];
    if (!entry?.version)
      throw Error(
        "Missing locked dependency " +
          name +
          ". Choose a runtime project with --node-project.",
      );
    dependencies[name] =
      source.dependencies?.[name] ??
      source.optionalDependencies?.[name] ??
      source.devDependencies?.[name] ??
      entry.version;
  }
  const pkg = {
    private: true,
    type: "module",
    dependencies,
    overrides: source.overrides,
  };
  const write = (name, value) =>
    writeFileSync(join(dir, name), JSON.stringify(value, null, 2) + "\n", {
      flag: "wx",
      mode: 0o600,
    });
  const modules = join(dir, "node_modules");
  const taken = takeModules(join(projectDir, "node_modules"), modules, lock);
  // npm prune writes the name of the project to its state, and without one the
  // name of this temporary folder.
  write("package.json", taken ? { name: source.name, ...pkg } : pkg);
  write("package-lock.json", lock);
  const args = [
    taken ? "prune" : "ci",
    "--offline",
    "--ignore-scripts",
    "--no-bin-links",
    "--omit=dev",
    "--no-fund",
    "--no-audit",
    "--no-update-notifier",
    "--no-progress",
    "--loglevel=error",
  ];
  try {
    // No arguments come from a manifest. On Windows npm is an npm.cmd shim.
    execFileSync(process.platform === "win32" ? "npm.cmd" : "npm", args, {
      cwd: dir,
      // Windows needs minutes to write the many small files of a large tree.
      timeout: 600000,
      shell: process.platform === "win32",
      env: {
        ...process.env,
        NPM_CONFIG_USERCONFIG: devNull,
        NPM_CONFIG_OFFLINE: "true",
      },
      stdio: ["ignore", "ignore", "inherit"],
    });
  } catch {
    throw Error(
      "Offline installation failed. Populate the local cache with npm ci --ignore-scripts in the runtime project and retry.",
    );
  }
  if (taken) {
    // It also changes the lock, and leaves the folders of the scopes.
    for (const name of ["package.json", "package-lock.json"])
      rmSync(join(dir, name));
    write("package.json", pkg);
    write("package-lock.json", lock);
    if (existsSync(modules)) removeEmpty(modules);
  }
  mkdirSync(modules, { recursive: true });
  for (const name of external) {
    if (!file(join(dir, "node_modules", name, "package.json")))
      throw Error("Missing runtime package after installation: " + name);
  }
}
