// Evaluated as an ES module in the caller's project. Only RPC may use stdout.
import {
  createRequire,
  registerHooks,
  stripTypeScriptTypes,
} from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";
import { isAbsolute, join, sep, relative } from "node:path";
import {
  existsSync,
  readFileSync,
  statSync,
  realpathSync,
  writeSync,
} from "node:fs";

const output = process.stdout.write.bind(process.stdout);
// The host reads other output from stderr for its log. Each line starts with a
// mark for its level, after the part of the package that wrote it if several
// share the process. A package that writes too much loses a part of its output,
// so it never waits for the log and never fills its memory.
if (process.report) process.report.excludeEnv = true;
const outputSize = 64 * 1024;
const outputBurst = 1024 * 1024;
const outputLog = {
  level: undefined,
  part: () => "",
  allowance: outputBurst,
  refilled: performance.now(),
  newLine: true,
  lost: false,
};
function writeLog(level, chunk) {
  const log = outputLog;
  const now = performance.now();
  const refill = (now - log.refilled) * 512;
  log.allowance = Math.min(outputBurst, log.allowance + refill);
  log.refilled = now;
  if (log.allowance <= 0) {
    log.lost = true;
    return;
  }
  const start = "\x01" + log.part() + level;
  // End at a line, so that no part of a secret stays without its rest.
  const cut = chunk.length > outputSize && chunk.lastIndexOf("\n", outputSize);
  const part = chunk.slice(0, cut > 0 ? cut : outputSize);
  const text = (typeof part === "string" ? part : Buffer.from(part).toString())
    .replaceAll("\x01", "")
    .replace(/\n(?=[^])/g, "\n" + start);
  const lost = log.lost ? "\n\x01x\n" : "";
  const mark = lost || log.newLine ? start : "";
  const bytes = Buffer.from(lost + mark + text);
  log.allowance -= bytes.length;
  log.newLine = text.endsWith("\n");
  log.lost = chunk.length > outputSize;
  try {
    for (let sent = 0; sent < bytes.length;) sent += writeSync(2, bytes, sent);
  } catch {
    log.lost = true;
  }
}
for (const [stream, level] of [
  [process.stdout, "i"],
  [process.stderr, "e"],
])
  stream.write = (chunk, encoding, done) => {
    writeLog(outputLog.level ?? level, chunk);
    const callback = typeof encoding === "function" ? encoding : done;
    if (callback) process.nextTick(callback);
    return true;
  };
for (const [name, level] of [
  ["debug", "d"],
  ["warn", "w"],
]) {
  const method = console[name];
  console[name] = (...args) => {
    const before = outputLog.level;
    outputLog.level = level;
    try {
      method(...args);
    } finally {
      outputLog.level = before;
    }
  };
}
const barePackage = /^(?:@[^/:]+\/)?[^/:]+$/;

function directoryEntry(path, models) {
  const packageJson = join(path, "package.json");
  const manifest = existsSync(packageJson)
    ? JSON.parse(readFileSync(packageJson, "utf8"))
    : {};
  function select(entry) {
    if (typeof entry === "string") return entry;
    for (const condition of ["node", "import", "default", "require"]) {
      if (entry?.[condition]) return select(entry[condition]);
    }
  }
  const entry =
    (models && select(manifest.exports?.["./document-models"])) ||
    select(manifest.exports?.["."] ?? manifest.exports) ||
    manifest.module ||
    manifest.main;
  if (entry) return pathToFileURL(join(path, entry)).href;
  for (const name of models ? ["document-models/index", "index"] : ["index"]) {
    for (const extension of [".js", ".mjs", ".ts", ".mts", ".cjs"]) {
      const file = join(path, name + extension);
      if (existsSync(file)) return pathToFileURL(file).href;
    }
  }
  throw invalid(`No entrypoint in ${path}`);
}

function resolveEntry(specifier, models) {
  if (!specifier) throw invalid("Missing package specifier");
  if (specifier.startsWith("file:")) specifier = fileURLToPath(specifier);
  if (
    isAbsolute(specifier) ||
    specifier.startsWith(".") ||
    existsSync(specifier)
  ) {
    return statSync(specifier).isDirectory()
      ? directoryEntry(specifier, models)
      : pathToFileURL(specifier).href;
  }
  if (specifier.includes(":"))
    throw invalid("Expected a local file or an npm name");
  if (models && barePackage.test(specifier)) {
    try {
      const entry = import.meta.resolve(specifier + "/document-models");
      if (existsSync(fileURLToPath(entry))) return entry;
    } catch (error) {
      if (
        error.code !== "ERR_PACKAGE_PATH_NOT_EXPORTED" &&
        error.code !== "ERR_MODULE_NOT_FOUND"
      )
        throw error;
    }
  }
  return import.meta.resolve(specifier);
}

// Node 26 can only remove types. There, syntax that needs other code, such as
// an `enum`, is an error that names it.
function withoutTypes(text, sourceUrl) {
  try {
    return stripTypeScriptTypes(text, { mode: "transform", sourceUrl });
  } catch (error) {
    if (error.code !== "ERR_INVALID_ARG_VALUE") throw error;
    return stripTypeScriptTypes(text, { mode: "strip", sourceUrl });
  }
}

// Node does not strip types inside node_modules. Support source packages and
// tsc-style .js specifiers without precompiling the package or writing files.
function installSourceLoader(entry, approvedSources) {
  const approved =
    approvedSources &&
    new Set(approvedSources.map((path) => realpathSync(path)));
  const root = realpathSync(process.cwd());
  // The host includes this directory only for a fully verified format-2
  // dependency tree. Refuse accidental resolution from an ancestor project.
  const standalone = approved?.has(join(root, "node_modules"));
  function verifySource(url) {
    if (!approved || !url.startsWith("file:")) return;
    // The host has no file for its own modules.
    if (url.split("?")[0] === import.meta.url.split("?")[0]) return;
    const path = realpathSync(fileURLToPath(url));
    if (approved.has(path)) return;
    const rel = relative(root, path);
    const outside = isAbsolute(rel) || rel.startsWith(".." + sep);
    if (standalone && (outside || !rel.startsWith("node_modules" + sep))) {
      throw invalid("Module outside the standalone dependency tree: " + rel);
    }
    // Package manager dependencies use the application's trusted npm tree.
    // Every local source file, including dynamic imports, must be declared.
    if (!(outside ? path : rel).split(sep).includes("node_modules")) {
      throw invalid("Unapproved local module " + rel);
    }
  }
  let runtimePath;
  for (const base of [entry, import.meta.url]) {
    try {
      runtimePath = import.meta.resolve("document-model", base);
      break;
    } catch (error) {
      if (error.code !== "ERR_MODULE_NOT_FOUND") throw error;
    }
  }
  registerHooks({
    resolve(specifier, context, nextResolve) {
      if (
        (specifier === "document-model" ||
          specifier === "document-model/scalars") &&
        runtimePath
      ) {
        try {
          return nextResolve(specifier, context);
        } catch (error) {
          if (error.code !== "ERR_MODULE_NOT_FOUND") throw error;
          return {
            url:
              specifier === "document-model"
                ? runtimePath
                : import.meta.resolve(specifier, runtimePath),
            shortCircuit: true,
          };
        }
      }
      if (
        context.parentURL?.startsWith("file:") &&
        specifier.startsWith(".") &&
        /\.(?:m|c)?js$/.test(specifier)
      ) {
        const file = fileURLToPath(new URL(specifier, context.parentURL));
        if (!existsSync(file)) {
          for (const source of [
            file.slice(0, -2) + "ts",
            file.slice(0, -2) + "tsx",
          ]) {
            if (existsSync(source))
              return { url: pathToFileURL(source).href, shortCircuit: true };
          }
        }
      }
      return nextResolve(specifier, context);
    },
    load(url, context, nextLoad) {
      verifySource(url);
      if (!url.startsWith("file:") || !/\.(?:[mc]?ts|tsx|jsx)$/.test(url))
        return nextLoad(url, context);
      const text = readFileSync(fileURLToPath(url), "utf8");
      const jsx = url.endsWith("x");
      const source = jsx
        ? createRequire(import.meta.url)("esbuild").transformSync(text, {
            format: "esm",
            jsx: "automatic",
            loader: url.endsWith(".tsx") ? "tsx" : "jsx",
          }).code
        : withoutTypes(text, url);
      return {
        format: url.endsWith(".cts") ? "commonjs" : "module",
        source,
        shortCircuit: true,
      };
    },
  });
  return runtimePath;
}

function describeExports(namespace) {
  const entries = new Map(Object.entries(namespace));
  // Node infers a subset of CommonJS named exports statically. Match named
  // lookup on the runtime's actual module.exports object as well.
  const cjs = namespace["module.exports"];
  if (
    cjs &&
    cjs === namespace.default &&
    typeof cjs === "object" &&
    !Array.isArray(cjs)
  ) {
    for (const [name, value] of Object.entries(cjs))
      if (!entries.has(name)) entries.set(name, value);
  }
  return Array.from(entries, ([name, value]) => ({
    name,
    kind: Array.isArray(value)
      ? "array"
      : value === null
        ? "null"
        : typeof value,
    length: Array.isArray(value) ? value.length : null,
  }));
}
