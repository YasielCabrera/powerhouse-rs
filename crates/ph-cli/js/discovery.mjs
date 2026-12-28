// Appended to the importer. Discovery is deliberately opt-in because the server
// entries of a trusted package may run code while their exports are read.
/** The name of all parts of a kind in a message. */
function parts(kind) {
  return kind.replace(/s?$/, "s");
}
async function discoverEntries() {
  if (single) throw Error("--discover expects a package directory or npm name");
  const selected = new Set(recipe.extensions.map((e) => e.kind));
  const candidates = [];
  const dedicated = (role) => choose(role, undefined, { dedicated: true });
  const add = async (kind, path, required) => {
    if (!path) return;
    await optional(parts(kind), async () => {
      candidates.push({ kind, path: await nodeBundle(path), required });
    });
  };
  const inventory = (key) => {
    if (manifest[key] != null && !Array.isArray(manifest[key]))
      throw Error("Expected a list in powerhouse.manifest.json for " + key);
    return manifest[key];
  };
  if (!recipe.models && inventory("documentModels")?.length === 0)
    recipe.models = [];
  const graphs = inventory("subgraphs")?.length;
  if (!selected.has("subgraph"))
    await add(
      "subgraph",
      dedicated("subgraph") ?? (graphs ? choose("subgraph") : undefined),
      graphs,
    );
  if (!selected.has("scalars")) await add("scalars", dedicated("scalars"));
  if (!selected.has("processor")) {
    const required = inventory("processors")?.length;
    const path =
      dedicated("processor") ??
      dedicated("reactor") ??
      (required ? choose("processor") : undefined);
    await add("processor", path, required);
  }
  // A server factory can import infrastructure clients or local secrets.
  // Only an explicit browser entry opts it into a public worker bundle.
  if (request.connect && !selected.has("web-processor")) {
    const path = entryPoint(pkg.exports?.["./processors"]?.browser, true);
    if (path)
      recipe.extensions.push({
        kind: "web-processor",
        entry: path,
        export: "processorFactory",
      });
  }
  if (
    !request.server &&
    !selected.has("editor") &&
    !selected.has("web-editor")
  ) {
    const declared = inventory("editors");
    const apps = request.connect ? inventory("apps") : [];
    const ids = new Set();
    for (const entry of [...(declared ?? []), ...(apps ?? [])]) {
      const id = entry?.id;
      if (typeof id !== "string" || !id.trim() || ids.has(id))
        throw Error("Expected a unique editor id in powerhouse.manifest.json");
      ids.add(id);
      if (apps?.includes(entry)) continue;
      recipe.extensions.push({
        kind: "editor",
        export: "editors",
        separateBrowser: true,
        options: {
          documentTypes: entry.documentTypes,
          editorId: id,
          attachments: entry.attachments === true,
        },
      });
    }
    const all = [...(declared ?? []), ...(apps ?? [])];
    if (request.connect && all.length) {
      // Use one module instance for the entire editor array. Rebundling it
      // per editor would duplicate React contexts and style side effects.
      recipe.extensions.push({
        kind: "web-editor",
        export: "editors",
        options: {
          editorList: all.map(({ id, documentTypes }) => ({
            id,
            documentTypes,
          })),
        },
      });
    }
    if (!declared && !apps?.length && dedicated("editor")) {
      if (!request.connect)
        throw Error(
          "Declare editor ids and documentTypes in powerhouse.manifest.json or select --editor",
        );
      recipe.extensions.push({ kind: "web-editor", export: "editors" });
    }
  }
  if (request.connect && !selected.has("web-tools") && dedicated("web-tools"))
    recipe.extensions.push({ kind: "web-tools", export: "aiTools" });
  if (!selected.has("piece")) {
    const path = dedicated("piece");
    const list = async () => {
      // The Powerhouse ./pieces module is a list of {name,entry} records.
      // Bundle each declared entry independently and never guess from filenames.
      const index = await runPackageCode(join(dir, await nodeBundle(path)));
      const pieces = index.pieces ?? index.default?.pieces ?? index.default;
      if (!Array.isArray(pieces))
        throw Error(
          "Expected a pieces array at ./pieces. Select --piece for an individual export",
        );
      const names = new Set();
      for (const item of pieces) {
        if (
          !item ||
          typeof item.name !== "string" ||
          !item.name.trim() ||
          names.has(item.name) ||
          typeof item.entry !== "string" ||
          !item.entry ||
          isAbsolute(item.entry)
        )
          throw Error("Invalid or duplicate piece in ./pieces");
        names.add(item.name);
        recipe.extensions.push({
          kind: "piece",
          entry: item.entry,
          export: "default",
          part: "piece " + item.name,
          options: { name: item.name, version: pkg.version },
        });
      }
    };
    if (path) await optional("pieces", list);
  }
  // A package can contain only server extensions, and then its main entry
  // has no model.
  if (
    request.server &&
    !inventory("documentModels") &&
    !dedicated("model") &&
    (candidates.length || recipe.extensions.length)
  )
    recipe.models ??= [];
  return candidates;
}

function exportedPath(namespace, target) {
  // The TS extraction rule accepts direct exports and one namespace level.
  for (const [key, value] of Object.entries(namespace))
    if (value === target && !key.includes(".")) return key;
  for (const [key, value] of Object.entries(namespace)) {
    if (!value || typeof value !== "object" || key.includes(".")) continue;
    for (const [inner, item] of Object.entries(value))
      if (item === target && !inner.includes(".")) return key + "." + inner;
  }
  throw Error(
    "Cannot address the extracted subgraph. Re-export it with a simple name",
  );
}
async function resolveCandidates(candidates) {
  // Use the same predicate as the Vite, registry and filesystem loaders.
  // This also handles aliases, duplicate reexports and abstract bases.
  // An SDK without it is not a defect of the package.
  const { extractSubgraphs } = candidates.some((c) => c.kind === "subgraph")
    ? await import(
        import.meta.resolve(
          "@powerhousedao/reactor-api",
          pathToFileURL(join(sdk, "package.json")).href,
        )
      )
    : {};
  for (const candidate of candidates)
    await optional(parts(candidate.kind), () =>
      resolveCandidate(candidate, extractSubgraphs),
    );
}
async function resolveCandidate({ kind, path, required }, extractSubgraphs) {
  const namespace = await import(pathToFileURL(join(dir, path)).href);
  if (kind === "scalars") {
    // As in TypeScript, `ph init` writes the entry before there is a scalar.
    const brand = Symbol.for("powerhouse.scalar-definition");
    if (Object.values(namespace).some((v) => Object(v) === v && brand in v))
      extensions.push({ kind, path, export: "*", options: {} });
    return;
  }
  if (kind === "processor") {
    const key =
      typeof namespace.processorFactory === "function"
        ? "processorFactory"
        : typeof namespace.default?.processorFactory === "function"
          ? "default.processorFactory"
          : undefined;
    if (key)
      extensions.push({
        kind,
        path,
        export: key,
        options: { factory: true },
      });
    else if (required)
      throw Error(
        "Missing processorFactory promised by powerhouse.manifest.json",
      );
    return;
  }
  const graphs = extractSubgraphs(namespace);
  if (required && graphs.length < required) {
    const error = Error(
      "Found " +
        graphs.length +
        " of " +
        required +
        " subgraphs promised by powerhouse.manifest.json",
    );
    if (!request.partial) throw error;
    leaveOut("subgraphs", error);
  }
  for (const graph of graphs) {
    const extension = {
      kind,
      path,
      export: exportedPath(namespace, graph),
      options: {},
    };
    extensions.push(extension);
    found.set(extension, "subgraph");
  }
}
function packageOf(spec) {
  return spec
    .split("/")
    .slice(0, spec.startsWith("@") ? 2 : 1)
    .join("/");
}
// A server module can import a package that its own package.json does not name.
// In a TypeScript project another dependency can bring it by chance.
function leaveOutUndeclared(candidates) {
  const lock = read(join(resolve(request.project ?? "."), "package-lock.json"));
  const check = (path) => {
    const lacks = (externals.get(path) ?? []).find(
      (spec) =>
        !isBuiltin(spec) &&
        !lock?.packages?.["node_modules/" + packageOf(spec)]?.version,
    );
    if (lacks)
      throw new SourceError(
        `the code imports ${lacks}, but the package.json of ${pkg.name} does not declare ${packageOf(lacks)}`,
      );
  };
  const keep = (list, part) => {
    for (const item of [...list])
      try {
        check(item.path);
      } catch (error) {
        const name = part(item);
        if (!name) throw error;
        leaveOut(name, error);
        list.splice(list.indexOf(item), 1);
      }
  };
  keep(models, () => undefined);
  keep(candidates, ({ kind }) => parts(kind));
  keep(extensions, (item) => found.get(item));
}
async function keepIf(extension, part, load) {
  const before = missing.length;
  await optional(part, load);
  if (missing.length > before)
    extensions.splice(extensions.indexOf(extension), 1);
}
function isCodeFirst(value) {
  return (
    value?.definition?.kind === "powerhouse.document-model" ||
    value?.kind === "powerhouse.document-model-version" ||
    value?.kind === "powerhouse.document-model-family" ||
    (Array.isArray(value?.modules) && value.modules.some(isCodeFirst))
  );
}
// A model of the earlier format has a specification in JSON and a reducer.
async function refuseEarlierModels() {
  for (const { path } of models) {
    const module = await import(pathToFileURL(join(dir, path)).href);
    const all = Object.values(module).flat();
    const earlier = all.filter(
      (value) =>
        typeof value?.reducer === "function" &&
        value.documentModel &&
        !isCodeFirst(value),
    );
    const ids = earlier.map(
      ({ documentModel: model }) => model.global?.id ?? model.id ?? "unnamed",
    );
    const names = [...new Set(ids)].sort();
    if (names.length && !all.some(isCodeFirst))
      throw new SourceError(
        `${pkg.name} has document models of the earlier format only: ${names.join(", ")}. ` +
          "This server runs code-first models. The author of the package can " +
          "convert them with `ph migrate --document-models` of the TypeScript CLI",
      );
    for (const name of names)
      leaveOut(
        "document model " + name,
        "it has the earlier format, and this server runs code-first models",
      );
  }
}
