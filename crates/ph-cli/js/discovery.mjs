// Appended to the importer. Discovery is deliberately opt-in because the server
// entries of a trusted package may run code while their exports are read.
async function discoverEntries() {
  if (single) throw Error("--discover expects a package directory or npm name");
  const selected = new Set(recipe.extensions.map((e) => e.kind));
  const candidates = [];
  const dedicated = (role) => choose(role, undefined, { dedicated: true });
  const add = async (kind, path, required) => {
    if (path) candidates.push({ kind, path: await nodeBundle(path), required });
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
    if (path) {
      // The Powerhouse ./pieces module is a list of {name,entry} records.
      // Bundle each declared entry independently and never guess from filenames.
      const index = await import(
        pathToFileURL(join(dir, await nodeBundle(path))).href
      );
      const list = index.pieces ?? index.default?.pieces ?? index.default;
      if (!Array.isArray(list))
        throw Error(
          "Expected a pieces array at ./pieces. Select --piece for an individual export",
        );
      const names = new Set();
      for (const item of list) {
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
          options: { name: item.name, version: pkg.version },
        });
      }
    }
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
  for (const { kind, path, required } of candidates) {
    const namespace = await import(pathToFileURL(join(dir, path)).href);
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
      continue;
    }
    // Use the same predicate as the Vite, registry and filesystem loaders.
    // This also handles aliases, duplicate reexports and abstract bases.
    const { extractSubgraphs } = await import(
      import.meta.resolve(
        "@powerhousedao/reactor-api",
        pathToFileURL(join(sdk, "package.json")).href,
      )
    );
    const graphs = extractSubgraphs(namespace);
    if (required && graphs.length < required)
      throw Error(
        "Found " +
          graphs.length +
          " of " +
          required +
          " subgraphs promised by powerhouse.manifest.json",
      );
    for (const graph of graphs)
      extensions.push({
        kind,
        path,
        export: exportedPath(namespace, graph),
        options: {},
      });
  }
}
