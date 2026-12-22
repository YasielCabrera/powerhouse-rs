let bridge;

async function handle(request) {
  if (request.method === "open" || request.method === "inspect") {
    const entry = resolveEntry(request.specifier, request.method === "open");
    const runtimePath = installSourceLoader(entry, request.approvedSources);
    if (request.method === "inspect")
      return describeExports(await import(entry));
    if (!runtimePath)
      throw invalid("Install document-model in the project or package");
    const { modelPackageScalars } = await import(
      import.meta.resolve("document-model/scalars", runtimePath)
    );
    bridge = codeFirstRuntime(await import(runtimePath), modelPackageScalars);
    let namespace = await import(entry);
    if (
      request.export &&
      !Object.hasOwn(namespace, request.export) &&
      !Object.hasOwn(namespace.default ?? {}, request.export) &&
      barePackage.test(request.specifier)
    ) {
      const main = resolveEntry(request.specifier, false);
      if (main !== entry) namespace = await import(main);
    }
    return bridge.open(namespace, request.export, request.args);
  }
  return bridge.call(request);
}

for await (const line of createInterface({ input: process.stdin })) {
  let id = 0;
  try {
    const request = JSON.parse(line);
    id = request.id;
    const value = await handle(request);
    output(JSON.stringify({ id, value }, checkedJson) + "\n");
  } catch (e) {
    const error = wireError(e);
    output(JSON.stringify({ id, error }) + "\n");
  }
}
