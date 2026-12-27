let bridge;

function withoutRuntime(error) {
  if (error && error.code !== "ERR_MODULE_NOT_FOUND") throw error;
  throw invalid(
    "Install document-model in the project or package, or make one file of the package with `ph-rs package bundle`",
  );
}

async function handle(request) {
  if (request.method === "open" || request.method === "inspect") {
    const entry = resolveEntry(request.specifier, request.method === "open");
    const runtimePath = installSourceLoader(entry, request.approvedSources);
    if (request.method === "inspect")
      return describeExports(await import(entry));
    let namespace;
    if (runtimePath) {
      const { modelPackageScalars } = await import(
        import.meta.resolve("document-model/scalars", runtimePath)
      );
      bridge = codeFirstRuntime(await import(runtimePath), modelPackageScalars);
      namespace = await import(entry);
    } else namespace = await import(entry).catch(withoutRuntime);
    // A bundle of `bundle.mjs` brings its own.
    const own = namespace.documentModelRuntime;
    if (own) {
      bridge = codeFirstRuntime(own.api, own.modelPackageScalars);
      namespace = namespace.models;
    } else if (!runtimePath) withoutRuntime();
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
