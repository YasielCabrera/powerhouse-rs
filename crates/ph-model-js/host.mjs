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

/** `node:readline` also ends a line at U+2028 and U+2029, and a text in JSON
 * can contain both. */
async function* lines(input) {
  let parts = [];
  for await (const chunk of input.setEncoding("utf8")) {
    const [rest, ...next] = chunk.split("\n");
    parts.push(rest);
    for (const part of next) {
      yield parts.join("");
      parts = [part];
    }
  }
}

for await (const line of lines(process.stdin)) {
  let id = 0;
  try {
    const request = JSON.parse(line);
    id = request.id;
    const value = await handle(request);
    output(encode({ id, value }) + "\n");
  } catch (e) {
    output(encodeError(e, { id }) + "\n");
  }
}
