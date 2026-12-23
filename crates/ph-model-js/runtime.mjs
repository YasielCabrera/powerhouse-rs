class Rejection extends Error {
  constructor(kind, message, code) {
    super(message);
    this.kind = kind;
    this.code = code;
  }
}

export const invalid = (message) => new Rejection("invalid", message);

/** The rejection that TypeScript stores on the operation of a throwing reducer. */
function rejected(error) {
  if (!(error instanceof Error)) {
    const message = typeof error === "string" ? error : "Action failed";
    return new Rejection("domain", message, "REDUCER_ERROR");
  }
  if (error.name === "ZodError") return invalid(error.message);
  const code = error.errorCode || "REDUCER_ERROR";
  return new Rejection("domain", error.message, code);
}

/**
 * Every host answers through `encode` and `encodeError`. The kind says who
 * caused a failure: the reducer ("domain", "invalid") or the host.
 *
 * TypeScript stores states with JSON.stringify, which drops undefined, turns
 * NaN into null and refuses a BigInt. Do the same here.
 */
export function encode(reply) {
  const text = JSON.stringify(reply);
  // JSON.stringify escapes only the surrogates that have no partner.
  if (text.includes("\\ud") && /(?:^|[^\\])(?:\\\\)*\\ud[89a-f]/.test(text))
    throw new TypeError("Model returned text that is not valid Unicode");
  return text;
}

export function encodeError(e, reply = {}) {
  return JSON.stringify({ ...reply, error: wireError(e) });
}

export function wireError(e) {
  return {
    kind: e instanceof Rejection ? e.kind : "host",
    // A database replaces an unpaired surrogate in this text as well.
    message: String(e?.message ?? e).toWellFormed(),
    code: String(e?.code ?? ""),
  };
}

export function codeFirstRuntime(runtime, modelPackageScalars) {
  const bindings = [];
  let modules;
  function discover(namespace, selected, args = []) {
    const found = new Set();
    const manifests = new Map();
    const seen = new Set();
    const tokens = new Set();

    function manifest(value) {
      if (
        !value ||
        typeof value !== "object" ||
        !Array.isArray(value.supportedVersions) ||
        typeof value.documentType !== "string" ||
        !value.upgrades
      )
        return;
      const versions = value.supportedVersions;
      if (
        versions.length === 0 ||
        versions.at(-1) !== value.latestVersion ||
        versions.some(
          (v, i) =>
            !Number.isSafeInteger(v) ||
            v <= 0 ||
            (i && v !== versions[i - 1] + 1),
        )
      ) {
        throw invalid(
          "Invalid upgrade manifest versions for " + value.documentType,
        );
      }
      const prior = manifests.get(value.documentType);
      for (const version of versions.slice(1)) {
        const transition = value.upgrades["v" + version];
        if (
          transition?.toVersion !== version ||
          typeof transition.upgradeReducer !== "function"
        ) {
          throw invalid(
            "Missing upgrade into v" + version + " for " + value.documentType,
          );
        }
        if (
          prior &&
          prior.upgrades["v" + version]?.upgradeReducer !==
            transition.upgradeReducer
        ) {
          throw invalid("Conflicting upgrades for " + value.documentType);
        }
      }
      if (prior && prior.supportedVersions.join() !== versions.join()) {
        throw invalid("Conflicting versions for " + value.documentType);
      }
      manifests.set(value.documentType, value);
    }
    function visit(value) {
      if (!value || typeof value !== "object" || seen.has(value)) return;
      seen.add(value);
      if (Array.isArray(value)) {
        value.forEach(visit);
      } else if (value.definition?.kind === "powerhouse.document-model") {
        found.add(value);
      } else if (
        value.kind === "powerhouse.document-model-version" ||
        value.kind === "powerhouse.document-model-family"
      ) {
        tokens.add(value);
      } else {
        manifest(value);
        manifest(value.upgradeManifest);
        for (const property of [
          "upgradeManifests",
          "documentModels",
          "modules",
          "default",
        ]) {
          if (Object.hasOwn(value, property)) visit(value[property]);
        }
        for (const item of Object.values(value)) {
          if (
            item?.definition?.kind === "powerhouse.document-model" ||
            item?.kind === "powerhouse.document-model-version" ||
            item?.kind === "powerhouse.document-model-family" ||
            (Array.isArray(item?.modules) && item.upgradeManifest)
          )
            visit(item);
        }
      }
    }
    for (const value of Object.values(namespace)) {
      manifest(value);
      manifest(value?.upgradeManifest);
      if (Array.isArray(value?.upgradeManifests))
        value.upgradeManifests.forEach(manifest);
    }
    if (Array.isArray(namespace.upgradeManifests))
      namespace.upgradeManifests.forEach(manifest);
    if (selected) {
      const exports = Object.hasOwn(namespace, selected)
        ? namespace
        : namespace.default;
      if (!exports || !Object.hasOwn(exports, selected))
        throw invalid("No export named " + selected);
      const value = exports[selected];
      if (args.length && typeof value !== "function") {
        throw invalid(selected + " does not accept factory arguments");
      }
      const resolved = typeof value === "function" ? value(...args) : value;
      if (typeof resolved?.then === "function") return resolved.then(finish);
      visit(resolved);
    } else {
      for (const value of Object.values(namespace)) visit(value);
      if (!found.size && !tokens.size) {
        for (const name of [
          "createDocumentModels",
          "createDocumentModel",
          "default",
        ]) {
          if (typeof namespace[name] !== "function") continue;
          const resolved = namespace[name](...args);
          if (typeof resolved?.then === "function")
            return resolved.then(finish);
          visit(resolved);
          if (found.size || tokens.size) break;
        }
      }
    }
    return finish();
    function finish(resolved) {
      if (resolved) visit(resolved);
      for (const token of tokens) {
        const loaded = new Set(
          Array.from(found)
            .filter(
              (model) =>
                model.definition?.model?.documentType === token.documentType,
            )
            .map((model) => model.version),
        );
        if (token.kind === "powerhouse.document-model-version") {
          if (!loaded.has(token.version)) visit(runtime.materialize(token));
          continue;
        }
        // A package may re-export a materialized version alongside its family
        // token. Recover the other versions and manifest without double binding.
        const family = runtime.materialize(token);
        manifest(family.upgradeManifest);
        for (const model of family.modules) {
          if (!loaded.has(model.version)) visit(model);
        }
      }
      if (!found.size)
        throw invalid(
          "Package has no code-first document-model exports. Models of the earlier format are not supported",
        );
      for (const model of found) {
        if (
          !model.utils?.createDocument ||
          typeof model.reducer !== "function"
        ) {
          throw invalid("Expected a materialized code-first document model");
        }
        const checked = runtime.inspectDocumentModelDefinition(model);
        if (
          checked.kind !== "structured" ||
          checked.definition.compatibility.identity !== "derived-v1"
        ) {
          throw invalid(
            "Invalid code-first definition: " + JSON.stringify(checked),
          );
        }
        // Inspection returns the latest specification even on older members of
        // a materialized family. Bind the reducer's own version.
        const { definition } = checked;
        const version = model.version;
        if (
          !definition.specifications.some((spec) => spec.version === version)
        ) {
          throw invalid("Missing executable specification for v" + version);
        }
        const id = definition.model.documentType;
        const reducer = runtime.stateReducerOf(model.reducer);
        if (!reducer)
          throw invalid(
            `No base-reducer 3 state reducer for ${id} v${version}`,
          );
        const versions = manifests.get(id);
        if (versions && !versions.supportedVersions.includes(version)) {
          throw invalid(`Unlisted ${id} version ${version}`);
        }
        const upgrade = versions?.upgrades["v" + version]?.upgradeReducer;
        bindings.push({
          definition,
          version,
          reducer,
          upgrade,
          actions: model.actions,
          scalars: modelPackageScalars(model),
          template: model.utils.createDocument(),
        });
      }
      modules = {
        documentModels: [...found],
        upgradeManifests: [...manifests.values()].filter((item) =>
          [...found].some(
            (m) => m.documentModel.global.id === item.documentType,
          ),
        ),
      };
      return bindings.map(({ definition, version, upgrade }) => ({
        definition,
        version,
        from: upgrade ? version - 1 : null,
      }));
    }
  }

  function actionOf(action) {
    const signer = action.context?.signer;
    if (Array.isArray(signer?.signatures)) {
      signer.signatures = signer.signatures.map(runtime.deserializeSignature);
    }
    return action;
  }

  function reduce(binding, request) {
    const { template, version, reducer } = binding;
    const { context, state } = request;
    const action = actionOf(request.action);
    const document = {
      ...template,
      header: { ...template.header, ...context?.header },
      initialState: { ...template.initialState, ...context?.initialState },
      state: {
        ...template.state,
        ...context?.state,
        [action.scope]: state,
        document: {
          ...template.state.document,
          ...context?.state?.document,
          version,
        },
      },
    };
    const operation = {
      id: action.id,
      timestampUtcMs: action.timestampUtcMs,
      index: 0,
      hash: "",
      skip: 0,
      ...context?.operation,
      action,
    };
    const dispatches = [];
    let next;
    try {
      next = runtime.reduceOne(
        document,
        operation,
        () => (draft, action) =>
          reducer(draft, action, (signal) => dispatches.push(signal)),
      );
    } catch (error) {
      throw rejected(error);
    }
    return { state: next.state[action.scope], dispatches };
  }

  function call(request) {
    const binding = bindings[request.index];
    if (!binding) throw invalid("Unknown model index");
    if (request.method === "reduce") return reduce(binding, request);
    if (request.method === "validateScalars") {
      return request.checks.every(([name, value]) => {
        const scalar = binding.scalars.get(name);
        if (!scalar) throw new Error("Missing runtime predicate for " + name);
        return scalar.schema.safeParse(value).success;
      });
    }
    if (request.method === "validateInput") {
      if (
        request.input === null ||
        typeof request.input !== "object" ||
        Array.isArray(request.input)
      ) {
        throw invalid("Expected an operation input object");
      }
      try {
        binding.actions[request.creator](request.input);
      } catch (error) {
        if (Array.isArray(error.issues))
          throw invalid(JSON.stringify(error.issues, null, 2));
        if (error?.name === "InvalidActionInputError")
          throw invalid(error.message);
        throw error;
      }
      return true;
    }
    if (request.method === "upgrade" && binding.upgrade) {
      return binding.upgrade(request.document, actionOf(request.action));
    }
    throw invalid("Unsupported model method");
  }

  return { open: discover, call, modules: () => modules };
}
