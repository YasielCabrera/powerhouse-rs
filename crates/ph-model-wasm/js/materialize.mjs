/** Reconstruct code-first modules from a synchronous ABI. Used by the Wasm
 * adapter in browsers and the request-bound Node worker for native models. */
export function materializeHostModels(
  invoke,
  {
    defineDocumentModel,
    defineDocumentModelFamily,
    materialize,
    ph,
    defineScalar,
    z,
  },
) {
  const catalogNames = new Map([
    ["Amount_Money", "Money"],
    ["Amount_Percentage", "Percentage"],
    ["Amount_Tokens", "Tokens"],
    ["Amount_Fiat", "AmountFiat"],
    ["Amount_Currency", "AmountCurrency"],
    ["Amount_Crypto", "AmountCrypto"],
  ]);

  function assertEqual(expected, actual, path) {
    if (Object.is(expected, actual)) return;
    if (
      expected &&
      actual &&
      typeof expected === "object" &&
      typeof actual === "object" &&
      Array.isArray(expected) === Array.isArray(actual)
    ) {
      for (const key of new Set([
        ...Object.keys(expected),
        ...Object.keys(actual),
      ])) {
        assertEqual(expected[key], actual[key], path + "." + key);
      }
      return;
    }
    throw new TypeError("Materialized definition differs at " + path);
  }

  const describe = (source) =>
    source.description == null ? {} : { description: source.description };
  const examples = (source) =>
    source.examples.length
      ? { examples: source.examples.map(({ key, value }) => ({ key, value })) }
      : {};

  function declare({ definition, version, index }, invoke) {
    const specification = definition.specifications.find(
      (spec) => spec.version === version,
    );
    if (!specification) throw new TypeError("Missing guest specification");
    const model = definition.model;
    const named = new Map();
    const scalars = new Map();
    for (const {
      name,
      implementation,
      definition: scalar,
    } of specification.scalars) {
      if (implementation !== "package#" + name) continue;
      const base = {
        string: z.string(),
        number: z.number(),
        boolean: z.boolean(),
        "json-object": z.record(z.string(), z.unknown()),
        json: z.custom((value) => value != null),
      }[scalar.representation];
      if (!base)
        throw new TypeError(
          "Unsupported scalar representation " + scalar.representation,
        );
      scalars.set(
        name,
        defineScalar({
          name,
          description: scalar.description,
          representation: scalar.representation,
          schema: base.refine((value) =>
            invoke({ method: "scalar", index, name, value }),
          ),
        }),
      );
    }
    function resolve(name) {
      if (named.has(name)) return named.get(name);
      const type = specification.types.find((ty) => ty.name === name);
      if (!type) throw new TypeError("Missing type " + name);
      let declared;
      switch (type.kind) {
        case "enum":
          declared = ph.enum(name, {
            ...describe(type),
            values: type.values.map((v) => ({
              name: v.name,
              ...describe(v),
              ...(v.deprecated == null ? {} : { deprecated: v.deprecated }),
            })),
          });
          break;
        case "union":
          declared = ph.union(name, {
            ...describe(type),
            members: type.members.map(resolve),
          });
          break;
        case "input":
        case "interface":
        case "object":
          declared = ph[type.kind](name, {
            ...describe(type),
            ...(type.implements
              ? { implements: type.implements.map(resolve) }
              : {}),
            fields: fields(type),
          });
          break;
        default:
          throw new TypeError("Unsupported Rust type " + type.kind);
      }
      named.set(name, declared);
      return declared;
    }
    function equals({ directives = [] }) {
      const directive = directives.find(({ name }) => name === "equals");
      return directive ? { equals: directive.arguments[0].value } : {};
    }
    function field(type, metadata = {}) {
      const options = {
        required: type.required,
        ...describe(metadata),
        ...(metadata.deprecated == null
          ? {}
          : { deprecated: metadata.deprecated }),
        ...(Object.hasOwn(metadata, "defaultValue")
          ? { defaultValue: metadata.defaultValue }
          : {}),
        ...equals(metadata),
      };
      if (type.kind === "list") return ph.list(field(type.item), options);
      if (type.kind === "named")
        return ph.ref(() => resolve(type.name), options);
      if (type.kind === "scalar" && scalars.has(type.name))
        return scalars.get(type.name)(options);
      const builder = catalogNames.get(type.name) ?? type.name;
      if (
        type.kind === "scalar" &&
        Object.hasOwn(ph, builder) &&
        typeof ph[builder] === "function"
      )
        return ph[builder](options);
      throw new TypeError("Unknown field type " + JSON.stringify(type));
    }
    function fields(type) {
      return Object.fromEntries(
        type.fields.map((item) => [item.key, field(item.type, item)]),
      );
    }
    const scope = (spec) => ({
      schema: spec.root === null ? null : resolve(spec.root.name),
      // Materialized JSON retains declaration order even after an object has
      // passed through a serializer that sorts keys.
      initialValue: JSON.parse(spec.materialized.initialValue),
      ...examples(spec),
    });
    const context = defineDocumentModel({
      id: model.documentType,
      name: model.name,
      version,
      description: model.description,
      extension: model.extension,
      author: {
        name: model.author.name,
        ...(model.author.website ? { website: model.author.website } : {}),
      },
      scopes: {
        global: scope(specification.state.global),
        local: scope(specification.state.local),
      },
      changeLog: specification.changeLog,
    });
    // A model version declares an error once. Operation-specific descriptions
    // can differ but must reference the same declaration in TypeScript.
    const sharedErrors = new Map();
    function domainError({ name, code, template }) {
      const entry = sharedErrors.get(name);
      if (entry && entry.code !== code)
        throw new TypeError("Conflicting codes for " + name);
      if (entry) return entry.ctor;
      const options = template == null ? { code } : { code, template };
      const ctor = ph.error(name, options);
      sharedErrors.set(name, { code, ctor });
      return ctor;
    }
    const modules = specification.modules.map((module) =>
      context.module(module.key, {
        ...describe(module),
        operations: (scopes) =>
          Object.fromEntries(
            module.operations.map((operation) => {
              const errors = new Map(
                operation.errors.map((error) => [
                  error.code,
                  domainError(error),
                ]),
              );
              const declaration = scopes[operation.scope]({
                ...describe(operation),
                ...examples(operation),
                ...(operation.template === null
                  ? {}
                  : { template: operation.template }),
                ...(operation.reducer === null
                  ? {}
                  : { reducerTemplate: operation.reducer }),
                input: ph.input({
                  ...describe(operation.input),
                  fields: fields(operation.input),
                }),
                errors: operation.errors.map((error) => {
                  const ctor = errors.get(error.code);
                  return error.description == null
                    ? ctor
                    : ctor.describe(error.description);
                }),
                reduce(state, input, ctx) {
                  const next = invoke(
                    {
                      method: "reduce",
                      index,
                      state,
                      action: { ...ctx.action, input },
                      context: {},
                    },
                    errors,
                  );
                  for (const key of Object.keys(state)) {
                    if (!Object.hasOwn(next.state, key)) delete state[key];
                  }
                  Object.assign(state, next.state);
                  if (ctx.dispatch)
                    for (const signal of next.dispatches) ctx.dispatch(signal);
                },
              });
              return [operation.key, declaration];
            }),
          ),
      }),
    );
    return context.version({ modules });
  }

  const { abi, models } = invoke({ method: "describe" });
  if (abi !== 1 || !Array.isArray(models) || !models.length) {
    throw new Error("Expected a code-first ABI 1 model package");
  }
  const grouped = new Map();
  models.forEach((model, index) => {
    const id = model.definition.model.documentType;
    if (!grouped.has(id)) grouped.set(id, []);
    grouped.get(id).push({ ...model, index });
  });
  const documentModels = [];
  const upgradeManifests = [];
  for (const [documentType, entries] of grouped) {
    entries.sort((a, b) => a.version - b.version);
    const versions = entries.map((model) => declare(model, invoke));
    const upgrades = {};
    for (const { index, version, from } of entries.slice(1)) {
      if (from !== version - 1)
        throw new Error("Missing upgrade into v" + version);
      upgrades["v" + version] = {
        toVersion: version,
        upgradeReducer: (document, action) =>
          invoke({ method: "upgrade", index, document, action }),
      };
    }
    const family = materialize(
      defineDocumentModelFamily({
        versions,
        upgradeManifest: {
          documentType,
          supportedVersions: entries.map((e) => e.version),
          latestVersion: entries.at(-1).version,
          upgrades,
        },
      }),
    );
    // Fail closed if either compiler changes a name, identity or stored value.
    for (const { definition, version } of entries) {
      const actual = family.at(version).definition;
      for (const key of ["kind", "formatVersion", "compatibility", "model"]) {
        assertEqual(definition[key], actual[key], key);
      }
      for (const spec of definition.specifications) {
        const generated = actual.specifications.find(
          (s) => s.version === spec.version,
        );
        assertEqual(spec, generated, "v" + spec.version);
      }
    }
    documentModels.push(...family.modules);
    upgradeManifests.push(family.upgradeManifest);
  }
  return { documentModels, upgradeManifests };
}
