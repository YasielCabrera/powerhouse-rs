// A single instance lives from the initial transform through shutdown.
// GraphQL resolver code stays here. Rust owns publication and all I/O.
let pluginContext, pluginRequest, pluginRegistration;
const pluginGraphs = new Map();
const pluginHooks = [
  "transformServerOptions",
  "onReadModelsRegistering",
  "onHttpMounting",
  "onReactorReady",
  "onSubgraphsRegistering",
  "onDrivesReady",
  "onShutdown",
];

async function openPlugin(req) {
  pluginRequest = req;
  const settings = config.config ?? {};
  const factory = typeof component === "function";
  if (factory) component = await component(settings);
  if (!component || typeof component.name !== "string" || !component.name)
    throw Error("Expected a named host plugin or a plugin factory");
  if (component.configSchema) {
    const checked = await component.configSchema.safeParse(settings);
    if (!checked.success)
      throw Error("Invalid configuration for plugin " + component.name);
  } else if (!factory && Object.keys(settings).length) {
    throw Error(component.name + " does not accept configuration");
  }
  const { name, appliesTo, enforce, dependsOn, contributions } = component;
  const hooks = Object.keys(component.hooks ?? {});
  for (const hook of hooks) {
    if (
      !pluginHooks.includes(hook) ||
      typeof component.hooks[hook] !== "function"
    )
      throw Error("Unsupported Switchboard hook " + hook + " in " + name);
  }
  return { name, appliesTo, enforce, dependsOn, contributions, hooks };
}

function pluginGraphService() {
  let registering = true;
  const checks = new Set();
  function registerSubgraphInstance(value, supergraph = "", core = false) {
    if (!registering || supergraph || core)
      throw Error(
        "Register application subgraphs during startup on the default graph",
      );
    if (
      !value?.name ||
      !value.resolvers ||
      !(value.typeDefs ?? value.sdl) ||
      pluginGraphs.has(value.name)
    )
      throw Error("Invalid or duplicate plugin subgraph");
    pluginGraphs.set(value.name, value);
    const pending = Promise.resolve(value.onSetup?.()).then(() => value);
    pending.catch(() => {});
    checks.add(pending);
    return pending;
  }
  function registerSubgraph(
    Constructor,
    supergraph = "",
    core = false,
    packageName,
  ) {
    if (packageName && packageName !== httpScope.owner)
      throw Error("Subgraph must use its owning package");
    return registerSubgraphInstance(
      new Constructor({ path: "", options: config, ...subgraphServices() }),
      supergraph,
      core,
    );
  }
  pluginRegistration = async () => {
    await Promise.all(pluginContext.lateSubgraphs);
    for (const check of checks) await check;
    registering = false;
    pluginRegistration = undefined;
  };
  return supported("graphqlManager", {
    registerSubgraphInstance,
    registerSubgraph,
  });
}

function pluginHttpApi() {
  const app = {};
  for (const verb of verbs)
    app[verb.toLowerCase()] = (path, handler) => {
      httpScope.nodeRoute({
        path: path.replace(/^\/+/, ""),
        method: verb,
        handler,
      });
      return app;
    };
  return refuseMembers({ app, http: httpScope }, "ctx.api", [
    "httpAdapter",
    "port",
    "httpServer",
    "httpRoutes",
    "graphqlManager",
    "packages",
    "attachments",
    "attachmentReferenceIndex",
    "attachmentAccess",
    "attachmentClientProvider",
    "authService",
    "requireAuthenticatedCaller",
    "authorizationService",
    "relationalDb",
    "readableDocuments",
    "readiness",
    "inspection",
    "dispose",
  ]);
}
async function runPlugin(q) {
  const { hook, contributions, server, settings } = q;
  const options = supported("ctx.options", q.options);
  if (!pluginHooks.includes(hook)) throw Error("Unknown plugin hook");
  if (hook === "transformServerOptions") {
    const logger = {
      level: "info",
      trace: console.debug,
      verbose: console.debug,
      debug: console.debug,
      info: console.info,
      warn: console.warn,
      error: console.error,
      errorHandler: console.error,
      child: () => logger,
    };
    pluginContext = refuseMembers(
      {
        logger,
        options,
        contributions,
        config: supported("ctx.config", settings),
      },
      "ctx",
      [
        "renown",
        "attachmentService",
        "privacyConfig",
        "privacy",
        "workflowsOrchestration",
        "workflows",
        "workflowsRetry",
      ],
    );
    const transform = component.hooks?.[hook];
    return transform ? await transform(options, pluginContext) : options;
  }
  if (!pluginContext) throw Error("Missing host context");
  pluginContext.options = options;
  if (hook === "onHttpMounting") {
    httpScope = createScope({ ...pluginRequest, ...server });
    await openServices(pluginRequest);
    Object.assign(pluginContext, {
      serverPort: server.port,
      api: pluginHttpApi(),
    });
  }
  if (hook === "onReactorReady") {
    const client = fullClient();
    Object.assign(pluginContext, {
      client,
      read,
      write,
      lateSubgraphs: [],
      graphqlManager: pluginGraphService(),
      reactorClientModule: supported("ctx.reactorClientModule", {
        client,
        read,
        write,
      }),
      ...packageServices(),
    });
  }
  await component.hooks?.[hook]?.(pluginContext);
  if (hook === "onSubgraphsRegistering") await pluginRegistration();
  return true;
}

function pluginInventory() {
  if (pluginRegistration) throw Error("Plugin registration still in progress");
  return {
    http: httpInventory(),
    graphs: [...pluginGraphs.values()].map((g) =>
      describeGraph(g, resolveEntry(pluginRequest.specifier, false)),
    ),
  };
}
async function closePlugin() {
  if (!pluginRequest) return;
  await Promise.all(
    [...pluginGraphs.values()].map((graph) => graph.onDisconnect?.()),
  );
  pluginGraphs.clear();
}

function describeGraph(g, entry) {
  const source = g.typeDefs ?? g.sdl;
  const sdl =
    typeof source === "string"
      ? source
      : createRequire(entry)("graphql").print(source);
  const fields = Object.entries(g.resolvers).flatMap(([t, fields]) =>
    Object.keys(fields).map((k) => t + "." + k),
  );
  return { name: g.name, sdl, fields };
}
