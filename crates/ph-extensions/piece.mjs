// Activepieces and Powerhouse both publish Piece objects with actions(),
// triggers() and a block lookup. Keep callbacks on the JavaScript side.
function pieceBlocks(piece, kind) {
  const key = kind === "action" ? "actions" : "triggers";
  const value = typeof piece[key] === "function" ? piece[key]() : piece[key];
  return Array.isArray(value)
    ? Object.fromEntries(value.map((block) => [block.name, block]))
    : (value ?? {});
}

// The timeout and retry of a step that sets none, as TypeScript reads them. A
// package can hold anything, so only a valid declaration counts.
function actionDefaults(action) {
  const { defaultTimeoutSeconds: timeout, defaultRetry: retry } = action;
  const defaults = {};
  if (Number.isFinite(timeout) && timeout > 0)
    defaults.defaultTimeoutSeconds = timeout;
  if (Number.isInteger(retry?.maxAttempts) && retry.maxAttempts >= 1) {
    const { maxAttempts, backoff, retryOn } = retry;
    defaults.defaultRetry = { maxAttempts };
    if (["FIXED", "EXPONENTIAL"].includes(backoff))
      defaults.defaultRetry.backoff = backoff;
    for (const key of ["initialDelaySeconds", "maxDelaySeconds"])
      if (Number.isFinite(retry[key])) defaults.defaultRetry[key] = retry[key];
    if (Array.isArray(retryOn))
      defaults.defaultRetry.retryOn = retryOn.filter(
        (entry) => typeof entry === "string",
      );
  } else if (action.errorHandlingOptions?.retryOnFailure?.defaultValue === true)
    defaults.defaultRetry = { maxAttempts: 3 };
  return defaults;
}

function describePiece(piece) {
  const fields = [
    "displayName",
    "description",
    "logoUrl",
    "authors",
    "categories",
    "deprecated",
  ];
  const meta = Object.fromEntries(
    fields.filter((k) => piece[k] != null).map((k) => [k, piece[k]]),
  );
  function describe(kind) {
    return Object.entries(pieceBlocks(piece, kind)).map(([name, block]) => {
      if (!name || typeof block.run !== "function")
        throw Error("Invalid " + kind + " block");
      if (
        block.requireReactor &&
        !["read", "write"].includes(block.requireReactor)
      )
        throw Error("Invalid Reactor declaration");
      const {
        props = {},
        propertyGroups,
        displayName,
        description,
        audience,
        requireAuth,
        requireReactor,
        classification,
        errorHandlingOptions,
        sampleData,
        outputSchema,
      } = block;
      const items = Object.fromEntries(
        Object.entries(props).map(([key, prop]) => [
          key,
          {
            ...prop,
            hasOptions: typeof prop.options === "function",
            hasDynamicProps: typeof prop.props === "function",
          },
        ]),
      );
      return {
        name,
        kind,
        displayName,
        description,
        audience,
        requireAuth,
        requireReactor,
        classification,
        errorHandlingOptions,
        ...(kind === "action" ? actionDefaults(block) : {}),
        props: items,
        propertyGroups,
        sampleData,
        outputSchema,
        strategy: block.type,
        unsupported: unsupportedBlock(piece, block, kind),
        ...(kind === "trigger"
          ? {
              handshake: block.handshakeConfiguration,
              renew:
                block.renewConfiguration?.strategy === "CRON"
                  ? block.renewConfiguration.cronExpression
                  : undefined,
              hooks: TRIGGER_HOOKS.filter((hook) => declaredHook(block[hook])),
            }
          : {}),
        pieceDisplayName: piece.displayName,
        logoUrl: piece.logoUrl,
      };
    });
  }
  const actions = describe("action"),
    triggers = describe("trigger");
  if (!actions.length && !triggers.length)
    throw Error("A workflow piece has no actions or triggers");
  return { ...meta, actions, triggers, auth: piece.auth };
}

function pieceClient(writable) {
  const facade = fullClient();
  const client = {
    query: (request) => call("queryIndex", request),
    drives: { ...read.drives },
  };
  for (const key of [
    "get",
    "resolveIdOrSlug",
    "find",
    "getOperations",
    "getOutgoingRelationships",
    "getIncomingRelationships",
    "getOutgoingRelationshipEdges",
    "getIncomingRelationshipEdges",
    "getDocumentModelModules",
    "getDocumentModelModule",
    "getDocumentModelModuleForDocument",
  ])
    client[key] = facade[key];
  if (writable) {
    for (const key of [
      "newDocument",
      "create",
      "createEmpty",
      "execute",
      "executeAsync",
      "deleteDocument",
    ])
      client[key] = facade[key];
    const { create, createEmpty, execute, deleteDocument, drives } = write;
    client.write = Object.freeze({
      create,
      createEmpty,
      execute,
      deleteDocument,
      drives: Object.freeze({
        addFile: drives.addFile,
        addFolder: drives.addFolder,
      }),
    });
    client.drives.addFile = facade.drives.addFile;
    client.drives.addFolder = facade.drives.addFolder;
  }
  Object.freeze(client.drives);
  return Object.freeze(client);
}

// Connection values in the shape a published piece receives. Structured
// credentials are stored as one JSON secret.
function pieceAuth(piece, credential, props) {
  if (credential == null) return undefined;
  const methods = Array.isArray(piece.auth) ? piece.auth : [piece.auth];
  const fields = parsed(credential);
  const auth =
    methods.find((m) => isRecord(fields) && m?.type === fields.type) ??
    methods[0];
  const type = auth?.type;
  if (type === "OAUTH2")
    return {
      type,
      access_token: credential,
      token_type: "Bearer",
      props: props ?? {},
      data: {},
    };
  if (type === "SECRET_TEXT") return { type, secret_text: credential };
  if (type === "CUSTOM_AUTH" || type === "BASIC_AUTH") {
    if (!isRecord(fields))
      throw new Error("This connection needs its fields as a JSON object");
    return type === "CUSTOM_AUTH"
      ? { type, props: isRecord(fields.props) ? fields.props : fields }
      : { type, username: fields.username, password: fields.password };
  }
  return credential;
}
const TRIGGER_HOOKS = [
  "onEnable",
  "onDisable",
  "onRenew",
  "onStart",
  "onHandshake",
];
// createTrigger fills in hooks a piece leaves out. Calling those is a wasted
// round trip for every run.
const declaredHook = (fn) =>
  typeof fn === "function" &&
  !/^(async\s*)?(\w+|\([^)]*\))\s*=>\s*(Promise\.resolve\(\)|\{\s*\})$/.test(
    Function.prototype.toString.call(fn),
  );
function unsupportedBlock(piece, block, kind) {
  const methods = [piece.auth].flat().filter(Boolean);
  const refused = methods.map((m) =>
    m.type === "OIDC"
      ? "OIDC auth"
      : m.type === "CUSTOM_AUTH" && typeof m.refresh === "function"
        ? "CustomAuth refresh"
        : undefined,
  );
  if (refused.length && refused.every(Boolean)) return refused[0];
  if (kind !== "trigger") return undefined;
  if (!["POLLING", "WEBHOOK"].includes(block.type))
    return "TriggerStrategy " + block.type;
  const renew = block.renewConfiguration?.strategy;
  if (renew && !["NONE", "CRON"].includes(renew)) return "renewConfiguration";
  return undefined;
}
// Report a failure as data. The host can then tell a piece that said no from
// a worker that never answered, and only the second has an unknown outcome.
function pieceError(error) {
  // fetch only says "fetch failed". Its cause says why.
  const reason = error?.cause?.message ?? error?.cause?.code;
  const cause = reason ? `: ${reason}` : "";
  const status = error?.response?.status ?? error?.status;
  const message = String(error?.message ?? error) + cause;
  const named =
    typeof error?.name === "string" && error.name && error.name !== "Error"
      ? error.name
      : (error?.constructor?.name ?? "Error");
  return {
    name: named,
    message: (Number.isInteger(status) && !message.includes(String(status))
      ? `HTTP ${status}: ${message}`
      : message
    ).slice(0, 8192),
  };
}
async function invokePiece(piece, q, writable) {
  const block = pieceBlocks(piece, q.kind)[q.name];
  if (typeof block?.run !== "function")
    throw Error("Unknown piece block " + q.name);
  const args = q.context ?? {};
  local.getStore().piece = args;
  try {
    const value = await runPiece(piece, block, q, args, writable);
    // A piece may start a host call without awaiting it. Finish those first.
    await drainCalls();
    return { ok: true, ...value };
  } catch (error) {
    await drainCalls();
    return { ok: false, error: pieceError(error) };
  }
}
async function runPiece(piece, block, q, args, writable) {
  const reason = unsupportedBlock(piece, block, q.kind);
  if (reason && q.task !== "onDisable")
    throw new Error(reason + " is not supported by this host");
  const auth = pieceAuth(piece, args.credential, args.authProps);
  const inRun = q.task === "run" || TRIGGER_HOOKS.includes(q.task);
  if (inRun && piece.auth && block.requireAuth !== false && auth == null)
    throw Error("Missing piece connection");
  const reactor = q.reactor
    ? pieceClient(writable && block.requireReactor === "write")
    : undefined;
  if (q.task === "options") {
    const prop = block.props[q.property];
    if (!prop) throw Error("Unknown piece property");
    const options = prop.options ?? prop.props;
    const ctx = {
      ...pieceBase(q, args),
      propsValue: args.propsValue ?? {},
      searchValue: args.searchValue,
      ...(reactor ? { reactor } : {}),
    };
    return {
      value:
        typeof options === "function"
          ? await options({ ...ctx.propsValue, auth }, ctx)
          : (options ?? null),
    };
  }
  if (block.requireReactor && !reactor && q.task !== "onDisable")
    throw Error("No authorized Reactor connection");
  // Teardown is never refused: it releases what an earlier enable registered.
  const input = args.propsValue ?? {};
  const propsValue =
    q.task === "onDisable"
      ? await coerceProps(block.props, input)
      : await openDynamicFiles(
          await prepareProps(`${q.kind} "${q.name}"`, block.props, input),
          args.schemas,
        );
  const shared = {
    ...pieceBase(q, args),
    propsValue,
    auth,
    ...(reactor ? { reactor } : {}),
  };
  if (q.kind === "trigger") {
    const schedules = [];
    const ctx = {
      ...shared,
      isRepublish: args.isRepublish === true,
      payload: args.payload ?? {},
      webhookUrl: args.webhookUrl ?? "",
      setSchedule: (request) => {
        schedules.push(schedule(request));
      },
      app: { createListeners: unsupported("app.createListeners") },
      run: args.runId ? { id: args.runId } : unsupported("run"),
    };
    const hook = block[q.task];
    if (typeof hook !== "function") return { value: null, schedules };
    return { value: (await hook.call(block, ctx)) ?? null, schedules };
  }
  if (!["run", "test"].includes(q.task)) throw Error("Unknown piece command");
  const controls = runControls(args);
  const ctx = {
    ...shared,
    executionType: args.executionType ?? "BEGIN",
    resumePayload: args.resumePayload,
    idempotencyKey: args.idempotencyKey,
    run: { ...controls.run, attempt: args.attempt },
    generateResumeUrl: controls.generateResumeUrl,
    output: {
      update: (value) => call("piece.progress", { value: value ?? null }),
    },
  };
  const method =
    q.task === "test" && typeof block.test === "function"
      ? block.test
      : block.run;
  const value = (await method.call(block, ctx)) ?? null;
  return { value, ...(await controls.settle()) };
}
// auth.validate and its label receive the bare values, not the envelope.
async function checkPieceAuth(piece, args) {
  const envelope = pieceAuth(piece, args.credential, args.authProps);
  const method =
    [piece.auth].flat().find((m) => m?.type === envelope?.type) ?? undefined;
  const auth = envelope?.props ?? envelope?.secret_text ?? envelope;
  const ctx = { auth, server: unsupported("server") };
  if (typeof method?.validate === "function") {
    const result = await method.validate(ctx);
    if (result === false || result?.valid === false)
      return { ok: false, detail: result?.error ?? "The piece refused it" };
  }
  let label;
  if (typeof method?.getConnectionIdentifier === "function")
    label = await method.getConnectionIdentifier(ctx).catch(() => undefined);
  return { ok: true, label, checked: typeof method?.validate === "function" };
}
