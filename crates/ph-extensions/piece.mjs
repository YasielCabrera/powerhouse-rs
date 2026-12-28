/** Throws unless each action of a write was applied. Without `actions`, the
 * write is one of the server, and its outcomes name them. */
function assertActionsApplied(job, actions) {
  const outcomes = job.result?.actions ?? [];
  const byId = new Map(outcomes.map((outcome) => [outcome.actionId, outcome]));
  const expected =
    actions?.map(({ id, type }, index) => ({
      label: type,
      // The server gives an action without an ID one.
      outcome: id === undefined ? outcomes[index] : byId.get(id),
    })) ?? outcomes.map((outcome) => ({ label: outcome.actionId, outcome }));
  const failed = [];
  const rejected = [];
  for (const { label, outcome } of expected) {
    if (!outcome) failed.push(`Action ${label} produced no operation`);
    else if (outcome.kind === "reducer-error")
      failed.push(`Action ${label} failed: ${outcome.message}`);
    else if (outcome.kind === "denied")
      failed.push(`Action ${label} was denied: ${outcome.reason}`);
    else continue;
    if (outcome) rejected.push(outcome);
  }
  if (failed.length)
    throw Object.assign(new Error(failed.join("; ")), {
      name: "ReactorActionsFailedError",
      rejected,
    });
}
/** The writes that answer when each action is applied. */
function pieceWrites() {
  const landed = async (commit, actions) => {
    const written = await commit;
    const { job, otherJobs } = await written.readable;
    assertActionsApplied(job, actions);
    for (const other of otherJobs) assertActionsApplied(other);
    return { ...written, job };
  };
  const created = async (commit) => {
    const written = await commit;
    const { job, otherJobs } = await written.readable;
    assertActionsApplied(job);
    try {
      for (const other of otherJobs) assertActionsApplied(other);
      return await written.document();
    } catch (error) {
      error.message = `Document ${written.documentId} was created, but: ${error.message}`;
      throw error;
    }
  };
  return {
    create: (...args) => created(write.create(...args)),
    createEmpty: (...args) => created(write.createEmpty(...args)),
    execute: async (id, branch, actions) =>
      (await landed(write.execute(id, branch, actions), actions)).document(),
    executeAsync: async (id, branch, actions) =>
      (await landed(write.execute(id, branch, actions), actions)).job,
    deleteDocument: async (...args) => {
      await landed(write.deleteDocument(...args));
    },
    addFile: (...args) => created(write.drives.addFile(...args)),
    addFolder: async (...args) => {
      const { documentId, nodeId, jobId } = await landed(
        write.drives.addFolder(...args),
      );
      const node = await call("drive.get", {
        id: documentId,
        node: nodeId,
        after: jobId,
      });
      if (node.kind !== "folder") throw new Error("Folder creation failed");
      return node;
    },
  };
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
    client.newDocument = facade.newDocument;
    const { addFile, addFolder, ...writes } = pieceWrites();
    Object.assign(client, writes);
    Object.assign(client.drives, { addFile, addFolder });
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
  // A connection document already gives the whole value.
  const whole = isRecord(fields) && fields.type === type;
  if (whole && (type === "OAUTH2" || type === "SECRET_TEXT")) return fields;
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
    await drain(local.getStore().id);
    return { ok: true, ...value };
  } catch (error) {
    await drain(local.getStore().id);
    return { ok: false, error: pieceError(error) };
  }
}
async function runPiece(piece, block, q, args, writable) {
  const refused =
    unsupportedAuth(piece.auth) ??
    (q.kind === "trigger" ? unsupportedTrigger(block) : undefined);
  if (refused && q.task !== "onDisable")
    throw new UnsupportedPieceFeatureError(refused.reason);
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
    if (typeof options !== "function") return { value: options ?? null };
    const value = await options({ ...ctx.propsValue, auth }, ctx);
    return { value: prop.options ? value : describeProperties(value) };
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
// auth.validate and its label receive the bare values, not the envelope. Only
// an OAuth2 method gets all of it, because the token is next to the fields.
function bareAuth(auth) {
  switch (auth?.type) {
    case "CUSTOM_AUTH":
      return auth.props;
    case "SECRET_TEXT":
      return auth.secret_text;
    case "BASIC_AUTH":
      return { username: auth.username, password: auth.password };
    default:
      return auth;
  }
}
async function checkPieceAuth(piece, args) {
  const envelope = pieceAuth(piece, args.credential, args.authProps);
  const method =
    [piece.auth].flat().find((m) => m?.type === envelope?.type) ?? undefined;
  const ctx = { auth: bareAuth(envelope), server: unsupported("server") };
  if (typeof method?.validate === "function") {
    const result = await method.validate(ctx);
    if (result === false || result?.valid === false)
      return { ok: false, detail: result?.error || undefined };
  }
  let label;
  if (typeof method?.getConnectionIdentifier === "function")
    try {
      label = await method.getConnectionIdentifier(ctx);
    } catch {
      // The connection works. Only its name is missing.
    }
  return { ok: true, label, checked: typeof method?.validate === "function" };
}
