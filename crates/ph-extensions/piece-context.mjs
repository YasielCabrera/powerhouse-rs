// The context object handed to a piece, in the shape Activepieces documents.
// State stays with the host: a store value, waitpoint or file is durable
// before the call that created it returns.
import { randomBytes } from "node:crypto";

// Never on the network. Requests to it are answered by this host, so one
// workflow can call another without a public address.
const HOST_ORIGIN = "http://reactor.invalid";
const PROJECT = "reactor";

function unsupported(member) {
  const refuse = () => {
    throw Object.assign(
      new Error(`Context member "${member}" is not supported by this host`),
      { name: "UnsupportedContextMemberError" },
    );
  };
  return new Proxy(refuse, { get: refuse, apply: refuse });
}
const scopeOf = (scope) =>
  ["PROJECT", "COLLECTION"].includes(scope) ? "PROJECT" : "FLOW";
const pieceStore = Object.freeze({
  async put(key, value, scope) {
    await call("piece.store.put", { key, value, scope: scopeOf(scope) });
    return value;
  },
  get: (key, scope) => call("piece.store.get", { key, scope: scopeOf(scope) }),
  delete: async (key, scope) => {
    await call("piece.store.delete", { key, scope: scopeOf(scope) });
  },
});

function resumeUrl(base, { queryParams, sync } = {}) {
  const url = new URL(base + (sync ? "/sync" : ""));
  url.search = new URLSearchParams(queryParams ?? {}).toString();
  return url.toString();
}
function waitpointRequest(params) {
  const { type, resumeDateTime, responseToSend } = params ?? {};
  if (!["DELAY", "WEBHOOK"].includes(type))
    throw new Error("A waitpoint is either DELAY or WEBHOOK, got " + type);
  const at = Date.parse(resumeDateTime);
  if (type === "DELAY" && Number.isNaN(at))
    throw new Error("A DELAY waitpoint needs a valid resumeDateTime");
  return {
    type,
    ...(Number.isNaN(at) ? {} : { resumeAt: at }),
    ...(responseToSend ? { response: responseToSend } : {}),
  };
}
// The last of respond, stop and waitForWaitpoint in a step decides how the
// run goes on, as in the Activepieces engine.
function runControls(args) {
  let outcome = {};
  let token;
  const answers = new Map();
  const pausable = (member) => {
    if (!args.canPause)
      throw Object.assign(
        new Error(`${member} needs a workflow run, not a step test`),
        { name: "RunCannotPauseError" },
      );
  };
  return {
    // The deprecated run.pause names no waitpoint, so create one for it here.
    async settle() {
      if (!outcome.pause) return outcome;
      const { id } = await call("piece.waitpoint.create", {
        ...outcome.pause,
        ...(token ? { token } : {}),
      });
      return { waitpoint: id };
    },
    generateResumeUrl(params) {
      pausable("generateResumeUrl");
      if (!args.resumeBaseUrl)
        throw new Error("Resume URLs need the server's public URL");
      token ??= randomBytes(32).toString("base64url");
      return resumeUrl(`${args.resumeBaseUrl}/${token}`, params);
    },
    run: {
      id: args.runId,
      canPause: args.canPause === true,
      respond: (params) => {
        outcome = { response: params?.response ?? {} };
      },
      stop: (params) => {
        outcome = { response: params?.response ?? {}, stop: true };
      },
      async createWaitpoint(params) {
        pausable("createWaitpoint");
        const made = await call(
          "piece.waitpoint.create",
          waitpointRequest(params),
        );
        answers.set(made.id, params.responseToSend);
        return {
          id: made.id,
          resumeUrl: made.url,
          buildResumeUrl: (options) => resumeUrl(made.url, options),
        };
      },
      waitForWaitpoint: (id) => {
        pausable("waitForWaitpoint");
        if (typeof id !== "string" || !id)
          throw new Error("waitForWaitpoint needs a waitpoint id");
        // Pieces add the resume link to the answer after they got it.
        outcome = { waitpoint: id, response: answers.get(id) };
      },
      pause: (params) => {
        pausable("pause");
        const { type, resumeDateTime, response } = params?.pauseMetadata ?? {};
        outcome = {
          pause: waitpointRequest({
            type,
            resumeDateTime,
            responseToSend: response,
          }),
        };
      },
    },
  };
}

const nativeFetch = globalThis.fetch;
async function hostFetch(request) {
  const url = new URL(request.url);
  const reply = await call("piece.request", {
    method: request.method,
    path: url.pathname + url.search,
    headers: Object.fromEntries(request.headers),
    body: request.body ? await request.text() : null,
  });
  return new Response(
    [204, 205, 304].includes(reply.status) ? null : JSON.stringify(reply.body),
    {
      status: reply.status,
      headers: { "content-type": "application/json" },
    },
  );
}
function installHostFetch() {
  globalThis.fetch = (input, init) => {
    const url = typeof input === "string" ? input : (input?.url ?? input?.href);
    return URL.canParse(url) && new URL(url).origin === HOST_ORIGIN
      ? hostFetch(new Request(input, init))
      : nativeFetch(input, init);
  };
}
function pieceBase(q, args) {
  const inRun = !["test", "onDisable"].includes(q.task);
  return {
    store: pieceStore,
    files: pieceFiles,
    connections: { get: unsupported("connections.get") },
    tags: unsupported("tags"),
    agent: unsupported("agent"),
    server: inRun
      ? {
          apiUrl: HOST_ORIGIN,
          publicUrl: args.publicUrl ?? HOST_ORIGIN,
          get token() {
            return unsupported("server.token")();
          },
        }
      : unsupported("server"),
    flows: {
      list: inRun
        ? (params) => call("piece.flows", params ?? {})
        : unsupported("flows.list"),
      current: {
        id: args.workflowId,
        version: { id: args.version },
      },
    },
    project: { id: PROJECT, externalId: async () => PROJECT },
    step: { name: args.stepPath },
    signal: local.getStore().controller.signal,
  };
}
// Intervals are whole milliseconds. The host clamps them to its own floor.
function schedule(request) {
  if ("intervalMs" in request) {
    if (!Number.isInteger(request.intervalMs) || request.intervalMs < 1000)
      throw new Error(`Invalid schedule interval ${request.intervalMs}`);
    return { intervalMs: request.intervalMs };
  }
  return {
    cronExpression: String(request.cronExpression),
    timezone: request.timezone ?? "UTC",
  };
}
