// Package-scoped fetch and Node route handlers. Rust owns matching, auth,
// request size limits, webhook signature checks and durable endpoint tokens.
import { IncomingMessage, ServerResponse } from "node:http";
import { Socket } from "node:net";
import { Writable, Readable } from "node:stream";
let httpScope;
const endpoints = new Map();
const handlers = [];
const verbs = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"];
function createScope(req) {
  const owner = req.package ?? config.owner ?? req.export;
  const baseUrl =
    (req.publicOrigin ?? "").replace(/\/+$/, "") +
    (req.prefix ?? "") +
    "/api/" +
    owner;
  function route(spec, node = false) {
    const path = spec.path ?? "";
    if (
      path.startsWith("/") ||
      path.includes("\\") ||
      path.split("/").some((s) => /^\.{1,2}$/.test(s)) ||
      /^[a-z][a-z0-9+.-]*:/i.test(path)
    )
      throw new Error("Route must be relative to its package");
    const methods = [spec.method].flat();
    if (
      !methods.length ||
      methods.some((v) => !verbs.includes(v)) ||
      typeof spec.handler !== "function"
    )
      throw new Error("Invalid HTTP route");
    const entry = {
      ...spec,
      methods,
      path: path.replace(/\/+$/, ""),
      node,
      active: true,
    };
    handlers.push(entry);
    return {
      url: [baseUrl, entry.path].filter(Boolean).join("/"),
      dispose: () => {
        entry.active = false;
      },
    };
  }
  const webhooks = {
    hasPublicOrigin: !!req.publicOrigin,
    async register(spec) {
      if (
        !spec?.name ||
        typeof spec.onRequest !== "function" ||
        endpoints.has(spec.name)
      )
        throw new Error("Invalid or duplicate webhook");
      endpoints.set(spec.name, spec);
      const request = (method, key) =>
        resource("webhooks", method, { name: spec.name, key });
      return {
        endpointFor: (key) => request("ensure", key),
        revoke: (key) => request("revoke", key),
        list: () => request("list"),
      };
    },
  };
  const api = {
    owner,
    baseUrl,
    route: (spec) => route(spec),
    nodeRoute: (spec) => route(spec, true),
    webhooks,
    dispose() {
      for (const h of handlers) h.active = false;
      endpoints.clear();
    },
  };
  for (const verb of verbs) {
    api[verb.toLowerCase()] = (path, options, handler) =>
      route(
        typeof options === "function"
          ? { method: verb, path, handler: options }
          : { ...options, method: verb, path, handler },
      );
  }
  return api;
}
function httpInventory() {
  return {
    owner: httpScope.owner,
    hooks: [...endpoints.keys()],
    routes: handlers.flatMap((h, index) =>
      h.active
        ? [
            {
              index,
              path: h.path,
              methods: h.methods,
              auth:
                typeof h.auth === "function" ? "custom" : (h.auth ?? "renown"),
              maxBodyBytes: h.maxBodyBytes ?? 1048576,
              prefix: !!h.prefix,
              body: h.node ? "stream" : (h.body ?? "parsed"),
            },
          ]
        : [],
    ),
  };
}
function incoming(q, bytes, scope) {
  const request = new IncomingMessage(new Socket());
  request.method = q.verb;
  request.url = q.path;
  request.headers = q.headers;
  request.rawHeaders = Object.entries(q.headers).flat();
  request.params = q.params;
  request.httpVersion = "1.1";
  request.httpVersionMajor = request.httpVersionMinor = 1;
  if (q.transfer.upload) {
    const start = request._read.bind(request);
    request._read = (size) => {
      if (!scope.active || scope.controller.signal.aborted) {
        request.push(null);
        return;
      }
      // IncomingMessage initializes its consumption state on the first pull.
      // Keep that hook while replacing the network source with the bridge. In
      // an isolate it would end the request, because there is no network source.
      if (navigator.userAgent !== "Cloudflare-Workers") start(size);
      local
        .run(scope, () => call("http.read"))
        .then(
          (encoded) => {
            if (request.destroyed) return;
            if (encoded === null) {
              request.complete = true;
              request.push(null);
            } else request.push(Buffer.from(encoded, "base64"));
          },
          (error) => request.destroy(error),
        );
    };
    scope.controller.signal.addEventListener("abort", () => request.destroy(), {
      once: true,
    });
  } else {
    if (bytes.length) request.push(bytes);
    request.push(null);
    request.complete = true;
  }
  return request;
}
/** The body of the caller. Each platform can read this kind of stream. */
function upload(scope) {
  const { signal } = scope.controller;
  return new ReadableStream({
    start(body) {
      const abort = () => body.error(new Error("Request cancelled"));
      signal.addEventListener("abort", abort, { once: true });
    },
    async pull(body) {
      const encoded = await local.run(scope, () => call("http.read"));
      if (signal.aborted) return;
      if (encoded === null) body.close();
      else body.enqueue(new Uint8Array(Buffer.from(encoded, "base64")));
    },
  });
}
async function sendBytes(scope, bytes) {
  const size = scope.transfer.chunk;
  for (let start = 0; start < bytes.length; start += size) {
    const data = bytes.subarray(start, start + size).toString("base64");
    await local.run(scope, () => call("http.write", data));
  }
}
async function nodeResponse(req, handler, ctx, scope) {
  const response = new ServerResponse(req);
  let header = Buffer.alloc(0);
  let started = false;
  async function output(chunk) {
    if (started) return sendBytes(scope, chunk);
    header = Buffer.concat([header, chunk]);
    const end = header.indexOf("\r\n\r\n");
    if (end < 0) {
      if (header.length > 65536) throw new Error("HTTP headers too large");
      return;
    }
    if (end > 65536) throw new Error("HTTP headers too large");
    const headers = header
      .subarray(0, end)
      .toString("latin1")
      .split("\r\n")
      .slice(1)
      .map((line) => {
        const sep = line.indexOf(":");
        return [line.slice(0, sep), line.slice(sep + 1).trim()];
      });
    started = true;
    await local.run(scope, () =>
      call("http.start", { status: response.statusCode, headers }),
    );
    await sendBytes(scope, header.subarray(end + 4));
    header = Buffer.alloc(0);
  }
  const sink = new Writable({
    write(chunk, _, done) {
      output(chunk).then(() => done(), done);
    },
  });
  // In a Node HTTP server the listener forwards socket drain to the
  // ServerResponse. Our socket is a backpressured Rust transport.
  sink.on("drain", () => response.emit("drain"));
  response.useChunkedEncodingByDefault = false;
  response.shouldKeepAlive = false;
  response.assignSocket(sink);
  const abort = () => {
    response.destroy();
    sink.destroy();
  };
  scope.controller.signal.addEventListener("abort", abort, { once: true });
  try {
    const finished = new Promise((resolve, reject) => {
      response.once("finish", resolve);
      response.once("close", () => reject(new Error("HTTP response closed")));
      response.once("error", reject);
      sink.once("error", reject);
      sink.once("close", () => reject(new Error("HTTP transport closed")));
    });
    await Promise.all([
      finished,
      Promise.resolve().then(() => handler(req, response, ctx)),
    ]);
    if (!started) throw new Error("Invalid Node response");
    return true;
  } finally {
    scope.controller.signal.removeEventListener("abort", abort);
  }
}
async function encoded(response, scope) {
  if (!(response instanceof Response))
    throw new Error("HTTP handler must return Response");
  const headers = [...response.headers].filter(([k]) => k !== "set-cookie");
  for (const cookie of response.headers.getSetCookie())
    headers.push(["set-cookie", cookie]);
  await call("http.start", { status: response.status, headers });
  if (response.body) {
    const reader = response.body.getReader();
    const abort = () => void reader.cancel().catch(() => {});
    scope.controller.signal.addEventListener("abort", abort, { once: true });
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        await sendBytes(
          scope,
          Buffer.from(value.buffer, value.byteOffset, value.byteLength),
        );
      }
    } finally {
      scope.controller.signal.removeEventListener("abort", abort);
      reader.releaseLock();
    }
  }
  return true;
}
async function runRoute(q, user) {
  const scope = local.getStore();
  scope.transfer = q.transfer;
  const spec = handlers[q.index];
  if (!spec?.active) return encoded(new Response(null, { status: 404 }), scope);
  const raw = Buffer.from(q.body, "base64");
  const ctx = {
    params: q.params,
    user: user ?? undefined,
    authEnabled: q.authEnabled,
    transport: q.transport,
  };
  const req = incoming(q, raw, scope);
  if (typeof spec.auth === "function") {
    const result = await spec.auth(req);
    if (result?.authorized !== true) {
      if (result?.response) return encoded(result.response, scope);
      return encoded(
        Response.json(
          { error: result?.message ?? "Unauthorized" },
          { status: result?.status ?? 401 },
        ),
        scope,
      );
    }
  }
  if (spec.node) return nodeResponse(req, spec.handler, ctx, scope);
  const init = {
    method: q.verb,
    headers: q.headers,
    signal: scope.controller.signal,
  };
  if (q.transfer.upload) {
    init.body = upload(scope);
    init.duplex = "half";
  } else if (
    spec.body !== "none" &&
    !["GET", "HEAD"].includes(q.verb) &&
    raw.length
  )
    init.body = raw;
  const request = new Request(q.url, init);
  return encoded(
    await spec.handler(request, {
      ...ctx,
      signal: request.signal,
      rawBody: spec.body === "raw" ? raw : undefined,
    }),
    scope,
  );
}
async function hookPolicy(q) {
  const spec = endpoints.get(q.name);
  if (!spec) return null;
  const policy = spec.policyFor ? await spec.policyFor(q.key) : {};
  return policy ? { ...spec.defaults, ...policy } : null;
}
async function runWebhook(q) {
  const spec = endpoints.get(q.name);
  if (!spec) return { status: 404, unprocessed: true };
  return spec.onRequest({
    ...q.input,
    raw: Buffer.from(q.input.raw, "base64"),
  });
}
