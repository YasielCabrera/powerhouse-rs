// The Worker in front of the version 0 of the calls, as it was. During a
// deployment it can still run beside a new object. Do not change it: when the
// version increases, a copy of that front takes its place.
import { Busy, Files, receive } from "../js/files.mjs";
import * as log from "../js/log.mjs";
import { missingPage } from "../js/page.mjs";
import * as site from "../js/site.mjs";

const NOT_STARTED = "the server did not start:";

/** A caller can send these headers too, so nobody may believe them. */
const PROXY = /^(forwarded|x-forwarded-.*|x-real-ip|ph-stream|ph-file)$/;

/** The object gives the ticket of an event stream in this header. */
const STREAM = "ph-stream";
/** How often a silent event stream says that it is still alive. Only such a
 * write shows that the client left. */
const KEEP_ALIVE = 15_000;
/** The object waits with more events while a client has so many bytes to take. */
const FULL = 1024 * 1024;

/**
 * The body of an event stream. It ends here, and not in the object, because an
 * open answer would keep the object awake. A socket does not.
 */
async function events(object, ticket) {
  const { webSocket: socket, headers } = await object.fetch("https://object/", {
    headers: { upgrade: "websocket", [STREAM]: ticket },
  });
  if (!socket) throw Error("the object does not know the event stream");
  const { readable, writable } = new TransformStream();
  const writer = writable.getWriter();
  const encoder = new TextEncoder();
  let [waiting, full] = [0, false];
  const write = async (text) => {
    const block = encoder.encode(text);
    waiting += block.length;
    if (!full && waiting > FULL) {
      full = true;
      socket.send("slow");
    }
    try {
      await writer.write(block);
    } catch {
      // The client left.
      clearInterval(alive);
      socket.close(1000);
    }
    waiting -= block.length;
    if (full && !waiting) {
      full = false;
      if (socket.readyState === WebSocket.OPEN) socket.send("ready");
    }
  };
  const alive = setInterval(() => waiting || write(":\n\n"), KEEP_ALIVE);
  socket.addEventListener("message", ({ data }) => void write(data));
  socket.addEventListener("close", ({ code }) => {
    clearInterval(alive);
    // Without a good end, the client has to know that it missed something.
    const end = code === 1000 ? writer.close() : writer.abort("restarted");
    end.catch(() => {});
  });
  socket.accept();
  // The call for this message lasts until the end of the stream.
  if (headers.has(STREAM)) socket.send("ready");
  return readable;
}

/** The Worker in front asks for an order about a file in this header and gets
 * it there, and it tells about the upload with it. */
const FILE = "ph-file";
/** The routes whose bytes go between the client and the bucket. */
const FILES = {
  PUT: {
    path: /\/attachments\/reservations\/[^/]+$/,
    route: "/attachments/reservations/{id}",
  },
  GET: { path: /\/attachments\/[^/]+$/, route: "/attachments/{hash}" },
};

/** Asks the object about a file, and moves the bytes as it says. */
async function file(objects, id, request, headers, files) {
  const { url, method } = request;
  const upload = method === "PUT";
  const began = Date.now();
  const told = (answer) => {
    log.request(method, FILES[method].route, answer.status, began);
    return answer;
  };
  const length = Number(headers.get("content-length") ?? NaN);
  if (upload)
    for (const name of ["content-length", "transfer-encoding", "expect"])
      headers.delete(name);
  const ask = (report) => {
    headers.set(FILE, JSON.stringify(report));
    return objects.get(id).fetch(new Request(url, { method, headers }));
  };
  /** The object can end while the bytes move. The next one knows the order. */
  const tell = async (report) => {
    for (let n = 1; ; n++) {
      try {
        const answer = await ask(report);
        if (answer.status !== 503 || n === 4) return answer;
        await answer.body?.cancel();
      } catch (error) {
        if (n === 4) throw error;
      }
      await new Promise((go) => setTimeout(go, n * 500));
    }
  };
  const answer = await ask({
    kind: "ask",
    length: upload && Number.isSafeInteger(length) ? length : null,
  });
  const order = JSON.parse(answer.headers.get(FILE));
  if (!order) return answer;
  if (upload) {
    const { name } = order;
    let done;
    try {
      done = await receive(files, request.body, order, async () => {
        const { status } = await tell({ kind: "moves", name });
        if (status === 404) throw Error("the reservation ended");
      });
    } catch (error) {
      log.error(`An upload ended early: ${error?.message ?? error}`);
      await tell({ kind: "failed", name });
      const [status, message] =
        error instanceof Busy
          ? [503, "Too many uploads without a size. Announce it, or wait"]
          : [408, "The upload ended early"];
      return told(
        Response.json(
          { error: message },
          { status, headers: { "cache-control": "no-store" } },
        ),
      );
    }
    return told(await tell({ kind: "done", name, ...done }));
  }
  const found = await files.open(order.name);
  if (found?.size !== order.size) {
    log.error(`The bucket does not have the file ${order.name}`);
    await found?.body.cancel();
    return told(
      Response.json(
        { error: "Internal error" },
        { status: 500, headers: { "cache-control": "no-store" } },
      ),
    );
  }
  const own = new Headers(answer.headers);
  own.delete(FILE);
  return told(new Response(found.body, { headers: own }));
}

/** Gives the request to the object with this name. */
export async function forward(request, env, name, ctx) {
  const url = new URL(request.url);
  const began = Date.now();
  const headers = new Headers(request.headers);
  for (const name of [...headers.keys()])
    if (PROXY.test(name)) headers.delete(name);
  // The platform writes the address of the client, also over one of a caller.
  const address = headers.get("cf-connecting-ip");
  if (address) headers.set("x-forwarded-for", address);
  headers.set("x-forwarded-host", url.host);
  headers.set("x-forwarded-proto", url.protocol.slice(0, -1));
  const objects = env.SWITCHBOARD;
  try {
    const id = objects.idFromName(name);
    const found = await site.answer(request, env, name, () =>
      objects.get(id).configuration(),
    );
    if (found) return found;
    const object = objects.get(id);
    const bucket = env.PH_ATTACHMENTS;
    if (bucket && FILES[request.method]?.path.test(url.pathname)) {
      const files = new Files(bucket, id.toString());
      const answer = file(objects, id, request, headers, files);
      // The object also has to know it if the client left.
      ctx.waitUntil(answer.catch(() => {}));
      return await answer;
    }
    // The bodies are streams in both directions.
    const answer = await object.fetch(new Request(request, { headers }));
    const ticket = answer.headers.get(STREAM);
    if (!ticket) return answer;
    const own = new Headers(answer.headers);
    own.delete(STREAM);
    return new Response(await events(object, ticket), { headers: own });
  } catch (error) {
    // The reason is for the operator, and the object wrote it into the log.
    const text = String(error?.message ?? error);
    log.error(`No answer from the object: ${text}`);
    log.request(request.method, "(no answer)", 503, began);
    const stopped = text.startsWith(NOT_STARTED);
    const names = stopped ? text.slice(NOT_STARTED.length) : "";
    const missing = names.split(" ").filter(Boolean);
    if (missing.length && request.headers.get("accept")?.includes("text/html"))
      return missingPage(missing, url.origin);
    const [code, message, wait] = missing.length
      ? [
          "SERVER_NOT_STARTED",
          `The server did not start. The deployment needs ${missing.join(", ")}.`,
          "60",
        ]
      : stopped
        ? [
            "SERVER_NOT_STARTED",
            "The server did not start. Its log has the reason.",
            "60",
          ]
        : [
            "SERVER_RESTARTED",
            "The server ended before it answered. Ask again, and read the document first if this was an edit.",
            "1",
          ];
    return Response.json(
      { errors: [{ message, extensions: { code } }] },
      { status: 503, headers: { "retry-after": wait } },
    );
  }
}
