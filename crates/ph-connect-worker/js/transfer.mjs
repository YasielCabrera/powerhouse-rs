// The limits for one file. A transfer ends when nothing moves for a while,
// never because a large file takes long on a slow line.
const MiB = 1024 * 1024;

export function attachmentLimits({
  maxAttachmentBytes = 32 * MiB,
  attachmentStallMs = 30000,
} = {}) {
  // The browser store keeps all attachments in one file with a fixed limit.
  if (
    !Number.isSafeInteger(maxAttachmentBytes) ||
    maxAttachmentBytes < 1 ||
    maxAttachmentBytes > 114 * MiB
  )
    throw Error("maxAttachmentBytes must be between 1 byte and 114 MiB");
  if (
    !Number.isSafeInteger(attachmentStallMs) ||
    attachmentStallMs < 1 ||
    attachmentStallMs > 3600000
  )
    throw Error("attachmentStallMs must be between 1 and 3600000");
  return { maxBytes: maxAttachmentBytes, stallMs: attachmentStallMs };
}

export const STALLED = "AttachmentTransferStalled";

export function watchProgress(limit) {
  const controller = new AbortController();
  let timer;
  const rest = () => clearTimeout(timer);
  return {
    signal: controller.signal,
    // Something moved, and more has to follow.
    moved() {
      rest();
      timer = setTimeout(() => controller.abort(Error(STALLED)), limit);
    },
    // Nothing has to move until the next call of `moved`.
    rest,
  };
}

// Ends early when the signal aborts.
export async function until(promise, signal) {
  signal.throwIfAborted();
  const { promise: ended, reject } = Promise.withResolvers();
  const abort = () => reject(signal.reason);
  signal.addEventListener("abort", abort, { once: true });
  try {
    return await Promise.race([promise, ended]);
  } finally {
    signal.removeEventListener("abort", abort);
  }
}

const policy = {
  credentials: "omit",
  redirect: "error",
  referrerPolicy: "no-referrer",
};

// `moved` hears about each block. fetch does not tell how far an upload is, so
// a browser uses XMLHttpRequest for it.
export async function send(url, init, signal, moved) {
  moved();
  if (!(init.body instanceof Blob))
    return fetch(url, { ...init, ...policy, signal });
  if (globalThis.XMLHttpRequest) return upload(url, init, signal, moved);
  let sent = 0;
  const body = new ReadableStream({
    async pull(stream) {
      const block = init.body.slice(sent, (sent += 256 * 1024));
      moved();
      if (block.size) stream.enqueue(new Uint8Array(await block.arrayBuffer()));
      else stream.close();
    },
  });
  return fetch(url, { ...init, ...policy, signal, body, duplex: "half" });
}

function upload(url, { method, headers, body }, signal, moved) {
  return new Promise((resolve, reject) => {
    signal.throwIfAborted();
    const xhr = new XMLHttpRequest();
    const abort = () => xhr.abort();
    const fail = () =>
      reject(signal.aborted ? signal.reason : TypeError("Failed to fetch"));
    signal.addEventListener("abort", abort, { once: true });
    xhr.open(method, url);
    for (const [name, value] of new Headers(headers))
      xhr.setRequestHeader(name, value);
    xhr.upload.onprogress = moved;
    xhr.onerror = xhr.onabort = fail;
    xhr.onload = () => {
      // This request cannot refuse a redirect, but it tells who answered.
      if (xhr.responseURL !== new URL(url).href) return fail();
      const { status, statusText } = xhr;
      resolve(new Response(xhr.responseText || null, { status, statusText }));
    };
    xhr.onloadend = () => signal.removeEventListener("abort", abort);
    xhr.send(body);
  });
}
