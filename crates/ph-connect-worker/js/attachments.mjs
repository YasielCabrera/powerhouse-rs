// IAttachmentService adapter for the Rust RPC owner. Use the official
// attachment client for hashing, error handling, progress and save-as.
import {
  AttachmentAlreadyExists,
  AttachmentNotFound,
  AttachmentPending,
  ReservationNotFound,
  HashMismatch,
  SizeMismatch,
  UploadTooLarge,
} from "@powerhousedao/reactor-attachments/client";

export async function readAttachment(
  source,
  { signal, onProgress, maxBytes = Infinity },
  total,
) {
  signal?.throwIfAborted();
  if (source instanceof Blob && source.size > maxBytes)
    throw new UploadTooLarge(maxBytes);
  const reader = (
    source instanceof Blob ? source.stream() : source
  ).getReader();
  const cancel = () => {
    reader.cancel().catch(() => {});
  };
  signal?.addEventListener("abort", cancel, { once: true });
  let size = 0;
  const parts = [];
  try {
    for (;;) {
      const { value, done } = await reader.read();
      signal?.throwIfAborted();
      if (done) break;
      if (!(value instanceof Uint8Array))
        throw TypeError("Expected attachment bytes");
      size += value.byteLength;
      if (size > maxBytes) {
        cancel();
        throw new UploadTooLarge(maxBytes);
      }
      parts.push(value);
      onProgress?.(size, total ?? source.size);
    }
  } finally {
    signal?.removeEventListener("abort", cancel);
    reader.releaseLock();
  }
  const out = new Uint8Array(size);
  let offset = 0;
  for (const chunk of parts) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}

export function localAttachmentService(router) {
  const call = async (method, options, signal, bytes) => {
    signal?.throwIfAborted();
    try {
      const reply = await router.request(
        (id) => ({ k: "ph-files", id, method, options, bytes }),
        {
          transfer: bytes ? [bytes.buffer] : [],
          setup(id) {
            if (!signal) return;
            const cancel = () => router.post({ k: "abort", targetId: id });
            signal.addEventListener("abort", cancel, { once: true });
            return () => signal.removeEventListener("abort", cancel);
          },
        },
      );
      if (reply.error === "AttachmentAlreadyExists")
        throw new AttachmentAlreadyExists(reply.hash, reply.ref);
      if (reply.error === "HashMismatch")
        throw new HashMismatch(reply.claimed, reply.actual);
      if (reply.error === "SizeMismatch")
        throw new SizeMismatch(reply.declared, reply.actual);
      if (reply.error === "UploadTooLarge")
        throw new UploadTooLarge(reply.limit);
      return reply;
    } catch (error) {
      signal?.throwIfAborted();
      if (error.message === "ReservationNotFound")
        throw new ReservationNotFound(options.reservationId);
      if (error.message === "AttachmentNotFound")
        throw new AttachmentNotFound(options.ref);
      throw error;
    }
  };
  return {
    async reserve(options) {
      const { reservationId, ref, expiresAtUtc, maxBytes } = await call(
        "reserve",
        options,
      );
      const handle = {
        reservationId,
        ref,
        expiresAtUtc,
        async send(data, opts = {}) {
          // A reservation does not end while the page still reads the file.
          let renewed = Date.now();
          const onProgress = (loaded, total) => {
            opts.onProgress?.(loaded, total);
            if (Date.now() - renewed < 60000) return;
            renewed = Date.now();
            call("renew", { reservationId }).catch(() => {});
          };
          const bytes = await readAttachment(
            data,
            { signal: opts.signal, onProgress, maxBytes },
            options.sizeBytes,
          );
          const result = await call(
            "send",
            { reservationId },
            opts.signal,
            bytes,
          );
          handle.ref = result.ref;
          return result;
        },
      };
      return handle;
    },
    async stat(ref, { documentId } = {}) {
      return (await call("stat", { ref, documentId })).header;
    },
    async get(ref, options = {}) {
      const { signal, documentId } =
        options instanceof AbortSignal ? { signal: options } : options;
      const result = await call("get", { ref, documentId }, signal);
      const { header } = result;
      if (header.status === "pending")
        throw new AttachmentPending(header.hash, header.expiresAtUtc, header);
      signal?.throwIfAborted();
      return {
        header,
        body: new Blob([result.content], { type: header.mimeType }).stream(),
      };
    },
    async getDownloadTarget(ref, { documentId, expiresIn, signal } = {}) {
      return call("target", { ref, documentId, expiresIn }, signal);
    },
  };
}
