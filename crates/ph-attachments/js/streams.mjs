// Shared IAttachmentService for the trusted package runtime and desktop.
// At most one 256 KiB block is in flight per transfer. Only finish commits.
export function streamAttachments(
  request,
  AttachmentAlreadyExists,
  { encode, decode },
) {
  return {
    async reserve(options) {
      const r = await request("reserve", options);
      if (r.exists) throw new AttachmentAlreadyExists(r.hash, r.exists);
      const id = r.reservationId;
      return {
        ...r,
        async send(source, { signal, onProgress } = {}) {
          signal?.throwIfAborted();
          const reader = (
            source instanceof Blob ? source.stream() : source
          ).getReader();
          const cancel = () => reader.cancel(signal.reason).catch(() => {});
          signal?.addEventListener("abort", cancel, { once: true });
          let loaded = 0,
            started = false;
          try {
            await request("begin", { id });
            started = true;
            for (;;) {
              signal?.throwIfAborted();
              const { value, done } = await reader.read();
              if (done) break;
              if (!(value instanceof Uint8Array))
                throw new TypeError("Expected a byte stream");
              for (let offset = 0; offset < value.length; offset += 262144) {
                signal?.throwIfAborted();
                const block = value.subarray(offset, offset + 262144);
                await request("chunk", {
                  id,
                  data: encode(block),
                });
                loaded += block.length;
                onProgress?.(loaded, options.sizeBytes);
              }
            }
            signal?.throwIfAborted();
            const upload = await request("finish", { id });
            this.ref = upload.ref;
            return upload;
          } catch (e) {
            if (started) await request("abort", { id }).catch(() => {});
            await reader.cancel(e).catch(() => {});
            throw e;
          } finally {
            signal?.removeEventListener("abort", cancel);
            reader.releaseLock();
          }
        },
      };
    },
    async stat(ref, options) {
      return request("stat", { ref, documentId: options?.documentId });
    },
    async get(ref, options) {
      const { documentId, signal } =
        options instanceof AbortSignal ? { signal: options } : (options ?? {});
      signal?.throwIfAborted();
      const header = await request("stat", { ref, documentId });
      if (header.status !== "available")
        throw new Error("AttachmentUnavailable");
      let offset = 0;
      return {
        header,
        body: new ReadableStream(
          {
            async pull(controller) {
              signal?.throwIfAborted();
              if (offset >= header.sizeBytes) {
                controller.close();
                return;
              }
              const payload = await request("download", {
                ref,
                documentId,
                offset,
              });
              signal?.throwIfAborted();
              const block = decode(payload);
              if (!block.length || offset + block.length > header.sizeBytes)
                throw Error("Unexpected attachment length");
              offset += block.length;
              controller.enqueue(new Uint8Array(block));
            },
          },
          { highWaterMark: 0 },
        ),
      };
    },
    getDownloadTarget: (ref, { documentId, expiresIn }) =>
      request("target", { ref, documentId, expiresIn }),
  };
}
