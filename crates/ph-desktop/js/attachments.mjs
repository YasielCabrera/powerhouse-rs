import {
  createAttachmentClient as client,
  AttachmentAlreadyExists,
  AttachmentNotFound,
  ReservationNotFound,
  UploadTooLarge,
} from "@powerhousedao/reactor-attachments/client";
import { streamAttachments } from "../../ph-attachments/js/streams.mjs";
export * from "@powerhousedao/reactor-attachments/client";

const codec = {
  encode(block) {
    if (block.toBase64) return block.toBase64();
    let value = "";
    for (let i = 0; i < block.length; i += 8192) {
      value += String.fromCharCode(...block.subarray(i, i + 8192));
    }
    return btoa(value);
  },
  decode(text) {
    if (Uint8Array.fromBase64) return Uint8Array.fromBase64(text);
    return Uint8Array.from(atob(text), (c) => c.charCodeAt(0));
  },
};
const saveNative = Symbol("Save in native dialog");

export function files(send) {
  const request = async (operation, input) => {
    try {
      return (
        await send("query", {
          query: { method: "attachment", operation, input },
        })
      ).result;
    } catch (error) {
      if (error.message === "attachment not found")
        throw new AttachmentNotFound(input.ref);
      if (error.message === "ReservationNotFound")
        throw new ReservationNotFound(input.id);
      if (error.message === "attachment too large")
        throw new UploadTooLarge(256 * 1024 * 1024);
      throw error;
    }
  };
  return {
    ...streamAttachments(request, AttachmentAlreadyExists, codec),
    async [saveNative]({ documentId, ref, signal }, options) {
      signal?.throwIfAborted();
      await request("save", { documentId, ref, fileName: options?.fileName });
    },
  };
}

// Keep the standard client (preprocessing, hashes, progress, batches).
// Its DOM download click cannot choose a native path in this closed webview.
export function createAttachmentClient(service) {
  const impl = client(service);
  if (service?.[saveNative]) impl.saveAttachment = service[saveNative];
  return impl;
}
