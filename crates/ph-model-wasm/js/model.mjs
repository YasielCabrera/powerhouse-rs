/** Browser and Node adapter for ph_model::export_model! and export_models!.
 * Only mount approved bytes. The JS WebAssembly API provides no fuel limit. */
import {
  defineDocumentModel,
  defineDocumentModelFamily,
  materialize,
  ph,
} from "document-model";
import { defineScalar } from "document-model/scalars";
import { z } from "zod";

import { materializeHostModels } from "./materialize.mjs";

const maxFrame = 8 * 1024 * 1024;

function bind(bytes) {
  const module = new WebAssembly.Module(bytes);
  if (WebAssembly.Module.imports(module).length)
    throw new Error("Model must have no imports");
  const encoder = new TextEncoder();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  return (request, errors) => {
    // As in the Rust host, a module cannot leak mutable globals across rows.
    const guest = new WebAssembly.Instance(module).exports;
    const input = encoder.encode(JSON.stringify(request));
    if (input.byteLength > maxFrame)
      throw new RangeError("Wasm request too large");
    const offset = guest.prepare(input.byteLength) >>> 0;
    new Uint8Array(guest.memory.buffer, offset, input.byteLength).set(input);
    const size = guest.run() >>> 0;
    if (size > maxFrame) throw new RangeError("Wasm response too large");
    const output = guest.output() >>> 0;
    const packet = JSON.parse(
      decoder.decode(new Uint8Array(guest.memory.buffer, output, size)),
    );
    if (packet.error) {
      const { kind, code, message } = packet.error;
      if (kind === "domain" && errors?.has(code))
        throw new (errors.get(code))(message);
      throw Object.assign(new Error(message), { kind, errorCode: code });
    }
    if (packet.value == null) throw new TypeError("Missing Wasm response");
    return packet.value;
  };
}

export function loadRustModels(bytes) {
  return materializeHostModels(bind(bytes), {
    defineDocumentModel,
    defineDocumentModelFamily,
    materialize,
    ph,
    defineScalar,
    z,
  });
}

export function loadRustModel(bytes) {
  const { documentModels } = loadRustModels(bytes);
  if (documentModels.length !== 1)
    throw new Error("Use loadRustModels for a package");
  return documentModels[0];
}
