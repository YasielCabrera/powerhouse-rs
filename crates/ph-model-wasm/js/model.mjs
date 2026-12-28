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
/** Two changes with fewer equal bytes between them are one part. */
const part = 1024;

/** Imports a function without parameters and results:
 * (module (import "" "" (func))) */
const plain = new WebAssembly.Module(
  // prettier-ignore
  new Uint8Array([
    0, 97, 115, 109, 1, 0, 0, 0,
    1, 4, 1, 96, 0, 0,
    2, 5, 1, 0, 0, 0, 0,
  ]),
);
/** Whether a guest exports a function of this type. JavaScript has no other way
 * to see the type of a function than the check of an import. */
function isPlain(value) {
  try {
    new WebAssembly.Instance(plain, { "": { "": value } });
    return true;
  } catch (error) {
    if (error instanceof WebAssembly.LinkError) return false;
    throw error;
  }
}

/** What a guest wrote into its memory while it built its models. A guest of an
 * earlier SDK has no function for it, and builds them in each request. An
 * export of another type is not this function. */
function image(instance) {
  const warm = instance();
  if (!isPlain(warm.warm)) return undefined;
  warm.warm();
  const fresh = new Uint8Array(instance().memory.buffer);
  const after = new Uint8Array(warm.memory.buffer);
  const parts = [];
  let start = -1;
  for (let at = 0; at < after.length; at += part) {
    const end = Math.min(at + part, after.length);
    let same = at;
    // The memory grew, and a new page is empty.
    while (same < end && after[same] === (fresh[same] ?? 0)) same++;
    if (same < end) {
      if (start < 0) start = at;
    } else if (start >= 0) {
      parts.push([start, after.slice(start, at)]);
      start = -1;
    }
  }
  if (start >= 0) parts.push([start, after.slice(start)]);
  return { bytes: after.length, parts };
}

function bind(bytes) {
  const module = new WebAssembly.Module(bytes);
  if (WebAssembly.Module.imports(module).length)
    throw new Error("Model must have no imports");
  const encoder = new TextEncoder();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  const instance = () => new WebAssembly.Instance(module).exports;
  const warm = image(instance);
  return (request, errors) => {
    // As in the Rust host, a module cannot leak mutable globals across rows.
    const guest = instance();
    if (warm) {
      const { memory } = guest;
      memory.grow((warm.bytes - memory.buffer.byteLength) / 65536);
      const bytes = new Uint8Array(memory.buffer);
      for (const [at, values] of warm.parts) bytes.set(values, at);
    }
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
