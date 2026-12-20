import { readFileSync } from "node:fs";
import { loadRustModel } from "./wasm-model.ts";

const wasm = new URL(
  "../target/wasm32-unknown-unknown/release/ledger.wasm",
  import.meta.url,
);
export const ledger = loadRustModel(new Uint8Array(readFileSync(wasm)));
