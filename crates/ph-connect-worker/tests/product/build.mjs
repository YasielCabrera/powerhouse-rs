import { buildClient } from "../../../ph-connect/js/client.mjs";
import { join, resolve } from "node:path";
await buildClient({
  root: process.env.PH_TS_SOURCE,
  out: resolve("target/browser/product"),
  common: join(import.meta.dirname, "common.tsx"),
  models: join(import.meta.dirname, "../connect/models.mjs"),
});
