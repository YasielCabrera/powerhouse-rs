import * as runtime from "document-model";
import { modelPackageScalars } from "document-model/scalars";
import {
  codeFirstRuntime,
  checkedJson,
  wireError,
} from "../../ph-model-js/runtime.mjs";

const guests = new Map();
let next = 0;
globalThis.phModelCall = (handle, message) => {
  try {
    const host = guests.get(handle);
    if (!host) throw new Error("Model host is closed");
    const value = host.call(JSON.parse(message));
    return JSON.stringify({ value }, checkedJson);
  } catch (error) {
    return JSON.stringify({ error: wireError(error) });
  }
};

export async function bindModels(catalog, names) {
  const records = [];
  const close = () => records.forEach(({ handle }) => guests.delete(handle));
  try {
    for (const name of names) {
      if (!Object.hasOwn(catalog, name))
        throw new Error("Unapproved package " + name);
      // No URL in an incoming message is imported. The bundler or the
      // application's integrity-checking loader owns module resolution.
      const entry = catalog[name];
      const module = await entry.load();
      const guest = codeFirstRuntime(runtime, modelPackageScalars);
      const models = await guest.open(
        module,
        entry.export ?? "",
        entry.args ?? [],
      );
      const handle = ++next;
      guests.set(handle, guest);
      records.push({ handle, models });
    }
    return { descriptors: JSON.stringify(records), close };
  } catch (error) {
    close();
    throw error;
  }
}
