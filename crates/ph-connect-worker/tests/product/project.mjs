import { Sprint } from "../../../../interop/sprint.ts";

// The tab installs the generated Wasm modules for metadata. The worker runs
// the Rust platform families natively and the project's TS reducer in a guest.
export default function project() {
  return {
    catalog: { sprint: { load: async () => ({ Sprint }) } },
    packages: ["sprint"],
    interval: 600,
  };
}
