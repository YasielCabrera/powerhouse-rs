// The offer to copy the documents of the TypeScript worker, which keeps its
// store under another name of the same origin. This part is in every worker, so
// it only looks for that store. The copy is a separate file.
const STATE = "typescript-copy";
const LOCK = "ph-connect:pglite:";

export class TypescriptStore {
  constructor(host) {
    this.host = host;
    this.jobs = Promise.resolve();
  }
  async exists() {
    if (!this.host.options.typescriptStore) return false;
    const databases = (await indexedDB.databases?.().catch(() => [])) ?? [];
    return databases.some(
      ({ name }) => name === "/pglite/" + this.host.namespace,
    );
  }
  async state() {
    const body = await this.host.journal.settings(STATE);
    return body ? JSON.parse(body) : null;
  }
  save(state) {
    const at = new Date().toISOString();
    return this.host.journal.transaction((tx) =>
      tx.query(
        "INSERT INTO ph_settings VALUES ($1,$2) ON CONFLICT (key) DO UPDATE SET body=excluded.body",
        [STATE, JSON.stringify({ ...state, at })],
      ),
    );
  }
  // A copy that stopped in the middle is offered again.
  async offered() {
    if (!this.host.options.typescriptStore) return false;
    const state = await this.state();
    return (!state || state.status === "started") && (await this.exists());
  }
  // The name of a lock that this worker holds until it ends.
  alive() {
    const name = "ph-copy:" + this.host.owner;
    this.living ??= new Promise((held, failed) => {
      navigator.locks
        .request(name, () => {
          held(name);
          return new Promise(() => {});
        })
        .catch(failed);
    });
    return this.living;
  }
  async call(method) {
    const { host } = this;
    if (method === "status")
      return {
        alive: await this.alive(),
        exists: await this.exists(),
        offered: await this.offered(),
        state: await this.state(),
        accounts: Boolean(host.wallet),
        user: host.user?.address ?? null,
      };
    if (!["list", "start", "decline"].includes(method))
      throw Error("UnknownRpcMethod: ph-copy." + method);
    // Two tabs can show the offer. They use the old store one after another.
    const job = this.jobs.then(() => this[method]());
    this.jobs = job.catch(() => {});
    return job;
  }
  async decline() {
    await this.save({ status: "declined" });
    await this.host.seed();
    this.host.broadcast({ k: "ph-copy", closed: true });
  }
  async list() {
    const result = await this.read(({ inventory }, store) =>
      inventory(store, this.host.info.models),
    );
    // There is nothing to ask when the old store has no documents.
    if (!result.busy && !result.documents.length && !result.skipped.length) {
      if (await this.offered()) await this.save({ status: "empty" });
      await this.host.seed();
    }
    return result;
  }
  async start() {
    try {
      return await this.copy();
    } catch (error) {
      // The other tabs showed the progress of this copy.
      this.host.broadcast({ k: "ph-copy", failed: true });
      throw error;
    }
  }
  async copy() {
    const { host } = this;
    const { instance } = host;
    const stopped = () => host.instance !== instance || Boolean(host.fault);
    const report = await this.read(async ({ copy }, store) => {
      await this.save({ status: "started" });
      return copy(store, {
        models: host.info.models,
        stopped,
        call: (method, args) => {
          if (stopped()) throw Error("The workspace stopped during the copy.");
          return host.call("network", method, args);
        },
        remotes: host.network.list(),
        connect: async (...args) =>
          host.network.begin(
            await host.serial(() => host.network.op("add", args)),
          ),
        progress: (done, total) =>
          host.broadcast({ k: "ph-copy", done, total }),
      });
    });
    if (report.busy) return report;
    await this.save({ status: "complete", ...report });
    await host.seed();
    host.broadcast({ k: "ph-copy", closed: true });
    return report;
  }
  // The TypeScript worker holds this lock while it has the store open.
  read(use) {
    return navigator.locks.request(
      LOCK + this.host.namespace,
      { ifAvailable: true },
      async (lock) => {
        if (!lock) return { busy: true };
        const url = new URL("./typescript-copy.js", self.location.href);
        const module = await import(url.href);
        const store = await module.openStore("/pglite/" + this.host.namespace);
        try {
          return await use(module, store);
        } finally {
          await store.close();
        }
      },
    );
  }
}
