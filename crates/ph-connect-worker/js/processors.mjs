// Only the trusted project entry can install a processor. A tab cannot
// supply a factory, a worker handle, a revision or a database connection.
import { analyticsAdapter } from "../../ph-extensions/analytics.mjs";
import { Kysely } from "kysely";
import { PGliteDialect } from "kysely-pglite-dialect";
import { PGlite } from "@electric-sql/pglite";
import { live } from "@electric-sql/pglite/live";
import { createRelationalDb } from "@powerhousedao/shared/processors";
import {
  createPortTransport,
  createReactorClientProxy,
  MessageRouter,
} from "@powerhousedao/reactor/rpc";
import { processorSession } from "../../ph-extensions/processor-session.mjs";
import { localAttachmentService } from "./attachments.mjs";

const sessions = new Map();
let next = 0;
globalThis.phProcessorCall = async (handle, raw) => {
  const session = sessions.get(handle);
  if (!session) throw Error("ProcessorSessionClosed");
  const msg = JSON.parse(raw);
  const result = await session.request(msg);
  return JSON.stringify(result);
};

function adapter(owner, spec, channel, db, analyticsStore) {
  const connection = channel(spec);
  const router = new MessageRouter(crypto.randomUUID());
  const transport = createPortTransport(connection.port);
  router.attach(transport);
  const client = createReactorClientProxy(router, { registry: spec.registry });
  const read = client.read;
  async function result(commit, created = false) {
    const handle = await commit;
    const { job } = await handle.readable;
    return {
      id: job.id,
      status: job.status,
      ...(created ? { documentId: handle.documentId } : {}),
    };
  }
  const dispatch = {
    execute: (...args) => result(client.write.execute(...args)),
    createInDrive: (...args) =>
      result(client.write.drives.addFile(...args), true),
    deleteDocument: (...args) => result(client.write.deleteDocument(...args)),
  };
  const module = {
    client,
    read,
    dispatch,
    relationalDb: db,
    analyticsStore,
    attachments: owner.options.localAttachments
      ? localAttachmentService(router)
      : undefined,
    processorApp: "connect",
    host: {
      key: owner.info.key,
      address: owner.user?.address ?? null,
      requiresPerson: false,
    },
    config: new Map(Object.entries(spec.config ?? {})),
    getReadModel(name) {
      if (name === "document" || name === "document-view") return read;
      throw Error("Unavailable read model " + name);
    },
  };
  const session = processorSession({
    create: () => spec.create(module),
    call: (method, request) => {
      if (method !== "processorState") throw Error("UnknownProcessorMethod");
      return owner.call(connection.id, "internal.processorState", [request]);
    },
  });
  let busy;
  return {
    prepare: () => session.prepare({ app: "connect", key: owner.info.key }),
    async request(msg) {
      owner.authorize();
      // A Wasm timeout cancels its future, but JavaScript callbacks may
      // still be completing. Never invoke a timed-out callback concurrently.
      if (busy) throw Error("ProcessorBusy");
      switch (msg.method) {
        case "openDrive":
          busy = session.openDrive(msg);
          break;
        case "deliver":
          busy = session.deliver(msg);
          break;
        case "purgeProcessor":
          busy = session.lifecycle("onPurge", msg.id);
          break;
        case "clearProcessor":
          busy = session.lifecycle("clear");
          break;
        default:
          throw Error("UnknownProcessorMethod");
      }
      try {
        return await busy;
      } finally {
        busy = null;
      }
    },
    update: (event) => connection.update(event),
    async close() {
      try {
        if (!busy) await session.lifecycle("onDisconnect");
      } finally {
        router.detach();
        transport.close();
        connection.close();
      }
    },
  };
}

// A physically separate database allows namespaced Kysely schemas without
// granting a package SQL access to wallet records or the operation log.
export class ProcessorOwner {
  constructor(owner, channel) {
    this.owner = owner;
    this.channel = channel;
    this.active = new Map();
    this.tasks = [];
  }
  get specs() {
    return this.owner.options.processors ?? [];
  }
  async database() {
    if (this.db) return this.db;
    const { storage } = this.owner.options;
    const directory =
      storage?.directory === "memory://"
        ? "memory://"
        : "idb://ph-projections-v1-" + this.owner.journal.namespace;
    const db = new PGlite(directory, {
      ...storage?.options,
      extensions: { live },
      relaxedDurability: false,
    });
    try {
      await db.waitReady;
      this.relational = createRelationalDb(
        new Kysely({ dialect: new PGliteDialect(db) }),
      );
      this.db = db;
      return db;
    } catch (error) {
      await db.close().catch(() => {});
      throw error;
    }
  }
  update(event) {
    for (const item of this.active.values()) item.update(event);
  }
  async run(instance, name, signal) {
    let delay = 100;
    while (!signal.aborted) {
      try {
        await instance.runProcessor(name);
        return;
      } catch (error) {
        if (signal.aborted) return;
        this.report(name, error);
        await new Promise((resolve) => {
          const complete = () => {
            clearTimeout(timer);
            signal.removeEventListener("abort", complete);
            resolve();
          };
          const timer = setTimeout(complete, delay);
          signal.addEventListener("abort", complete, { once: true });
        });
        delay = Math.min(5000, delay * 2);
      }
    }
  }
  report(name, error) {
    if (this.owner.options.onProcessorError)
      this.owner.options.onProcessorError({ name, error });
    else console.error("Processor failure", name, error);
  }
  async start() {
    if (
      this.owner.locked ||
      this.owner.closed ||
      !this.specs.length ||
      this.stopper
    )
      return;
    const instance = this.owner.instance;
    this.stopper = new AbortController();
    try {
      const specs = [];
      const analytics = analyticsAdapter((name, method, input) => {
        if (
          name !== "analytics" ||
          this.owner.instance !== instance ||
          this.stopper?.signal.aborted !== false
        )
          throw Error("ProcessorSessionClosed");
        return this.owner.call("analytics", "internal.analytics", [
          method,
          input,
        ]);
      });
      for (const spec of this.specs) {
        if (
          !spec.name?.trim() ||
          !spec.revision?.trim() ||
          typeof spec.create !== "function" ||
          specs.some((s) => s.name === spec.name)
        )
          throw Error("InvalidProcessorSpec");
        const host = ++next;
        specs.push({
          host,
          name: spec.name,
          revision: spec.revision,
          driveTypes: spec.driveTypes ?? undefined,
        });
        if (spec.relational !== false) await this.database();
        const entry = adapter(
          this.owner,
          spec,
          this.channel,
          spec.relational !== false ? this.relational : undefined,
          analytics,
        );
        this.active.set(host, entry);
        sessions.set(host, entry);
        await entry.prepare();
      }
      await instance.installProcessors(JSON.stringify(specs));
      const signal = this.stopper.signal;
      this.tasks = [undefined, ...specs.map((s) => s.name)].map((name) =>
        this.run(instance, name, signal),
      );
    } catch (error) {
      await this.stop();
      throw error;
    }
  }
  async stop() {
    if (!this.stopper) return;
    this.stopper.abort();
    this.owner.instance?.stopProcessors();
    await Promise.allSettled(this.tasks);
    this.tasks = [];
    for (const [id, item] of this.active) {
      sessions.delete(id);
      try {
        await item.close();
      } catch (error) {
        this.report("disconnect", error);
      }
    }
    this.active.clear();
    this.stopper = null;
  }
  async clear() {
    await this.stop();
    if (!this.db && !this.specs.some((s) => s.relational !== false)) return;
    const db = await this.database();
    await db.transaction(async (tx) => {
      const { rows } = await tx.query(
        "SELECT quote_ident(nspname) AS name FROM pg_namespace WHERE left(nspname,3)<>'pg_' AND nspname<>'information_schema'",
      );
      for (const { name } of rows)
        await tx.exec("DROP SCHEMA " + name + " CASCADE");
      await tx.exec("CREATE SCHEMA public");
    });
  }
  async close() {
    await this.stop();
    try {
      await this.relational?.destroy();
    } finally {
      const db = this.db;
      this.db = this.relational = undefined;
      if (db && !db.closed) await db.close();
    }
  }
}
