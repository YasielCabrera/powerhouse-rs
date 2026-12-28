// Only the trusted project entry can install a processor. A tab cannot
// supply a factory, a worker handle, a revision or a database connection.
import { analyticsAdapter } from "../../ph-extensions/analytics.mjs";
import { Kysely } from "kysely";
import { PGliteDialect } from "kysely-pglite-dialect";
import { PGlite } from "@electric-sql/pglite";
import {
  cleanupBytes,
  logBytes,
  ProfileFiles,
  shareFlushes,
  shortenLog,
  shrink,
  vacuum,
} from "../../ph-store-browser/js/files.mjs";
import { createRelationalDb } from "@powerhousedao/shared/processors";
import {
  createPortTransport,
  createReactorClientProxy,
  MessageRouter,
} from "@powerhousedao/reactor/rpc";
import {
  processorReadModel,
  processorSession,
} from "../../ph-extensions/processor-session.mjs";
import { localAttachmentService } from "./attachments.mjs";
import { ProcessorQueries } from "./queries.mjs";

const sessions = new Map();
let next = 0;
globalThis.phProcessorCall = async (handle, raw) => {
  const session = sessions.get(handle);
  if (!session) throw Error("ProcessorSessionClosed");
  const msg = JSON.parse(raw);
  const result = await session.request(msg);
  return JSON.stringify(result);
};

function adapter(owner, spec, channel, db, analyticsStore, report, worked) {
  const connection = channel(spec);
  const router = new MessageRouter(crypto.randomUUID());
  const transport = createPortTransport(connection.port);
  router.attach(transport);
  const client = createReactorClientProxy(router, { registry: spec.registry });
  const read = client.read;
  // As in TypeScript, a write returns when its job is accepted. A processor
  // that needs the result waits for the job with read.waitForJob.
  async function accepted(commit, created = false) {
    const { jobId, documentId } = await commit;
    const status = jobId
      ? (await read.getJobStatus(jobId)).status
      : "READ_READY";
    return { id: jobId, status, ...(created ? { documentId } : {}) };
  }
  const dispatch = {
    execute: (...args) => accepted(client.write.execute(...args)),
    createInDrive: (...args) =>
      accepted(client.write.drives.addFile(...args), true),
    deleteDocument: (...args) => accepted(client.write.deleteDocument(...args)),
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
    getReadModel: (name) => processorReadModel(name, read),
  };
  const session = processorSession({
    create: () => spec.create(module),
    call: (method, request) => {
      if (method !== "processorState") throw Error("UnknownProcessorMethod");
      return owner.call(connection.id, "internal.processorState", [request]);
    },
  });
  let running = 0;
  return {
    prepare: () => session.prepare({ app: "connect" }),
    async request(msg) {
      owner.authorize();
      const methods = {
        openDrive: session.openDrive,
        deliver: session.deliver,
        closeDrive: session.closeDrive,
        clearProcessor: session.clear,
      };
      if (!Object.hasOwn(methods, msg.method))
        throw Error("UnknownProcessorMethod");
      running++;
      try {
        const answer = await methods[msg.method](msg);
        if (answer.error) report(Error(answer.error));
        return answer;
      } finally {
        running--;
        worked();
      }
    },
    async close() {
      try {
        if (!running) await session.lifecycle("onDisconnect");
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
    const files = directory.startsWith("idb://")
      ? new ProfileFiles(directory.slice(6))
      : undefined;
    files?.start();
    const db = new PGlite({
      ...(files ? { fs: files } : { dataDir: directory }),
      ...storage?.options,
      relaxedDurability: false,
    });
    try {
      await db.waitReady;
      shareFlushes(db);
      await shortenLog(db);
      this.relational = createRelationalDb(
        new Kysely({
          dialect: new PGliteDialect(db),
          log: ({ query }) => {
            const { kind, with: parts } = query.query;
            if (kind !== "SelectQueryNode" || parts) this.queries?.changed();
          },
        }),
      );
      this.queries = await ProcessorQueries.open(db, this.relational);
      this.db = db;
      return db;
    } catch (error) {
      await db.close().catch(() => {});
      throw error;
    }
  }
  // The edits are in another database, and no delivery waits for the answer of
  // this. It takes the only connection, so a transaction of a processor ends
  // before it.
  clean() {
    const { db, queries } = this;
    if (!db || this.cleaning) return;
    this.cleaning = queries
      .exclusive(async () => {
        const written = await logBytes(db);
        const { cleaned } = this;
        if (written - cleaned < cleanupBytes) return;
        // After a failure, the next try also waits for more changes.
        this.cleaned = written;
        if (cleaned === undefined) await shrink(db);
        await vacuum(db);
        this.cleaned = await logBytes(db);
      })
      .catch((error) => {
        if (this.db === db)
          console.warn("The processor database was not cleaned", error);
      })
      .finally(() => (this.cleaning = undefined));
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
          (error) => this.report(spec.name, error),
          () => this.clean(),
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
      this.clean();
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
  async close() {
    await this.stop();
    try {
      await this.relational?.destroy();
    } finally {
      const db = this.db;
      this.db = this.relational = this.queries = this.cleaned = undefined;
      if (db && !db.closed) await db.close();
    }
  }
}
