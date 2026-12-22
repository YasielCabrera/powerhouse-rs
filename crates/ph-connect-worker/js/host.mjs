import { openJournal } from "../../ph-store-browser/js/pglite.mjs";
import { bindModels } from "./models.mjs";
import { appKey } from "./identity.mjs";
import { walletPolicy, accountId, profileNamespace } from "./session.mjs";
import { Network } from "./network.mjs";
import { binary } from "./binary.mjs";
import { ProcessorOwner } from "./processors.mjs";

export const rpcVersion = 4;
const dispatchDenied = () =>
  Error(
    "ProcessorDispatchDenied: set allowDispatch: true on the processor to write through dispatch",
  );
const errorInfo = (error) => {
  const message = String(error?.message ?? error);
  const first = message.split(":")[0];
  const name = /^[A-Za-z]+Error$/.test(first)
    ? first
    : (error?.name ?? "Error");
  if (name === "OperationRejectedError") {
    try {
      return {
        name,
        message,
        rejected: JSON.parse(message.slice(first.length + 1)),
      };
    } catch {}
  }
  return { name, message };
};
const compatible = (a, b) =>
  a.appBuildId === b.appBuildId &&
  a.rpcProtocolVersion === b.rpcProtocolVersion &&
  (a.featureFlags ?? "") === (b.featureFlags ?? "");
// A project can pin consensus flags. A tab can check them, never choose
// them on behalf of a running worker or an existing PGlite database.
function acceptsProtocol(protocol, construct) {
  if (!protocol?.featureFlags) return true;
  const requested = construct?.featureFlags ?? {};
  const known = [
    "documentDecisions",
    "authEnforcement",
    "authGroups",
    "authConditions",
    "undoV3",
  ];
  return (
    Object.keys(requested).every((k) => known.includes(k)) &&
    known.every(
      (k) =>
        (requested[k] ?? k === "undoV3") ===
        (protocol.featureFlags[k] ?? k === "undoV3"),
    ) &&
    (construct?.createSignaturePolicy ?? "v2-required") === "v2-required" &&
    (construct?.unsupportedStoredDocuments ?? "refuse") === "refuse"
  );
}
function warnModels(info) {
  for (const { documentType, version } of info.readOnlyModels ?? [])
    console.warn(
      `The model ${documentType} v${version} is not installed. Its documents are read only.`,
    );
  for (const { documentType, version, effects } of info.changedModels ?? [])
    console.warn(
      `The model ${documentType} v${version} changed without a new version, and stored documents can replay differently: ${effects.join(", ")}`,
    );
}
function abortError() {
  return new DOMException("Operation aborted", "AbortError");
}
const writing = (method) =>
  method.startsWith("write.") ||
  /^(?:drives\.)?(create|execute|upgrade|undo$|redo$|rename|set|add|update|remove|move|delete|load|copy)/.test(
    method,
  );

export class ReactorHost {
  constructor(options) {
    this.options = options;
    this.processors = new ProcessorOwner(this, (spec) =>
      this.processorClient(spec),
    );
    this.wallet = walletPolicy(options);
    if (
      this.wallet?.partitioned &&
      (options.storage?.db ||
        (options.storage?.directory &&
          options.storage.directory !== "memory://"))
    )
      throw Error("Account profiles need separate journals");
    this.locked = Boolean(this.wallet);
    this.catalog = options.catalog ?? {};
    this.names = new Set(options.packages ?? []);
    this.owner = crypto.randomUUID();
    this.booted = Date.now();
    this.namespace = options.namespace ?? "default";
    if (options.profiles && options.keyProvider)
      throw new Error("Choose one application key provider");
    this.loadKey =
      options.keyProvider ??
      options.profiles?.load.bind(options.profiles) ??
      appKey;
    this.clients = new Set();
    this.inflight = new Set();
    this.tasks = Promise.resolve();
    this.user = options.user ?? null;
    this.network = new Network(this);
  }
  serial(fn) {
    const job = this.tasks.then(fn);
    this.tasks = job.catch(() => {});
    return job;
  }
  // Use the real RPC proxy and write handles for package calls. Internal
  // calls never enqueue behind a profile change that is draining them.
  processorClient(spec) {
    const { port1, port2 } = new MessageChannel();
    const connection = new Connection(this, port2);
    connection.processor = spec;
    connection.account = this.user ?? null;
    connection.ready = true;
    return {
      port: port1,
      id: connection.session,
      update: (event) => connection.update(event),
      close: () => connection.close(false),
    };
  }
  queryDatabase(sql) {
    if (this.options.relationalQueries?.includes(sql) && this.processors.db)
      return this.processors.db;
    if (this.options.queries?.includes(sql)) return this.journal.db;
    throw new Error("QueryNotApprovedError");
  }
  broadcast(message) {
    for (const client of this.clients) client.post(message);
  }
  authorize() {
    if (this.locked) throw Error("SessionRequiredError");
    if (this.info?.validUntil && Date.now() >= this.info.validUntil * 1000)
      throw Error("SessionExpiredError");
  }
  armExpiry() {
    clearTimeout(this.expiry);
    const end = this.info?.validUntil;
    if (!end || this.closed) return;
    const delay = end * 1000 - Date.now();
    if (delay > 0) {
      this.expiry = setTimeout(
        () => this.armExpiry(),
        Math.min(delay, 2147483647),
      );
    } else {
      this.serial(async () => {
        if (this.info?.validUntil === end && !this.closed)
          await this.identity(null);
      }).catch(() =>
        this.broadcast({ k: "reload", reason: "session expired" }),
      );
    }
  }
  async call(id, method, args) {
    if (!this.instance || this.closed)
      throw new Error("WorkerUnavailableError");
    if (id !== "network" || method === "sync.exchange") this.authorize();
    const job = this.instance.call(
      id,
      method,
      method === "page" ? args : JSON.stringify(args),
    );
    this.inflight.add(job);
    try {
      return JSON.parse(await job);
    } finally {
      this.inflight.delete(job);
    }
  }
  async start() {
    if (this.closed) throw new Error("WorkerClosedError");
    if (this.instance) return;
    if (!this.journal)
      this.journal = await openJournal({
        namespace: this.wallet?.partitioned
          ? await profileNamespace(this.namespace, this.user)
          : this.namespace,
        ...this.options.storage,
      });
    if (
      (!this.wallet || (this.wallet.partitioned && !this.user)) &&
      (await this.journal.settings("account"))
    )
      throw Error("WalletProfileMismatch");
    await this.reconfigure(this.names, this.user);
    await this.network.open();
  }
  async reconfigure(names, user) {
    const bindings = await bindModels(this.catalog, names);
    const old = this.instance;
    let key, next;
    let drained = false;
    this.updating = true;
    try {
      await this.network.stop();
      await this.processors.stop();
      if (JSON.stringify(user) !== JSON.stringify(this.user))
        this.network.ports.close();
      while (this.inflight.size) await Promise.allSettled([...this.inflight]);
      key = await this.loadKey(this.namespace);
      const fingerprint = new Uint8Array(
        await crypto.subtle.digest("SHA-256", key),
      );
      if (this.fingerprint?.some((v, i) => v !== fingerprint[i]))
        throw new Error("Profile key changed");
      const session =
        this.wallet && user
          ? await this.wallet.prepare({
              user,
              journal: this.journal,
              appKey: this.options.WorkerReactor.appKey(key),
            })
          : null;
      if (old) {
        drained = true;
        await old.drain();
      }
      next = await this.options.WorkerReactor.open(
        this.journal.handle,
        key,
        JSON.stringify(user),
        bindings.descriptors,
        session?.proof,
        this.options.documentDrive === true,
        JSON.stringify(this.options.protocol),
        old ? JSON.stringify(this.info.models) : undefined,
      );
      // A locked wallet can answer the hello handshake before it owns a
      // session. Only touch its stale broker channels once the credentials
      // pass Wasm verification. Preserve live ports across package reloads.
      const locked = Boolean(
        this.wallet && !session && !this.wallet.partitioned,
      );
      if (
        !locked &&
        this.options.allowLocalPeer &&
        !this.network.ports.links.size
      )
        await next.call("ports", "sync.port.prune", "[]");
      // Commit the account binding only after the Wasm verifier accepts it.
      await session?.pin();
      if (
        (!this.wallet || session || this.wallet.partitioned) &&
        this.options.localDrives?.length
      )
        await next.seedLocalDrives(JSON.stringify(this.options.localDrives));
      this.instance = next;
      this.proof = session?.proof;
      this.locked = locked;
      this.fingerprint = fingerprint;
      this.bindings?.close();
      this.bindings = bindings;
      this.user = user;
      this.names = new Set(names);
      this.info = JSON.parse(next.info());
      if (!old) warnModels(this.info);
      this.armExpiry();
      this.watch(next);
      old?.free();
      if (old)
        this.broadcast({
          k: "bus-event",
          eventType: 90002,
          event: { remotes: this.locked ? [] : this.network.list() },
        });
    } catch (error) {
      if (next && next !== this.instance) next.free();
      bindings.close();
      // The old instance must be reopened from storage if it was drained.
      if (drained) {
        old.free();
        this.instance = null;
        // wasm-bindgen copies the buffer. Reuse the validated key if the
        // provider vanished while the new package was being checked.
        const expired =
          this.info?.validUntil && Date.now() >= this.info.validUntil * 1000;
        if (expired || this.locked) {
          this.locked = Boolean(this.wallet);
          this.proof = undefined;
          this.user = null;
        }
        this.instance = await this.options.WorkerReactor.open(
          this.journal.handle,
          key,
          JSON.stringify(this.user),
          this.bindings.descriptors,
          this.proof,
          this.options.documentDrive === true,
          JSON.stringify(this.options.protocol),
        );
        this.info = JSON.parse(this.instance.info());
        this.armExpiry();
        this.watch(this.instance);
      }
      throw error;
    } finally {
      key?.fill(0);
      this.updating = false;
      if (this.instance) {
        await this.processors.start();
        // On first boot Network.open restores the remotes before scheduling.
        if (old) this.network.schedule();
      }
    }
  }
  watch(instance) {
    instance.listen((raw) => {
      if (this.closed || this.updating || instance !== this.instance) return;
      const event = JSON.parse(raw);
      this.processors.update(event);
      for (const client of this.clients) client.update(event);
    });
  }
  async hello(client, message) {
    const { version, packages = [] } = message;
    if (
      !version ||
      version.rpcProtocolVersion !== rpcVersion ||
      !acceptsProtocol(this.options.protocol, message.construct) ||
      (this.version && !compatible(version, this.version))
    ) {
      client.post({
        k: "reload",
        reason: "reactor version mismatch",
        workerGen: "rust-" + this.owner,
      });
      client.ready = false;
      return { ok: false };
    }
    if (this.wallet?.partitioned) {
      const profile = accountId(client.account);
      if (this.instance && profile !== accountId(this.user)) {
        client.post({ k: "reload", reason: "identity changed" });
        return { ok: false };
      }
      if (!this.instance) this.user = client.account;
    }
    if (!this.instance) {
      const previous = this.names;
      this.names = new Set([...previous, ...packages]);
      try {
        await this.start();
      } catch (error) {
        this.names = previous;
        if (this.wallet?.partitioned) {
          await this.retireProfile();
          client.post({ k: "reload", reason: "identity rejected" });
        }
        throw error;
      }
    } else if (packages.some((name) => !this.names.has(name))) {
      await this.reconfigure(new Set([...this.names, ...packages]), this.user);
    }
    await this.processors.start();
    this.version = version;
    client.ready = true;
    return { ok: true, ...this.info };
  }
  async retireProfile(forget = false) {
    this.locked = true;
    clearTimeout(this.expiry);
    for (const client of this.clients) {
      client.ready = false;
      client.resetSubscriptions();
    }
    await this.network.stop();
    this.network.ports.close();
    await this.processors.close();
    await Promise.allSettled([...this.inflight]);
    try {
      await this.instance?.drain();
      if (forget && this.user && this.journal)
        await this.wallet.forget?.(this.journal);
    } finally {
      this.instance?.free();
      this.instance = null;
      this.bindings?.close();
      this.bindings = null;
      this.proof = undefined;
      this.user = null;
      this.info = null;
      this.network = new Network(this);
      const journal = this.journal;
      this.journal = null;
      await journal?.close();
    }
  }
  async identity(user) {
    if (this.wallet?.partitioned) {
      if (accountId(user) === accountId(this.user)) return;
      await this.retireProfile(true);
      this.broadcast({ k: "reload", reason: "identity changed" });
      return;
    }
    if (
      JSON.stringify(user) === JSON.stringify(this.user) &&
      !(user && this.locked)
    )
      return;
    if (user && this.wallet && this.user && !this.locked)
      throw new Error("SignOutRequiredError");
    if (!user && this.wallet) {
      this.locked = true;
      clearTimeout(this.expiry);
    }
    if (
      user &&
      !this.wallet &&
      (!this.options.verifyIdentity ||
        !(await this.options.verifyIdentity(user)))
    )
      throw new Error("IdentityNotAuthorizedError");
    for (const client of this.clients) client.resetSubscriptions();
    if (this.instance) await this.reconfigure(this.names, user);
    else this.user = user;
    this.broadcast({ k: "reload", reason: "identity changed" });
  }
  connect(port) {
    const client = new Connection(this, port);
    this.clients.add(client);
    return () => client.close();
  }
  async admin(method) {
    if (method === "info")
      return {
        namespace: this.namespace,
        ownerId: this.owner,
        bootedAtMs: this.booted,
        connectedClients: this.clients.size,
        appBuildId: this.version?.appBuildId ?? "",
        rpcProtocolVersion: rpcVersion,
        featureFlags: this.version?.featureFlags,
        ...this.info,
        packages: [...this.names],
      };
    if (method === "migrate") {
      await this.journal.load();
      this.broadcast({ k: "migration", state: { status: "idle" } });
      return;
    }
    if (!(await this.options.allowAdmin?.(method)))
      throw new Error("AdminDeniedError");
    if (method === "restart") {
      await this.reconfigure(this.names, this.user);
      this.booted = Date.now();
      this.broadcast({ k: "reload", reason: "reactor restarted" });
      return;
    }
    if (method === "clearStorage") {
      await this.network.stop();
      this.network.ports.close();
      await this.processors.clear();
      await Promise.allSettled([...this.inflight]);
      await this.instance.drain();
      this.instance.free();
      this.instance = null;
      await this.journal.transaction(async (tx) => {
        await tx.exec("TRUNCATE ph_events,ph_records,ph_purged,ph_settings");
        await tx.query(
          "UPDATE ph_owner SET head=0,generation=generation+1 WHERE owner=$1",
          [this.journal.owner],
        );
      });
      this.network = new Network(this);
      await this.start();
      this.broadcast({ k: "reload", reason: "reactor storage cleared" });
      return;
    }
    throw new Error("UnknownAdminMethod");
  }
  async close() {
    await this.serial(async () => {
      await this.network.stop();
      this.network.ports.close();
      await this.processors.close();
      for (const client of [...this.clients]) client.close();
      this.closed = true;
      clearTimeout(this.expiry);
      this.proof = undefined;
      await Promise.allSettled([...this.inflight]);
      try {
        await this.instance?.drain();
      } finally {
        this.instance?.free();
        this.instance = null;
        this.bindings?.close();
        this.options.profiles?.close();
        await this.journal?.close();
      }
    });
  }
}

class Connection {
  constructor(host, port) {
    this.host = host;
    this.port = port;
    this.session = crypto.randomUUID();
    this.pending = new Map();
    this.subs = new Map();
    this.live = new Map();
    this.events = Promise.resolve();
    this.receive = (e) => {
      if (!this.ready && e.data?.k === "ph-profile") {
        const ok = Boolean(
          host.options.profiles &&
          e.data.namespace === host.namespace &&
          e.ports[0],
        );
        if (ok) host.options.profiles.add(e.ports[0]);
        this.post({ ok });
        this.close(false);
        return;
      }
      this.message(e.data);
    };
    port.addEventListener("message", this.receive);
    port.start?.();
  }
  post(msg) {
    if (!this.closed) this.port.postMessage(msg);
  }
  resetSubscriptions() {
    this.subs.clear();
    for (const dispose of this.live.values()) dispose();
    this.live.clear();
    for (const controller of this.pending.values()) controller.abort();
    this.host.instance?.forget(this.session);
  }
  close(notify = true) {
    if (this.closed) return;
    this.closed = true;
    this.resetSubscriptions();
    this.host.clients.delete(this);
    this.port.removeEventListener("message", this.receive);
    this.port.close?.();
    if (notify && !this.host.clients.size)
      this.host.options.onIdle?.(this.host);
  }
  update(event) {
    if (!this.ready || this.closed) return;
    if (event.type === "RESYNC") {
      this.post({ k: "reload", reason: "resubscribe after event backlog" });
      return;
    }
    if (event.type === "JOB" || event.type === "SIGNATURE_REFUSED") return;
    const targets = [...this.subs.values()];
    if (!targets.length) return;
    this.events = this.events.then(async () => {
      for (const sub of targets) {
        const { id, search = {}, view = {} } = sub;
        if (this.subs.get(id) !== sub) continue;
        try {
          if (event.key && (view?.branch ?? "main") !== event.key.branch)
            continue;
          const change = await this.host.call(this.session, "internal.change", [
            event,
            search,
            view,
          ]);
          if (this.subs.get(id) !== sub) continue;
          if (!change) {
            // Evict a stale visible row after loss of access. Never expose
            // a newly hidden identifier or an unauthorized relationship.
            if (
              ["UPDATED", "DELETED"].includes(event.type) &&
              sub.seen.delete(event.key.documentId)
            )
              this.post({
                k: "event",
                id,
                change: {
                  type: "deleted",
                  documents: [],
                  context: { childId: event.key.documentId },
                },
              });
            continue;
          }
          if (change.type === "deleted") {
            const seen = sub.seen.delete(change.context.childId);
            if (!seen && change.context.purged) continue;
          }
          for (const doc of change.documents) sub.seen.add(doc.header.id);
          this.post({ k: "event", id, change });
        } catch (error) {
          this.subs.delete(id);
          this.post({ k: "sub-err", id, error: errorInfo(error) });
        }
      }
    });
  }
  message(msg) {
    if (!msg || this.closed) return;
    const { id, k } = msg;
    // RPC v4 sends the initial identity just after hello and registration
    // of its bus listeners. Select and verify the account before any reads.
    if (
      this.host.wallet?.partitioned &&
      this.account === undefined &&
      !["ping", "disconnect"].includes(k)
    ) {
      if (k !== "identity") {
        this.initial ??= [];
        if (this.initial.length >= 32) {
          this.close();
          return;
        }
        this.initial.push(msg);
        return;
      }
      this.account = msg.user ?? null;
      for (const item of this.initial ?? []) this.message(item);
      this.initial = undefined;
      return;
    }
    if (k === "ping") {
      this.post({
        k: "pong",
        id,
        ownerId: this.host.owner,
        bootedAtMs: this.host.booted,
      });
      return;
    }
    if (k === "disconnect") {
      this.close();
      return;
    }
    if (k === "abort") {
      this.pending.get(msg.targetId)?.abort();
      return;
    }
    if (k === "unsub") {
      this.subs.delete(id);
      this.pending.get(id)?.abort();
      return;
    }
    if (k === "unsub-live") {
      this.live.get(id)?.();
      this.live.delete(id);
      this.pending.get(id)?.abort();
      return;
    }
    if (this.pending.has(id) && id !== undefined) return;
    const control = new AbortController();
    const { signal } = control;
    if (id !== undefined) this.pending.set(id, control);
    const work = async () => {
      if (signal.aborted) throw abortError();
      if (this.processor) {
        this.host.authorize();
        if (!["req", "sub", "page", "ph-files"].includes(k))
          throw Error("UnsupportedProcessorRequest");
        if (!this.processor.allowDispatch) {
          if (k === "ph-files" && !["get", "stat"].includes(msg.method))
            throw dispatchDenied();
          if (k === "req") {
            if (writing(msg.method)) throw dispatchDenied();
            if (!msg.method.startsWith("read."))
              msg.method = "read." + msg.method;
          }
        }
        return this.dispatch(msg, signal);
      }
      if (k === "hello") return this.host.hello(this, msg);
      if (!this.ready) throw new Error("HandshakeRequiredError");
      if (k === "identity") return this.host.identity(msg.user);
      if (k !== "admin" || msg.method !== "info") this.host.authorize();
      if (k === "admin") return this.host.admin(msg.method);
      if (k === "register-packages" || k === "unregister-packages") {
        const names = new Set(this.host.names);
        for (const item of msg.specs ?? []) names.add(item);
        for (const item of msg.names ?? []) names.delete(item);
        return this.host.reconfigure(names, this.host.user);
      }
      return this.dispatch(msg, signal);
    };
    // Journal settings and channel ownership must move with the profile.
    // Polls and ordinary reads remain independent across remotes.
    const exclusive =
      (k === "sync-op" &&
        ["add", "remove", "bindRemote"].includes(msg.method)) ||
      [
        "hello",
        "identity",
        "register-packages",
        "unregister-packages",
        "admin",
        "ph-files",
        "adopt-sync-peer",
        "remove-sync-peer",
      ].includes(k);
    const task = this.processor
      ? work()
      : exclusive
        ? this.host.serial(work)
        : this.host.tasks.then(work);
    const onAbort = () => {
      if (k === "req" || k === "ph-files")
        this.post({ k: "err", id, error: errorInfo(abortError()) });
    };
    signal.addEventListener("abort", onAbort, { once: true });
    task
      .then(
        (value) => {
          if (!signal.aborted && !["sub", "sub-live", "identity"].includes(k))
            this.post({ k: "res", id, value });
        },
        (error) => {
          if (k === "adopt-sync-peer") msg.port?.close();
          if (signal.aborted) return;
          if (k === "identity") {
            this.post({ k: "reload", reason: "identity rejected" });
            return;
          }
          const kind =
            k === "sub" ? "sub-err" : k === "sub-live" ? "live-err" : "err";
          this.post({ k: kind, id, error: errorInfo(error) });
        },
      )
      .finally(() => {
        signal.removeEventListener("abort", onAbort);
        this.pending.delete(id);
      });
  }
  async dispatch(msg, signal) {
    const { k, method, args = [], id } = msg;
    const call = (method, args) => this.host.call(this.session, method, args);
    const options = this.host.options;
    if (k === "ph-files") return binary(this.host, this.session, msg, signal);
    if (k === "req") {
      if (
        typeof method !== "string" ||
        /^(?:(?:read|write)\.)?(?:sync|internal|inspection)\./.test(method)
      )
        throw new Error("ReservedMethod");
      if (
        writing(method) &&
        options.approve &&
        !(await options.approve({ user: this.host.user, method, args, signal }))
      )
        throw new Error("SignatureDeclinedError");
      if (signal.aborted) throw abortError();
      const result = await call(method, args);
      if (method.includes("RelationshipEdges"))
        for (const row of result.results) {
          row.createdAt = new Date(row.createdAt);
          row.updatedAt = new Date(row.updatedAt);
        }
      return result;
    }
    if (k === "page") return call("page", msg.token);
    if (k === "sync-op") return this.host.network.op(method, args);
    if (k === "sub") {
      const sub = { id, search: msg.search, view: msg.view, seen: new Set() };
      this.subs.set(id, sub);
      try {
        let page = await call("read.find", [
          msg.search,
          msg.view,
          { cursor: "", limit: 1000 },
        ]);
        while (!signal.aborted) {
          for (const d of page.results) sub.seen.add(d.header.id);
          if (!page.nextToken) break;
          page = await call("page", page.nextToken);
        }
      } catch (error) {
        this.subs.delete(id);
        throw error;
      }
      return;
    }
    if (k === "db-op" || k === "sub-live") {
      const [sql, params] = k === "db-op" ? args : [msg.sql, msg.params];
      // SQL is an application-approved statement with bound values. This
      // prevents an arbitrary client from mutating worker metadata via SQL.
      const db = this.host.queryDatabase(sql);
      if (k === "db-op" && method === "query")
        return (await db.query(sql, params ?? [])).rows;
      if (k === "sub-live") {
        const subscription = await db.live.query(
          sql,
          params ?? [],
          (results) => {
            if (!signal.aborted) this.post({ k: "event-live", id, results });
          },
        );
        const dispose = () => subscription.unsubscribe();
        if (signal.aborted) dispose();
        else this.live.set(id, dispose);
        return;
      }
    }
    if (k === "inspector-op") {
      if (options.inspect) return options.inspect(method, args, this.host);
      if (method === "attachments.info" && options.localAttachments) {
        const info = await this.host.journal.binary({
          method: "info",
          signal,
          validUntil: this.host.info.validUntil,
        });
        return {
          ...(await call("inspection.attachments.info", [])),
          ...info,
          ...this.host.network.files.info(),
          present: true,
          storeKind: "pglite",
        };
      }
      if (method === "reactor.info") {
        const directory = options.storage?.directory ?? "idb://";
        const persistence = directory.startsWith("idb://")
          ? "idb"
          : directory.startsWith("memory://")
            ? "memory"
            : "path";
        return {
          storage: {
            engine: "pglite",
            persistence,
            durable: persistence !== "memory",
            selfHeal: false,
          },
          workflows: false,
          syncChannels: ["graphql"],
          access: {
            admin: !!(await options.allowAdmin?.("reactor.info")),
            sql: !!(
              options.queries?.length || options.relationalQueries?.length
            ),
          },
        };
      }
      if (method === "db.query") {
        return (
          await this.host.queryDatabase(args[0]).query(args[0], args[1] ?? [])
        ).rows;
      }
      const readOnly = [
        "registry.listDocumentModels",
        "registry.loadsModelsOnDemand",
        "drives.list",
        "drives.checkIntegrity",
        "queue.getState",
        "storage.health",
        "integrity.validate",
        "attachments.info",
        "processors.getAll",
        "processors.timing",
        "catchUp.status",
        "catchUp.priority",
        "telemetry.memory",
      ];
      if (!readOnly.includes(method) && !(await options.allowAdmin?.(method)))
        throw new Error("AdminDeniedError");
      return call("inspection." + method, args);
    }
    if (k === "adopt-sync-peer" && options.adoptPeer)
      return options.adoptPeer(msg, this.host);
    if (k === "remove-sync-peer" && options.removePeer)
      return options.removePeer(msg, this.host);
    if (k === "adopt-sync-peer") return this.host.network.adopt(msg);
    if (k === "remove-sync-peer")
      return this.host.network.ports.remove(
        this.host.network.lookup(msg.remoteName),
        msg,
      );
    throw new Error("UnknownRpcMethod: " + k + "." + method);
  }
}
