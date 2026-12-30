import {
  eraseProfile,
  openJournal,
  profileDirectory,
} from "../../ph-store-browser/js/pglite.mjs";
import { readFiles } from "../../ph-store-browser/js/files.mjs";
import { bindModels } from "./models.mjs";
import { bindCredentials } from "./credentials.mjs";
import { appKey } from "./identity.mjs";
import { walletPolicy, accountId, profileNamespace } from "./session.mjs";
import { Network } from "./network.mjs";
import { eventLimit, Listings, Subscription } from "./listings.mjs";
import { isPresence, whenGone } from "./presence.mjs";
import * as accounts from "./accounts.mjs";
import * as waiting from "./waiting.mjs";
import { binary } from "./binary.mjs";
import { attachmentLimits } from "./transfer.mjs";
import { ProcessorOwner } from "./processors.mjs";
import { TypescriptStore } from "./typescript.mjs";
import { listsReactorTables, ownControls, requireAdmin } from "./access.mjs";
import { refusal } from "./queries.mjs";
import {
  announceWait,
  mismatchReason,
  POISONED,
  retiredError,
  VERSION_MISMATCH,
  within,
  workerGeneration,
} from "./retirement.mjs";

export const rpcVersion = 4;
const dispatchDenied = () =>
  Error(
    "ProcessorDispatchDenied: set allowDispatch: true on the processor to write through dispatch",
  );
// The hooks of Connect know these errors only by the name in TypeScript.
const names = { AUTH_EVALUATION_UNSUPPORTED: "AuthEnforcementDisabledError" };
const errorInfo = (error) => {
  const message = String(error?.message ?? error);
  const first = message.split(":")[0];
  const name = /^[A-Za-z]+Error$/.test(first)
    ? first
    : (names[first] ?? error?.name ?? "Error");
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

// The pauses before another search for files that nobody uses, in milliseconds.
const FIRST_LOOK = 1000;
const LAST_LOOK = 300_000;

export class ReactorHost {
  constructor(options) {
    this.options = options;
    this.processors = new ProcessorOwner(this, (spec) =>
      this.processorClient(spec),
    );
    this.wallet = walletPolicy(options);
    this.credentials = bindCredentials(options.signerCredentials);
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
    // The tabs that are gone and still have edits to finish.
    this.leaving = new Set();
    this.inflight = new Set();
    this.accepted = new Set();
    this.arrivals = [];
    this.patience = FIRST_LOOK;
    this.stopping = false;
    // What waits for the network or another worker ends with this one.
    this.ending = new AbortController();
    this.tasks = Promise.resolve();
    this.user = options.user ?? null;
    // Whose documents the profile has, for a person.
    this.profileName = "this site";
    this.fileLimits = attachmentLimits(options);
    this.network = new Network(this);
    this.typescript = new TypescriptStore(this);
    this.listings = new Listings(this);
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
      close: () => connection.close(false),
    };
  }
  // A page never reaches the journal, except with a statement that the
  // project approved by its exact text. `follow` gets the rows after each
  // change, and the answer is then how to stop.
  async queryDatabase(sql, params, follow) {
    const { queries } = this.processors;
    const listed = this.options.relationalQueries?.includes(sql);
    if (!(listed && queries) && this.options.queries?.includes(sql)) {
      const { db } = this.journal;
      if (!follow) return (await db.query(sql, params)).rows;
      const { unsubscribe } = await db.live.query(sql, params, follow);
      return unsubscribe;
    }
    if (!queries) throw refusal("this site has no processor with tables");
    if (follow) return queries.subscribe(sql, params, listed, follow);
    const { rows } = await queries.query(sql, params, listed);
    // A listed statement can write.
    if (listed) queries.changed();
    return rows;
  }
  // The database tab of the inspector takes any text, so the site enables it.
  async inspectDatabase(sql, params) {
    if (listsReactorTables(sql, params)) return [];
    const { queries, relationalQueries } = this.options;
    if (!queries?.includes(sql) && !relationalQueries?.includes(sql))
      await requireAdmin(this.options, "db.query");
    return this.queryDatabase(sql, params);
  }
  // A port that has asked for nothing yet can be one that gives the profile.
  // Its page takes the first message for the answer, so it gets only the name
  // of the next worker. A page that opens a session later reads the new state.
  broadcast(message) {
    for (const client of this.clients)
      if (client.asked || message.workerGen) client.post(message);
  }
  // Like `broadcast`, for a message that only the next one with this key makes
  // out of date. A tab that stands still gets the last one when it wakes up.
  publish(key, message) {
    for (const client of this.clients)
      if (client.asked) client.publish(key, message);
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
    if (id !== "network" || /^sync\.(exchange|greet)$/.test(method))
      this.authorize();
    // JSON has no `undefined`. Here it is every node, and `null` is the root.
    if (method === "read.drives.listNodes" && args[1] === null)
      args = [args[0], { root: true }, ...args.slice(2)];
    const job = this.instance.call(
      id,
      method,
      method === "page" ? args : JSON.stringify(args),
    );
    return JSON.parse(await this.track(job));
  }
  // The Reactor and its journal close only after this work.
  async track(job) {
    this.inflight.add(job);
    try {
      return await job;
    } finally {
      this.inflight.delete(job);
    }
  }
  // The directory of the projections belongs to the processors.
  get directories() {
    return this.directoriesOf(this.profile ?? this.namespace);
  }
  directoriesOf(name) {
    return [
      this.options.storage?.directory ?? profileDirectory(name),
      "idb://ph-projections-v1-" + name,
    ];
  }
  async start() {
    if (this.closed) throw new Error("WorkerClosedError");
    if (this.instance) return;
    this.profile = this.wallet?.partitioned
      ? await profileNamespace(this.namespace, this.user)
      : this.namespace;
    this.profileName = this.wallet?.partitioned
      ? accounts.title(accountId(this.user))
      : "this site";
    this.fault = undefined;
    try {
      if (this.retirement) throw retiredError(this.retirement.reason);
      this.journal = await openJournal({
        namespace: this.profile,
        signal: this.ending.signal,
        // The tab knows the namespace of the site, not that of an account.
        onWait: () => announceWait(this.namespace),
        onFault: (error) => this.poison(error),
        ...this.options.storage,
      });
      // Clear Storage of any account finds the store with this. A worker that
      // cleared the store just before has already removed the earlier entry.
      if (this.profile !== this.namespace && !this.options.storage?.directory)
        await accounts.record(this.profile, this.namespace, this.user);
      if (
        (!this.wallet || (this.wallet.partitioned && !this.user)) &&
        (await this.journal.settings("account"))
      )
        throw Error("WalletProfileMismatch");
      await this.reconfigure(this.names, this.user);
      await this.network.open();
      this.instance.resume();
    } catch (error) {
      const opened = Boolean(this.journal) && !this.fault;
      await this.shutdown().catch((e) => console.error("Worker cleanup", e));
      throw Object.assign(error, { opened });
    }
  }
  // A commit failed, so nobody knows which edits are on the disk. A new worker
  // reads the disk again and repairs the store.
  poison(error) {
    this.fault ??= error;
    if (!this.instance || this.retirement || this.closed) return;
    console.error("Powerhouse storage", error);
    this.retire(POISONED, crypto.randomUUID()).catch(() => {});
  }
  // This worker never works again. Every tab, now and later, gets the name of
  // the same new worker. `erase` removes the profile before a tab can open it.
  retire(reason, workerGen, { erase = false } = {}) {
    if (this.retirement) return this.retired;
    this.retirement = { reason, workerGen };
    this.ending.abort(retiredError(reason));
    const leave = () => {
      this.reloadSent = true;
      this.broadcast({ k: "reload", ...this.retirement });
    };
    const accepted = Promise.allSettled([...this.accepted]);
    this.retired = (async () => {
      // The tabs keep the worker alive, so they stay until it has finished
      // the writes that it accepted.
      if (!erase) await within(accepted, 10000);
      if (!erase) leave();
      try {
        const close = () => this.serial(() => this.shutdown({ erase }));
        await (erase ? this.eraseStores(close) : close());
      } finally {
        if (erase) leave();
      }
    })();
    this.retired.catch((error) => console.error("Worker retirement", error));
    return this.retired;
  }
  async clearStorage() {
    if (this.wallet?.partitioned) await waiting.clear(this.namespace);
    if (!this.retirement)
      return this.retire("storage cleared", crypto.randomUUID(), {
        erase: true,
      });
    // The tab stays after too many failures. Another worker can own the
    // profile now, and then only that one may clear it.
    await this.retired.catch(() => {});
    await this.eraseStores(() => this.eraseFiles());
    // Connect stops to follow a reload for a damaged store after two of them.
    // The store is new now, so every tab has to leave this worker.
    this.broadcast({
      k: "reload",
      reason: "storage cleared",
      workerGen: this.retirement.workerGen,
    });
  }
  eraseFiles() {
    return eraseProfile({
      namespace: this.profile ?? this.namespace,
      directories: this.directories,
      signal: AbortSignal.timeout(3000),
    });
  }
  // Clear Storage is for all accounts of the site, as in TypeScript. A store
  // that another worker has open stays, also the one of this worker, and the
  // page says so after its reload.
  async eraseStores(eraseOwn) {
    const failure = await eraseOwn().then(
      () => undefined,
      (error) => error,
    );
    const held = /^StorageOwned/.test(failure?.message);
    const { kept, unknown } = await this.eraseOthers(!failure);
    if (held) kept.unshift(this.profileName);
    const texts = [];
    if (kept.length)
      texts.push(
        `The documents of ${kept.join(", ")} are still in this browser, because another tab uses them. Close the other tabs of this site and clear the storage again.`,
      );
    if (unknown)
      texts.push(
        "This browser can still have documents of an account that signed in earlier, because this site could not read whose documents they are. To delete them too, remove the data of this site in the settings of the browser.",
      );
    if (texts.length)
      this.broadcast({ k: "storage-kept", text: texts.join(" ") });
    if (failure && !held) throw failure;
  }
  // Returns the names of the stores that stay, and whether there can be another
  // one that nobody could read.
  async eraseOthers(ownErased) {
    const { storage } = this.options;
    if (storage?.directory || storage?.db) return { kept: [], unknown: false };
    const own = this.profile ?? this.namespace;
    const { stores, unlisted } = await accounts.find(this.namespace);
    let unknown = false;
    // Without accounts of its own, a site has no such store. One without a
    // name can belong to another site at this address.
    for (const profile of this.wallet?.partitioned ? unlisted : []) {
      const name = await this.nameOf(profile).catch((error) => {
        console.warn("Nobody knows whose store this is", error);
        unknown = true;
      });
      if (name) stores.push({ profile, name });
    }
    const kept = [];
    for (const { profile, name } of stores) {
      if (profile === own && !ownErased) continue;
      try {
        if (profile !== own)
          await eraseProfile({
            namespace: profile,
            directories: this.directoriesOf(profile),
            // Do not wait for the lock.
            signal: AbortSignal.abort(),
          });
        if (profile !== this.namespace) await accounts.forget(profile);
      } catch (error) {
        console.warn("A store stays", error);
        kept.push(name);
      }
    }
    return { kept, unknown };
  }
  // An earlier version wrote no list of the accounts, but each store has its
  // account. This only reads the files, because opening the store would change
  // one that belongs to another site.
  nameOf(profile) {
    return accounts.ownerOf(this.namespace, profile, (visit) =>
      readFiles(profileDirectory(profile), visit),
    );
  }
  // Releases everything that the next owner of the profile needs.
  async shutdown({ erase = false, forget = false } = {}) {
    this.stopping = true;
    clearTimeout(this.expiry);
    clearTimeout(this.placing);
    this.arrivals = [];
    await this.network.stop();
    this.network.ports.close();
    await this.processors.close();
    await Promise.allSettled([...this.inflight]);
    clearTimeout(this.recheck);
    const { instance, journal } = this;
    try {
      if (instance) await within(instance.drain(), 5000);
      if (forget && this.user && journal) await this.wallet.forget?.(journal);
    } finally {
      this.instance = null;
      this.journal = null;
      try {
        instance?.free();
      } catch {
        // A call that did not finish still uses it.
      }
      this.bindings?.close();
      this.bindings = null;
      this.proof = undefined;
      this.network = new Network(this);
      if (!erase) await journal?.close();
      else if (journal) await journal.erase(this.directories.slice(1));
      else await this.eraseFiles();
    }
  }
  // A person can sign in on a site that has no way to verify the account.
  guestsOnly(user) {
    return !user && !this.wallet && !this.options.verifyIdentity;
  }
  async reconfigure(names, user) {
    const bindings = await bindModels(this.catalog, names);
    const old = this.instance;
    let key, next;
    let drained = false;
    this.updating = this.stopping = true;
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
              signal: this.ending.signal,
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
        this.fileLimits.maxBytes,
        this.options.maxRewind,
        this.guestsOnly(user),
        this.credentials,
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
      if (!this.wallet || session || this.wallet.partitioned)
        await this.seed(next);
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
        this.network.tell("remotes", 90002, {
          remotes: this.locked ? [] : this.network.list(),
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
        try {
          this.instance = await this.options.WorkerReactor.open(
            this.journal.handle,
            key,
            JSON.stringify(this.user),
            this.bindings.descriptors,
            this.proof,
            this.options.documentDrive === true,
            JSON.stringify(this.options.protocol),
            undefined,
            this.fileLimits.maxBytes,
            this.options.maxRewind,
            this.guestsOnly(this.user),
            this.credentials,
          );
        } catch (cause) {
          // Without a Reactor this worker must not keep the profile.
          this.fault ??= cause;
          this.retire(POISONED, crypto.randomUUID()).catch(() => {});
          throw cause;
        }
        this.info = JSON.parse(this.instance.info());
        this.armExpiry();
        this.watch(this.instance);
      }
      throw error;
    } finally {
      key?.fill(0);
      this.updating = this.stopping = false;
      if (this.instance) {
        // Also what the last worker left.
        this.cleanFiles();
        await this.processors.start();
        // On first boot Network.open restores the remotes before scheduling.
        if (old) {
          this.network.schedule();
          this.instance.resume();
        }
      }
    }
  }
  // The old store can have a drive with the same name, so a configured drive
  // waits until the user copied the documents or refused.
  async seed(instance = this.instance) {
    const { localDrives } = this.options;
    if (localDrives?.length && !(await this.typescript.offered()))
      await instance.seedLocalDrives(JSON.stringify(localDrives));
  }
  // The files of erased documents go too, unless another document uses them.
  // Erasures that arrive before the search begins need no other one.
  cleanFiles() {
    this.cleaning ??= this.track(this.removeErased());
  }
  async removeErased() {
    const { instance, journal } = this;
    let waits = false;
    try {
      // The first search reads the whole log. Files can be stored meanwhile, and
      // a Reactor that stops leaves the rest to the next one.
      while (!this.stopping && (await instance.indexFiles()));
      const removed = await journal.removeFiles(async () => {
        this.cleaning = undefined;
        if (this.stopping) return [];
        const found = JSON.parse(await instance.erasedFiles());
        waits = found.waits;
        return found.unused;
      });
      if (removed.length) await instance.forgetErased(JSON.stringify(removed));
      if (waits) this.cleanLater();
      else this.patience = FIRST_LOOK;
    } catch (error) {
      this.cleaning = undefined;
      console.warn("The files of an erased document stay until later", error);
    }
  }
  // An operation that waits for its turn, or for a repair, names one of these
  // files. Nothing tells when the last one ends.
  cleanLater() {
    clearTimeout(this.recheck);
    this.recheck = setTimeout(() => {
      if (this.instance && !this.stopping) this.cleanFiles();
    }, this.patience);
    this.patience = Math.min(this.patience * 2, LAST_LOOK);
  }
  watch(instance) {
    instance.listen((raw) => {
      if (this.closed || this.updating || instance !== this.instance) return;
      const event = JSON.parse(raw);
      if (["PURGED", "RESYNC"].includes(event.type)) this.cleanFiles();
      this.listings.update(event);
      if (event.type === "CREATED") this.arrived(event.key);
      if (event.type !== "JOB")
        this.network.edited(event.key?.documentId ?? event.id);
    });
  }
  // The list of a drive leaves out a file until its document is here, and a page
  // reads the list again only after a change of the drive. A drive that syncs
  // arrives before its documents, so they count as a change of it. Documents
  // that arrive together count once.
  arrived(key) {
    const now = performance.now();
    if (!this.arrivals.length) this.arrival = now;
    this.arrivals.push(key);
    clearTimeout(this.placing);
    const pause = Math.min(250, Math.max(0, this.arrival + 2000 - now));
    this.placing = setTimeout(() => this.placed(), pause);
  }
  async placed() {
    const { instance } = this;
    const keys = this.arrivals.splice(0);
    try {
      const parents = await this.call("network", "internal.parents", [keys]);
      for (const key of parents)
        this.listings.update({ type: "UPDATED", key, placed: true });
    } catch (error) {
      if (!this.closed && !this.updating && instance === this.instance)
        console.error("The drives of new documents are not known", error);
    }
  }
  // Two versions cannot share a worker. The first tab with another version
  // retires this one, and all tabs meet in a worker with an agreed name.
  accepts({ version, construct }) {
    const reason =
      version?.rpcProtocolVersion !== rpcVersion ||
      !acceptsProtocol(this.options.protocol, construct)
        ? VERSION_MISMATCH
        : mismatchReason(this.version ?? version, version);
    if (!reason) {
      this.version ??= version;
      return true;
    }
    this.retire(reason, workerGeneration(version, this.owner)).catch(() => {});
    return false;
  }
  async hello(client, { packages = [] }) {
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
        client.failure = error;
        const { user } = this;
        if (this.wallet?.partitioned) await this.retireProfile();
        if (!this.retirement) {
          const { message } = errorInfo(error);
          if (error.opened && user && this.wallet?.partitioned)
            client.post({ k: "identity-rejected", reason: message });
          else client.post({ k: "boot-error", message, clear: true });
        }
        throw error;
      }
    } else if (packages.some((name) => !this.names.has(name))) {
      await this.reconfigure(new Set([...this.names, ...packages]), this.user);
    }
    await this.processors.start();
    client.ready = true;
    return { ok: true, ...this.info };
  }
  // No edit of one account goes on under the next one.
  endSessions() {
    for (const client of [...this.clients, ...this.leaving])
      client.resetSubscriptions();
  }
  async retireProfile(forget = false) {
    this.locked = true;
    for (const client of this.clients) client.ready = false;
    this.endSessions();
    try {
      await this.shutdown({ forget });
    } finally {
      this.user = null;
      this.info = null;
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
    this.endSessions();
    if (this.instance) await this.reconfigure(this.names, user);
    else this.user = user;
    this.broadcast({ k: "reload", reason: "identity changed" });
  }
  connect(port) {
    const client = new Connection(this, port);
    this.clients.add(client);
    if (this.reloadSent) client.post({ k: "reload", ...this.retirement });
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
        ...this.info,
        // The inspector prints the flags of the build, not the replay flags.
        featureFlags: this.version?.featureFlags ?? "",
        packages: [...this.names],
      };
    if (method === "migrate") {
      await this.journal.load();
      this.broadcast({ k: "migration", state: { status: "idle" } });
      return;
    }
    if (method === "clearStorage") return this.clearStorage();
    if (method === "restart") {
      this.retire("admin restart", crypto.randomUUID()).catch(() => {});
      return;
    }
    throw new Error("UnknownAdminMethod");
  }
  async close() {
    await this.serial(async () => {
      for (const client of [...this.clients]) client.close();
      this.closed = true;
      try {
        await this.shutdown();
      } finally {
        this.options.profiles?.close();
      }
    });
  }
}

export class Connection {
  constructor(host, port) {
    this.host = host;
    this.port = port;
    this.session = crypto.randomUUID();
    this.pending = new Map();
    this.subs = new Map();
    this.live = new Map();
    this.waiting = [];
    this.unread = 0;
    this.held = new Map();
    this.unpublished = new Map();
    this.gone = () => this.close();
    this.receive = (e) => {
      if (isPresence(e.data)) {
        this.unwatch?.();
        this.unwatch = whenGone(e.data, this.gone);
        return;
      }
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
      this.asked = true;
      this.message(e.data);
    };
    port.addEventListener("message", this.receive);
    port.addEventListener("close", this.gone);
    port.start?.();
  }
  post(msg) {
    if (!this.closed) this.port.postMessage(msg);
  }
  resetSubscriptions({ finish = false } = {}) {
    for (const id of [...this.subs.keys()]) this.drop(id);
    this.waiting = [];
    for (const dispose of this.live.values()) dispose();
    this.live.clear();
    this.held.clear();
    this.unpublished.clear();
    for (const { control, writes } of this.pending.values())
      if (!(finish && writes)) control.abort();
    this.host.instance?.forget(this.session);
  }
  drop(id) {
    const sub = this.subs.get(id);
    this.subs.delete(id);
    sub?.close();
  }
  // A tab sends a ping every two seconds. Without one its port only collects
  // messages, because the tab stands still.
  takes() {
    if (this.pings && this.unread >= eventLimit && !this.behind) {
      this.behind = true;
      this.fold();
    }
    return !this.behind;
  }
  // Keeps only which documents changed. The tab gets the current ones later.
  fold() {
    for (const [sub, event, known] of this.waiting) sub.miss(event, known);
    this.waiting = [];
  }
  notify(msg) {
    this.unread++;
    this.post(msg);
  }
  awake() {
    this.unread = 0;
    if (!this.behind) return;
    this.behind = false;
    const { unpublished } = this;
    this.unpublished = new Map();
    for (const [key, message] of unpublished) this.publish(key, message);
    for (const [id, results] of this.held) this.show(id, results);
    this.deliver();
  }
  publish(key, message) {
    if (this.takes()) this.notify(message);
    else this.unpublished.set(key, message);
  }
  // Each result of a live query replaces the one before.
  show(id, results) {
    if (this.takes()) {
      this.held.delete(id);
      this.notify({ k: "event-live", id, results });
    } else this.held.set(id, results);
  }
  // The worker finishes the edits that the tab sent before its end.
  close(notify = true) {
    if (this.closed) return;
    this.closed = true;
    this.resetSubscriptions({ finish: true });
    this.host.clients.delete(this);
    if (this.pending.size) this.host.leaving.add(this);
    this.unwatch?.();
    this.port.removeEventListener("message", this.receive);
    this.port.removeEventListener("close", this.gone);
    this.port.close?.();
    if (notify && !this.host.clients.size)
      this.host.options.onIdle?.(this.host);
  }
  // A document of this subscription changed. Without a limit, a slow tab would
  // collect the changes.
  notice(sub, event, known) {
    if (!this.ready || this.closed) return;
    if (this.waiting.length >= eventLimit) this.fold();
    if (!this.takes() || sub.holds(event)) sub.miss(event, known);
    else this.waiting.push([sub, event, known]);
    this.deliver();
  }
  next() {
    for (const sub of this.subs.values()) {
      const missed = sub.next();
      if (missed) return missed;
    }
    return this.waiting.shift();
  }
  // One change after the other.
  async deliver() {
    if (this.delivering) return;
    this.delivering = true;
    while (!this.closed && this.takes()) {
      const late = [...this.subs.values()].find((sub) => sub.recounts);
      const change = late ? [late] : this.next();
      if (!change) break;
      const [sub, event, known] = change;
      if (!sub.active) continue;
      try {
        if (late) await sub.compare();
        else if (!(await sub.project(event, known))) sub.miss(event, known);
      } catch (error) {
        sub.fail(error);
      }
    }
    this.delivering = false;
  }
  fail(id, error) {
    this.drop(id);
    this.post({ k: "sub-err", id, error: errorInfo(error) });
  }
  message(msg) {
    if (!msg || this.closed) return;
    const { id, k } = msg;
    this.awake();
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
      this.pings = true;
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
      this.pending.get(msg.targetId)?.control.abort();
      return;
    }
    if (k === "unsub") {
      this.drop(id);
      this.pending.get(id)?.control.abort();
      return;
    }
    if (k === "unsub-live") {
      this.live.get(id)?.();
      this.live.delete(id);
      this.held.delete(id);
      this.pending.get(id)?.control.abort();
      return;
    }
    if (this.pending.has(id) && id !== undefined) return;
    const { host } = this;
    if (host.retirement && !(k === "admin" && this.retiredAdmin(msg.method))) {
      if (k === "adopt-sync-peer") msg.port?.close();
      if (k !== "identity")
        this.refuse(msg, retiredError(host.retirement.reason));
      return;
    }
    if (k === "hello" && !host.accepts(msg)) {
      this.post({ k: "res", id, value: { ok: false } });
      return;
    }
    const control = new AbortController();
    const { signal } = control;
    const named = typeof msg.method === "string" ? msg.method : "";
    const writes = ["req", "sync-op"].includes(k) && writing(named);
    if (id !== undefined) this.pending.set(id, { control, writes });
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
      if (k === "admin" && ownControls.includes(msg.method))
        return this.host.admin(msg.method);
      if (!this.ready) {
        // The failed start is the reason. An account cannot change it.
        if (k === "identity") return;
        throw this.failure ?? new Error("HandshakeRequiredError");
      }
      if (k === "identity") return this.host.identity(msg.user);
      if (k !== "admin" || msg.method !== "info") this.host.authorize();
      if (k === "admin") return this.host.admin(msg.method);
      if (k === "register-packages" || k === "unregister-packages") {
        // Code from an address would bypass the approved catalog.
        if (msg.sources?.length)
          throw Error(
            "PackagesFixedAtBuildTime: the packages of this site are fixed when it is built, so it cannot load " +
              msg.sources.map((source) => source?.name).join(", "),
          );
        const names = new Set(this.host.names);
        for (const item of msg.specs ?? []) names.add(item);
        for (const item of msg.names ?? []) names.delete(item);
        return this.host.reconfigure(names, this.host.user);
      }
      return this.dispatch(msg, signal);
    };
    // Journal settings and channel ownership must move with the profile.
    // Polls and ordinary reads remain independent across remotes.
    const own = k === "admin" && ownControls.includes(msg.method);
    const exclusive =
      (k === "sync-op" &&
        ["add", "remove", "bindRemote"].includes(msg.method)) ||
      // A download can take long, and changes nothing that others wait for.
      (k === "ph-files" && !["stat", "get", "target"].includes(msg.method)) ||
      [
        "hello",
        "identity",
        "register-packages",
        "unregister-packages",
        "admin",
        "adopt-sync-peer",
        "remove-sync-peer",
      ].includes(k);
    const started =
      this.processor || own
        ? work()
        : exclusive
          ? this.host.serial(work)
          : this.host.tasks.then(work);
    // Other calls must not wait for the server of a new remote.
    const added = k === "sync-op" && msg.method === "add";
    const task = added
      ? started.then((entry) => host.network.welcome(entry))
      : started;
    if (!["hello", "identity", "admin"].includes(k)) {
      host.accepted.add(task);
      const done = () => host.accepted.delete(task);
      task.then(done, done);
    }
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
            // Never a reload: the page would send the same account again.
            this.post({
              k: "identity-rejected",
              reason: errorInfo(error).message,
              guest: !host.wallet,
            });
            return;
          }
          this.refuse(msg, error);
        },
      )
      .finally(() => {
        signal.removeEventListener("abort", onAbort);
        this.pending.delete(id);
        if (!this.pending.size) host.leaving.delete(this);
      });
  }
  refuse({ k, id }, error) {
    const kind =
      k === "sub" ? "sub-err" : k === "sub-live" ? "live-err" : "err";
    this.post({ k: kind, id, error: errorInfo(error) });
  }
  // The storage of a retired worker can belong to the next one already.
  retiredAdmin(method) {
    const { retirement, reloadSent } = this.host;
    if (
      method === "info" ||
      (method === "clearStorage" && retirement.reason === POISONED)
    )
      return true;
    if (reloadSent)
      this.post({
        k: "reload",
        reason: "worker retired",
        workerGen: retirement.workerGen,
      });
    return false;
  }
  async dispatch(msg, signal) {
    const { k, method, args = [], id } = msg;
    const call = (method, args) => this.host.call(this.session, method, args);
    const options = this.host.options;
    if (k === "ph-files")
      return this.host.track(binary(this.host, this.session, msg, signal));
    if (k === "ph-copy") return this.host.typescript.call(method);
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
    if (k === "sync-op") {
      if (method === "list") this.host.network.introduce(this);
      return this.host.network.op(method, args);
    }
    if (k === "sub") {
      this.drop(id);
      const sub = new Subscription(this, msg);
      this.subs.set(id, sub);
      try {
        await sub.open();
      } catch (error) {
        this.drop(id);
        throw error;
      }
      return;
    }
    if (k === "db-op" || k === "sub-live") {
      const [sql, params] = k === "db-op" ? args : [msg.sql, msg.params];
      if (k === "db-op" && method === "query")
        return this.host.queryDatabase(sql, params ?? []);
      if (k === "sub-live") {
        const show = (results) => {
          if (!signal.aborted) this.show(id, results);
        };
        const dispose = await this.host.queryDatabase(sql, params ?? [], show);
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
              options.queries?.length ||
              options.relationalQueries?.length ||
              (await options.allowAdmin?.("db.query"))
            ),
          },
        };
      }
      if (method === "db.query")
        return this.host.inspectDatabase(args[0], args[1] ?? []);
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
      if (!readOnly.includes(method)) await requireAdmin(options, method);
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
