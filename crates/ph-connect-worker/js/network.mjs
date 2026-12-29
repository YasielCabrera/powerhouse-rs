import { LocalPorts } from "./ports.mjs";
import { Transfers } from "./replication.mjs";
import { requireAdmin } from "./access.mjs";
import {
  remoteOptions,
  remoteParameters,
  retryDelay,
} from "./remote-options.mjs";
import * as waiting from "./waiting.mjs";
const empty = () => ({
  state: "connecting",
  failureCount: 0,
  lastSuccessUtcMs: 0,
  lastFailureUtcMs: 0,
  pushBlocked: false,
  pushFailureCount: 0,
  receivingPages: false,
  requiresAuth: false,
  lastError: null,
});
// An exchange can succeed although the whole channel has a problem, for example
// a server with an older copy of its data.
const reached = (result) => ({
  state: result?.notice ? "error" : "connected",
  lastError: result?.notice ?? null,
});
// Without the time at which the peer sent it, which is new in each exchange.
const manifestOf = ({ peer }) => JSON.stringify(peer?.manifest ?? null);
// What a tab shows of a remote. The time of a poll alone is no news.
const shown = ({ state, ...entry }) =>
  JSON.stringify([
    state.state,
    state.receivingPages,
    state.failureCount,
    state.requiresAuth,
    state.pushBlocked,
    state.lastError,
    !state.lastSuccessUtcMs,
    manifestOf(entry),
  ]);
// How long a new remote waits for the first answer of its server.
const WELCOME_MS = 5000;
// Wasm adds the status and the GraphQL code of an answer to its error.
const needsAccount = ({ status, code }) =>
  [401, 403].includes(status) ||
  ["FORBIDDEN", "UNAUTHENTICATED"].includes(code);
// The server decided about this request. A server that is busy or behind a
// failing proxy did not.
const refuses = ({ status, code }) =>
  status !== undefined &&
  (code !== undefined ||
    (status >= 400 && status < 500 && ![408, 429].includes(status)));
// The event number and the shape are those of TypeScript.
const statusEvent = (documentId, status) => ({
  k: "bus-event",
  eventType: 90001,
  event: { documentId, status },
});
const ANY = Symbol("any document");
const manual = (entry) => entry.options?.pollBehavior === "manual";
const parseCollection = (key) => {
  const match = /^drive\.(.+)\.([^.]+)$/.exec(key);
  if (!match) throw new Error("Invalid collection");
  return { driveId: match[2], branch: match[1] };
};

export class Network {
  constructor(host) {
    this.host = host;
    this.entries = new Map();
    this.active = new Map();
    this.queued = new Set();
    // When the next exchange of a remote starts, and why.
    this.plans = new WeakMap();
    this.retiring = new WeakSet();
    this.reopened = new WeakSet();
    // The remotes with a full exchange since this worker started.
    this.complete = new WeakSet();
    this.statuses = new Map();
    this.touched = new Set();
    this.ports = new LocalPorts(this);
    this.files = new Transfers(this);
  }
  // Every tab gets the last message with this key, also one that stands still.
  tell(key, eventType, event) {
    this.host.publish(key, { k: "bus-event", eventType, event });
  }
  async open() {
    const raw = await this.host.journal.settings("remotes", "[]");
    for (const entry of JSON.parse(raw)) {
      // Earlier versions stored every option and used none.
      try {
        entry.options = remoteOptions(entry.options);
      } catch (error) {
        console.warn(`The remote ${entry.name} continues: ${error.message}`);
        entry.options = {};
      }
      // A settings update and a channel commit can be interrupted separately.
      // Reopen the existing cursor or recover a newly configured channel.
      await this.host.call("network", "sync.register", [entry]);
      const { peer } = await this.inspect(entry);
      const saved = { ...entry, peer, state: empty() };
      this.reopened.add(saved);
      this.entries.set(entry.name, saved);
    }
    await this.takeWaiting();
    this.schedule();
  }
  // Without separate stores, the drive of the guest is still in this one.
  get separate() {
    return Boolean(this.host.wallet?.partitioned);
  }
  // The user signed in, maybe for one of these drives. A drive that this
  // account cannot have stays for another one.
  async takeWaiting() {
    const { host } = this;
    if (!this.separate || !host.user) return;
    try {
      const taken = [];
      for (const drive of await waiting.list(host.namespace)) {
        const { name, collectionId, url, filter, options, parameters } = drive;
        const known = [...this.entries.values()].some(
          (entry) => entry.collectionId === collectionId && entry.url === url,
        );
        const channel = { parameters: { url, ...parameters } };
        try {
          if (!known)
            await this.op("add", [
              this.entries.has(name) ? crypto.randomUUID() : name,
              collectionId,
              channel,
              filter,
              options,
            ]);
          taken.push(name);
        } catch (error) {
          console.warn(`The drive at ${url} still waits: ${error.message}`);
        }
      }
      if (taken.length) await waiting.drop(host.namespace, taken);
    } catch (error) {
      console.error("The drives of the guest are not known", error);
    }
  }
  schedule() {
    this.files.resume();
    this.ports.resume();
    this.opened = true;
    this.track();
    if (
      this.running ||
      this.host.locked ||
      this.host.options.autoSync === false
    )
      return;
    this.running = true;
    // A newly opened profile may have gone offline before the previous
    // poll. Resume immediately, even if the browser throttles its timers.
    this.refresh();
  }
  get interval() {
    return this.host.options.interval ?? 3000;
  }
  // A manual remote has no next poll.
  pause(entry) {
    if (!manual(entry))
      return entry.parameters?.pollIntervalMs ?? this.interval;
  }
  // How long an edit waits for the ones that follow it.
  soon(entry) {
    return Math.min(this.interval, this.pause(entry) ?? Infinity);
  }
  plan(entry) {
    let plan = this.plans.get(entry);
    if (!plan) {
      plan = { failures: 0, due: Infinity };
      this.plans.set(entry, plan);
    }
    return plan;
  }
  // Starts the next exchange after this time, or never without one.
  later(entry, delay) {
    const plan = this.plan(entry);
    clearTimeout(plan.timer);
    plan.due = Infinity;
    if (!this.running || delay === undefined) return;
    const wait = Math.max(50, delay);
    plan.due = performance.now() + wait;
    plan.timer = setTimeout(() => this.poll(entry), wait);
  }
  poll(entry) {
    if (this.entries.get(entry.name) !== entry) return;
    // The exchange plans again when it ends. It can also fail to start.
    this.later(entry, this.pause(entry));
    if (this.host.locked || this.host.closed || this.host.updating) return;
    if (!this.retiring.has(entry)) this.exchange(entry).catch(() => {});
  }
  // The browser is online again, or the network just started.
  refresh() {
    if (!this.running) return;
    for (const entry of this.entries.values()) {
      if (entry.local) continue;
      this.plan(entry).failures = 0;
      if (!manual(entry)) this.poll(entry);
    }
    this.edited();
  }
  // This document changed, maybe through an edit that a remote must get. Without
  // an ID, any document can have such an edit.
  edited(documentId = ANY) {
    this.touched.add(documentId);
    this.track();
  }
  // An edit does not wait for the next poll of a manual or slow remote, nor for
  // the end of a retry delay. An old edit is no reason to start a delay again.
  async hasten(touched) {
    const waits = ([id, status]) =>
      touched.has(ANY)
        ? status.startsWith("OUTGOING")
        : touched.has(id) && !["SYNCED", "INCOMING"].includes(status);
    for (const entry of this.entries.values()) {
      const plan = this.plan(entry);
      const soon = performance.now() + this.interval;
      if (!this.running || entry.local || plan.due <= soon) continue;
      const found = await this.host.call("network", "sync.statuses", [
        [entry.id],
      ]);
      if (!Object.entries(found).some(waits)) continue;
      Object.assign(plan, { failures: 0, waiting: true });
      if (this.entries.get(entry.name) === entry)
        this.later(entry, this.soon(entry));
    }
  }
  async stop() {
    this.ports.suspend();
    this.files.stop();
    this.running = false;
    for (const entry of this.entries.values()) this.later(entry);
    await this.finish([...this.active.keys()]);
    await this.files.settled();
  }
  // Waits for the exchanges of these remotes. A server can need a minute for
  // an answer that nobody needs now, so the exchange ends without it.
  async finish(names) {
    const running = () =>
      names.map((name) => this.active.get(name)).filter(Boolean);
    const { instance } = this.host;
    while (running().length) {
      for (const name of names) {
        const entry = this.entries.get(name);
        if (!entry || !this.plan(entry).asks) continue;
        const args = JSON.stringify([entry.id]);
        try {
          await instance?.call("network", "sync.abort", args);
        } catch (error) {
          console.warn("An exchange continues", error);
        }
      }
      let timer;
      const pause = new Promise((resolve) => {
        timer = setTimeout(resolve, 250);
      });
      await Promise.race([Promise.allSettled(running()), pause]);
      clearTimeout(timer);
    }
  }
  async save() {
    const data = [...this.entries.values()]
      .filter((e) => !e.local)
      .map(({ state, peer, ...entry }) => entry);
    await this.host.journal.db.query(
      "UPDATE ph_settings SET body=$1 WHERE key='remotes'",
      [JSON.stringify(data)],
    );
    this.changed();
  }
  changed() {
    if (this.host.locked) return;
    this.track();
    this.tell("remotes", 90002, { remotes: this.list() });
  }
  // Something can have changed the status of a document. All changes that come
  // during a check share the next one.
  track() {
    this.stale = true;
    // Before all remotes are here, an edit that waits for one seems synced.
    if (this.opened && !this.checking) this.check();
  }
  async check() {
    const { host } = this;
    this.checking = true;
    while (this.stale && host.instance && !host.closed && !host.locked) {
      this.stale = false;
      const started = performance.now();
      try {
        const ids = Array.from(this.entries.values(), (entry) => entry.id);
        const found = ids.length
          ? await host.call("network", "sync.statuses", [ids])
          : {};
        if (host.locked) break;
        for (const [documentId, status] of Object.entries(found)) {
          if (this.statuses.get(documentId) === status) continue;
          this.statuses.set(documentId, status);
          this.tellStatus(documentId, status);
        }
        // As in TypeScript, nothing waits for a remote that is gone.
        for (const documentId of this.statuses.keys()) {
          if (Object.hasOwn(found, documentId)) continue;
          this.statuses.delete(documentId);
          this.tellStatus(documentId, "SYNCED");
        }
        if (this.touched.size) {
          const { touched } = this;
          this.touched = new Set();
          await this.hasten(touched);
        }
      } catch (error) {
        // The next exchange checks again.
        for (const entry of this.entries.values())
          this.plan(entry).info = undefined;
        if (!host.updating && !host.closed)
          console.error("The sync status is not known", error);
      }
      // A check reads each document of the drives, so edits come first.
      const pause = Math.max(50, 4 * (performance.now() - started));
      await new Promise((resolve) => setTimeout(resolve, pause));
    }
    this.checking = false;
  }
  tellStatus(documentId, status) {
    const { eventType, event } = statusEvent(documentId, status);
    this.tell("status:" + documentId, eventType, event);
  }
  // A tab asks for the remotes as soon as it listens.
  introduce(connection) {
    for (const [documentId, status] of this.statuses)
      connection.post(statusEvent(documentId, status));
  }
  list() {
    return Array.from(
      this.entries.values(),
      ({ state, collectionId, url, local, parameters, ...meta }) => ({
        meta: {
          ...meta,
          collectionId: parseCollection(collectionId),
          channelConfig: local
            ? { type: "local", parameters: { ...local } }
            : { type: "gql", parameters: { url, ...parameters } },
        },
        connectionState: state,
      }),
    );
  }
  lookup(key) {
    const entry =
      this.entries.get(key) ??
      Array.from(this.entries.values()).find((e) => e.id === key);
    if (!entry) throw new Error("RemoteNotFoundError: " + key);
    return entry;
  }
  inspect(entry) {
    return this.host.call("network", "sync.details", [entry.id]);
  }
  // Tells the tabs the new state of a remote.
  report({ name, id, state }) {
    if (this.host.locked) return;
    this.tell("remote:" + name, 20005, {
      remoteName: name,
      remoteId: id,
      // As in TypeScript, both are the new state.
      previous: state.state,
      current: state.state,
      snapshot: { ...state },
    });
  }
  // Whether the remote sent something since the last call. A document has
  // another status only when the numbers of the channel are different.
  async advance(entry) {
    const { peer, info } = await this.inspect(entry);
    entry.peer = peer;
    const plan = this.plan(entry);
    const numbers = JSON.stringify(info ?? null);
    if (plan.info !== numbers) this.track();
    plan.info = numbers;
    const { seen } = info?.progress ?? {};
    const moved = plan.seen !== seen;
    plan.seen = seen;
    return moved;
  }
  async inspection(entry) {
    const { info } = await this.inspect(entry);
    const { processed, seen, acknowledged, emitted } = info.progress;
    const last = entry.state.lastSuccessUtcMs;
    const cursor = (cursorType, liveAckOrdinal, liveLatestOrdinal) => ({
      cursorType,
      cursorOrdinal: liveAckOrdinal,
      liveAckOrdinal,
      liveLatestOrdinal,
      ...(last ? { lastSyncedAtUtcMs: last } : {}),
    });
    return {
      remoteId: entry.id,
      remoteName: entry.name,
      inboxCursor: cursor("inbox", processed, seen),
      outboxCursor: cursor("outbox", acknowledged, emitted),
      mailboxDepths: {
        inbox: info.staged,
        outbox: info.pending,
        deadLetter: info.failed,
      },
      connection: {
        snapshot: entry.state,
        neverSucceeded: !last && entry.state.state === "connected",
        ...(last ? { stalenessMs: Math.max(0, Date.now() - last) } : {}),
      },
    };
  }
  // Endpoint policy, token providers and file I/O can each yield control.
  // Only the original session and remote may use a decision made before a yield.
  guard(entry) {
    const { name, id, url, boundAddress } = entry;
    const { instance, user } = this.host;
    return () => {
      this.host.authorize();
      if (
        entry.local ||
        this.retiring.has(entry) ||
        this.entries.get(name) !== entry ||
        entry.id !== id ||
        entry.name !== name ||
        entry.url !== url
      )
        throw Error("RemoteNotFoundError");
      if (
        this.host.instance !== instance ||
        this.host.user !== user ||
        boundAddress !== entry.boundAddress ||
        (boundAddress &&
          boundAddress.toLowerCase() !== user?.address?.toLowerCase())
      )
        throw Error("IdentityMismatch");
    };
  }
  async permit(url) {
    const { allowRemote } = this.host.options;
    if (allowRemote && !(await allowRemote(new URL(url))))
      throw Error("RemoteDenied: this site does not sync with " + url.origin);
  }
  async credential(entry, check = this.guard(entry)) {
    check();
    // Recheck after restart. The previous deployment may have allowed a
    // different set of remote endpoints.
    const target = new URL(entry.url);
    await this.permit(target);
    check();
    const token =
      this.host.wallet && this.host.user
        ? await this.host.instance.token(this.host.wallet.peer(target))
        : await this.host.options.bearer?.(entry, this.host.user);
    check();
    return token;
  }
  begin(entry) {
    if (this.host.options.autoSync === false) return;
    if (manual(entry)) this.edited();
    else this.exchange(entry).catch(() => {});
  }
  // Reports the refusal of a new remote to its caller. As in TypeScript, one
  // that needs an account stays, and any other is dropped. A server that is
  // away keeps it too, and does not hold up the caller for long.
  async welcome(entry) {
    if (this.host.options.autoSync === false) return;
    let timer;
    const late = new Promise((resolve) => {
      timer = setTimeout(resolve, WELCOME_MS);
    });
    try {
      await Promise.race([this.exchange(entry, false, true), late]);
    } catch (error) {
      const locked = needsAccount(error);
      if (!(locked || refuses(error)) || this.entries.get(entry.name) !== entry)
        return;
      if (!locked)
        await this.host.serial(async () => {
          if (this.entries.get(entry.name) === entry)
            await this.op("remove", [entry.name]);
        });
      const reason = error.message.replace(error.code + ": ", "");
      throw Error(
        `${locked ? "RemoteAccessError" : "RemoteRefusedError"}: ${new URL(entry.url).origin} refused this drive (${reason})`,
      );
    } finally {
      clearTimeout(timer);
    }
    this.begin(entry);
  }
  // The first exchange only announces the remote, so its answer comes fast.
  async exchange(entry, fresh = false, first = false) {
    this.host.authorize();
    if (entry.local) return this.ports.request(entry);
    const check = this.guard(entry);
    check();
    const previous = this.active.get(entry.name);
    // A pull request can arrive after the current HTTP poll has already
    // taken its snapshot. Queue one more exchange in that case. Timers and
    // requests for a pull that hasn't started yet share the pending work.
    if (previous && (!fresh || this.queued.has(previous))) return previous;
    const run = async () => {
      this.queued.delete(operation);
      const state = entry.state;
      const plan = this.plan(entry);
      const { waiting } = plan;
      plan.waiting = false;
      let before = shown(entry);
      // Until the first full exchange ends, a page that opens a link waits for
      // its document. A greeting tells it that the server answers.
      const downloads = !manual(entry) && !this.complete.has(entry);
      const manifest = manifestOf(entry);
      let receivingPages = false;
      let asked = false;
      try {
        let token = await this.credential(entry, check);
        check();
        asked = true;
        // The channel of an earlier session starts with an exchange, which can
        // recover it.
        if (
          downloads &&
          !first &&
          state.state === "disconnected" &&
          !this.reopened.has(entry)
        ) {
          await this.request(entry, "greet", [entry, token]);
          Object.assign(state, { state: "connected", receivingPages: true });
          this.report(entry);
          before = shown(entry);
          check();
        }
        const ask = () =>
          this.request(entry, first ? "greet" : "exchange", [
            entry,
            token,
            this.reopened.has(entry),
          ]);
        let result = await ask();
        // A token can end before a large drive is here.
        while (result?.paused) {
          await this.advance(entry);
          Object.assign(state, {
            ...reached(result),
            lastSuccessUtcMs: Date.now(),
            failureCount: 0,
            requiresAuth: false,
            receivingPages: downloads,
            // The server can send pages and take nothing.
            pushBlocked: result.pushFailures > 0,
            pushFailureCount: result.pushFailures ?? 0,
          });
          if (shown(entry) !== before) this.report(entry);
          before = shown(entry);
          token = await this.credential(entry, check);
          check();
          result = await ask();
        }
        await this.advance(entry);
        if (!first) {
          this.reopened.delete(entry);
          this.complete.add(entry);
          await this.files.exchange(entry, !!token);
        }
        Object.assign(state, {
          ...reached(result),
          lastSuccessUtcMs: Date.now(),
          failureCount: 0,
          requiresAuth: false,
          pushBlocked: false,
          pushFailureCount: 0,
        });
        receivingPages = first && downloads;
        plan.failures = 0;
        plan.waiting ||= first && waiting;
        // The greeting of a slow server can end after `welcome`.
        const next = first && !manual(entry) ? 0 : this.pause(entry);
        this.later(entry, plan.waiting ? this.soon(entry) : next);
        return result;
      } catch (error) {
        plan.waiting ||= waiting;
        // An exchange ends when nothing moves for a while. The next one goes on.
        if (
          downloads &&
          /SyncTimeoutError/.test(error.message) &&
          (await this.advance(entry).catch(() => false))
        ) {
          Object.assign(state, {
            state: "connected",
            lastSuccessUtcMs: Date.now(),
          });
          receivingPages = true;
          this.later(entry, 0);
          throw error;
        }
        // Nobody refused anything, and the next exchange starts from here.
        if (/ExchangeStopped/.test(error.message)) {
          receivingPages = state.receivingPages;
          throw error;
        }
        const known = state.requiresAuth;
        Object.assign(state, {
          state: refuses(error) ? "error" : "disconnected",
          lastError: null,
          lastFailureUtcMs: Date.now(),
          failureCount: state.failureCount + 1,
          requiresAuth: needsAccount(error),
        });
        plan.failures++;
        if (!known && state.requiresAuth) await this.keepWaiting(entry);
        // What the server took or refused before this error.
        if (asked) await this.advance(entry).catch(() => {});
        this.later(
          entry,
          manual(entry) && !plan.waiting
            ? undefined
            : retryDelay(plan.failures, entry.parameters),
        );
        throw error;
      } finally {
        state.receivingPages = receivingPages;
        if (this.active.get(entry.name) === operation)
          this.active.delete(entry.name);
        if (shown(entry) !== before) this.report(entry);
        if (manifestOf(entry) !== manifest) this.changed();
      }
    };
    const operation = (previous ?? Promise.resolve()).then(run, run);
    this.queued.add(operation);
    this.active.set(entry.name, operation);
    return operation;
  }
  async request(entry, method, args) {
    const plan = this.plan(entry);
    plan.asks = true;
    try {
      return await this.host.call("network", "sync." + method, args);
    } finally {
      plan.asks = false;
    }
  }
  async keepWaiting({ name, collectionId, url, filter, options, parameters }) {
    if (!this.separate || this.host.user) return;
    const drive = { name, collectionId, url, filter, options, parameters };
    await waiting
      .keep(this.host.namespace, drive)
      .catch((error) =>
        console.error("The drive has to be added again", error),
      );
  }
  async adopt(msg) {
    return this.ports.attach(msg, empty());
  }
  async op(method, args) {
    const call = (name, values = []) =>
      this.host.call("network", "sync." + name, values);
    switch (method) {
      case "list":
        return this.list();
      case "add": {
        const [
          name,
          collectionId,
          config,
          filter,
          options = {},
          id = crypto.randomUUID(),
        ] = args;
        const again = this.entries.get(name);
        // The user tries once more, for example after the sign-in.
        if (
          again?.state.requiresAuth &&
          !this.complete.has(again) &&
          again.collectionId === collectionId &&
          again.url === new URL(config.parameters.url).href &&
          [undefined, null, again.id].includes(args[5])
        )
          return again;
        if (
          typeof name !== "string" ||
          !name ||
          (id != null && (typeof id !== "string" || !id)) ||
          [...this.entries.values()].some(
            (peer) =>
              peer.name === name ||
              peer.id === name ||
              peer.name === id ||
              peer.id === id,
          )
        )
          throw new Error("Duplicate remote");
        const { url: address, ...settings } = config.parameters;
        const parameters = remoteParameters(settings);
        const url = new URL(address);
        if (url.username || url.password || url.search || url.hash)
          throw new Error("Remote URLs cannot carry secrets");
        await this.permit(url);
        if (this.host.user) this.host.wallet?.peer(url);
        this.host.authorize();
        const { branch } = parseCollection(collectionId);
        const entry = {
          name,
          id: id ?? crypto.randomUUID(),
          collectionId,
          url: url.href,
          filter: filter ?? { branch, scope: [], documentId: [] },
          options: remoteOptions(options),
          parameters,
          state: empty(),
          ...(this.host.wallet && this.host.user
            ? { boundAddress: this.host.user.address }
            : {}),
        };
        await call("register", [entry]);
        this.entries.set(name, entry);
        try {
          await this.save();
        } catch (error) {
          this.entries.delete(name);
          throw error;
        }
        return entry;
      }
      case "remove": {
        const entry = this.lookup(args[0]);
        if (entry.local) return this.ports.remove(entry);
        this.retiring.add(entry);
        try {
          // The exchange can wait for a large file.
          await this.files.cancel(entry);
          await this.finish([entry.name]);
          await this.files.cancel(entry);
          await call("remove", [entry.id]);
          this.entries.delete(entry.name);
          this.later(entry);
          if (this.separate && !this.host.user)
            await waiting.drop(this.host.namespace, [entry.name]);
          return await this.save();
        } finally {
          this.retiring.delete(entry);
          // The remote is still here, and its exchange was stopped.
          if (this.entries.get(entry.name) === entry) this.later(entry, 0);
        }
      }
      case "exchange":
      case "triggerPull":
        return this.exchange(this.lookup(args[0]), true);
      case "bindRemote": {
        const entry = this.lookup(args[0]);
        if (entry.local) throw Error("LocalPeerSessionBound");
        if (args[1] != null && typeof args[1] !== "string")
          throw Error("InvalidAddress");
        if (
          this.host.wallet &&
          args[1]?.toLowerCase() !== this.host.user?.address.toLowerCase()
        )
          throw Error("IdentityMismatch");
        const previous = entry.boundAddress;
        entry.boundAddress = args[1];
        try {
          await this.save();
        } catch (error) {
          entry.boundAddress = previous;
          throw error;
        }
        return;
      }
      case "listHolds":
        return (await call("listHolds", args)).map((hold) => ({
          ...hold,
          heldAtUtcMs: /^\d+$/.test(hold.heldAtUtcMs)
            ? Number(hold.heldAtUtcMs)
            : Date.parse(hold.heldAtUtcMs),
        }));
      case "channels":
        return call("channels");
      case "inspect.remotes":
      case "inspectRemotes":
        return Promise.all(
          Array.from(this.entries.values(), (entry) => this.inspection(entry)),
        );
      case "inspect.remote":
      case "inspectRemote":
        return this.inspection(this.lookup(args[0]));
      case "deadLetters.list": {
        const entry = this.lookup(args[0]);
        const cursor = Number(args[1] ?? 0);
        const limit = Math.min(1000, Math.max(1, args[2] ?? 100));
        if (
          !Number.isSafeInteger(cursor) ||
          cursor < 0 ||
          !Number.isSafeInteger(limit)
        )
          throw Error("InvalidCursor");
        const { deadLetters } = await this.inspect(entry);
        const results = deadLetters
          .reverse()
          .slice(cursor, cursor + limit)
          .map((d) => ({
            ...d,
            id: d.jobId,
            remoteName: entry.name,
            errorMessage: d.error,
            errorSource: "inbox",
            jobDependencies: [],
            // The inspector shows their number.
            operations: Array.from({ length: d.operationCount }, () => ({})),
          }));
        return {
          remoteName: entry.name,
          results,
          ...(cursor + limit < deadLetters.length
            ? { nextCursor: String(cursor + limit) }
            : {}),
        };
      }
      case "repair.resetChannel":
      case "deadLetters.requeue":
      case "deadLetters.clear": {
        const entry = this.lookup(args[0]);
        await requireAdmin(this.host.options, method);
        await this.active.get(entry.name)?.catch(() => {});
        const action =
          method === "repair.resetChannel"
            ? "reset"
            : method === "deadLetters.requeue"
              ? "retry"
              : "clear";
        await call(action, [entry.id, args[1]]);
        if (action !== "clear") await this.exchange(entry);
        return;
      }
      case "setPeerManifest": {
        const entry = this.lookup(args[0]);
        await call("setPeerManifest", [entry.id, args[1]]);
        entry.peer = (await this.inspect(entry)).peer;
        this.changed();
        return;
      }
      case "agreement":
        return call("agreement", args);
      case "peerAgreementBasis":
        return call("basis");
      default:
        throw new Error("UnknownSyncMethod: " + method);
    }
  }
}
