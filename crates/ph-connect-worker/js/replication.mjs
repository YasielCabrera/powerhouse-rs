// The Rust owner selects allowed references and controls durable transfer
// receipts. JS supplies browser I/O and the official Switchboard client.
// Tickets and authorization headers never enter the shared RPC bus.
import {
  AttachmentAlreadyExists,
  AttachmentNotFound,
  AttachmentPending,
  createRemoteAttachmentService,
} from "@powerhousedao/reactor-attachments/client";
import { readAttachment } from "./attachments.mjs";
import { send, until, watchProgress } from "./transfer.mjs";

const rootFor = (entry) => {
  const url = new URL(entry.url);
  if (
    !/\/graphql(\/r)?\/?$/.test(url.pathname) ||
    url.username ||
    url.password ||
    url.search ||
    url.hash
  )
    throw Error("InvalidAttachmentEndpoint");
  url.pathname = url.pathname.replace(/\/graphql(\/r)?\/?$/, "/");
  return url;
};

function peer(network, entry, signal, check, moved) {
  const base = rootFor(entry);
  const inside = (u) =>
    u.origin === base.origin &&
    u.pathname.startsWith(base.pathname + "attachments/");
  const loopback = (u) =>
    ["127.0.0.1", "[::1]", "localhost"].includes(u.hostname);
  // The browser and the user accepted plain HTTP when they opened the page.
  const plain = globalThis.location?.protocol === "http:";
  const validate = (url, headers) => {
    const u = new URL(url);
    if (
      u.username ||
      u.password ||
      u.hash ||
      !(
        u.protocol === "https:" ||
        (u.protocol === "http:" &&
          ((loopback(base) && loopback(u)) ||
            (plain && u.origin === base.origin)))
      ) ||
      (!inside(u) && new Headers(headers).has("authorization"))
    )
      throw Error("RemoteDenied");
  };
  const remote = createRemoteAttachmentService({
    remoteUrl: base.href.slice(0, -1),
    async jwtHandler(url) {
      if (!inside(new URL(url))) throw Error("RemoteDenied");
      return (await network.credential(entry))?.replace(/^Bearer\s+/i, "");
    },
    async fetchFn(url, init = {}) {
      check();
      validate(url, init.headers);
      return send(url, init, signal, moved);
    },
  });
  return { remote, validate };
}

const tooLarge = (limit) =>
  Error(
    `AttachmentTooLarge: this browser stores files of up to ${limit} bytes`,
  );

export class Transfers {
  constructor(network) {
    this.network = network;
    const { localAttachments, attachmentReplication = "auto" } =
      network.host.options;
    if (!["off", "auto", "download"].includes(attachmentReplication))
      throw Error("InvalidAttachmentReplicationMode");
    this.mode = localAttachments ? attachmentReplication : "off";
    this.enabled = this.mode !== "off";
    this.reports = new Map();
    this.fetching = 0;
    this.running = new Map();
    this.turn = Promise.resolve();
    this.controller = new AbortController();
  }
  // No transfer starts until the network runs again.
  stop() {
    this.controller.abort(Error("SessionExpiredError"));
    this.reports.clear();
  }
  resume() {
    if (this.controller.signal.aborted) this.controller = new AbortController();
  }
  // Waits until no transfer uses the worker session anymore.
  async settled() {
    await Promise.all([...this.running.values()].map(({ done }) => done));
    await this.network.ports.files.settled();
  }
  async cancel(entry) {
    const run = this.running.get(entry);
    run?.controller.abort();
    await run?.done;
    this.reports.delete(entry.id);
  }
  info() {
    const reports = Array.from(this.reports.values());
    const sum = (k) => reports.reduce((a, b) => a + b[k], 0),
      waiting = sum("pending"),
      failed = sum("failed");
    const active =
      this.enabled &&
      Array.from(this.network.entries.values()).some(
        (e) => !e.local || this.network.ports.source(e),
      );
    return {
      hasReplicator: active,
      replicatorRunning: active && !this.network.host.locked,
      backlogScanned: !!reports.length,
      fetching: this.fetching,
      waiting,
      pendingFetches: waiting,
      queued: waiting,
      refsSeen:
        sum("cached") + sum("uploaded") + sum("downloaded") + waiting + failed,
      failed,
      lastError: failed ? "transfer failed" : null,
    };
  }
  // Capture the exact worker session so an account switch cannot move
  // content between databases, even on the last await of a request.
  bind(entry, extra) {
    const owner = this.network.host;
    const { network } = this;
    const current = (entry.local ? network.ports : network).guard(entry);
    const { instance, journal, info } = owner;
    const { maxBytes, stallMs } = owner.fileLimits;
    const ended = [this.controller.signal, ...(extra ? [extra] : [])];
    const check = () => {
      current();
      if (
        owner.closed ||
        owner.instance !== instance ||
        owner.journal !== journal
      )
        throw Error("SessionExpiredError");
    };
    return async (method, documentId, hash, expiresIn) => {
      const progress = watchProgress(stallMs);
      const signal = AbortSignal.any([...ended, progress.signal]);
      const session = { entry, instance, journal, info, maxBytes, signal };
      session.moved = progress.moved;
      // The network has nothing to do while the worker does.
      session.check = () => {
        progress.rest();
        signal.throwIfAborted();
        check();
      };
      try {
        return await this.move(session, method, documentId, hash, expiresIn);
      } finally {
        progress.rest();
      }
    };
  }
  async move(session, method, documentId, hash, expiresIn) {
    const { entry, instance, journal, info, maxBytes } = session;
    const { signal, moved, check } = session;
    const binary = (method, hash, other = {}) => {
      check();
      return journal.binary({
        method,
        hash,
        signal,
        validUntil: info.validUntil,
        ...other,
      });
    };
    const verify = async (method, options, bytes = new Uint8Array()) => {
      check();
      return JSON.parse(
        await instance.attachment(
          "network",
          method,
          JSON.stringify(options),
          bytes,
        ),
      );
    };
    if (method === "cached") return (await binary("stat", hash)) ? "yes" : "no";
    const grant = () =>
      verify("grant", {
        hash,
        documentId,
        upload: method === "push",
        channel: entry.id,
        url: entry.url,
      });
    await grant();
    const inspect = (header) => {
      if (
        header?.hash !== hash ||
        header.status !== "available" ||
        !Number.isSafeInteger(header.sizeBytes) ||
        header.sizeBytes < 0
      )
        throw Error("InvalidAttachmentHeader");
      if (header.sizeBytes > maxBytes) throw tooLarge(maxBytes);
    };
    const receive = async (header, content) => {
      const stored = await verify("receive", { hash, header }, content);
      await grant();
      await binary("store", hash, { header: stored, content });
      return "ok";
    };
    if (entry.local) {
      const link = this.network.ports.source(entry);
      if (method !== "pull" || !link) return "missing";
      ++this.fetching;
      try {
        const file = await this.network.ports.files.fetch(
          link,
          { hash, documentId },
          { signal, moved, inspect },
        );
        if (typeof file === "string") return file;
        return await receive(file.header, file.content);
      } finally {
        --this.fetching;
      }
    }
    const { remote, validate } = peer(
      this.network,
      entry,
      signal,
      check,
      moved,
    );
    const ref = "attachment://v1:" + hash;
    if (method === "target") {
      const value = await remote.getDownloadTarget(ref, {
        documentId,
        signal,
        expiresIn,
      });
      validate(value.url, value.headers);
      // Target information is returned to the editor. Never include an
      // application bearer even if a server synthesizes such a header.
      if (new Headers(value.headers).has("authorization"))
        throw Error("RemoteDenied");
      await grant();
      return value;
    }
    ++this.fetching;
    try {
      if (method === "push") {
        const item = await binary("get", hash);
        if (!item?.content) return "missing";
        const { header, content } = item;
        await verify("verify", { hash }, content);
        const { mimeType, fileName, extension } = header;
        const upload = await remote.reserve({
          mimeType,
          fileName,
          extension,
          documentId,
          sizeBytes: content.length,
          clientHash: hash,
        });
        if (upload.ref !== ref) throw Error("InvalidReservation");
        await grant();
        const stored = await upload.send(
          new Blob([content], { type: mimeType }),
          { signal },
        );
        if (stored.hash !== hash || stored.ref !== ref)
          throw Error("AttachmentIntegrityError");
        return "ok";
      }
      const header = await remote.stat(ref, { documentId });
      if (header.status === "pending") return "pending";
      inspect(header);
      const { body } = await remote.get(ref, { documentId, signal });
      const content = await readAttachment(
        body,
        { signal, onProgress: moved, maxBytes },
        header.sizeBytes,
      );
      return await receive(header, content);
    } catch (e) {
      if (method === "push" && e instanceof AttachmentAlreadyExists)
        return "ok";
      if (e instanceof AttachmentPending) return "pending";
      if (e instanceof AttachmentNotFound) return "missing";
      signal.throwIfAborted();
      throw e;
    } finally {
      --this.fetching;
    }
  }
  // A large file can take longer than one exchange of operations. The
  // operations wait for it once, and then it continues beside them.
  async exchange(entry, authenticated) {
    if (!this.enabled || this.running.has(entry)) return;
    if (this.controller.signal.aborted) return;
    const controller = new AbortController();
    const done = this.reconcile(entry, authenticated, controller.signal);
    this.running.set(entry, { controller, done });
    let timer;
    const wait = new Promise((resolve) => {
      timer = setTimeout(resolve, this.network.host.fileLimits.stallMs);
    });
    done.finally(() => {
      clearTimeout(timer);
      this.running.delete(entry);
    });
    await Promise.race([done, wait]);
  }
  async reconcile(entry, authenticated, signal) {
    const instance = this.network.host.instance;
    try {
      const report = await instance.transfer(
        entry.id,
        entry.url,
        authenticated,
        // A local peer asks for the files that it needs.
        entry.local ? "download" : this.mode,
        this.bind(entry, signal),
      );
      this.reports.set(entry.id, JSON.parse(report));
    } catch {
      // A failed transfer is retried independently of document delivery.
      this.reports.set(entry.id, {
        cached: 0,
        pending: 0,
        failed: 1,
        downloaded: 0,
        uploaded: 0,
      });
    }
  }
  // The page waits for one file at a time, so that the files of several pages
  // are not in memory together.
  // `cached` tells whether an earlier request brought the file.
  async pull(options, hash, signal, cached) {
    const ended = AbortSignal.any([this.controller.signal, signal]);
    const previous = this.turn;
    const turn = Promise.withResolvers();
    this.turn = previous.then(() => turn.promise);
    try {
      await until(previous, ended);
      if (await cached()) return;
      await this.request("pull", options, hash, signal);
    } finally {
      turn.resolve();
    }
  }
  async request(method, options, hash, signal) {
    let reason;
    const { entries, ports } = this.network;
    const servers = [...entries.values()].filter((e) => !e.local);
    // A download target is a URL, which only a server has.
    const local = [...entries.values()].filter(
      (e) => method !== "target" && ports.answers(e),
    );
    if (this.enabled)
      for (const entry of [...local, ...servers]) {
        try {
          const result = await this.bind(entry, signal)(
            method,
            options.documentId,
            hash,
            options.expiresIn,
          );
          if (method === "target" || result === "ok") return result;
        } catch (error) {
          signal.throwIfAborted();
          this.controller.signal.throwIfAborted();
          this.network.host.authorize();
          if (error.message.startsWith("AttachmentTooLarge")) reason = error;
        }
      }
    throw reason ?? Error("AttachmentNotFound");
  }
}
