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
import { maxFile } from "./binary.mjs";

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

function peer(network, entry, signal, check) {
  const base = rootFor(entry);
  const inside = (u) =>
    u.origin === base.origin &&
    u.pathname.startsWith(base.pathname + "attachments/");
  const loopback = (u) =>
    ["127.0.0.1", "[::1]", "localhost"].includes(u.hostname);
  const validate = (url, headers) => {
    const u = new URL(url);
    if (
      u.username ||
      u.password ||
      u.hash ||
      !(
        u.protocol === "https:" ||
        (u.protocol === "http:" && loopback(base) && loopback(u))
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
      return fetch(url, {
        ...init,
        signal,
        credentials: "omit",
        redirect: "error",
        referrerPolicy: "no-referrer",
      });
    },
  });
  return { remote, validate };
}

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
    this.controller = new AbortController();
  }
  stop() {
    this.controller.abort();
    this.controller = new AbortController();
    this.reports.clear();
  }
  info() {
    const reports = Array.from(this.reports.values());
    const sum = (k) => reports.reduce((a, b) => a + b[k], 0),
      waiting = sum("pending"),
      failed = sum("failed");
    const active =
      this.enabled &&
      Array.from(this.network.entries.values()).some((e) => !e.local);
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
    const current = this.network.guard(entry);
    const { instance, journal, info } = owner;
    const signal = AbortSignal.any([
      this.controller.signal,
      ...(extra ? [extra] : []),
      AbortSignal.timeout(30000),
    ]);
    const check = () => {
      signal.throwIfAborted();
      current();
      if (
        owner.closed ||
        owner.instance !== instance ||
        owner.journal !== journal
      )
        throw Error("SessionExpiredError");
    };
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
    const { remote, validate } = peer(this.network, entry, signal, check);
    return async (method, documentId, hash, expiresIn) => {
      if (method === "cached")
        return (await binary("stat", hash)) ? "yes" : "no";
      const ref = "attachment://v1:" + hash;
      const grant = () =>
        verify("grant", {
          hash,
          documentId,
          upload: method === "push",
          channel: entry.id,
          url: entry.url,
        });
      await grant();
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
        if (
          header.hash !== hash ||
          header.status !== "available" ||
          !Number.isSafeInteger(header.sizeBytes) ||
          header.sizeBytes < 0 ||
          header.sizeBytes > maxFile
        )
          throw Error("InvalidAttachmentHeader");
        const { body } = await remote.get(ref, { documentId, signal });
        const content = await readAttachment(
          body,
          { signal },
          header.sizeBytes,
        );
        const stored = await verify("receive", { hash, header }, content);
        await grant();
        await binary("store", hash, { header: stored, content });
        return "ok";
      } catch (e) {
        if (method === "push" && e instanceof AttachmentAlreadyExists)
          return "ok";
        if (e instanceof AttachmentPending) return "pending";
        if (e instanceof AttachmentNotFound) return "missing";
        throw e;
      } finally {
        --this.fetching;
      }
    };
  }
  async exchange(entry, authenticated) {
    if (!this.enabled || entry.local) return;
    const instance = this.network.host.instance;
    try {
      const report = await instance.transfer(
        entry.id,
        entry.url,
        authenticated,
        this.mode,
        this.bind(entry),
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
  async request(method, options, hash, signal) {
    if (this.enabled)
      for (const entry of this.network.entries.values()) {
        if (entry.local) continue;
        try {
          const result = await this.bind(entry, signal)(
            method,
            options.documentId,
            hash,
            options.expiresIn,
          );
          if (method === "target" || result === "ok") return result;
        } catch {
          signal.throwIfAborted();
          this.network.host.authorize();
        }
      }
    throw Error("AttachmentNotFound");
  }
}
