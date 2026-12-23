// Files for the peers on local ports. The receiver asks for each block, so a
// slow peer never makes the other one queue more than a block. A worker holds
// at most one file that it sends and one that it receives.

import { STALLED, until } from "./transfer.mjs";

export const PORT_FILES = "ph-files/v1";
const BLOCK = 1024 * 1024;
const RETRY_MS = 250;
const RECHECK_MS = 1000;

export class PortFiles {
  constructor(network) {
    this.network = network;
    this.host = network.host;
    this.jobs = new Set();
    this.turn = Promise.resolve();
    this.asked = new Map();
    this.held = null;
    this.stopped = false;
  }
  // Only a worker that sends its files announces them.
  get served() {
    return this.network.files.mode === "auto";
  }
  post(link, message, transfer = []) {
    if (!link.closed)
      link.port.postMessage({ protocol: PORT_FILES, ...message }, transfer);
  }
  receive(link, message) {
    const { kind, id } = message;
    if (typeof id !== "string" || id.length > 64) return;
    if (kind === "fetch" || kind === "next") {
      const job = this.serve(link, message).finally(() =>
        this.jobs.delete(job),
      );
      this.jobs.add(job);
    } else if (kind === "cancel") {
      if (this.holds(link, id)) this.release();
    } else {
      const question = this.asked.get(link);
      if (question?.id === id) question.resolve(message);
    }
  }

  holds(link, id) {
    return this.held?.link === link && this.held.id === id;
  }
  // A file that a job still reads counts until the job ends.
  release() {
    const { held } = this;
    if (!held) return;
    clearTimeout(held.timer);
    held.content = undefined;
    held.gone = true;
    if (!held.busy) this.held = null;
  }
  async serve(link, { kind, id, hash, documentId, offset }) {
    const answer = (kind, rest, transfer) =>
      this.post(link, { kind, id, ...rest }, transfer);
    if (kind === "fetch") {
      if (this.stopped || this.held) return answer("busy");
      this.held = { link, id, hash, documentId, busy: false };
    } else if (!this.holds(link, id) || this.held.gone)
      return answer("not-found");
    const { held } = this;
    if (held.busy) return;
    held.busy = true;
    clearTimeout(held.timer);
    try {
      if (kind === "fetch") await this.load(held, answer);
      else await this.sendBlock(held, offset, answer);
    } catch {
      // An absent file and a refused one look the same to the peer.
      this.release();
      answer("not-found");
    } finally {
      held.busy = false;
      if (held.gone) this.held = null;
      else
        held.timer = setTimeout(
          () => this.release(),
          this.host.fileLimits.stallMs,
        );
    }
  }
  // The rule for reading a file is that of the document channel.
  async allow(held) {
    const { host } = this;
    const { link, hash, documentId } = held;
    const check = () => {
      host.authorize();
      if (
        !this.served ||
        this.stopped ||
        host.closed ||
        held.gone ||
        link.closed ||
        link.instance !== host.instance
      )
        throw Error("AttachmentNotFound");
    };
    check();
    const options = { channel: link.entry.id, documentId, hash };
    await host.instance.attachment(
      "network",
      "grant",
      JSON.stringify(options),
      new Uint8Array(),
    );
    check();
    held.checked = performance.now();
  }
  async load(held, answer) {
    await this.allow(held);
    const { journal, info } = this.host;
    const item = await journal.binary({
      method: "get",
      hash: held.hash,
      validUntil: info.validUntil,
    });
    await this.allow(held);
    const { header, content } = item;
    held.content = content;
    answer("begin", { header });
    if (!content.length) this.release();
  }
  async sendBlock(held, offset, answer) {
    if (performance.now() - held.checked >= RECHECK_MS) await this.allow(held);
    const { content } = held;
    if (!Number.isSafeInteger(offset) || offset < 0 || offset >= content.length)
      throw Error("InvalidAttachmentBlock");
    const end = Math.min(offset + BLOCK, content.length);
    const bytes = new Uint8Array(content.subarray(offset, end));
    answer("block", { offset, bytes }, [bytes.buffer]);
    if (end === content.length) this.release();
  }

  // Gives the header and the bytes, or why there are none. The caller checks
  // the hash. `inspect` refuses a header before any block arrives.
  async fetch(link, file, { signal, moved, inspect }) {
    const previous = this.turn;
    const turn = Promise.withResolvers();
    this.turn = previous.then(() => turn.promise);
    const id = crypto.randomUUID();
    const ask = (question) =>
      this.ask(link, { id, ...question }, signal, moved);
    let open = false;
    try {
      await until(previous, signal);
      const started = performance.now();
      let reply = await ask({ kind: "fetch", ...file });
      while (reply.kind === "busy") {
        if (performance.now() - started > this.host.fileLimits.stallMs)
          return "pending";
        const pause = new Promise((resolve) => setTimeout(resolve, RETRY_MS));
        await until(pause, signal);
        reply = await ask({ kind: "fetch", ...file });
      }
      if (reply.kind !== "begin") return "missing";
      open = true;
      const { header } = reply;
      inspect(header);
      const content = new Uint8Array(header.sizeBytes);
      let offset = 0;
      while (offset < content.length) {
        const { kind, bytes, ...block } = await ask({ kind: "next", offset });
        if (kind === "not-found") return "missing";
        if (
          kind !== "block" ||
          block.offset !== offset ||
          !(bytes instanceof Uint8Array) ||
          !bytes.length ||
          bytes.length > content.length - offset
        )
          throw Error("InvalidAttachmentBlock");
        content.set(bytes, offset);
        offset += bytes.length;
      }
      open = false;
      return { header, content };
    } finally {
      if (open || signal.aborted) this.post(link, { kind: "cancel", id });
      turn.resolve();
    }
  }
  async ask(link, question, signal, moved) {
    signal.throwIfAborted();
    if (link.closed) throw Error("LocalPortClosed");
    const { promise, resolve, reject } = Promise.withResolvers();
    this.asked.set(link, { id: question.id, resolve, reject });
    try {
      moved();
      this.post(link, question);
      return await until(promise, signal);
    } catch (error) {
      if (error.message === STALLED) link.silent = true;
      throw error;
    } finally {
      this.asked.delete(link);
    }
  }

  // The port is gone, and with it both sides of a transfer.
  forget(link) {
    this.asked.get(link)?.reject(Error("LocalPortClosed"));
    if (this.held?.link === link) this.release();
  }
  stop() {
    this.stopped = true;
    this.release();
  }
  resume() {
    this.stopped = false;
  }
  async settled() {
    await Promise.all(this.jobs);
  }
}
