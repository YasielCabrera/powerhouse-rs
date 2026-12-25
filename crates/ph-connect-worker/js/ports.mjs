import { PORT_FILES, PortFiles } from "./port-files.mjs";

// Session-owned message ports. Runtime restarts resume an existing channel,
// but the next browser session must obtain a fresh port from the broker.
export class LocalPorts {
  constructor(network) {
    this.network = network;
    this.host = network.host;
    this.links = new Map();
    this.files = new PortFiles(network);
  }
  call(op, ...args) {
    return this.host.call("ports", "sync.port." + op, args);
  }
  async attach(msg, state) {
    const {
      peerId,
      channelName,
      remoteName: name,
      collectionIdKey: collectionId,
      filter,
      port,
    } = msg;
    if (!port?.postMessage) throw Error("MissingLocalPort");
    const parameters = { peerId, channelName };
    if (
      [peerId, channelName, name, collectionId].some(
        (s) => typeof s !== "string" || !s || s.length > 512,
      )
    )
      throw Error("InvalidLocalPeer");
    if (
      this.network.entries.has(name) ||
      [...this.network.entries.values()].some((entry) => entry.id === name) ||
      [...this.links.values()].some(
        ({ entry }) =>
          entry.local.peerId === peerId &&
          entry.local.channelName === channelName,
      )
    )
      throw Error("DuplicateLocalPeer");
    // A broker transfers authority to replicate as the host. A tab flag or
    // peer-provided label cannot opt a project into this capability.
    const spec = structuredClone({
      peerId,
      channelName,
      remoteName: name,
      collectionIdKey: collectionId,
      filter,
      user: this.host.user,
    });
    if (!(await this.host.options.allowLocalPeer?.(spec)))
      throw Error("LocalPeerDenied");
    this.host.authorize();
    const entry = {
      id: crypto.randomUUID(),
      name,
      collectionId,
      filter,
      state,
      local: parameters,
      options: { persistence: "session", sinceTimestampUtcMs: "0" },
    };
    const link = { entry, port, waiting: 0 };
    try {
      const hello = await this.call("open", entry);
      this.links.set(name, link);
      this.network.entries.set(name, entry);
      link.instance = this.host.instance;
      port.onmessage = ({ data }) => {
        link.silent = false;
        if (data?.protocol === PORT_FILES) {
          this.files.receive(link, data);
          return;
        }
        if (link.waiting >= 128) {
          this.disconnect(link);
          return;
        }
        this.run(link, "receive", data);
      };
      port.onmessageerror = () => this.disconnect(link);
      port.addEventListener?.("close", () => this.disconnect(link), {
        once: true,
      });
      this.send(link, hello);
      this.schedule(link);
      this.network.changed();
    } catch (error) {
      if (this.links.get(name) === link) await this.remove(entry);
      throw error;
    }
  }
  send(link, messages) {
    // An earlier version ignores the announcement, and gets no other message
    // about files.
    for (const m of messages)
      link.port.postMessage(
        m.kind === "hello" && this.files.served
          ? { ...m, attachments: PORT_FILES }
          : m,
      );
  }
  // The open link of a peer that sends its files.
  source(entry) {
    const link = this.links.get(entry.name);
    return link?.serves && !link.closed ? link : undefined;
  }
  // A port does not always tell when the other side is gone. A page does not
  // wait for a peer that did not answer, until that peer sends something.
  answers(entry) {
    return Boolean(this.source(entry)) && !this.links.get(entry.name).silent;
  }
  guard(entry) {
    const link = this.links.get(entry.name);
    const { user } = this.host;
    return () => {
      this.host.authorize();
      if (
        !link ||
        link.closed ||
        link.entry !== entry ||
        this.links.get(entry.name) !== link ||
        this.host.user !== user
      )
        throw Error("LocalPortClosed");
    };
  }
  run(link, op, arg) {
    link.waiting++;
    return this.host
      .serial(async () => {
        if (
          link.closed ||
          this.host.closed ||
          this.links.get(link.entry.name) !== link
        )
          return;
        const entry = link.entry;
        try {
          this.host.authorize();
          if (link.instance !== this.host.instance) {
            this.send(link, await this.call("open", entry));
            link.instance = this.host.instance;
          }
          const messages = await this.call(op, entry.id, arg);
          this.send(link, messages);
          if (op === "receive") {
            const changed =
              entry.state.state !== "connected" || arg.kind === "hello";
            entry.state.state = "connected";
            entry.state.lastSuccessUtcMs = Date.now();
            entry.state.failureCount = 0;
            if (arg.kind === "hello") {
              entry.peer = (await this.network.inspect(entry)).peer;
              link.serves = arg.attachments === PORT_FILES;
            }
            if (changed) {
              this.network.report(entry);
              this.network.changed();
            } else await this.network.advance(entry);
          }
        } catch {
          entry.state.failureCount++;
          entry.state.lastFailureUtcMs = Date.now();
          entry.state.state = "error";
          this.network.report(entry);
        }
      })
      .finally(() => link.waiting--);
  }
  schedule(link) {
    if (link.timer || link.closed || this.host.locked) return;
    link.timer = setInterval(() => {
      if (link.waiting || link.closed) return;
      this.run(link, "flush");
      const now = performance.now();
      const interval = this.host.options.interval ?? 3000;
      if (
        !this.source(link.entry) ||
        now - (link.pulled ?? -Infinity) < interval
      )
        return;
      link.pulled = now;
      this.network.files.exchange(link.entry, false);
    }, this.host.options.portInterval ?? 750);
  }
  suspend() {
    this.files.stop();
    for (const link of this.links.values()) {
      clearInterval(link.timer);
      link.timer = null;
    }
  }
  resume() {
    this.files.resume();
    for (const link of this.links.values()) this.schedule(link);
  }
  async request(entry) {
    const link = this.links.get(entry.name);
    if (!link || link.closed) throw Error("LocalPortClosed");
    return this.run(link, "resend");
  }
  disconnect(link) {
    if (link.closed) return;
    clearInterval(link.timer);
    link.closed = true;
    link.port.onmessage = null;
    link.port.close();
    this.files.forget(link);
    this.network.files.cancel(link.entry);
    link.entry.state.state = "disconnected";
    this.network.changed();
  }
  async remove(entry, params) {
    const link = this.links.get(entry.name);
    if (
      !link ||
      (params &&
        (params.channelName !== entry.local.channelName ||
          params.peerId !== entry.local.peerId))
    )
      throw Error("LocalPeerMismatch");
    if (this.host.instance !== link.instance) await this.call("open", entry);
    await this.call("close", entry.id);
    this.links.delete(entry.name);
    this.network.entries.delete(entry.name);
    this.disconnect(link);
    this.network.changed();
  }
  close() {
    for (const link of this.links.values()) {
      this.network.entries.delete(link.entry.name);
      this.disconnect(link);
    }
    this.links.clear();
  }
}
