// What the subscriptions of all tabs know of the documents. A subscription must
// notice a change that it did not hear of, and a document that its person may
// not see any more. For that it needs only one line about each document, and all
// subscriptions with the same rights to a branch share these lines.

// As many events can wait. After that the list reads all lines again.
export const eventLimit = 1024;
// Events that come together need one read.
const TOGETHER = 64;

// The stamp moves with every operation of a document.
const line = ({ documentType, slug, revision, lastModifiedAtUtcIso }) => ({
  type: documentType,
  slug,
  stamp: JSON.stringify([slug, revision, lastModifiedAtUtcIso]),
});
const selects = ({ ids, slugs, type }, id, found) =>
  Boolean(found) &&
  (!ids || ids.includes(id)) &&
  (!type || type === found.type) &&
  (!slugs || slugs.includes(found.slug));
const about = (event) => event.key?.documentId ?? event.id;

export class Listings {
  constructor(host) {
    this.host = host;
    this.lists = new Map();
  }
  join(sub) {
    const { branch, subject } = sub.view;
    const view = { branch: branch ?? "main", ...(subject ? { subject } : {}) };
    const key = JSON.stringify(view);
    let list = this.lists.get(key);
    if (!list) {
      list = new Listing(this.host, view, () => this.lists.delete(key));
      this.lists.set(key, list);
    }
    list.join(sub);
    return list;
  }
  update(event) {
    if (["JOB", "SIGNATURE_REFUSED"].includes(event.type)) return;
    for (const list of this.lists.values()) list.update(event);
  }
}

class Listing {
  constructor(host, view, end) {
    Object.assign(this, { host, view, end });
    this.subs = new Set();
    this.lines = new Map();
    this.events = [];
    // The lines have to be read, at the start and when events were lost.
    this.stale = true;
  }
  join(sub) {
    this.subs.add(sub);
    this.work();
  }
  leave(sub) {
    if (this.subs.delete(sub) && !this.subs.size) this.end();
  }
  update(event) {
    if (event.key && event.key.branch !== this.view.branch) return;
    if (event.type === "RESYNC" || this.events.length >= eventLimit) {
      this.stale = true;
      // The subscriptions came before the lines, so nobody knows what they
      // missed.
      this.blind ||= !this.opened;
      this.events = [];
    } else this.events.push(event);
    this.work();
  }
  async work() {
    if (this.working) return;
    this.working = true;
    while (this.subs.size && (this.stale || this.events.length))
      try {
        if (this.stale) await this.reload();
        else await this.follow(this.events.splice(0, TOGETHER));
      } catch (error) {
        for (const sub of [...this.subs]) sub.fail(error);
      }
    this.working = false;
  }
  read(args) {
    return this.host.call("listing", "internal.summaries", [this.view, args]);
  }
  async lookup(ids) {
    const { results } = await this.read({ ids });
    return new Map(results.map((found) => [found.id, line(found)]));
  }
  async reload() {
    this.stale = false;
    const lines = new Map();
    let after = null;
    do {
      const page = await this.read({ after });
      for (const found of page.results) lines.set(found.id, line(found));
      after = page.after;
    } while (after);
    if (this.stale) return;
    // A document that changed during the read can be missing.
    const missing = [...this.lines.keys()].filter((id) => !lines.has(id));
    if (missing.length)
      for (const [id, found] of await this.lookup(missing))
        lines.set(id, found);
    const before = this.lines;
    this.lines = lines;
    const { opened, blind } = this;
    this.opened = true;
    this.blind = false;
    if (!opened && !blind) return;
    const { branch } = this.view;
    const tell = (type, documentId, known) =>
      this.tell({ type, key: { documentId, branch } }, known);
    for (const [id, found] of lines) {
      const known = blind ? found : before.get(id);
      if (!blind && known?.stamp === found.stamp) continue;
      if (!known) this.host.arrived({ documentId: id, branch });
      tell(known ? "UPDATED" : "CREATED", id, known);
    }
    for (const id of missing)
      if (!lines.has(id)) tell("DELETED", id, before.get(id));
    for (const sub of this.subs) sub.recount();
  }
  async follow(events) {
    const now = await this.lookup([...new Set(events.map(about))]);
    for (const event of events) {
      const id = about(event);
      const known = this.lines.get(id);
      const found = now.get(id);
      if (found) this.lines.set(id, found);
      else this.lines.delete(id);
      this.tell(event, known, found);
    }
  }
  tell(event, known, found = this.lines.get(about(event))) {
    const id = about(event);
    for (const sub of this.subs) {
      const had = selects(sub.search, id, known);
      // The search is for the child, and the lines are those of the parent. A
      // tab can also know a deleted document that never had a line here.
      const sure = event.related || event.type === "DELETED";
      if (sure || had || selects(sub.search, id, found)) sub.notice(event, had);
    }
  }
}

// One `sub` of a tab. `project` gives the change as this tab may see it.
export class Subscription {
  constructor(connection, { id, search, view }) {
    this.connection = connection;
    this.id = id;
    this.search = search ?? {};
    this.view = view ?? {};
    // Changes that wait, and whether the tab knows their documents. When too
    // many wait, or the tab stands still, only the documents stay.
    this.missed = new Map();
    // The lines do not say which documents are below a parent.
    if (this.search.parentId) this.children = new Set();
  }
  get active() {
    return this.connection.subs.get(this.id) === this;
  }
  open() {
    this.list = this.connection.host.listings.join(this);
    if (this.children) return this.count();
  }
  close() {
    this.list?.leave(this);
  }
  fail(error) {
    if (this.active) this.connection.fail(this.id, error);
  }
  call(method, args) {
    const { host, session } = this.connection;
    return host.call(session, method, args);
  }
  notice(event, known) {
    if (event.placed && this.connection.processor) return;
    this.connection.notice(this, event, known);
  }
  // Keeps only that the document changed.
  miss(event, known) {
    if (event.related) this.recounts ||= Boolean(this.children);
    else if (!this.missed.has(about(event)))
      this.missed.set(about(event), known);
  }
  holds(event) {
    return !event.related && this.missed.has(about(event));
  }
  // The next document that it missed.
  next() {
    const [entry] = this.missed;
    if (!entry) return;
    const [documentId, known] = entry;
    this.missed.delete(documentId);
    const key = { documentId, branch: this.view.branch ?? "main" };
    return [this, { type: known ? "UPDATED" : "CREATED", key }, known];
  }
  async count() {
    const ids = await this.call("internal.children", [this.search, this.view]);
    for (const id of ids) this.children.add(id);
  }
  // Events about the relationships of the parent were lost.
  recount() {
    if (!this.children) return;
    this.recounts = true;
    this.connection.deliver();
  }
  async compare() {
    this.recounts = false;
    const ids = new Set(
      await this.call("internal.children", [this.search, this.view]),
    );
    for (const id of this.children) if (!ids.has(id)) this.missed.set(id, true);
    for (const id of ids)
      if (!this.children.has(id)) this.missed.set(id, false);
  }
  // Sends this change. False if the tab takes no more messages.
  async project(event, known) {
    const { connection, id, children } = this;
    const documentId = about(event);
    if (children) known = children.has(documentId);
    const args = [event, this.search, this.view];
    const change = await this.call("internal.change", args);
    if (!this.active) return true;
    if (!connection.takes()) return false;
    if (!change) {
      // Evict a stale visible row after loss of access. Never expose a newly
      // hidden identifier or an unauthorized relationship.
      children?.delete(documentId);
      if (known && ["UPDATED", "DELETED"].includes(event.type)) {
        const context = { childId: documentId };
        const gone = { type: "deleted", documents: [], context };
        connection.notify({ k: "event", id, change: gone });
      }
      return true;
    }
    if (change.type === "deleted") {
      children?.delete(change.context.childId);
      if (!known && change.context.purged) return true;
    }
    for (const { header } of change.documents) children?.add(header.id);
    connection.notify({ k: "event", id, change });
    return true;
  }
}
