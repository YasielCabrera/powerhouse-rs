// Runs before Connect starts, and is a text in the page of the site. Connect
// also takes its Reactor from a link or from an earlier visit. The page of a
// Rust site has no Reactor of its own, and `remote` hides the documents in this
// browser. So only the setting of the site counts, and the choice of **Work
// online**, which leaves a mark. See `localWorkspace` of the worker.
export function siteMode(namespace) {
  const stored = (key) => {
    try {
      return localStorage.getItem(key);
    } catch {
      return null;
    }
  };
  const online = stored("ph-connect:online:" + namespace) !== null;
  const url = new URL(location.href);
  const choices = {
    reactorClient: online ? "remote" : undefined,
    reactorWorker: undefined,
  };
  for (const [key, allowed] of Object.entries(choices)) {
    const linked = url.searchParams.get(key);
    if (linked !== null && linked !== allowed) url.searchParams.delete(key);
    const kept = stored("ph:" + key);
    if (kept !== null && kept !== allowed) localStorage.removeItem("ph:" + key);
  }
  if (url.href !== location.href) history.replaceState(history.state, "", url);
}
