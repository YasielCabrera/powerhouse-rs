// The Connect toolbar passes a compressed document and JSON variables.
// Parse only in the browser. Never interpolate caller data into HTML.
const phPreset = (() => {
  const params = new URLSearchParams(location.search);
  const plain = { query: params.get("query") || undefined, shouldPersistHeaders:false };
  const encoded = params.get("explorerURLState");
  if (!encoded) return plain;
  const url = new URL(location.href);
  url.searchParams.delete("explorerURLState");
  history.replaceState(null,"",url);
  if (encoded.length > 65536) return plain;
  try {
    const state = JSON.parse(LZString.decompressFromEncodedURIComponent(encoded));
    if (typeof state?.document !== "string" || !state.document) return plain;
    let headers={};
    try { if(state.headers) headers=JSON.parse(state.headers)??{}; } catch {}

    const clean = Object.fromEntries(Object.entries(headers).filter(([key, value]) =>
      typeof value === "string" && /^(authorization|x-[a-z0-9-]+)$/i.test(key)
    ));
    return {
      query: state.document,
      storage:null,
      headers: JSON.stringify(clean),
      variables: typeof state.variables === "string" ? state.variables : undefined,
      shouldPersistHeaders: false,
    };
  } catch {
    return plain;
  }
})();
