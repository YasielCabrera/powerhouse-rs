// Asks the worker if this browser has documents of the TypeScript version.
// Connect reads its drives only after the user answered, so that it does not
// first show an empty workspace. The screen is a separate file.
const PARAMETER = "copy-documents";

export function offerCopy(router, reload) {
  const request = router.request.bind(router);
  const url = new URL(location.href);
  const wanted = url.searchParams.has(PARAMETER);
  const ask = async () => {
    const call = (method) =>
      request((id) => ({ k: "ph-copy", id, method, args: [] }));
    const status = await call("status");
    if (!status.offered && !wanted) return;
    const { showCopy } = await import("./copy-screen.mjs");
    const page = import.meta.env.BASE_URL + "?" + PARAMETER;
    const link = new URL(page, location.href).href;
    // WebKit can end the worker together with another tab. This page then gets
    // no more answers, but it gets the lock of that worker.
    const shown = new AbortController();
    let ended = false;
    let reported = false;
    const next = () => reload("The worker of the copy ended.");
    navigator.locks
      .request(status.alive, { signal: shown.signal }, () => {
        ended = true;
        // Only this page has the report, so the user reads it first.
        if (!reported) next();
      })
      .catch(() => {});
    const onReport = () => (reported = true);
    await showCopy({ call, status, wanted, link, router, onReport });
    shown.abort();
    if (wanted) {
      url.searchParams.delete(PARAMETER);
      history.replaceState(history.state, "", url);
    }
    if (ended) next();
  };
  // A worker that did not start reports that itself.
  const answered = ask()
    .catch((error) => console.error("Copy of earlier documents", error))
    .finally(() => (router.request = request));
  router.request = async (build, options) => {
    // The controls of the worker must work also when it cannot open its store.
    if (build("").k !== "admin") await answered;
    return request(build, options);
  };
}
