// Asks the worker if this browser has documents of the TypeScript version.
// Connect reads its drives only after the user answered, so that it does not
// first show an empty workspace. The screen is a separate file.
const PARAMETER = "copy-documents";

export function offerCopy(router) {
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
    await showCopy({ call, status, wanted, link, router });
    if (!wanted) return;
    url.searchParams.delete(PARAMETER);
    history.replaceState(history.state, "", url);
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
