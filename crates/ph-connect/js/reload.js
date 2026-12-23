// Only `ph-rs run connect --watch` adds this script to a page.
(() => {
  const version = "PH_VERSION";
  const address = document.currentScript.src.replace(/\.js$/, ".txt");
  let leaving = false;
  const reload = () => {
    leaving = true;
    location.reload();
  };
  const check = async () => {
    if (leaving) return;
    // The server can be away for a moment.
    const answer = await fetch(address, { cache: "no-store" }).catch(() => {});
    if (answer?.ok && (await answer.text()) !== version && !leaving) reload();
  };
  // An earlier start without --watch can have left its offline copy here.
  const workers = navigator.serviceWorker;
  if (workers?.controller)
    workers
      .getRegistrations()
      .then((all) => Promise.all(all.map((one) => one.unregister())))
      .then(reload);
  setInterval(check, 1000);
  // A browser slows down the timers of a hidden page.
  document.addEventListener("visibilitychange", check);
})();
