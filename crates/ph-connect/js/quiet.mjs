// WebKit forgets a service worker when its page leaves between register() and
// the install event. The worker then stays "installing" until the browser
// quits. register(), unregister() and a new tab wait for it without an end, so
// nothing in the site can repair that. People who leave a page do it early, and
// the moment is longer while the page still starts. So the site waits a little.
const TURN = 100;

/** Waits until the page has nothing to do for a second, at most ten seconds. */
export async function quiet() {
  const end = performance.now() + 10000;
  for (let calm = 0; calm < 10 && performance.now() < end;) {
    const from = performance.now();
    await new Promise((resolve) => setTimeout(resolve, TURN));
    calm = performance.now() - from < TURN * 2 ? calm + 1 : 0;
  }
}
