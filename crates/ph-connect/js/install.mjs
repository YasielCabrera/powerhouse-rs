// A browser can lose the offline copy while it installs it for the first time.
// Every browser gives it up if one file does not arrive, and WebKit also does
// so without a failed file. The registration is gone then, and upstream asks
// for it only once in a visit. So this asks again. Workbox keeps the files that
// it stored, and the next attempt loads only the others.
import { quiet } from "./quiet.mjs";

// After the last one the page waits for the next visit. A site or a network
// can forbid the copy, and each attempt loads the script again.
const PAUSES = [5, 15, 60, 300, 900].map((seconds) => seconds * 1000);
const LOOK = 1000;
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** Waits for the end of an installation: true if the browser has the copy. */
async function stored(registration, registered) {
  let kept;
  const settled = new Promise((resolve) => (kept = resolve));
  // A worker can also remove itself after the installation. That is no loss.
  const follow = ({ installing, waiting, active }) => {
    if (waiting || active) kept(true);
    installing?.addEventListener("statechange", () => {
      if (installing.state !== "redundant") kept(true);
    });
  };
  const look = async () => {
    follow(registration);
    // WebKit does not always send an event when it drops a registration.
    for (;;) {
      const current = await navigator.serviceWorker.getRegistration();
      if (!current) return false;
      // This one is gone, and another tab was faster with the next attempt. The
      // lost one can still say that it installs.
      if (current !== registration) {
        registration = current;
        registered(current);
        follow(current);
      }
      if (await Promise.race([settled, delay(LOOK)])) return true;
    }
  };
  return Promise.race([settled, look()]);
}

/** Registers the offline copy until the browser has it. `registered` gets each
 * registration. It fails if the site does not permit a copy, or after the last
 * attempt. */
export async function install(register, registered, pauses = PAUSES) {
  for (let attempt = 0; ; attempt++) {
    let problem;
    try {
      const registration = await register();
      registered(registration);
      if (await stored(registration, registered)) return;
      problem = Error(
        "The browser lost the offline copy while it installed it",
      );
    } catch (error) {
      problem = error;
    }
    if (problem.name === "SecurityError" || attempt === pauses.length)
      throw problem;
    console.warn("The offline copy is not installed. Trying again.", problem);
    await delay(pauses[attempt]);
    if (!navigator.onLine)
      await new Promise((resolve) =>
        addEventListener("online", resolve, { once: true }),
      );
    await quiet();
  }
}
