// What the tab does when its worker cannot continue. Connect already limits
// the reloads for another build or a damaged store and shows its own banner.
// Every other case must end in a message too, not in an endless reload.
import { showPHModal } from "@powerhousedao/reactor-browser";
import { isFingerprintMismatchReload } from "@powerhousedao/reactor-browser/rpc";
import { showNotice, showProblem } from "./problem.mjs";
import { POISONED } from "../../ph-connect-worker/js/retirement.mjs";

const RECORD = "ph-connect:worker-reloads";
const KEPT = "ph-connect:storage-kept";
const LIMIT = 5;
const QUIET_MS = 60000;
// The refusals of the inspector, Settings and a new drive. Connect only logs
// them.
const refused =
  /^(AdminDeniedError|QueryNotApprovedError|InspectorUnsupportedError|RemoteDenied|RemoteRefusedError)/;
// Connect knows a refused account only by the classes of the TypeScript worker.
const signIn = /^RemoteAccessError/;

function claimReload() {
  try {
    const { count = 0, lastAt = 0 } = JSON.parse(
      sessionStorage.getItem(RECORD) ?? "{}",
    );
    const now = Date.now();
    const next = now - lastAt >= QUIET_MS ? 1 : count + 1;
    if (next > LIMIT) return false;
    sessionStorage.setItem(
      RECORD,
      JSON.stringify({ count: next, lastAt: now }),
    );
    return true;
  } catch {
    return false;
  }
}

// The page reloads after Clear Storage, so the next one says what stayed.
function showKept() {
  try {
    const text = sessionStorage.getItem(KEPT);
    sessionStorage.removeItem(KEPT);
    if (text) showNotice(text);
  } catch {}
}

function clearStorage(router) {
  let confirmed = false;
  return async (element) => {
    if (!confirmed) {
      confirmed = true;
      element.textContent = "Delete all local documents";
      return false;
    }
    await router.request((id) => ({ k: "admin", id, method: "clearStorage" }));
  };
}

// Connects the messages of the Rust worker to the page. `rejected` handles an
// account that the site must verify. Returns a reload that has a limit.
export function guard(router, reload, rejected) {
  let requested = false;
  showKept();
  router.on("storage-kept", ({ text }) => {
    try {
      sessionStorage.setItem(KEPT, text);
    } catch {}
  });
  router.on("boot-error", ({ message, clear }) =>
    showProblem(
      "ph-boot-error",
      [
        "The local workspace did not open. Your documents are still in this browser.",
        message,
        ...(clear
          ? [
              "If this happens again after a retry, you can clear the storage. This deletes all local documents, also the edits that no server has received.",
            ]
          : []),
      ],
      {
        Retry: undefined,
        ...(clear ? { "Clear storage": clearStorage(router) } : {}),
      },
    ),
  );
  router.on("identity-rejected", ({ reason, guest }) => {
    if (guest || !rejected)
      showNotice(
        `This site cannot use your account for local documents, so you continue as a guest (${reason}).`,
      );
    else rejected(reason);
  });
  const request = router.request.bind(router);
  router.request = (...args) => {
    const result = request(...args);
    result.catch((error) => {
      const message = error?.message ?? "";
      if (refused.test(message)) showNotice(message);
      // The dialog for a new drive closes itself first, and any other with it.
      if (signIn.test(message))
        setTimeout(() => showPHModal({ type: "driveAuthRequired" }));
    });
    return result;
  };
  return (reason, ...rest) => {
    const go = () => reload(reason, ...rest);
    if (
      requested ||
      reason === POISONED ||
      isFingerprintMismatchReload(reason) ||
      claimReload()
    ) {
      requested = true;
      return go();
    }
    showProblem(
      "ph-reload-limit",
      ["The workspace reloads again and again, so it stopped.", reason],
      {
        Reload: () => {
          sessionStorage.removeItem(RECORD);
          go();
        },
      },
    );
  };
}
