// Messages that need no part of Connect, because it may not have started.
export const button =
  "margin:16px 8px 0 0;background:#154d45;color:white;padding:9px 16px;border-radius:8px;cursor:pointer";
export const surface =
  "border:1px solid #cbd5e1;border-radius:14px;color:#17282c;background:white;font:16px/1.5 system-ui;overflow-wrap:anywhere";

// `actions` maps a button to its work. The page reloads afterwards.
export function showProblem(id, paragraphs, actions) {
  if (document.getElementById(id)) return;
  const dialog = document.createElement("dialog");
  dialog.id = id;
  dialog.style.cssText = `${surface};margin:auto;padding:24px;max-width:min(92vw,440px)`;
  const add = (text) => {
    const element = document.createElement("p");
    element.textContent = text;
    dialog.append(element);
    return element;
  };
  paragraphs.forEach(add);
  const status = add("");
  status.setAttribute("role", "alert");
  for (const [name, run] of Object.entries(actions)) {
    const element = document.createElement("button");
    element.textContent = name;
    element.style.cssText = button;
    element.onclick = async () => {
      element.disabled = true;
      try {
        if ((await run?.(element)) !== false) location.reload();
      } catch (error) {
        status.textContent = String(error?.message ?? error);
      }
      element.disabled = false;
    };
    dialog.append(element);
  }
  document.body.append(dialog);
  dialog.oncancel = (event) => event.preventDefault();
  dialog.showModal();
}

let closing;
export function showNotice(text) {
  const id = "ph-worker-notice";
  let notice = document.getElementById(id);
  if (!notice) {
    notice = document.createElement("div");
    notice.id = id;
    notice.setAttribute("role", "alert");
    notice.style.cssText = `${surface};position:fixed;inset:auto auto 24px 50%;transform:translateX(-50%);margin:0;padding:12px 18px;max-width:min(92vw,560px);z-index:2147483647;pointer-events:auto`;
    // The top layer is above the dialogs of Connect.
    notice.popover = "manual";
    document.body.append(notice);
  }
  notice.textContent = text;
  notice.showPopover?.();
  clearTimeout(closing);
  closing = setTimeout(() => notice.remove(), 12000);
}
