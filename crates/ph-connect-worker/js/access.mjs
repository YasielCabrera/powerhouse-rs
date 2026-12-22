// The user of the page can also remove the data of the site in the browser, so
// these need no permission of the project. They are the way out of a profile
// that does not open, so they need no session either.
export const ownControls = ["restart", "clearStorage"];

export async function requireAdmin(options, method) {
  if (!(await options.allowAdmin?.(method)))
    throw new Error(
      `AdminDeniedError: this site does not allow ${method}. Its project can allow it with allowAdmin in worker.mjs.`,
    );
}
