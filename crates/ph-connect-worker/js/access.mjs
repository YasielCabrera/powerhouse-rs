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

// The database explorer lists the tables of the TypeScript Reactor with this
// statement. The Rust store does not use that schema, so the answer is empty.
const explorer =
  "SELECT c.table_name, c.column_name, c.data_type, c.is_nullable FROM information_schema.columns c INNER JOIN information_schema.tables t ON c.table_name = t.table_name AND c.table_schema = t.table_schema WHERE c.table_schema = $1 AND t.table_type = 'BASE TABLE' ORDER BY c.table_name, c.ordinal_position";
export const listsReactorTables = (sql, params) =>
  params?.[0] === "reactor" && sql.trim().replace(/\s+/g, " ") === explorer;
