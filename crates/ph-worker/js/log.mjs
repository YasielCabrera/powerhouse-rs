// One JSON object for each entry, in the form of src/log.rs. A text can have
// the pattern of a route, a host or the message of an error, but never a path, a
// query or a header of a request.
const write = (level, target) => (message, fields) =>
  console[level === "info" ? "log" : level](
    JSON.stringify({ ...fields, level, target, message }),
  );

export const error = write("error", "worker");
export const warn = write("warn", "worker");
export const info = write("info", "worker");
const answered = write("info", "ph_worker::request");

/** A request that the Worker in front answered itself since `began`. The object
 * writes the same line for the others. */
export function request(method, route, status, began) {
  const ms = Date.now() - began;
  const fields = { method, route, status, ms };
  answered(`${method} ${route} ${status}`, fields);
}
