// Reads the messages of a host, which are lines of JSON. `node:readline` also
// ends a line at a carriage return, U+2028 and U+2029, and a text in JSON can
// contain the last two. Each program of a host starts with this file.
function lineSplitter() {
  let parts = [];
  return (chunk) => {
    const [rest, ...next] = chunk.split("\n");
    parts.push(rest);
    return next.map((part) => {
      const line = parts.join("");
      parts = [part];
      return line;
    });
  };
}
/** Read one line after another, when the reader asks for it. */
async function* lines(input) {
  const split = lineSplitter();
  for await (const chunk of input.setEncoding("utf8")) yield* split(chunk);
}
/** Give each line to `line` at once. `end` runs after the last one. The answer
 * stops the reading. */
function readLines(input, line, end = () => {}) {
  const split = lineSplitter();
  const read = (chunk) => split(chunk).forEach(line);
  input.setEncoding("utf8").on("data", read).once("end", end);
  return () => {
    input.off("data", read).off("end", end).pause();
  };
}
export { lines, readLines };
