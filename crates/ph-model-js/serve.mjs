for await (const line of lines(process.stdin)) {
  let id = 0;
  try {
    const request = JSON.parse(line);
    id = request.id;
    const value = await handle(request);
    output(encode({ id, value }) + "\n");
  } catch (e) {
    output(encodeError(e, { id }) + "\n");
  }
}
