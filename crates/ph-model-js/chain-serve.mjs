for await (const line of lines(process.stdin)) {
  const send = (text) => output(text + "\n");
  let id = 0;
  try {
    const request = JSON.parse(line);
    id = request.id;
    if (request.steps) chain(request, bridge.call, send);
    else send(encode({ id, value: await handle(request) }));
  } catch (e) {
    send(encodeError(e, { id }));
  }
}
