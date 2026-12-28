// ph-files uses the already authenticated Connect RPC port. No tab receives
// a database handle. Auth and hash checks run in the Rust owner.
export async function binary(owner, session, msg, signal) {
  if (!owner.options.localAttachments) throw Error("LocalAttachmentsDisabled");
  const { method, options, bytes } = msg;
  const { maxBytes } = owner.fileLimits;
  const tooLarge = { error: "UploadTooLarge", limit: maxBytes };
  // A download does not hold up the worker, so the profile can change
  // meanwhile. The content stays in the session that asked for it.
  const { instance, journal } = owner;
  const check = () => {
    owner.authorize();
    signal.throwIfAborted();
    if (owner.instance !== instance || owner.journal !== journal)
      throw Error("SessionExpiredError");
  };
  const verify = async (which, args, content = new Uint8Array()) => {
    check();
    return JSON.parse(
      await instance.attachment(session, which, JSON.stringify(args), content),
    );
  };
  const files = async (op, hash, metadata) => {
    check();
    return journal.binary({
      method: op,
      hash,
      signal,
      validUntil: owner.info.validUntil,
      ...metadata,
    });
  };
  if (method === "reserve") {
    if (options?.sizeBytes > maxBytes) return tooLarge;
    if (
      owner.options.approve &&
      !(await owner.options.approve({
        user: owner.user,
        method: "attachments.reserve",
        args: [options],
        signal,
      }))
    )
      throw Error("SignatureDeclinedError");
    const item = await verify("reserve", options);
    // A guessed hash must not disclose whether another document has a file.
    if (
      item.ref &&
      item.documentId &&
      (await verify("read", item).then(
        () => true,
        () => false,
      ))
    ) {
      // The reservation keeps the file from now on. A search from before it can
      // still remove the file, so the answer waits for that.
      if (await files("stat", item.clientHash, { settled: true })) {
        await verify("finish", { reservationId: item.reservationId });
        return {
          error: "AttachmentAlreadyExists",
          hash: item.clientHash,
          ref: item.ref,
        };
      }
    }
    return { ...item, maxBytes };
  }
  if (method === "renew") return verify("renew", options);
  if (method === "send") {
    if (!(bytes instanceof Uint8Array)) throw Error("InvalidAttachment");
    if (bytes.byteLength > maxBytes) return tooLarge;
    const result = await verify("send", options, bytes);
    if (result.error) return result;
    await files("store", result.hash, {
      header: result.header,
      content: bytes,
    });
    await verify("finish", options);
    return result;
  }
  if (!["stat", "get", "target"].includes(method))
    throw Error("UnknownFileRequest");
  const { hash, reservation } = await verify("read", options);
  if (method === "target") {
    const result = await owner.network.files.request(
      "target",
      options,
      hash,
      signal,
    );
    await verify("read", options);
    return result;
  }
  let record = await files(method, hash);
  if (!record && !reservation && owner.network.files.enabled) {
    await owner.network.files.pull(options, hash, signal, async () => {
      record = await files(method, hash);
      return record;
    });
    record ??= await files(method, hash);
  }
  if (record?.content) await verify("verify", { hash }, record.content);
  await verify("read", options);
  if (record) return record;
  if (reservation)
    return {
      header: {
        hash,
        fileName: reservation.fileName,
        mimeType: reservation.mimeType,
        extension: reservation.extension,
        sizeBytes: reservation.sizeBytes,
        createdAtUtc: reservation.createdAtUtc,
        lastAccessedAtUtc: reservation.createdAtUtc,
        source: "local",
        status: "pending",
        expiresAtUtc: reservation.expiresAtUtc,
      },
    };
  throw Error("AttachmentNotFound");
}
