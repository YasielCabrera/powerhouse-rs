// The authorization services of TypeScript. Rust decides for the caller of
// the current request. Nothing here is kept for a later request, and code
// that runs for no caller gets an error instead of an answer.
const READABLE = "ph_readable_documents";
function callerAccess() {
  const request = local.getStore();
  const access = request?.active && request.access?.caller;
  if (!access || request.controller.signal.aborted)
    throw new Error(
      "Authorization needs the request of a caller. Setup, processors and code that outlives its request have no rights",
    );
  return access;
}
function accessOf(address) {
  const access = callerAccess();
  const caller = local.getStore().user?.address;
  if ((address || undefined)?.toLowerCase() !== caller?.toLowerCase())
    throw new Error(
      "Authorization answers only for the caller of the current request",
    );
  return access;
}
async function askAccess(method, address, args) {
  accessOf(address);
  return call("access." + method, { ...args, address: address || undefined });
}
// Checks that one request starts together travel in one message. Its answers
// belong to this request only and are not used again.
async function decide(right, address, question) {
  accessOf(address);
  const request = local.getStore();
  let batch = request.checks;
  if (!batch) {
    const items = [];
    const answers = Promise.resolve().then(() => {
      if (request.checks === batch) request.checks = undefined;
      return askAccess("decide", address, { items });
    });
    batch = request.checks = { items, answers };
  }
  const index = batch.items.push({ right, ...question }) - 1;
  if (batch.items.length === 1024) request.checks = undefined;
  return (await batch.answers)[index];
}

const authorizationService = supported("authorizationService", {
  get config() {
    const request = local.getStore();
    const settings = request?.active && request.access?.settings;
    if (!settings)
      throw new Error("authorizationService.config needs a request or a setup");
    return settings;
  },
  isSupremeAdmin: (address) => accessOf(address).supremeAdmin,
  canCreate: (address) => accessOf(address).canCreate,
  canRead: (id, address) => decide("read", address, { id }),
  canWrite: (id, address) => decide("write", address, { id }),
  canManage: (id, address) => decide("manage", address, { id }),
  canMutate: (id, operation, address) =>
    decide("execute", address, { id, operation }),
});

// A filter belongs to its request, or to its subscription. Another request
// that uses it fails, and the rows are asked for again with every query.
const notOfThisRequest = () =>
  new Error("This readable documents filter is not of this request");
function requestKey() {
  callerAccess();
  const { id, stream } = local.getStore();
  return stream === undefined ? "#" + id : "#s" + stream;
}
const filterKey = (address) => (address || "*") + requestKey();
function filter(kind, rows) {
  const key = requestKey();
  return Object.freeze({
    get kind() {
      if (requestKey() !== key) throw notOfThisRequest();
      return kind;
    },
    ...rows,
  });
}
const readableDocuments = supported("readableDocuments", {
  schema: READABLE,
  ready: Promise.resolve(),
  filterFor(address) {
    if (accessOf(address).supremeAdmin) return filter("all");
    if (authorizationService.config.policy !== "DOCUMENT_PERMISSIONS")
      return filter("none");
    return filter("ids", { schema: READABLE, userId: filterKey(address) });
  },
});
const readableTable = new RegExp(
  `"${READABLE}"\\."readable_documents"(?!\\.)(\\s+as\\s+"[^"]+")?`,
  "gi",
);
/** Fill the table that a filter names with the answer for this request. */
async function withReadableDocuments(query) {
  if (!query.sql.includes(`"${READABLE}"`)) return query;
  const address = local.getStore()?.user?.address;
  const key = filterKey(address);
  if (!query.parameters.includes(key)) throw notOfThisRequest();
  const ids = await askAccess("readable", address, {});
  const parameters = [...query.parameters, key, JSON.stringify(ids)];
  const rows = `(select $${parameters.length - 1}::text as user_id, value as document_id from jsonb_array_elements_text($${parameters.length}::jsonb))`;
  const sql = query.sql.replace(
    readableTable,
    (_, alias) => rows + (alias ?? ' as "readable_documents"'),
  );
  return { ...query, sql, parameters };
}
function withAccess(dialect) {
  const createDriver = dialect.createDriver.bind(dialect);
  dialect.createDriver = () => {
    const driver = createDriver();
    const acquire = driver.acquireConnection.bind(driver);
    const known = new WeakSet();
    driver.acquireConnection = async (...args) => {
      const connection = await acquire(...args);
      if (known.has(connection)) return connection;
      known.add(connection);
      const execute = connection.executeQuery.bind(connection);
      const stream = connection.streamQuery.bind(connection);
      connection.executeQuery = async (query, ...rest) =>
        execute(await withReadableDocuments(query), ...rest);
      connection.streamQuery = async function* (query, ...rest) {
        yield* stream(await withReadableDocuments(query), ...rest);
      };
      return connection;
    };
    return driver;
  };
  return dialect;
}

// The caller changes and sees permissions by the rules of the `auth` graph.
function permissions(field, input, changes = false) {
  const address = local.getStore()?.user?.address;
  return askAccess("permissions", address, { field, input, changes });
}
const dated = (entry) => ({
  ...entry,
  createdAt: new Date(entry.createdAt),
  ...(entry.updatedAt ? { updatedAt: new Date(entry.updatedAt) } : {}),
});
const documentPermissionService = supported("documentPermissionService", {
  async getUserDocuments(address) {
    accessOf(address);
    return (await permissions("userDocumentPermissions", {})).map(dated);
  },
  async getUserPermission(documentId, address) {
    const own =
      address?.toLowerCase() === local.getStore()?.user?.address.toLowerCase();
    const entries = own
      ? await documentPermissionService.getUserDocuments(address)
      : await documentPermissionService.getDocumentPermissions(documentId);
    const entry = entries.find(
      (item) =>
        item.documentId === documentId &&
        item.userAddress === address?.toLowerCase(),
    );
    return entry?.permission ?? null;
  },
  getDocumentPermissions: async (documentId) =>
    (await permissions("documentAccess", { documentId })).permissions.map(
      dated,
    ),
  getDocumentProtection: (documentId) =>
    permissions("documentProtection", { documentId }),
  isDocumentProtected: async (documentId) =>
    (await permissions("documentProtection", { documentId })).protected,
  getDocumentOwner: async (documentId) =>
    (await permissions("documentProtection", { documentId })).ownerAddress,
  getOperationUserPermissions: async (documentId, operationType) =>
    (
      await permissions("operationPermissions", { documentId, operationType })
    ).userPermissions.map(dated),
  async setDocumentProtection(documentId, isProtected) {
    const input = { documentId, protected: isProtected };
    await permissions("setDocumentProtection", input, true);
  },
  async grantPermission(documentId, userAddress, permission, grantedBy) {
    accessOf(grantedBy);
    const input = { documentId, userAddress, permission };
    return dated(await permissions("grantDocumentPermission", input, true));
  },
  async revokePermission(documentId, userAddress) {
    const input = { documentId, userAddress };
    await permissions("revokeDocumentPermission", input, true);
  },
  async grantOperationPermission(
    documentId,
    operationType,
    userAddress,
    grantedBy,
  ) {
    accessOf(grantedBy);
    const input = { documentId, operationType, userAddress };
    return dated(await permissions("grantOperationPermission", input, true));
  },
  async revokeOperationPermission(documentId, operationType, userAddress) {
    const input = { documentId, operationType, userAddress };
    await permissions("revokeOperationPermission", input, true);
  },
});
