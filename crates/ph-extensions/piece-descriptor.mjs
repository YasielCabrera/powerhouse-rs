// What the workflow editor reads about a piece, in the shape of TypeScript:
// packages/reactor-workflow/src/pieces/activepieces/descriptor.ts and
// unsupported.ts. interop/block-forms.mjs compares the two. A package can hold
// anything, so only a well-formed declaration counts.
const isText = (value) => typeof value === "string" && value !== "";
const stringsIn = (value) => value.filter((entry) => typeof entry === "string");
/** The listed fields that have a valid value. */
const declared = (source, keys, valid) =>
  Object.fromEntries(
    keys.filter((key) => valid(source[key])).map((key) => [key, source[key]]),
  );

// Activepieces and Powerhouse both publish Piece objects with actions() and
// triggers(). Keep callbacks on the JavaScript side.
function pieceBlocks(piece, kind) {
  const key = kind === "action" ? "actions" : "triggers";
  const value = typeof piece[key] === "function" ? piece[key]() : piece[key];
  return Array.isArray(value)
    ? Object.fromEntries(value.map((block) => [block.name, block]))
    : (value ?? {});
}

class UnsupportedPieceFeatureError extends Error {
  name = "UnsupportedPieceFeatureError";
}
const unsupportedFeature = (feature, issue, problem) => ({
  feature,
  issue,
  reason: `${problem ?? feature + " is not supported yet"} (https://github.com/powerhouse-inc/powerhouse/issues/${issue})`,
});
// With several sign-in methods, a piece runs if any one of them does.
function unsupportedAuth(auth) {
  if (Array.isArray(auth)) {
    const reasons = auth.map(unsupportedAuth);
    return reasons.every(Boolean) ? reasons[0] : undefined;
  }
  if (!isRecord(auth)) return undefined;
  if (auth.type === "OAUTH2" && auth.grantType === "client_credentials")
    return unsupportedFeature("OAuth2 client credentials", 3091);
  if (auth.type === "OIDC") return unsupportedFeature("OIDC auth", 3091);
  if (auth.type === "CUSTOM_AUTH" && auth.refresh != null)
    return unsupportedFeature("CustomAuth refresh", 3091);
  return undefined;
}
// The host also refuses a renewal whose cron expression it cannot read.
function unsupportedTrigger({ type, renewConfiguration: renew }) {
  if (type === "MANUAL")
    return unsupportedFeature("TriggerStrategy.MANUAL", 3091);
  const feature = `TriggerStrategy ${String(type)}`;
  if (type === "APP_WEBHOOK")
    return unsupportedFeature(
      feature,
      3081,
      "TriggerStrategy.APP_WEBHOOK (app-level webhooks) is not supported",
    );
  if (!["POLLING", "WEBHOOK"].includes(type))
    return unsupportedFeature(
      feature,
      3091,
      type == null || type === ""
        ? "The trigger declares no strategy"
        : `Unknown trigger strategy ${JSON.stringify(type)}`,
    );
  if (renew == null || renew.strategy === "NONE") return undefined;
  const cron = renew.cronExpression;
  if (renew.strategy === "CRON" && typeof cron === "string") return undefined;
  const problem = !isRecord(renew)
    ? "is not an object"
    : renew.strategy === "CRON"
      ? `cron ${JSON.stringify(cron)} is invalid`
      : `strategy ${String(renew.strategy)} is not supported`;
  return unsupportedFeature(
    "renewConfiguration",
    3090,
    `renewConfiguration ${problem}`,
  );
}

const TRIGGER_HOOKS = [
  "onEnable",
  "onDisable",
  "onRenew",
  "onStart",
  "onHandshake",
];
// createTrigger fills in hooks that a piece leaves out. Calling those is a
// wasted round trip for every run.
const declaredHook = (hook) =>
  typeof hook === "function" &&
  !/^(async\s*)?(\w+|\([^)]*\))\s*=>\s*(Promise\.resolve\(\)|\{\s*\})$/.test(
    Function.prototype.toString.call(hook),
  );
// Its onStart that does nothing, as written or compiled to __awaiter or
// __async.
const NOOP_HEAD = /^(?:async)?(?:function[\w$]*)?\(\)(?:=>)?/;
const DOWNLEVELED =
  /^\{?(?:return)?(?:__awaiter|__async)\(this,[^{]*function\*\(\)(\{.*\})\);?\}?$/;
const NOOP_BODY =
  /^\{?(?:return)?(?:await|yield)?(?:Promise\.resolve\(\))?;?\}?$/;
function declaresOnStart(hook) {
  if (typeof hook !== "function") return false;
  if (hook.length > 0) return true;
  const source = Function.prototype.toString.call(hook).replace(/\s+/g, "");
  const head = NOOP_HEAD.exec(source);
  if (!head) return true;
  const body = source.slice(head[0].length);
  return !NOOP_BODY.test(DOWNLEVELED.exec(body)?.[1] ?? body);
}

function describeOption(option) {
  const { label, value } = option;
  return { label, value, ...declared(option, ["description", "icon"], isText) };
}
function describeHints(prop) {
  const hints = {
    ...declared(prop, ["width"], (v) => v === "half" || v === "full"),
    ...declared(prop, ["icon", "variant", "display", "formatProperty"], isText),
    ...declared(prop, ["min", "max", "step"], Number.isFinite),
    ...declared(prop, ["refreshOnSearch"], (v) => v === true),
    ...declared(prop, ["emptyChoice"], isText),
  };
  const reveals = Array.isArray(prop.reveals) ? stringsIn(prop.reveals) : [];
  if (reveals.length > 0) hints.reveals = reveals;
  const { prop: sibling, oneOf } = prop.showWhen ?? {};
  if (typeof sibling === "string" && Array.isArray(oneOf))
    hints.showWhen = { prop: sibling, oneOf };
  return hints;
}
function describeProperty(name, prop, resolver) {
  const { options, refreshers } = prop;
  const dynamic =
    typeof options === "function" || typeof prop.props === "function";
  const described = {
    name,
    displayName: prop.displayName ?? name,
    type: prop.type ?? "UNKNOWN",
    required: prop.required ?? false,
    hasDynamicResolver: dynamic,
    ...declared(prop, ["description", "placeholder"], isText),
    ...declared(prop, ["defaultValue"], (v) => v !== undefined),
    ...declared(prop, ["advanced"], (v) => v === true),
    ...(dynamic && resolver ? { dynamicResolverId: resolver + name } : {}),
    ...(dynamic && Array.isArray(refreshers)
      ? { refreshers: stringsIn(refreshers) }
      : {}),
    ...describeHints(prop),
  };
  if (isRecord(options) && Array.isArray(options.options)) {
    described.staticOptions = options.options
      .filter(isRecord)
      .map(describeOption);
    if (options.disabled === true) described.staticDisabled = true;
    if (typeof options.placeholder === "string")
      described.staticPlaceholder = options.placeholder;
  }
  const nested = describeProperties(prop.properties);
  if (nested.length > 0) described.properties = nested;
  return described;
}
function describeProperties(props, resolver) {
  if (!props || typeof props !== "object") return [];
  return Object.entries(props)
    .filter(([, prop]) => prop !== null && typeof prop === "object")
    .map(([name, prop]) => describeProperty(name, prop, resolver));
}
function describeGroups(groups) {
  if (!Array.isArray(groups)) return undefined;
  const described = groups
    .filter(isRecord)
    .filter(
      ({ key, display, props }) =>
        typeof key === "string" &&
        typeof display === "string" &&
        Array.isArray(props),
    )
    .map(({ key, display, props, ...group }) => ({
      key,
      display,
      ...declared(group, ["label", "description", "icon"], Boolean),
      props: stringsIn(props),
    }));
  return described.length > 0 ? described : undefined;
}

function describeOAuth2(auth) {
  const { authUrl, tokenUrl, scope } = auth;
  if (typeof authUrl !== "string" || typeof tokenUrl !== "string")
    return undefined;
  const extra = Object.entries(auth.extra ?? {}).filter(
    ([, value]) => typeof value === "string",
  );
  return {
    authUrl,
    tokenUrl,
    scope: Array.isArray(scope) ? stringsIn(scope) : [],
    ...declared(auth, ["prompt", "grantType"], (v) => typeof v === "string"),
    ...declared(auth, ["pkce"], (v) => typeof v === "boolean"),
    ...declared(auth, ["pkceMethod"], (v) => ["plain", "S256"].includes(v)),
    ...declared(auth, ["authorizationMethod"], (v) =>
      ["HEADER", "BODY"].includes(v),
    ),
    ...(extra.length > 0 ? { extra: Object.fromEntries(extra) } : {}),
  };
}
function describeAuth(auth) {
  if (Array.isArray(auth)) {
    const methods = auth.map(describeAuth).filter(Boolean);
    return methods.length > 0 ? methods : undefined;
  }
  if (!auth || typeof auth !== "object") return undefined;
  const { type, displayName, description, required } = auth;
  // Fields to ask for. A DYNAMIC prop would have a function here.
  const props =
    typeof auth.props === "object" ? describeProperties(auth.props) : [];
  return {
    type: type ?? "UNKNOWN",
    displayName,
    description,
    required,
    ...(props.length > 0 ? { props } : {}),
    oauth2: type === "OAUTH2" ? describeOAuth2(auth) : undefined,
    unsupported: unsupportedAuth(auth),
  };
}

function declaredRetry(retry, handling) {
  if (Number.isInteger(retry?.maxAttempts) && retry.maxAttempts >= 1)
    return {
      maxAttempts: retry.maxAttempts,
      ...declared(retry, ["backoff"], (v) =>
        ["FIXED", "EXPONENTIAL"].includes(v),
      ),
      ...declared(
        retry,
        ["initialDelaySeconds", "maxDelaySeconds"],
        Number.isFinite,
      ),
      ...(Array.isArray(retry.retryOn)
        ? { retryOn: stringsIn(retry.retryOn) }
        : {}),
    };
  return handling?.retryOnFailure?.defaultValue === true
    ? { maxAttempts: 3 }
    : undefined;
}
/** `undefined` fields do not reach the host, because JSON leaves them out. */
function describePiece(piece, { name: packageName, version }) {
  const id = `activepieces:${packageName}`;
  const describe = (kind, own) =>
    Object.entries(pieceBlocks(piece, kind)).map(([name, block]) => {
      const { requireReactor, displayName = name, outputSchema } = block;
      if (!name || typeof block.run !== "function")
        throw Error("Invalid " + kind + " block");
      if (requireReactor && !["read", "write"].includes(requireReactor))
        throw Error("Invalid Reactor declaration");
      return {
        name,
        displayName,
        description: block.description,
        requireAuth: block.requireAuth ?? false,
        requireReactor: requireReactor || undefined,
        props: describeProperties(block.props, `${id}#${name}.`),
        propertyGroups: describeGroups(block.propertyGroups),
        outputSchema,
        ...own(block),
      };
    });
  const actions = describe("action", (action) => ({
    ports: ["next", "error"],
    ...declared(
      action,
      ["defaultTimeoutSeconds"],
      (v) => Number.isFinite(v) && v > 0,
    ),
    defaultRetry: declaredRetry(
      action.defaultRetry,
      action.errorHandlingOptions,
    ),
    audience: action.audience,
    ...declared(action, ["classification"], (v) => typeof v === "string"),
    errorHandlingOptions: action.errorHandlingOptions,
  }));
  const triggers = describe("trigger", (trigger) => {
    const { strategy, paramName } = trigger.handshakeConfiguration ?? {};
    const { strategy: renews, cronExpression } =
      trigger.renewConfiguration ?? {};
    const sampleData = trigger.sampleData ?? undefined;
    return {
      ports: ["next"],
      strategy: trigger.type ?? "UNKNOWN",
      testStrategy: trigger.testStrategy,
      ...declared(trigger, ["display"], isText),
      hasSampleData: sampleData !== undefined,
      sampleData,
      handshake:
        strategy && strategy !== "NONE" ? { strategy, paramName } : undefined,
      renew:
        renews === "CRON" && typeof cronExpression === "string"
          ? { strategy: renews, cronExpression }
          : undefined,
      onStart: declaresOnStart(trigger.onStart) || undefined,
      unsupported: unsupportedTrigger(trigger),
    };
  });
  if (!actions.length && !triggers.length)
    throw Error("A workflow piece has no actions or triggers");
  const descriptor = {
    id,
    source: { packageName, version },
    ...declared(
      piece,
      [
        "displayName",
        "description",
        "logoUrl",
        "categories",
        "minimumSupportedRelease",
        "maximumSupportedRelease",
      ],
      (v) => v != null,
    ),
    ...declared(piece, ["deprecated"], (v) => v === true),
    actions,
    triggers,
    auth: describeAuth(piece.auth),
    unsupported: unsupportedAuth(piece.auth),
  };
  const hooks = Object.entries(pieceBlocks(piece, "trigger")).map(
    ([name, trigger]) => [
      name,
      TRIGGER_HOOKS.filter((hook) => declaredHook(trigger[hook])),
    ],
  );
  // The host needs the hooks. The editor gets the descriptor as it is.
  return { descriptor, hooks: Object.fromEntries(hooks) };
}
