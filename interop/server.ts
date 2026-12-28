import type { Server } from "node:http";
import { WebSocketServer } from "ws";
import { Kysely } from "kysely";
import { PGlite } from "@electric-sql/pglite";
import { PGliteDialect } from "kysely-pglite-dialect";
import {
  DriveNodeView,
  NodeProcessor,
  type ReactorDriveDatabase,
} from "@powerhousedao/reactor-drive";
import {
  ChannelScheme,
  SyncScopeGate,
  ModelReadGate,
  readDecisionModel,
  DriveCollectionId,
  ReactorBuilder,
  REACTOR_SCHEMA,
  ReactorClientBuilder,
  type DocumentModelSource,
} from "@powerhousedao/reactor";
import {
  AuthorizationPolicy,
  AuthService,
  createAuthFetchMiddleware,
  GraphQLManager,
  ReactorSubgraph,
  createGatewayAdapter,
  createHttpAdapter,
  type GraphQLManagerOptions,
  type IAuthorizationService,
} from "@powerhousedao/reactor-api";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { actionSignerIdentity } from "@powerhousedao/shared/document-model";
import { ConsoleLogger, inspectDocumentModelDefinition } from "document-model";
import { labDrive } from "./drive.ts";
import { Sprint } from "./sprint.ts";
import { ledger } from "./ledger.ts";
import { stored } from "./histories.ts";

// Disposable loopback fixture, with an open host policy. The reactor still
// checks v2 signatures. No access to a user's drives or credentials is needed.
const open: IAuthorizationService = {
  config: {
    policy: AuthorizationPolicy.OPEN,
    admins: [],
    defaultProtection: false,
  },
  isSupremeAdmin: () => true,
  canCreate: () => true,
  canRead: async () => true,
  canWrite: async () => true,
  canManage: async () => true,
  canMutate: async () => true,
};

type Manifests = Parameters<ReactorBuilder["withUpgradeManifests"]>[0];
type Session = {
  keys: Awaited<ReturnType<RenownCryptoBuilder["build"]>>;
  address: string;
  token: (url: string) => Promise<string | undefined>;
  trusted: { address: string; key: string };
  /** Accept the account that each signature names. */
  trustEveryone?: boolean;
  modelGraphs?: boolean;
  indexDrives?: boolean;
};
/** What installed packages add. */
type Packages = {
  scalars: Parameters<GraphQLManager["init"]>[3];
  subgraphs: Parameters<GraphQLManager["registerSubgraphInstance"]>[0][];
};
const DOCUMENT_DRIVE = "powerhouse/document-drive";
async function build(
  scheme: ChannelScheme,
  extra: DocumentModelSource[] = [],
  session?: Session,
  manifests: Manifests = [],
  indexDrives = session?.indexDrives ?? false,
  directory?: string,
) {
  const keys =
    session?.keys ??
    (await new RenownCryptoBuilder()
      .withKeyPairStorage(new MemoryKeyStorage())
      .build());
  const signer = new RenownCryptoSigner(keys, "TypeScript demo", {
    address: session?.address ?? "0xabc",
    networkId: "eip155",
    chainId: 1,
  });
  const logger = new ConsoleLogger(["reactor"]);
  logger.level = "warn";
  const source = new ReactorBuilder()
    .withLogger(logger)
    .withChannelScheme(scheme)
    .withDriveContainerTypes([
      labDrive.definition.model.documentType,
      "powerhouse/reactor-drive",
      DOCUMENT_DRIVE,
    ])
    .withExecutorConfig({ signatureVerification: "enforce" })
    .withDocumentModelSources([
      ...(extra.some(
        (m) =>
          (m as { documentModel?: { global?: { id?: string } } }).documentModel
            ?.global?.id === DOCUMENT_DRIVE,
      )
        ? []
        : [labDrive]),
      Sprint,
      ledger,
      ...extra,
    ]);
  if (manifests.length) source.withUpgradeManifests(manifests);
  if (session)
    source
      .withJwtHandler(session.token)
      .withTrustPolicy({
        async authorizeSigner(signer, key) {
          const { app, user } = actionSignerIdentity(signer);
          if (session.trustEveryone) return app.key === key;
          return (
            app.key === key &&
            session.trusted.key === key &&
            user.networkId === "eip155" &&
            user.chainId === 1 &&
            user.address.toLowerCase() === session.trusted.address.toLowerCase()
          );
        },
      })
      .withExecutorConfig({
        signatureVerification: "enforce",
        featureFlags: {
          documentDecisions: true,
          authEnforcement: true,
          authGroups: true,
          authConditions: true,
          undoV3: true,
        },
      });
  const client = new ReactorClientBuilder()
    .withReactorBuilder(source)
    .withSigner(signer);
  let driveNodes: DriveNodeView | undefined;
  const db =
    indexDrives || directory
      ? new Kysely<unknown>({
          dialect: new PGliteDialect(new PGlite(directory)),
        })
      : undefined;
  if (db) source.withKysely(db as Parameters<ReactorBuilder["withKysely"]>[0]);
  if (db && indexDrives) {
    source.withReadModelFactory(
      async ({
        operationIndex,
        writeCache,
        processorManagerConsistencyTracker,
      }) => {
        const processor = new NodeProcessor(
          db,
          REACTOR_SCHEMA,
          operationIndex,
          writeCache,
          processorManagerConsistencyTracker,
        );
        await processor.init();
        return processor;
      },
    );
    driveNodes = new DriveNodeView(
      db.withSchema(REACTOR_SCHEMA) as Kysely<ReactorDriveDatabase>,
    );
    client.withDriveNodeSource(driveNodes);
  }
  return Object.assign(await client.buildModule(), { driveNodes });
}

async function shutdown(peer: Awaited<ReturnType<typeof build>>) {
  // The sync manager owns poll timers independently of the reactor's database.
  const module = peer.reactorModule!;
  await module.syncModule!.syncManager.shutdown().completed;
  await module.shutdown();
}

export async function startConnect(
  url: string,
  drive: string,
  extra: DocumentModelSource[] = [],
  session?: Session,
  manifests: Manifests = [],
  indexDrives?: boolean,
  // Where to keep the replica. A second start in it resumes the saved channel.
  directory?: string,
) {
  const peer = await build(
    ChannelScheme.CONNECT,
    extra,
    session,
    manifests,
    indexDrives,
    directory,
  );
  const syncManager = peer.reactorModule!.syncModule!.syncManager;
  try {
    const saved = syncManager.list().some((r) => r.meta.name === "switchboard");
    if (!saved)
      await syncManager.add(
        "switchboard",
        DriveCollectionId.forDrive(drive),
        {
          type: "gql",
          parameters: { url, pollIntervalMs: 50, retryBaseDelayMs: 100 },
        },
        // Connect needs the parent relationship to route its writes back to this drive.
        { documentId: [], scope: [], branch: "main" },
      );
    return {
      read: peer.read,
      write: peer.write,
      module: peer.reactorModule!,
      driveNodes: peer.driveNodes,
      operations: (id: string) => stored(peer.reactorModule!.reactor, id),
      channel: () => syncManager.getByName("switchboard").channel,
      close: () => shutdown(peer),
    };
  } catch (error) {
    await shutdown(peer);
    throw error;
  }
}

export async function startServer(
  extra: DocumentModelSource[] = [],
  driveType: string = labDrive.definition.model.documentType,
  session?: Session,
  manifests: Manifests = [],
  indexDrives?: boolean,
  packages?: Packages,
) {
  // Apollo Gateway otherwise enables environment detection and metrics export.
  process.env.APOLLO_TELEMETRY_DISABLED = "true";
  for (const model of [labDrive, Sprint, ledger]) {
    if (inspectDocumentModelDefinition(model).kind !== "structured")
      throw new Error("Lab fixtures require structured code-first definitions");
  }
  const built = await build(
    ChannelScheme.SWITCHBOARD,
    extra,
    session,
    manifests,
    indexDrives,
  );
  const { read, write, reactor } = built;
  const syncManager = built.reactorModule!.syncModule!.syncManager;
  const logger = new ConsoleLogger(["interop"]);
  logger.level = "warn";
  const { adapter: httpAdapter } = await createHttpAdapter("express");
  // The adapter's Fetch requests can outlive a disconnected SSE client.
  // Tie them to this test server so graphql-sse also stops its keepalives.
  const streams = new AbortController();
  const mount = httpAdapter.mount.bind(httpAdapter);
  httpAdapter.mount = (path, handler, options) =>
    mount(
      path,
      path.endsWith("/stream")
        ? (request) =>
            handler(
              new Request(request, {
                signal: AbortSignal.any([request.signal, streams.signal]),
              }),
            )
        : handler,
      options,
    );
  const gatewayAdapter = await createGatewayAdapter("apollo", logger);
  const server = (await httpAdapter.listen(
    0,
    undefined,
    "127.0.0.1",
  )) as Server;
  const address = server.address();
  if (!address || typeof address === "string")
    throw new Error("Expected TCP listener");
  const { port } = address;
  const wsServer = new WebSocketServer({ noServer: true });
  let manager: GraphQLManager | undefined;
  async function close() {
    streams.abort();
    try {
      if (manager) await manager.shutdown();
      else {
        await gatewayAdapter.stop();
        wsServer.close();
      }
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await shutdown(built);
    }
  }
  try {
    let authService: AuthService | undefined;
    let syncServingGate: SyncScopeGate | undefined;
    if (session) {
      const mod = built.reactorModule!;
      if (!("documentView" in mod))
        throw new Error("Expected in-process Reactor");
      const model = readDecisionModel(
        mod.featureFlags,
        mod.documentModelRegistry,
      );
      if (!model) throw new Error("Protected peer requires document decisions");
      syncServingGate = new SyncScopeGate(
        new ModelReadGate(
          model,
          mod.documentView,
          mod.featureFlags.authGroups,
          mod.operationIndex,
          logger,
          { withholdUninitialized: false },
        ),
        mod.documentView,
        logger,
      );
      authService = new AuthService({
        enabled: false,
        resolveIdentity: true,
        admins: [],
        credentialVerificationCacheTtlMs: 0,
        verifyCredential: async ({ address, appId, chainId }) =>
          address.toLowerCase() === session.trusted.address.toLowerCase() &&
          appId === session.trusted.key &&
          chainId === 1,
      });
    }
    manager = new GraphQLManager({
      authService,
      syncServingGate,
      path: "/",
      port,
      httpServer: server,
      wsServer,
      readClient: read,
      driveNodes: built.driveNodes,
      writeClient: write,
      httpAdapter,
      gatewayAdapter,
      syncManager,
      logger,
      authorizationService: open,
      featureFlags: {
        enableDocumentModelSubgraphs: session?.modelGraphs ?? false,
      },
      // Required by GraphQLManager, unused by the reactor subgraph.
      relationalDb: {} as GraphQLManagerOptions["relationalDb"],
      analyticsStore: {} as GraphQLManagerOptions["analyticsStore"],
    });
    await manager.init(
      [ReactorSubgraph],
      authService ? createAuthFetchMiddleware(authService) : undefined,
      undefined,
      packages?.scalars,
    );
    for (const subgraph of packages?.subgraphs ?? [])
      await manager.registerSubgraphInstance(subgraph, "graphql");
    if (packages) await manager.updateRouter();
    const drive = await (await write.createEmpty(driveType)).document();
    const driveId = drive.header.id;
    const url = "http://127.0.0.1:" + port + "/graphql/r";
    async function create(type: string) {
      const handle = await write.createEmpty(type, {
        parentIdentifier: driveId,
      });
      return handle.document();
    }
    return {
      client: built.client,
      read,
      write,
      reactor,
      module: built.reactorModule!,
      driveNodes: built.driveNodes,
      operations: (id: string) => stored(reactor, id),
      syncManager,
      syncServingGate,
      driveId,
      url,
      create,
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}
