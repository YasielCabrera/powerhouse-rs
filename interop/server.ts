import type { Server } from "node:http";
import { WebSocketServer } from "ws";
import {
  ChannelScheme,
  DriveCollectionId,
  ReactorBuilder,
  ReactorClientBuilder,
  type DocumentModelSource,
} from "@powerhousedao/reactor";
import {
  AuthorizationPolicy,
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
import { ConsoleLogger, inspectDocumentModelDefinition } from "document-model";
import { labDrive } from "./drive.ts";
import { Sprint } from "./sprint.ts";
import { ledger } from "./ledger.ts";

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

async function build(scheme: ChannelScheme, extra: DocumentModelSource[] = []) {
  const keys = await new RenownCryptoBuilder()
    .withKeyPairStorage(new MemoryKeyStorage())
    .build();
  const signer = new RenownCryptoSigner(keys, "TypeScript demo", {
    address: "0xabc",
    networkId: "eip155",
    chainId: 1,
  });
  const logger = new ConsoleLogger(["reactor"]);
  logger.level = "warn";
  const source = new ReactorBuilder()
    .withLogger(logger)
    .withChannelScheme(scheme)
    .withDriveContainerTypes([labDrive.definition.model.documentType])
    .withExecutorConfig({ signatureVerification: "enforce" })
    .withDocumentModelSources([labDrive, Sprint, ledger, ...extra]);
  return new ReactorClientBuilder()
    .withReactorBuilder(source)
    .withSigner(signer)
    .buildModule();
}

async function shutdown(peer: Awaited<ReturnType<typeof build>>) {
  // The sync manager owns poll timers independently of the reactor's database.
  const module = peer.reactorModule!;
  await module.syncModule!.syncManager.shutdown().completed;
  await module.shutdown();
}

export async function startConnect(url: string, drive: string) {
  const peer = await build(ChannelScheme.CONNECT);
  try {
    await peer.reactorModule!.syncModule!.syncManager.add(
      "switchboard",
      DriveCollectionId.forDrive(drive),
      {
        type: "gql",
        parameters: { url, pollIntervalMs: 50, retryBaseDelayMs: 100 },
      },
      // Connect needs the parent relationship to route its writes back to this drive.
      { documentId: [], scope: [], branch: "main" },
    );
    return { read: peer.read, write: peer.write, close: () => shutdown(peer) };
  } catch (error) {
    await shutdown(peer);
    throw error;
  }
}

export async function startServer(extra: DocumentModelSource[] = []) {
  // Apollo Gateway otherwise enables environment detection and metrics export.
  process.env.APOLLO_TELEMETRY_DISABLED = "true";
  for (const model of [labDrive, Sprint, ledger]) {
    if (inspectDocumentModelDefinition(model).kind !== "structured")
      throw new Error("Lab fixtures require structured code-first definitions");
  }
  const built = await build(ChannelScheme.SWITCHBOARD, extra);
  const { read, write, reactor } = built;
  const syncManager = built.reactorModule!.syncModule!.syncManager;
  const logger = new ConsoleLogger(["interop"]);
  logger.level = "warn";
  const { adapter: httpAdapter } = await createHttpAdapter("express");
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
  async function close() {
    await gatewayAdapter.stop();
    wsServer.close();
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await shutdown(built);
  }
  try {
    const manager = new GraphQLManager({
      path: "/",
      port,
      httpServer: server,
      wsServer,
      readClient: read,
      writeClient: write,
      httpAdapter,
      gatewayAdapter,
      syncManager,
      logger,
      authorizationService: open,
      featureFlags: { enableDocumentModelSubgraphs: false },
      // Required by GraphQLManager, unused by the reactor subgraph.
      relationalDb: {} as GraphQLManagerOptions["relationalDb"],
      analyticsStore: {} as GraphQLManagerOptions["analyticsStore"],
    });
    await manager.init([ReactorSubgraph]);
    const drive = await (
      await write.createEmpty(labDrive.definition.model.documentType)
    ).document();
    const driveId = drive.header.id;
    const url = "http://127.0.0.1:" + port + "/graphql/r";
    async function create(type: string) {
      const handle = await write.createEmpty(type, {
        parentIdentifier: driveId,
      });
      return handle.document();
    }
    return { read, write, reactor, syncManager, driveId, url, create, close };
  } catch (error) {
    await close();
    throw error;
  }
}
