// Fill a PostgreSQL database with a document as the TypeScript Switchboard
// does. Usage: node interop/postgres-store.mjs <empty database URL>
import { ReactorBuilder, ReactorClientBuilder } from "@powerhousedao/reactor";
import {
  MemoryKeyStorage,
  RenownCryptoBuilder,
  RenownCryptoSigner,
} from "@renown/sdk/node";
import { Kysely, PostgresDialect } from "kysely";
import pg from "pg";
import { ledger } from "./ledger.ts";

const pool = new pg.Pool({ connectionString: process.argv[2] });
const db = new Kysely({ dialect: new PostgresDialect({ pool }) });
const keys = await new RenownCryptoBuilder()
  .withKeyPairStorage(new MemoryKeyStorage())
  .build();
const user = { address: "0xabc", networkId: "eip155", chainId: 1 };
const module = await new ReactorClientBuilder()
  .withReactorBuilder(
    new ReactorBuilder().withDocumentModelSources([ledger]).withKysely(db),
  )
  .withSigner(new RenownCryptoSigner(keys, "Fixture", user))
  .buildModule();
const type = ledger.documentModel.global.id;
const { header } = await module.client.createEmpty(type);
console.log(header.id);
// The reactor keeps timers, and this database needs no clean end.
process.exit(0);
