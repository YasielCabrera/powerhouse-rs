// A package for tables.mjs. Its subgraph runs each SQL that a test sends, as a
// hostile package could do.
import type { IReactorProcessorHostModuleBase } from "@powerhousedao/reactor";
import type { IRelationalDb } from "@powerhousedao/shared/processors";
import type { PHDocumentHeader } from "document-model";
import { sql, type Kysely } from "kysely";

type Tables = {
  counts: { ordinal: number; document: string };
  totals: { id: string; count: number };
};

/** Gives the rows as JSON, or the message of the error. */
async function rows(db: Kysely<any>, text: string) {
  try {
    const answer = await sql.raw(text).execute(db);
    return JSON.stringify(answer.rows);
  } catch (error) {
    return "ERROR " + (error as Error).message;
  }
}
const text = "(text: String!): String!";
export const Probe = ({ relationalDb }: { relationalDb: IRelationalDb }) => {
  const open = () => relationalDb.createNamespace<Tables>("probe");
  return {
    name: "probe",
    sdl: `type Query { probe${text} several${text} values: String! }`,
    resolvers: {
      Query: {
        probe: async (_: unknown, { text }: { text: string }) =>
          rows(await open(), text),
        /** The statements of a list, in one transaction. */
        several: async (_: unknown, { text }: { text: string }) => {
          const db = await open();
          try {
            return await db.transaction().execute(async (trx) => {
              const all = [];
              for (const part of JSON.parse(text) as string[])
                all.push(JSON.parse(await rowsOf(trx, part)));
              return JSON.stringify(all);
            });
          } catch (error) {
            return "ERROR " + (error as Error).message;
          }
        },
        /** The classes of values, which are the ones of `pg`. */
        values: async () => {
          const query = sql<Record<string, unknown>>`select count(*) as count,
            timestamptz '2026-01-02T03:04:05Z' as at, decode('0102', 'hex') as bytes,
            ${JSON.stringify({ a: [1] })}::jsonb as json, ${[1, 2]}::int[] as list,
            1.5::float8 as real, 1.5::numeric as exact, null as nothing,
            ${Buffer.from([3])}::bytea as sent, ${new Date(0)}::timestamptz as start,
            interval '1 day 2 hours' as span`;
          const [row] = (await query.execute(await open())).rows;
          return JSON.stringify(
            Object.entries(row).map(([name, value]) => [
              name,
              value === null ? "null" : Object(value).constructor.name,
              value,
            ]),
          );
        },
      },
    },
  };
};
async function rowsOf(db: Kysely<any>, text: string) {
  return JSON.stringify((await sql.raw(text).execute(db)).rows);
}

/** Counts each operation twice: with one row, and in a sum. */
const counter =
  (id: string, namespace: string) =>
  async ({ relationalDb }: IReactorProcessorHostModuleBase) => {
    const db = await relationalDb.createNamespace<Tables>(namespace);
    const { schema } = db;
    const [row, sum] = ["counts", "totals"].map((name) =>
      schema.createTable(name).ifNotExists(),
    );
    await row
      .addColumn("ordinal", "integer", (c) => c.notNull())
      .addColumn("document", "text", (c) => c.notNull())
      .execute();
    await sum
      .addColumn("id", "text", (c) => c.primaryKey())
      .addColumn("count", "integer", (c) => c.notNull())
      .execute();
    // A sequence also counts what a transaction takes back.
    const conflicts = sql.raw(`conflicts_${id}`);
    await sql`create sequence if not exists ${conflicts}`.execute(db);
    return async (drive: PHDocumentHeader) => [
      {
        id,
        filter: { documentType: ["lab/sprint"], scope: ["global"] },
        processor: {
          async onDisconnect() {},
          async clear() {
            await db.deleteFrom("counts").execute();
            await db.deleteFrom("totals").execute();
          },
          async onOperations(
            operations: {
              operation: { action: { input: unknown } };
              context: { ordinal: number; documentId: string };
            }[],
          ) {
            const reading = db.transaction().setAccessMode("read only");
            await reading.execute((trx) =>
              trx.selectFrom("totals").selectAll().execute(),
            );
            for (const { operation, context } of operations) {
              const { ordinal, documentId: document } = context;
              await db
                .insertInto("counts")
                .values({ ordinal, document })
                .execute();
              const { name } = operation.action.input as { name: string };
              // As if another transaction was in the way for the first time,
              // and not again after a new start.
              if (name === "conflict")
                await sql`do $$ begin if nextval('${conflicts}') = 1 then
                  raise exception 'again' using errcode = '40001';
                  end if; end $$`.execute(db);
              await db.transaction().execute((trx) =>
                trx
                  .insertInto("totals")
                  .values({ id: drive.id, count: 1 })
                  .onConflict((c) =>
                    c
                      .column("id")
                      .doUpdateSet({ count: sql`totals.count + 1` }),
                  )
                  .execute(),
              );
            }
          },
        },
      },
    ];
  };
export const first = counter("first", "first");
export const second = counter("second", "second");
