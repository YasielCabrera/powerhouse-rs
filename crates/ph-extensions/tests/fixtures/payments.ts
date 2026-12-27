// A union whose types the class form of a subgraph tells apart.
import { Subgraph, type SchemaBuilder } from "@powerhousedao/reactor-api";
import { ph } from "document-model";

const Card = ph.object("Card", { fields: { last4: ph.String() } });
const Transfer = ph.object("Transfer", { fields: { reference: ph.String() } });
const Payment = ph.union("Payment", { members: [Card, Transfer] });
export class Payments extends Subgraph {
  static override readonly subgraphName = "payments";
  static override getSchema(schema: SchemaBuilder<Subgraph>) {
    const payments = [{ last4: "4242" }, { reference: "SEPA-1" }];
    return [
      schema.query("payment", {
        type: ph.ref(Payment),
        resolve: () => payments[0] as never,
      }),
      schema.query("payments", {
        type: ph.list(ph.ref(Payment, { required: true }), { required: true }),
        resolve: () => payments as never,
      }),
      schema.resolveType(Payment, ({ value }) =>
        "last4" in value ? "Card" : "Transfer",
      ),
    ];
  }
}
