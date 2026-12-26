# Reactor schema

`reactor.graphql` is an unmodified interface snapshot from `packages/reactor-api/src/graphql/reactor/schema.graphql` in Powerhouse commit `9d50bea2271f1350df2ad9ae87afeef76e9be629`. SHA-256 `87b6cc2cc5c15726ef32589195f30564f779993d96598885dfc10be92457582e`. The upstream package declares AGPL-3.0-only. Its license is included alongside the schema.

The Rust service builds its API from this interface at startup. A schema update should keep the original snapshot hash with its source revision, add matching resolver and interop cases, and update the profile only after comparing peer behavior.

The following companion interfaces come from the same revision and license. The TypeScript files contribute the exact contents between GraphQL template delimiters.

| Source | Local copy | SHA-256 of local copy |
|---|---|---|
| `auth/schema.graphql` | `auth.graphql` | `a3b42d1454e0ae89828c3751cf0653f2cbf31530b6a72d583998069aa8f03a24` |
| `system/schema.ts` | `system.graphql` | `de1c9cb7d9717be910c10ba5ebbff977d9c4c3d651234fe7471851f3cda6ca15` |
| `packages/schema.graphql` | `packages.graphql` | `598b719dd5eef2a3bae1354e9003f74473e900b28788b1d37c55bd9bf57db719` |
| `inspection/schema.ts` | `inspection.graphql` | `c2b570ec2af4966351860feea87109274ae33849b63788066d238e92608683bc` |
| `inspection/admin-schema.ts` | `inspection-admin.graphql` | `85583b8c78330d49e2f85b57f3e90090f7b3f0c5da8e4b4e6912fba7d94fe9bb` |

`sync-admin.graphql` has no TypeScript source. It is an addition of the Rust service, mounted with `server.inspectionAdmin`. `failed-transfers.graphql` is also an addition. It extends the interface of `inspection.graphql`, and so does `crashes.graphql`, for a server in a Durable Object.

`identity-admin.graphql` is an addition too. A server with `node.identityStore` `store` serves it to its administrators.
