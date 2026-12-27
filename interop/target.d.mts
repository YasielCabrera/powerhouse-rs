import type { Operation } from "@powerhousedao/shared/document-model";

export function operations(
  query: (text: string, variables: Record<string, unknown>) => Promise<unknown>,
  id: string,
): Promise<Operation[]>;
