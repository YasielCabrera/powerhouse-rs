export function worker(settings?: object): Promise<{
  url: string;
  create(type: string, name?: string, parent?: string): Promise<string>;
  apply(id: string, kind: string, input: object): Promise<unknown>;
  operations(
    id: string,
  ): Promise<import("@powerhousedao/shared/document-model").Operation[]>;
  close(): Promise<void>;
}>;
