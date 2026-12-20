// Change this import to bundle another compatible TypeScript module.
import { Sprint } from "./sprint.ts";
import { openModel } from "./host.ts";

const host = openModel(Sprint);
export const definition = JSON.stringify(host.definition);
export const step = host.step;
