// A Reactor Drive of an earlier TypeScript store, for the tests that copy it.
// The browser test loads this file too, and the package of these drives does
// not load there, so the folder actions are written out here.
// Equal times are ordered by the random IDs, so no two actions have the same.
let clock = 0;
export const folderAction = (type, input, scope = "document") => ({
  id: crypto.randomUUID(),
  type,
  scope,
  timestampUtcMs: new Date(
    (clock = Math.max(clock + 1, Date.now())),
  ).toISOString(),
  input,
});

// A Reactor Drive with a chosen ID has the earlier format. It gets a folder in
// another one, a file in it, and a file at the top. Then somebody renames the
// folder and the first file. Such a drive also takes the actions of a Document
// Drive.
// `versions` replaces the versions of its protocols.
export async function writeEarlierReactorDrive(read, write, id, versions) {
  const draft = async (type, name, options) => {
    const document = await read.newDocument(type, options);
    document.header.name = name;
    if (options?.id && versions) document.header.protocolVersions = versions;
    return (await (await write.create(document)).document()).header.id;
  };
  await draft("powerhouse/reactor-drive", "Studio", {
    initialState: { global: { name: "Studio", icon: null } },
    signaturePolicy: "legacy",
    id,
  });
  const change = async (...actions) => {
    await (
      await write.execute(id, "main", actions)
    ).readable;
    while (Date.now() <= clock) await new Promise((go) => setTimeout(go, 1));
  };
  const [outer, inner, removed, deleted] = [
    ...["outer", "inner", "removed", "deleted"],
  ].map((name) => `${id}-${name}`);
  const node = (type, input) => folderAction(type, input, "global");
  const folder = (folderId, name, parentFolderId = null) =>
    folderAction("ADD_FOLDER", { folderId, name, parentFolderId });
  await change(
    node("ADD_FOLDER", { id: outer, name: "Plans", parentFolder: null }),
    node("ADD_FOLDER", { id: deleted, name: "Older", parentFolder: null }),
  );
  await change(
    folder(inner, "Drafts", deleted),
    folder(removed, "Old", deleted),
  );
  const add = async (name, parentFolderId = null) => {
    const documentType = "lab/sprint";
    const file = await draft(documentType, name);
    const metadata = { kind: "file", parentFolderId, documentType };
    await (
      await write.addRelationship(id, file, "drive/child", metadata)
    ).readable;
    return file;
  };
  const file = await add("Sketch", inner);
  const top = await add("Brief");
  await change(
    folderAction("UPDATE_FOLDER", { folderId: inner, name: "Idea" }),
    folderAction("REMOVE_FOLDER", { folderId: removed }),
  );
  await change(
    node("UPDATE_NODE", { id: inner, name: "Ideas" }),
    node("MOVE_NODE", { srcFolder: inner, targetParentFolder: outer }),
    node("DELETE_NODE", { id: deleted }),
  );
  await (
    await write.rename(file, "Final sketch")
  ).readable;
  return {
    ...{ file, top },
    nodes: [
      [top, "Brief", null],
      [file, "Final sketch", inner],
      [inner, "Ideas", outer],
      [outer, "Plans", null],
    ],
  };
}
// The nodes of a drive in an answer of GraphQL, by their names.
export const treeQuery = `query($id:ID!){driveNodes(driveId:$id){results{
  ...on DriveFileNode{id name parentFolder} ...on DriveFolderNode{id name parentFolder}
}}}`;
export const treeOf = ({ driveNodes }) =>
  driveNodes.results
    .map(({ id, name, parentFolder }) => [id, name, parentFolder ?? null])
    .sort((a, b) => (a[1] < b[1] ? -1 : 1));
