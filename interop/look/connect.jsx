// The controls of Connect at the same places as in the native example `look`.
import { Icon, Modal, PowerhouseButton } from "@powerhousedao/design-system";
import {
  ConnectConfirmationModal,
  ConnectDropdownMenu,
  ConnectSelect,
  ConnectTooltip,
  ConnectTooltipProvider,
  DocumentStateViewer,
  DocumentTimeline,
  DocumentToolbar,
  DriveAuthGate,
  FormInput,
  ModalButton,
  PackageManager,
  TabContent,
  Tabs,
  ThemeSwitch,
  Toggle,
  InspectorModal,
} from "@powerhousedao/design-system/connect";
import {
  ToastContainer,
  toast,
} from "@powerhousedao/design-system/connect/toast";
import { Checkbox, Input } from "@powerhousedao/design-system/ui";
import * as lucide from "lucide-react";
import { useEffect } from "react";
import { createRoot } from "react-dom/client";

const At = ({ x, y, width, id, children }) => (
  <div id={id} style={{ position: "absolute", left: x, top: y, width }}>
    {children}
  </div>
);
const items = ["Private", "Public", "Team"].map((value) => ({ value }));
const nothing = () => {};
const menu = [
  { id: "rename", label: "Rename", icon: "Pencil" },
  { id: "duplicate", label: "Duplicate", icon: "Duplicated" },
  {
    id: "delete",
    label: "Delete",
    icon: "Trash",
    className: "text-destructive",
  },
].map(({ icon, ...item }) => ({
  ...item,
  icon: <Icon name={icon} size={16} />,
}));

function Controls() {
  useEffect(() => {
    toast("Document exported successfully", {
      type: "connect-success",
      autoClose: false,
    });
  }, []);
  const color = ["dark", "light", "red", "blue"];
  const rows = [
    [24, "medium"],
    [88, "small"],
  ];
  return (
    <ConnectTooltipProvider>
      {rows.flatMap(([y, size]) =>
        color.flatMap((color, i) =>
          [0, 540].map((offset) => (
            <At key={size + color + offset} x={24 + 130 * i + offset} y={y}>
              <PowerhouseButton color={color} size={size} disabled={offset > 0}>
                Button
              </PowerhouseButton>
            </At>
          )),
        ),
      )}
      {[
        [24, "cancel", "Cancel"],
        [206, "confirm", "Create"],
        [388, "confirm", "Create"],
      ].map(([x, variant, text]) => (
        <At key={x} x={x} y={140} width={170}>
          <div className="flex">
            <ModalButton variant={variant} disabled={x === 388}>
              {text}
            </ModalButton>
          </div>
        </At>
      ))}
      <At x={24} y={212} width={300}>
        <FormInput defaultValue="Product studio" />
      </At>
      <At x={340} y={212} width={300}>
        <FormInput icon={<Icon name="Hdd" />} placeholder="Drive name" />
      </At>
      <At x={656} y={212} width={300}>
        <FormInput defaultValue="Product studio" errorMessage="Enter a name" />
      </At>
      <At x={24} y={300} width={300}>
        <Input defaultValue="Product studio" />
      </At>
      <At x={340} y={300} width={300}>
        <Input placeholder="Drive name" />
      </At>
      {["closed", "open"].map((id, i) => (
        <At key={id} id={id} x={24 + 386 * i} y={360} width={362}>
          <ConnectSelect
            id={"select-" + id}
            items={items}
            value="Private"
            onChange={nothing}
          />
        </At>
      ))}
      {[
        [false, true],
        [true, true],
        [false, false],
        [true, false],
      ].map(([on, enabled], i) => (
        <div key={i}>
          {enabled && (
            <At x={24 + 130 * i} y={540}>
              <Toggle id={"toggle" + i} defaultChecked={on} />
            </At>
          )}
          <At x={24 + 130 * i} y={584} width={120}>
            <Checkbox
              name={"check" + i}
              label="Offline"
              value={on}
              disabled={!enabled}
              onChange={nothing}
            />
          </At>
        </div>
      ))}
      <At x={24} y={624} width={420}>
        <Tabs defaultValue="Drives">
          <TabContent label="Drives" />
          <TabContent label="Documents" />
          <TabContent label="Packages" />
        </Tabs>
      </At>
      <At x={468} y={624}>
        <ThemeSwitch horizontal />
      </At>
      <ConnectTooltip open content="Create a new drive">
        <i id="tooltip" />
      </ConnectTooltip>
      <ConnectDropdownMenu open items={menu} onItemClick={nothing}>
        <i id="menu" />
      </ConnectDropdownMenu>
      <ToastContainer position="bottom-right" />
    </ConnectTooltipProvider>
  );
}
const Dialog = () => (
  <ConnectConfirmationModal
    open
    header="Delete drive"
    body="Are you sure you want to delete this drive? All files and subfolders within it will be removed."
    cancelLabel="Cancel"
    continueLabel="Delete"
    onCancel={nothing}
    onContinue={nothing}
  />
);
const cell = (i) => ({
  position: "absolute",
  left: 24 + 46 * (i % 25),
  top: 24 + 100 * Math.floor(i / 25),
  width: 32,
});
/** Names the icons as `scripts/desktop-look.mjs` does, in the same order. */
function Icons() {
  return JSON.parse(ICONS).map((name, i) => (
    <div key={name} style={cell(i)}>
      {[
        [16, 0],
        [24, 22],
        [32, 52],
      ].map(([size, top]) => (
        <div
          key={size}
          style={{ position: "absolute", top, left: 16 - size / 2 }}
        >
          <Shape name={name} size={size} />
        </div>
      ))}
    </div>
  ));
}
const turned = {
  CHEVRON_RIGHT: ["ChevronDown", "rotate(-90deg)"],
  CHEVRON_LEFT: ["ChevronDown", "rotate(90deg)"],
  UNDO_ARROW: ["RedoArrow", "scaleX(-1)"],
  ARROW_CLOCKWISE: ["ArrowCouterclockwise", "scaleX(-1)"],
};
function Shape({ name, size }) {
  if (name.startsWith("LUCIDE_")) {
    const words = name.toLowerCase().split("_").slice(1);
    const Lucide =
      lucide[
        words.map((word) => word[0].toUpperCase() + word.slice(1)).join("")
      ];
    return <Lucide size={size} />;
  }
  // The mark of the checkbox has no name in the design system.
  if (name === "CHECKBOX") {
    return (
      <svg width={size} height={size} viewBox="0 0 9 9" fill="currentColor">
        <path d={CHECK} />
      </svg>
    );
  }
  // A part of another icon, and one that is only in the page of the drives.
  if (name === "RENOWN_STAR" || name === "EXTERNAL_LINK") return null;
  const [shape, transform] = turned[name] ?? [name];
  return (
    <div style={{ transform }}>
      <Icon name={shape} size={size} />
    </div>
  );
}
/** Move what a library places itself. */
function Ready() {
  useEffect(() => {
    const timer = setTimeout(() => {
      const wrappers = "[data-radix-popper-content-wrapper]";
      for (const node of document.querySelectorAll(wrappers)) {
        const tip = node.querySelector("[role=tooltip]");
        const [x, y] = tip ? [24, 700] : [200, 700];
        node.style.transform = `translate(${x}px, ${y}px)`;
      }
      document.querySelector("#select-open")?.click();
      document.body.insertAdjacentHTML("beforeend", '<i id="ready"></i>');
    }, 300);
    return () => clearTimeout(timer);
  }, []);
}

/** The document that `interop/look.mjs` opened, with its operations. */
const { face, document: doc, operations, packages } = window.LOOK ?? {};
const type = doc?.header.documentType;
const title = "text-sm text-foreground";
/** The page of a generated editor. */
function Editor({ children, ...props }) {
  return (
    <div className="mx-auto max-w-4xl bg-background p-6">
      <DocumentToolbar document={doc} {...props} />
      <div className="my-6">{children}</div>
    </div>
  );
}
function State(props) {
  const failed = operations.filter(({ error }) => error).length;
  const additions = operations.length - failed;
  // The heights of `getTimelineItems` in reactor-browser.
  const size = (n) => (n > 9 ? 4 : n > 3 ? 3 : n > 1 ? 2 : n);
  const bar = {
    id: "1",
    type: "bar",
    addSize: size(additions),
    delSize: 0,
    additions,
    deletions: 0,
    startDate: new Date(operations[0].timestampUtcMs),
    endDate: new Date(operations[0].timestampUtcMs),
  };
  return (
    <Editor {...props}>
      <Tabs defaultValue="State">
        <TabContent label="Editor" />
        <TabContent label="Actions" />
        <TabContent label="State">
          <DocumentTimeline timeline={[bar]} />
          <DocumentStateViewer state={doc.state} defaultScope="global" />
        </TabContent>
      </Tabs>
    </Editor>
  );
}
/** `ToolbarUpgradeButton`, which needs a model with two versions. */
const update = {
  update: () => (
    <button className="grid size-fit place-items-center rounded-lg border border-border bg-background p-1 text-foreground">
      <span className="px-1 text-xs">Update available</span>
    </button>
  ),
};
// The rest has the markup of `apps/connect`, which exports only whole pages.
const link = "underline decoration-solid underline-offset-2";
function Old() {
  useEffect(() => {
    const content = (
      <div>
        <p className="font-medium">
          A newer version of this document type is installed.
        </p>
        <button className={link}>Update document</button>
      </div>
    );
    toast(content, { type: "connect-warning", autoClose: false });
  }, []);
  return (
    <>
      <State componentOverrides={update} />
      <ToastContainer position="bottom-right" />
    </>
  );
}
function Update() {
  const compact =
    "min-h-0 min-w-0 flex-none rounded-lg px-6 py-1.5 text-sm whitespace-nowrap";
  return (
    <>
      <Old />
      <Modal open onOpenChange={nothing}>
        <div className="w-[400px] p-6">
          <div className="pb-2 text-2xl font-bold text-foreground">
            Update document
          </div>
          <div className="my-4 rounded-md bg-background p-4 text-left text-sm text-foreground">
            <p>
              This document will be updated from version 1 to version 2. Update
              required for the latest features.
            </p>
            <p className="mt-3">
              Your existing content is preserved and migrated automatically.
              This update cannot be undone.
            </p>
          </div>
          <div className="mt-4 flex justify-between gap-3">
            <ModalButton variant="cancel" className={compact}>
              Cancel
            </ModalButton>
            <ModalButton variant="confirm" className={compact}>
              Update document
            </ModalButton>
          </div>
        </div>
      </Modal>
    </>
  );
}
const Refused = ({ title: name, children }) => (
  <div className="flex size-full items-center justify-center p-6">
    <div className="w-full max-w-lg rounded-lg border border-border bg-card p-6 text-foreground shadow-sm">
      <div className="mb-3 flex items-center gap-2">
        <Icon name="Error" className="size-5 shrink-0 text-destructive" />
        <h3 className="min-w-0 text-lg font-semibold wrap-break-word text-foreground">
          {name}
        </h3>
      </div>
      <div className="wrap-break-word">
        <p className={"mb-4 " + title}>{children}</p>
        <PowerhouseButton className="px-3 py-1.5 text-base font-medium">
          Open package manager
        </PowerhouseButton>
      </div>
    </div>
  </div>
);
const NoModel = () => (
  <Refused title="Document type not supported">
    This document can't be opened because the "{type}" document model isn't
    installed. Install the package that provides it to open the document.
  </Refused>
);
const NoEditor = () => (
  <Refused title="No editor available">
    The "{type}" document model is installed, but no editor for it was found.
    Install a package that provides an editor for this document type.
  </Refused>
);
const NoVersion = () => (
  <Refused title="Document version not supported">
    This document requires version 1 of the "{type}" document model, but only
    version 0 is installed. Update the package that provides "{type}" to open
    it.
  </Refused>
);
const Banner = () => (
  <div className="fixed inset-x-0 top-0 z-200 bg-background">
    <div className="flex items-center justify-between gap-3 bg-warning/10 px-4 py-2 text-sm text-warning">
      <span>1 document type couldn't load (missing model).</span>
      <div className="flex items-center gap-2">
        <button className="rounded-md border border-warning bg-background px-3 py-1 text-warning">
          View
        </button>
        <button className="flex items-center text-warning">
          <Icon name="XmarkLight" size={16} />
        </button>
      </div>
    </div>
  </div>
);
const Missing = () => (
  <>
    <NoModel />
    <Banner />
    <Modal
      open
      onOpenChange={nothing}
      contentProps={{ className: "rounded-3xl" }}
    >
      <div className="w-[520px] max-w-[90vw] bg-background p-6">
        <div className="border-b border-border pb-2 text-2xl font-bold text-foreground">
          Missing document models
        </div>
        <div className="my-4 text-sm text-foreground">
          The following document types couldn't be loaded. Documents using them
          won't display until the underlying package is installed.
        </div>
        <div className="flex max-h-[60vh] flex-col gap-3 overflow-y-auto">
          <div className="rounded-xl bg-background p-4">
            <div className="mb-1 font-mono text-sm font-semibold text-foreground">
              {type}
            </div>
            <div className="mb-2 text-xs text-foreground">
              No loaded package has this document type.
            </div>
            <div className="flex justify-end">
              <button className="min-h-[32px] rounded-xl bg-primary px-3 py-1 text-sm font-semibold text-primary-foreground">
                Try install again
              </button>
            </div>
          </div>
        </div>
        <div className="mt-4 flex justify-end">
          <button className="min-h-[36px] rounded-xl border border-border bg-background px-4 py-2 text-sm font-semibold text-foreground">
            Close
          </button>
        </div>
      </div>
    </Modal>
  </>
);
/** `connection-banner.tsx`, which needs a worker that stopped. The native
 * window has another text where Connect names its tabs. */
const Connection = ({ title, children, clears }) => (
  <div className="fixed inset-x-0 top-0 z-30 flex justify-center p-3">
    <div className="flex max-w-3xl items-center gap-3 rounded-lg border border-destructive bg-warning px-4 py-3 text-sm text-warning-foreground shadow-lg">
      <div className="flex-1">
        <div className="font-semibold">{title}</div>
        <div className="text-foreground">{children}</div>
      </div>
      {(clears ? ["Clear storage", "Reload"] : ["Reload"]).map((name) => (
        <button
          key={name}
          className="rounded-sm bg-primary px-3 py-1 text-sm font-medium text-primary-foreground"
        >
          {name}
        </button>
      ))}
    </div>
  </div>
);
const Lost = () => (
  <Connection title="Lost connection to the reactor">
    The background worker stopped responding. Reload to reconnect.
  </Connection>
);
const Held = () => (
  <Connection title="Waiting for another Connect tab">
    Another Connect tab still holds local storage. Close or reload the other
    Connect tabs to continue.
  </Connection>
);
const Unusable = () => (
  <Connection title="Local storage is unusable" clears>
    The local database stopped responding. Clear storage to start over, or
    reload to retry.
  </Connection>
);
const Stopped = () => (
  <div className="flex size-full items-center justify-center">
    <h3 className="max-w-lg min-w-0 text-center text-lg font-semibold wrap-break-word text-foreground">
      Cannot read properties of undefined
    </h3>
  </div>
);
/** The page of `content.tsx` for a drive that its server refuses. */
const NoAccess = ({ mode }) => (
  <div className="fixed inset-0 bg-background" style={{ left: 58 }}>
    <div className="flex h-full items-center justify-center p-4">
      <DriveAuthGate
        mode={mode}
        onLogin={nothing}
        onLogout={nothing}
        onClose={nothing}
      />
    </div>
  </div>
);
/** The message of `deleted-selection.ts`. */
function Erased() {
  useEffect(() => {
    toast("The document you were editing has been erased", {
      autoClose: false,
    });
  }, []);
  return <ToastContainer position="bottom-right" />;
}
/** The tab of the packages, which gets them from a registry. */
function Packages({ status, latest }) {
  const all = Object.entries(packages).map(
    ([name, [version, description, category]]) => {
      const publisher = { name: "Example", url: "https://example.com" };
      const manifest = { name, description, category, publisher };
      const facts = { name, path: name, documentTypes: [], version, manifest };
      return { ...facts, status, latestVersion: latest };
    },
  );
  const installed = status !== "available";
  return (
    <div className="flex min-h-0 w-full max-w-3xl flex-1 flex-col">
      <PackageManager
        mutable
        installedPackages={installed ? all : []}
        availablePackages={installed ? [] : all}
        onInstall={nothing}
        onUninstall={nothing}
      />
    </div>
  );
}
/** The inspector with the pages that the native window has, and with the same
 * kind of data. Its own data in Connect is in tables with other names. */
const Inspected = (tab) => {
  const columns = Object.entries({
    ordinal: "INTEGER",
    document_id: "TEXT",
    branch: "TEXT",
    scope: "TEXT",
    stream_index: "INTEGER",
    operation_id: "TEXT",
    payload: "TEXT",
    source_peer: "TEXT",
  }).map(([name, dataType]) => ({ name, dataType, isNullable: false }));
  const total = 48;
  const table = {
    columns: columns.map(({ name }) => name),
    rows: Array.from({ length: 25 }, (_, i) => ({
      ordinal: total - i,
      document_id: "kT3m0Yb7vQ2nXc9LrJ5wAeZsHg1uDfPo8iKl4NtMqRx",
      branch: "main",
      scope: i % 3 ? "global" : "document",
      stream_index: 12 - (i % 12),
      operation_id: "0f8fad5b-d9cb-469f-a165-70867728950e",
      payload:
        '{"index":0,"skip":0,"hash":"","timestampUtcMs":"1767225600000"}',
      source_peer: null,
    })),
    total,
  };
  const remote = {
    meta: {
      id: "5d1c2b7e-88a4-4f0e",
      name: "team server",
      collectionId: { key: "drive.main.hub" },
      filter: { branch: "main", documentId: ["a", "b"], scope: [] },
    },
    channel: {
      inbox: mailbox([], 6),
      outbox: mailbox([], 0),
      deadLetter: mailbox(
        ["ModelUnavailable: lab/sprint", "The operation 4 is missing"].map(
          (message, i) => ({
            id: `letter ${i}`,
            documentId: "hC3uCIek0n4BvQ2nXc9LrJ5wAeZsHg1uDfPo8iKl4Nt",
            branch: "main",
            scopes: ["document", "global"],
            operations: [],
            error: { error: { message } },
          }),
        ),
        0,
      ),
    },
  };
  const versions = (list) => ({ "base-reducer": list, signature: [2] });
  const agreement = {
    local: () => ({ protocols: versions([3]), features: {} }),
    peer: () => ({ protocols: versions([1, 2]), features: {} }),
    limitedBy: (_, protocol) =>
      protocol === "signature" ? [] : ["team server"],
  };
  const summary = {
    state: "disconnected",
    failureCount: 0,
    lastSuccessUtcMs: 0,
    lastFailureUtcMs: 0,
    pushBlocked: false,
    pushFailureCount: 0,
  };
  const names = [
    "ph_store_clock",
    "ph_store_events",
    "ph_store_kv",
    "ph_store_migrations",
    "ph_store_purges",
  ];
  return () => (
    <InspectorModal
      open
      onOpenChange={nothing}
      defaultTab={tab}
      dbExplorerProps={{
        schema: "reactor",
        pageSize: 25,
        getTables: async () => names.map((name) => ({ name, columns })),
        getTableRows: async () => table,
        getDefaultSort: () => ({ column: "ordinal", direction: "desc" }),
      }}
      remotesInspectorProps={{
        getRemotes: async () => [remote],
        removeRemote: nothing,
        triggerPull: nothing,
        connectionStates: new Map([["team server", summary]]),
        getAgreement: () => agreement,
        getHolds: async () => [],
      }}
      queueInspectorProps={{
        getQueueState: async () => ({
          isPaused: false,
          pendingJobs: [],
          executingJobs: [],
          totalPending: 0,
          totalExecuting: 0,
        }),
        onPause: nothing,
        onResume: nothing,
      }}
      integrityInspectorProps={{
        onValidate: async (documentId) => ({
          documentId,
          isConsistent: true,
          keyframeIssues: [],
          snapshotIssues: [],
        }),
        onRebuildKeyframes: nothing,
        onRebuildSnapshots: nothing,
      }}
    />
  );
};
const mailbox = (items, latestOrdinal) => ({
  items,
  ackOrdinal: latestOrdinal,
  latestOrdinal,
  isPaused: () => false,
});
const Screen = {
  inspector: Inspected("Database"),
  "inspector-remotes": Inspected("Remotes"),
  "inspector-queue": Inspected("Queue"),
  "inspector-integrity": Inspected("Integrity"),
  packages: () => <Packages status="local-install" />,
  available: () => <Packages status="available" />,
  "newer-package": () => <Packages status="registry-install" latest="3.0.0" />,
  "refused-guest": () => <NoAccess mode="login" />,
  "refused-person": () => <NoAccess mode="unauthorized" />,
  erased: Erased,
  dialog: Dialog,
  icons: Icons,
  controls: Controls,
  state: State,
  old: Old,
  update: Update,
  "no-editor": NoEditor,
  "no-version": NoVersion,
  "no-model": () => (
    <>
      <NoModel />
      <Banner />
    </>
  ),
  missing: Missing,
  lost: Lost,
  held: Held,
  unusable: Unusable,
  stopped: Stopped,
}[face ?? location.hash.slice(1)];
// Connect does this when it starts.
const dark = localStorage.getItem("ph:theme") === "dark";
document.documentElement.classList.toggle("dark", dark);
createRoot(document.getElementById("gallery")).render(
  <>
    <Screen />
    <Ready />
  </>,
);
