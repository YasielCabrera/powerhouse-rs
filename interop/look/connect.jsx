// The controls of Connect at the same places as in the native example `look`.
import { Icon, PowerhouseButton } from "@powerhousedao/design-system";
import {
  ConnectConfirmationModal,
  ConnectDropdownMenu,
  ConnectSelect,
  ConnectTooltip,
  ConnectTooltipProvider,
  FormInput,
  ModalButton,
  TabContent,
  Tabs,
  ThemeSwitch,
  Toggle,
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
  UNDO_ARROW: ["RedoArrow", "scaleX(-1)"],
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
const Screen = { dialog: Dialog, icons: Icons, controls: Controls }[
  location.hash.slice(1)
];
// Connect does this when it starts.
const dark = localStorage.getItem("ph:theme") === "dark";
document.documentElement.classList.toggle("dark", dark);
createRoot(document.getElementById("gallery")).render(
  <>
    <Screen />
    <Ready />
  </>,
);
