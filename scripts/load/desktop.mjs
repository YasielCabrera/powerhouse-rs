// The numbers of scripts/desktop-measure.mjs, how they are printed and their
// limits.

const MB = 2 ** 20;
const mb = (bytes) => `${(bytes / MB).toFixed(1)} MB`;
const ms = (value) => `${value.toFixed(value < 100 ? 1 : 0)} ms`;

export const rows = [
  { key: "size", name: "Size of the program", show: mb },
  { key: "start", name: "Start until the first frame", show: ms },
  { key: "memory", name: "Memory after the start", show: mb },
  {
    key: "processor",
    name: "Processor without input",
    show: (value) => `${value.toFixed(2)} % of a core`,
  },
  { key: "frames", name: "Frames without input", show: String },
  { key: "largeStart", name: "Start with a large drive", show: ms },
  { key: "largeMemory", name: "Memory with a large drive", show: mb },
  { key: "scrolledMemory", name: "Memory after a scroll", show: mb },
  { key: "restedMemory", name: "Memory 10 seconds later", show: mb },
  { key: "frame", name: "Frame during a scroll", show: ms },
  { key: "slowFrame", name: "Slowest 5% of these frames", show: ms },
  { key: "historyStart", name: "Start with a long history", show: ms },
  { key: "historyPage", name: "First page of this history", show: ms },
  { key: "historyMemory", name: "Memory with a long history", show: mb },
];

const middle = (values) => {
  const sorted = values.toSorted((a, b) => a - b);
  const half = sorted.length >> 1;
  return sorted.length % 2
    ? sorted[half]
    : (sorted[half - 1] + sorted[half]) / 2;
};

/** The middle, the lowest and the highest value of each number. */
export function summary(runs) {
  const entries = rows.map(({ key }) => {
    const values = runs.map((run) => run[key]);
    return [
      key,
      {
        value: middle(values),
        low: Math.min(...values),
        high: Math.max(...values),
      },
    ];
  });
  return Object.fromEntries(entries);
}

export function format({ name, show }, { value, low, high }) {
  const spread = low === high ? "" : `  (${show(low)} to ${show(high)})`;
  return `${name.padEnd(28)} ${show(value)}${spread}`;
}

// In MB, with the look, the dialogs and the settings of Connect, from GitHub's
// hosted computers. Linux: Ubuntu 24.04 on arm64 with the software renderer of
// Mesa, one run. The sizes are from 2026-12-30. docs/desktop.md says why they
// grew. The memory with a large drive or a long history is from 2027-01-01.
// macOS: macOS 26 on arm64 on 2027-01-01, one run, and for a large drive middle
// values of 15 runs. A display with two pixels per point needs more memory.
const measured = {
  linux: {
    size: 40.0,
    memory: 54.8,
    largeMemory: 87.8,
    scrolledMemory: 89.8,
    restedMemory: 88.2,
    historyMemory: 61.6,
  },
  darwin: {
    size: 35.5,
    memory: 32.3,
    largeMemory: 61.3,
    scrolledMemory: 56.2,
    restedMemory: 51.3,
    historyMemory: 28.9,
  },
};

/** The numbers of Linux hardly change between two runs. Those of macOS do: the
 * same drive needed 49 to 62 MB. Without the setting of its allocator it needs
 * 95 MB, which is above the limit. */
const room = {
  linux: { size: 1.05, memory: 1.1 },
  darwin: { size: 1.1, memory: 1.3 },
};
/** A few frames without input can come from the system. */
export const limits = Object.fromEntries(
  Object.entries(measured).map(([system, { size, ...memory }]) => [
    system,
    {
      size: size * MB * room[system].size,
      frames: 10,
      ...Object.fromEntries(
        Object.entries(memory).map(([key, value]) => [
          key,
          value * MB * room[system].memory,
        ]),
      ),
    },
  ]),
);

/** The numbers above the limits of this system. */
export function exceeded(result, system) {
  const own = limits[system];
  if (!own) return [`there are no limits for ${system}`];
  return rows
    .filter(({ key }) => own[key] !== undefined && result[key].value > own[key])
    .map(
      ({ key, name, show }) =>
        `${name}: ${show(result[key].value)} is above ${show(own[key])}`,
    );
}
