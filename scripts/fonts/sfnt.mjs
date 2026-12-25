// Read a WOFF2 file and write a TrueType font. WOFF2 stores the outlines and
// some other tables in a form of its own: https://www.w3.org/TR/WOFF2/
import { brotliDecompressSync } from "node:zlib";

const TAGS =
  "cmap head hhea hmtx maxp name OS/2 post cvt_ fpgm glyf loca prep CFF_ VORG EBDT EBLC gasp hdmx kern LTSH PCLT VDMX vhea vmtx BASE GDEF GPOS GSUB EBSC JSTF MATH CBDT CBLC COLR CPAL SVG_ sbix acnt avar bdat bloc bsln cvar fdsc feat fmtx fvar gvar hsty just lcar mort morx opbd prop trak Zapf Silf Glat Gloc Feat Sill"
    .split(" ")
    .map((tag) => tag.replace("_", " "));

class Reader {
  constructor(bytes) {
    this.bytes = bytes;
    this.at = 0;
  }
  take(length) {
    this.at += length;
    return this.bytes.subarray(this.at - length, this.at);
  }
  u8() {
    return this.bytes[this.at++];
  }
  u16() {
    return this.take(2).readUInt16BE();
  }
  i16() {
    return this.take(2).readInt16BE();
  }
  u32() {
    return this.take(4).readUInt32BE();
  }
  /** UIntBase128 */
  length() {
    for (let value = 0; ;) {
      const byte = this.u8();
      value = value * 128 + (byte & 127);
      if (byte < 128) return value;
    }
  }
  /** 255UInt16 */
  short() {
    const code = this.u8();
    if (code === 253) return this.u16();
    if (code === 254) return this.u8() + 506;
    if (code === 255) return this.u8() + 253;
    return code;
  }
}

/** One table of 16-bit and 32-bit numbers: `[size, value]` pairs. */
export function pack(...fields) {
  const bytes = Buffer.alloc(fields.reduce((sum, [size]) => sum + size, 0));
  let at = 0;
  for (const [size, value] of fields) {
    if (value < 0) bytes.writeIntBE(value, at, size);
    else bytes.writeUIntBE(value, at, size);
    at += size;
  }
  return bytes;
}
const padded = (bytes) =>
  Buffer.concat([bytes, Buffer.alloc((4 - (bytes.length % 4)) % 4)]);

/**
 * A simple glyph. A contour is a list of `[x, y, onCurve]` with whole numbers.
 * `box` is the one of the original, if it has another one than its points.
 */
export function glyph(contours, box, instructions = Buffer.alloc(0)) {
  const points = contours.flat();
  if (!points.length) return Buffer.alloc(0);
  let last = -1;
  const ends = contours.map((contour) => [2, (last += contour.length)]);
  const flags = [];
  const [xs, ys] = [[], []];
  const before = [0, 0];
  for (const point of points) {
    let flag = point[2] ? 1 : 0;
    for (const [axis, out] of [xs, ys].entries()) {
      const delta = point[axis] - before[axis];
      before[axis] = point[axis];
      const [short, same] = axis ? [4, 32] : [2, 16];
      if (delta === 0) flag |= same;
      else if (Math.abs(delta) < 256) {
        flag |= short | (delta > 0 ? same : 0);
        out.push([1, Math.abs(delta)]);
      } else out.push([2, delta]);
    }
    const previous = flags.at(-1);
    if (previous?.flag === flag && previous.repeat < 255) previous.repeat++;
    else flags.push({ flag, repeat: 0 });
  }
  const limits =
    box ??
    [Math.min, Math.max].flatMap((pick) =>
      [0, 1].map((axis) =>
        points.map((p) => p[axis]).reduce((a, b) => pick(a, b)),
      ),
    );
  return Buffer.concat([
    pack([2, contours.length], ...limits.map((v) => [2, v]), ...ends),
    pack([2, instructions.length]),
    instructions,
    pack(
      ...flags.flatMap(({ flag, repeat }) =>
        repeat
          ? [
              [1, flag | 8],
              [1, repeat],
            ]
          : [[1, flag]],
      ),
      ...xs,
      ...ys,
    ),
  ]);
}

/** The `glyf` and `loca` tables, with long offsets. */
export function outlines(glyphs) {
  const parts = glyphs.map(padded);
  let at = 0;
  const offsets = parts.map((part) => [4, (at += part.length) - part.length]);
  return { glyf: Buffer.concat(parts), loca: pack(...offsets, [4, at]) };
}

// The two coordinates of a point share one flag and up to four bytes.
function delta(flag, data) {
  const sign = (bit, value) => (bit & 1 ? value : -value);
  if (flag < 10) return [0, sign(flag, ((flag & 14) << 7) + data.u8())];
  if (flag < 20) return [sign(flag, (((flag - 10) & 14) << 7) + data.u8()), 0];
  if (flag < 84) {
    const base = flag - 20;
    const byte = data.u8();
    return [
      sign(flag, 1 + (base & 0x30) + (byte >> 4)),
      sign(flag >> 1, 1 + ((base & 0x0c) << 2) + (byte & 15)),
    ];
  }
  if (flag < 120) {
    const base = flag - 84;
    return [
      sign(flag, 1 + (Math.floor(base / 12) << 8) + data.u8()),
      sign(flag >> 1, 1 + (((base % 12) >> 2) << 8) + data.u8()),
    ];
  }
  if (flag < 124) {
    const [a, b, c] = data.take(3);
    return [
      sign(flag, (a << 4) + (b >> 4)),
      sign(flag >> 1, ((b & 15) << 8) + c),
    ];
  }
  return [sign(flag, data.u16()), sign(flag >> 1, data.u16())];
}

function restore(bytes) {
  const head = new Reader(bytes);
  head.u16();
  const options = head.u16();
  const count = head.u16();
  head.u16();
  const sizes = Array.from({ length: 7 }, () => head.u32());
  const [contours, points, flags, data, composite, boxes, instructions] =
    sizes.map((size) => new Reader(head.take(size)));
  if (options & 1) throw Error("overlap flags are not supported");
  const bitmap = boxes.take(4 * Math.ceil(count / 32));
  const box = (index) =>
    bitmap[index >> 3] & (128 >> (index & 7))
      ? Array.from({ length: 4 }, () => boxes.i16())
      : undefined;
  const code = (length) => instructions.take(length);
  const glyphs = Array.from({ length: count }, (_, index) => {
    const number = contours.i16();
    if (number === 0) return Buffer.alloc(0);
    if (number > 0) {
      const lengths = Array.from({ length: number }, () => points.short());
      let [x, y] = [0, 0];
      const shape = lengths.map((length) =>
        Array.from({ length }, () => {
          const flag = flags.u8();
          const [dx, dy] = delta(flag & 127, data);
          return [(x += dx), (y += dy), flag < 128];
        }),
      );
      const program = code(data.short());
      return glyph(shape, box(index), program);
    }
    const start = composite.at;
    let hinted = false;
    for (let flag = 0x20; flag & 0x20;) {
      flag = composite.u16();
      hinted ||= (flag & 0x100) > 0;
      const scale = flag & 8 ? 2 : flag & 0x40 ? 4 : flag & 0x80 ? 8 : 0;
      composite.take(2 + (flag & 1 ? 4 : 2) + scale);
    }
    const parts = composite.bytes.subarray(start, composite.at);
    const program = hinted ? code(data.short()) : undefined;
    return Buffer.concat([
      pack([2, -1], ...box(index).map((v) => [2, v])),
      parts,
      ...(program ? [pack([2, program.length]), program] : []),
    ]);
  });
  return glyphs;
}

/** The tables of a WOFF2 file as TrueType has them. */
export function read(file) {
  const input = new Reader(file);
  if (input.take(4).toString() !== "wOF2") throw Error("not a WOFF2 file");
  input.take(8);
  const count = input.u16();
  input.take(6);
  const size = input.u32();
  input.take(24);
  const entries = Array.from({ length: count }, () => {
    const flags = input.u8();
    const tag =
      (flags & 63) === 63 ? input.take(4).toString() : TAGS[flags & 63];
    const original = input.length();
    const outline = tag === "glyf" || tag === "loca";
    const changed = outline ? flags >> 6 !== 3 : flags >> 6 !== 0;
    return { tag, changed, size: changed ? input.length() : original };
  });
  const data = new Reader(brotliDecompressSync(input.take(size)));
  const tables = {};
  for (const { tag, changed, size } of entries) {
    const bytes = data.take(size);
    if (!changed) tables[tag] = bytes;
    else if (tag === "glyf") Object.assign(tables, outlines(restore(bytes)));
    else if (tag !== "loca")
      throw Error(`the form of the table ${tag} is not supported`);
  }
  // The offsets of the outlines have 32 bits now.
  tables.head = Buffer.from(tables.head);
  tables.head.writeInt16BE(1, 50);
  return tables;
}

const checksum = (bytes) => {
  let sum = 0;
  for (let at = 0; at < bytes.length; at += 4)
    sum = (sum + bytes.readUInt32BE(at)) >>> 0;
  return sum;
};
/** A TrueType file with these tables. */
export function write(tables) {
  const names = Object.keys(tables).toSorted();
  tables.head.writeUInt32BE(0, 8);
  const power = Math.floor(Math.log2(names.length));
  const range = 16 * 2 ** power;
  let at = 12 + 16 * names.length;
  const entries = names.map((tag) => {
    const bytes = tables[tag];
    const entry = pack(
      [4, checksum(padded(bytes))],
      [4, at],
      [4, bytes.length],
    );
    at += padded(bytes).length;
    return Buffer.concat([Buffer.from(tag), entry]);
  });
  const file = Buffer.concat([
    pack(
      [4, 0x00010000],
      [2, names.length],
      [2, range],
      [2, power],
      [2, 16 * names.length - range],
    ),
    ...entries,
    ...names.map((tag) => padded(tables[tag])),
  ]);
  const head = entries[names.indexOf("head")].readUInt32BE(8);
  file.writeUInt32BE((0xb1b0afba - checksum(file)) >>> 0, head + 8);
  return file;
}
