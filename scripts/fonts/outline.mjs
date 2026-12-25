// Turn the shapes of an SVG into the contours of a glyph. A line becomes the
// area that it covers. Every contour of an area turns the same way, and a hole
// turns the other way, because a font fills all that is not zero.

const SEGMENT = /([a-zA-Z])|(-?(?:\d+\.?\d*|\.\d+)(?:e[-+]?\d+)?)/g;
const COUNT = { m: 2, l: 2, h: 1, v: 1, c: 6, s: 4, q: 4, t: 2, a: 7, z: 0 };

/** The numbers after a command. The flags of an arc need no space between. */
function* commands(text) {
  const parts = text
    .replace(
      /([aA])([^a-zA-Z]*)/g,
      (_, letter, rest) =>
        letter +
        rest.replace(
          /((?:[\s,]*-?(?:\d+\.?\d*|\.\d+)){3})[\s,]*([01])[\s,]*([01])/g,
          "$1 $2 $3 ",
        ),
    )
    .matchAll(SEGMENT);
  let [letter, numbers] = [undefined, []];
  for (const [, next, number] of parts) {
    if (next) {
      [letter, numbers] = [next, []];
      if (COUNT[letter.toLowerCase()] === 0) yield [letter, []];
      continue;
    }
    numbers.push(Number(number));
    if (numbers.length === COUNT[letter.toLowerCase()]) {
      yield [letter, numbers];
      numbers = [];
      // More pairs after a move are lines.
      if (letter === "m") letter = "l";
      if (letter === "M") letter = "L";
    }
  }
}

const mix = (a, b, part) => [
  a[0] + (b[0] - a[0]) * part,
  a[1] + (b[1] - a[1]) * part,
];
const distance = (a, b) => Math.hypot(a[0] - b[0], a[1] - b[1]);

/** Quadratic curves that stay close to a cubic one. */
function quadratics(p0, p1, p2, p3, close) {
  const error =
    (Math.sqrt(3) / 36) *
    Math.hypot(...[0, 1].map((i) => p3[i] - 3 * p2[i] + 3 * p1[i] - p0[i]));
  const parts = Math.max(1, Math.ceil(Math.cbrt(error / close)));
  const result = [];
  let rest = [p0, p1, p2, p3];
  for (let left = parts; left > 0; left--) {
    const part = 1 / left;
    const [a, b, c, d] = rest;
    const [ab, bc, cd] = [mix(a, b, part), mix(b, c, part), mix(c, d, part)];
    const [abc, bcd] = [mix(ab, bc, part), mix(bc, cd, part)];
    const middle = left === 1 ? d : mix(abc, bcd, part);
    const [c1, c2] = left === 1 ? [b, c] : [ab, abc];
    const control = [0, 1].map(
      (i) => (3 * c1[i] - a[i] + 3 * c2[i] - middle[i]) / 4,
    );
    result.push([control, middle]);
    rest = [middle, bcd, cd, d];
  }
  return result;
}

function arc(from, [rx, ry, turn, large, sweep, x, y]) {
  if (!rx || !ry) return [[from, [x, y], [x, y]]];
  [rx, ry] = [Math.abs(rx), Math.abs(ry)];
  const angle = (turn * Math.PI) / 180;
  const [cos, sin] = [Math.cos(angle), Math.sin(angle)];
  const [hx, hy] = [(from[0] - x) / 2, (from[1] - y) / 2];
  const [px, py] = [cos * hx + sin * hy, -sin * hx + cos * hy];
  const scale = Math.max(1, Math.hypot(px / rx, py / ry));
  [rx, ry] = [rx * scale, ry * scale];
  const square =
    (rx * rx * ry * ry) / (rx * rx * py * py + ry * ry * px * px) - 1;
  const factor = Math.sqrt(Math.max(0, square)) * (large === sweep ? -1 : 1);
  const [ox, oy] = [(factor * rx * py) / ry, (-factor * ry * px) / rx];
  const start = Math.atan2((py - oy) / ry, (px - ox) / rx);
  let sweepBy = Math.atan2((-py - oy) / ry, (-px - ox) / rx) - start;
  if (sweep && sweepBy < 0) sweepBy += 2 * Math.PI;
  if (!sweep && sweepBy > 0) sweepBy -= 2 * Math.PI;
  const center = [
    cos * ox - sin * oy + (from[0] + x) / 2,
    sin * ox + cos * oy + (from[1] + y) / 2,
  ];
  const place = ([a, b]) => [
    center[0] + cos * rx * a - sin * ry * b,
    center[1] + sin * rx * a + cos * ry * b,
  ];
  const parts = Math.ceil(Math.abs(sweepBy) / (Math.PI / 2) - 1e-9);
  const step = sweepBy / parts;
  const pull = (4 / 3) * Math.tan(step / 4);
  return Array.from({ length: parts }, (_, i) => {
    const [a, b] = [start + i * step, start + (i + 1) * step];
    const [ca, sa, cb, sb] = [a, b].flatMap((v) => [Math.cos(v), Math.sin(v)]);
    return [
      place([ca - pull * sa, sa + pull * ca]),
      place([cb + pull * sb, sb - pull * cb]),
      i === parts - 1 ? [x, y] : place([cb, sb]),
    ];
  });
}

/** The parts of a path: `{ start, curves: [[control, end]], closed }`. */
export function parse(text, close) {
  const parts = [];
  let [at, control, kind] = [[0, 0], undefined, ""];
  let part;
  const begin = () => parts.push((part = { start: at, curves: [] }));
  const line = (to) => part.curves.push([undefined, (at = to)]);
  const cubic = (a, b, to) => {
    part.curves.push(...quadratics(at, a, b, to, close));
    [control, at] = [b, to];
  };
  for (const [letter, values] of commands(text)) {
    const lower = letter.toLowerCase();
    const own = letter === lower ? at : [0, 0];
    const pair = (i) => [values[i] + own[0], values[i + 1] + own[1]];
    const mirrored = (kinds) =>
      kinds.includes(kind) ? mix(control, at, 2) : at;
    if (lower === "m") {
      at = pair(0);
      begin();
    } else if (lower === "z") {
      part.closed = true;
      at = part.start;
    } else {
      if (part.closed) begin();
      if (lower === "l") line(pair(0));
      if (lower === "h") line([values[0] + own[0], at[1]]);
      if (lower === "v") line([at[0], values[0] + own[1]]);
      if (lower === "c") cubic(pair(0), pair(2), pair(4));
      if (lower === "s") cubic(mirrored("cs"), pair(0), pair(2));
      if (lower === "q" || lower === "t") {
        const middle = lower === "q" ? pair(0) : mirrored("qt");
        const to = pair(values.length - 2);
        part.curves.push([middle, to]);
        [control, at] = [middle, to];
      }
      if (lower === "a")
        for (const curve of arc(at, [...values.slice(0, 5), ...pair(5)]))
          cubic(...curve);
    }
    kind = lower;
  }
  return parts.filter((part) => part.curves.length);
}

const contour = ({ start, curves }) => {
  const points = [[...start, true]];
  for (const [control, end] of curves) {
    if (control) points.push([...control, false]);
    points.push([...end, true]);
  }
  if (distance(points[0], points.at(-1)) < 1e-6) points.pop();
  return points;
};

function flat({ start, curves }, close) {
  const points = [start];
  for (const [control, end] of curves) {
    const from = points.at(-1);
    if (control) {
      const bend = distance(mix(from, end, 0.5), control) / 4;
      const steps = Math.max(1, Math.ceil(Math.sqrt(bend / close)));
      for (let i = 1; i < steps; i++) {
        const part = i / steps;
        points.push(
          mix(mix(from, control, part), mix(control, end, part), part),
        );
      }
    }
    points.push(end);
  }
  return points.filter((p, i) => !i || distance(p, points[i - 1]) > 1e-6);
}

const area = (points) =>
  points.reduce((sum, [x, y], i) => {
    const [nx, ny] = points[(i + 1) % points.length];
    return sum + (x * ny - nx * y) / 2;
  }, 0);
const turned = (points, positive) =>
  area(points) > 0 === positive ? points : points.toReversed();
const inside = ([x, y], points) => {
  let result = false;
  for (const [i, a] of points.entries()) {
    const b = points[(i + 1) % points.length];
    if (a[1] > y !== b[1] > y)
      if (x < a[0] + ((y - a[1]) * (b[0] - a[0])) / (b[1] - a[1]))
        result = !result;
  }
  return result;
};

/** The contours of a filled path. */
export function fill(parts, rule, close) {
  const shapes = parts.map((part) => ({
    points: contour(part),
    outline: flat(part, close),
  }));
  if (rule === "evenodd")
    return shapes.map(({ points, outline }) => {
      const around = shapes.filter(
        (other) =>
          other.outline !== outline &&
          Math.abs(area(other.outline)) > Math.abs(area(outline)) &&
          inside(mix(outline[0], outline[1], 0.5), other.outline),
      );
      return turned(points, around.length % 2 === 0);
    });
  const whole = shapes.reduce((sum, { outline }) => sum + area(outline), 0);
  return shapes.map(({ points }) => (whole > 0 ? points : points.toReversed()));
}

/** The area that a line with this width covers. */
export function stroke(parts, { width, cap, join, miter = 4 }, close) {
  const half = width / 2;
  const turnStep = 2 * Math.acos(Math.max(0, 1 - close / half));
  const round = (center, from, by) => {
    const steps = Math.max(1, Math.ceil(Math.abs(by) / turnStep));
    return Array.from({ length: steps + 1 }, (_, i) => {
      const angle = from + (by * i) / steps;
      return [
        center[0] + half * Math.cos(angle),
        center[1] + half * Math.sin(angle),
      ];
    });
  };
  // One side of the line, with the corners.
  const side = (points, closed) => {
    const count = points.length;
    const angles = points.slice(0, closed ? count : count - 1).map((a, i) => {
      const b = points[(i + 1) % count];
      return Math.atan2(b[1] - a[1], b[0] - a[0]) - Math.PI / 2;
    });
    const at = (point, angle) => round(point, angle, 0)[0];
    const result = closed ? [] : [at(points[0], angles[0])];
    for (let i = closed ? 0 : 1; i < angles.length; i++) {
      const [point, now] = [points[i], angles[i]];
      const before = angles.at(i - 1);
      const by = Math.atan2(Math.sin(now - before), Math.cos(now - before));
      const pointed = 1 / Math.cos(by / 2);
      if (by <= 0) result.push(at(point, before), point, at(point, now));
      else if (join === "round") result.push(...round(point, before, by));
      else if (join !== "bevel" && pointed <= miter)
        result.push(mix(point, at(point, before + by / 2), pointed));
      else result.push(at(point, before), at(point, now));
    }
    if (!closed) result.push(at(points.at(-1), angles.at(-1)));
    return result;
  };
  const end = (points) => {
    const [before, last] = points.slice(-2);
    const angle = Math.atan2(last[1] - before[1], last[0] - before[0]);
    if (cap === "round") return round(last, angle - Math.PI / 2, Math.PI);
    if (cap !== "square") return [];
    const ahead = mix(before, last, 1 + half / distance(before, last));
    return [-1, 1].map((s) => round(ahead, angle + (s * Math.PI) / 2, 0)[0]);
  };
  return parts.flatMap((part) => {
    const points = flat(part, close);
    const joined = distance(points[0], points.at(-1)) < 1e-6;
    if (part.closed && joined) points.pop();
    const back = points.toReversed();
    const closed = part.closed && points.length > 2;
    const shapes = closed
      ? [side(points, true), side(back, true)]
      : [[...side(points), ...end(points), ...side(back), ...end(back)]];
    return shapes.map((shape) => shape.map((point) => [...point, true]));
  });
}
