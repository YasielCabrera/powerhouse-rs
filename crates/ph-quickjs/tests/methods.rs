//! The methods of `src/methods.js` give the results of the engine, and end at
//! the limit of a call.
use ph_quickjs::{Budget, Failure, Limits, Session, system_random};
use rquickjs::{Context, Runtime};
use std::time::{Duration, Instant};

const HEAP: usize = 64 * 1024 * 1024;

fn session(body: &str, time: Duration) -> Session {
    session_with(HEAP, body, time)
}
fn session_with(heap_bytes: usize, body: &str, time: Duration) -> Session {
    let bundle =
        format!("globalThis.PowerhouseCodeFirst = {{descriptions: '[]', call(line) {{ {body} }}}}");
    let limits = Limits {
        budget: Budget::Time(time),
        heap_bytes,
        stack_bytes: 512 * 1024,
    };
    Session::start(&bundle, limits, system_random).unwrap().0
}

/// The answer of this code here, and the one of the engine without `methods.js`.
fn both_with(heap: usize, body: &str) -> (String, String) {
    let ours = session_with(heap, body, Duration::from_secs(60)).call("{}", 0.0);
    let context = Context::full(&Runtime::new().unwrap()).unwrap();
    let engine = context.with(|ctx| ctx.eval(format!("(() => {{ {body} }})()")));
    (ours.unwrap(), engine.unwrap())
}

fn assert_same(body: &str) {
    assert_alike(both_with(HEAP, body));
}
fn assert_alike((ours, engine): (String, String)) {
    let (ours, engine): (Vec<_>, Vec<_>) = (ours.lines().collect(), engine.lines().collect());
    assert!(engine.len() > 10);
    assert_eq!(ours.len(), engine.len());
    for (ours, engine) in ours.iter().zip(engine) {
        assert_eq!(*ours, engine);
    }
}

/// Random numbers that are the same each time, and a short name of a result.
const TOOLS: &str = r"
let seed = 7;
const random = (n) => (seed = (seed * 48271) % 2147483647) % n;
const hash = (text) => {
  let h = 0;
  for (let i = 0; i < text.length; i++) h = (h * 31 + text.charCodeAt(i)) | 0;
  return text.length + ':' + h;
};
const lines = [];
const note = (name, work) => {
  let result;
  try {
    result = work();
    if (Array.isArray(result)) result = result.length + '/' + hash(result.join('|'));
    if (typeof result === 'string') result = hash(result);
  } catch (error) { result = error.name + ' ' + error.message; }
  lines.push(name + ' ' + typeof result + ' ' + result);
};
";

#[test]
fn searches_give_the_results_of_the_engine() {
    // Texts of few letters, so that a part has many places and near misses.
    // Some have halves of pairs, which are units of their own.
    let body = r"
const alphabets = ['a', 'ab', 'aé', 'a€', 'ab\ud83d\ude00', '\ud83d\ude00', '\ude00a'];
for (let round = 0; round < 140; round++) {
  const letters = alphabets[round % alphabets.length];
  const unit = Array.from({length: 1 + random(90)}, () => letters[random(letters.length)]).join('');
  let text = unit.repeat(Math.ceil(9000 / unit.length));
  const size = 1 + random(300), at = random(text.length - size);
  let part = text.slice(at, at + size);
  if (round % 3 === 0) part = part.slice(1) + 'b';
  if (round % 4 === 0) text = text.slice(0, 7000) + part + text.slice(7000);
  if (round % 5 === 0) text = 'é' + text;
  const from = [undefined, 0, -5, 3.7, 6999, 7000, 7001, 1e9, NaN, '12', null][random(11)];
  const by = ['', 'x', '$$ $& $1 $<a> $', '$`', part, (...all) => all[1] % 10][random(6)];
  const limit = [undefined, 0, 1, 2, -1, 1.5, 4294967297][random(7)];
  note('includes', () => text.includes(part, from));
  note('indexOf', () => text.indexOf(part, from));
  note('lastIndexOf', () => text.lastIndexOf(part, from));
  note('last', () => text.lastIndexOf(part));
  note('split', () => text.split(part, limit));
  note('replace', () => text.replace(part, by));
  note('after', () => text.replace(part, `$'`));
  note('replaceAll', () => text.replaceAll(part, typeof by === 'string' && by.includes('`') ? 'y' : by));
}
return lines.join('\n');";
    assert_same(&format!("{TOOLS}{body}"));
}

#[test]
fn searches_convert_their_arguments_as_the_engine_does() {
    let body = r"
const order = [];
const as = (name, value) => ({toString() { order.push(name); return value; }, valueOf() { order.push(name + '#'); return value; }});
const text = 'ab'.repeat(5000), part = 'ab'.repeat(60);
for (const [long, short] of [[text, part], ['abcabc', 'bc'], ['', ''], ['abc', ''], [text, 'x' + part]])
  for (const name of ['includes', 'indexOf', 'lastIndexOf', 'split', 'replace', 'replaceAll'])
    for (const other of [undefined, null, 1, -1, Infinity, 1n, Symbol('s'), as('other', 2), '$&', () => 3, {}])
      for (const self of [long, as('self', long), null, undefined, new String(long)])
        for (const wanted of [short, as('part', short), [short], /b/, /b/g, null, undefined, 5, Symbol('p'),
          {[Symbol.match]: true}, {[Symbol.replace]: () => 'r', [Symbol.split]: () => 's'},
          Object.assign(/b/, {[Symbol.match]: undefined}), Object.assign(/b/, {[Symbol.match]: false})]) {
          if (long === text && other === '$&' && name === 'replaceAll') continue;
          order.length = 0;
          note(name, () => String.prototype[name].call(self, wanted, other));
          lines[lines.length - 1] += order.join();
        }
for (const list of [String.prototype, Array.prototype, Object.getPrototypeOf(Uint8Array.prototype)])
  for (const name of Object.getOwnPropertyNames(list).sort()) {
    const {value, enumerable, writable, configurable} = Object.getOwnPropertyDescriptor(list, name);
    if (typeof value !== 'function' || name === 'constructor') continue;
    let creates = true;
    try { Reflect.construct(Object, [], value); } catch { creates = false; }
    lines.push([name, value.name, value.length, enumerable, writable, configurable, creates].join());
  }
const all = Array.from({length: 5000}, (_, i) => i % 1000);
for (const args of [[], [5], [5, 100], [5, undefined], [5, -1], [NaN], [undefined]])
  for (const list of [all, [5, NaN, 5], {length: 2, 1: 5}, [,]])
    for (const name of ['includes', 'indexOf', 'lastIndexOf'])
      note(name, () => Array.prototype[name].apply(list, args));
return lines.join('\n');";
    assert_same(&format!("{TOOLS}{body}"));
}

#[test]
fn marks_get_the_order_of_the_engine() {
    let body = r"
// Marks of several classes and of none, some of which become others.
const marks = ['\u0301', '\u0316', '\u0345', '\u0334', '\u0344', '\u0f73', '\u0f81', '\u05b0', '\u3099',
  '\u0903', '\u20dd', '\u0338', '\ud834\udd65', '\ud834\udd6e', '\uff9e', '\u0315', '\u0f71', '\u0300'];
const starts = ['a', 'e\u0301', '\u00c5', '\uac00', '\uff76', '\u1100\u1161', '\ud834\udd5e', '='];
for (let round = 0; round < 25; round++) {
  let text = '';
  const kinds = 1 + random(marks.length);
  while (text.length < 5000) {
    text += starts[random(starts.length)];
    for (let left = random(round % 3 ? 900 : 9); left > 0; left--) text += marks[random(kinds)];
  }
  for (const form of [undefined, 'NFC', 'NFD', 'NFKC', 'NFKD', 'nfc', null])
    note(form, () => text.normalize(form));
  const other = random(2) ? text.normalize('NFD') : text.slice(0, -1) + 'b';
  note('compare', () => [text.localeCompare(other), other.localeCompare(text), text.localeCompare('b')]);
}
note('self', () => String.prototype.normalize.call(null));
note('self', () => String.prototype.localeCompare.call(undefined, 'a'));
note('other', () => 'null'.localeCompare(null));
return lines.join('\n');";
    assert_same(&format!("{TOOLS}{body}"));
}

/// An object that notes each use of it.
const NOTED: &str = r"
const uses = [];
const noted = (name, target) => new Proxy(target, {
  get(of, key) { uses.push(name + '.' + String(key)); const v = of[key]; return typeof v === 'function' && of instanceof RegExp ? v.bind(of) : v; },
  has(of, key) { uses.push(name + '?' + String(key)); return key in of; },
  set(of, key, value) { uses.push(name + '=' + String(key)); of[key] = value; return true; },
  deleteProperty(of, key) { uses.push(name + '-' + String(key)); return delete of[key]; },
});
const trace = (name, work) => {
  uses.length = 0;
  note(name, work);
  lines[lines.length - 1] += ' ' + uses.join();
};
";

#[test]
fn searches_read_each_property_once_and_in_the_order_of_the_engine() {
    let body = r"
const long = 'ab'.repeat(5000), wanted = 'ab'.repeat(60);
const text = (value) => ({toString: () => value});
const makes = [
  () => text(wanted), () => /ab/, () => /ab/g,
  ...[true, false, undefined, null, 0].flatMap((own) => [
    () => ({[Symbol.match]: own, ...text(wanted)}),
    () => ({[Symbol.match]: own, flags: 'g', ...text(wanted)}),
    () => ({[Symbol.match]: own, flags: null, ...text(wanted)}),
    () => ({[Symbol.split]: own, ...text(wanted)}),
    () => ({[Symbol.replace]: own, ...text(wanted)}),
    () => Object.assign(/ab/g, {[Symbol.match]: own}),
  ]),
  () => ({[Symbol.split]: (...all) => all.length, [Symbol.replace]: (...all) => all.length, ...text(wanted)}),
  () => ({[Symbol.split]: () => 'own', [Symbol.match]: true, ...text(wanted)}),
  () => Object.assign(() => 1, text(wanted)), () => RegExp.prototype, () => [wanted],
];
for (const [at, make] of makes.entries())
  for (const name of ['includes', 'indexOf', 'lastIndexOf', 'startsWith', 'endsWith', 'split', 'replace', 'replaceAll'])
    for (const self of [long, 'short ab', noted('self', text(long)), null])
      for (const other of [undefined, noted('other', {valueOf: () => 2, toString: () => '2'})])
        for (const own of [make(), noted('part', make())])
          trace(name + at, () => String.prototype[name].call(self, own, other));
return lines.join('\n');";
    assert_same(&format!("{TOOLS}{NOTED}{body}"));
}

/// How the next two tests call the methods of a list.
const CALLS: &str = r"
const calls = [
  ['includes', 3], ['includes', undefined], ['indexOf', 3, -4], ['lastIndexOf', 3], ['lastIndexOf', 3, -2],
  ['join', ''], ['join'], ['toLocaleString'], ['reverse'], ['shift'], ['unshift', 8, 9], ['unshift'],
  ['slice'], ['slice', 1, -1], ['slice', -2], ['splice', 1, 2], ['splice', 1, 1, 7, 8, 9], ['splice', 2],
  ['sort'], ['sort', (a, b) => b - a], ['sort', 1], ['copyWithin', 0, 2], ['copyWithin', 2, 0, 3],
  ['concat'], ['concat', [1, , 2], 5], ['flat'], ['flat', 2], ['flat', 0], ['flat', Infinity], ['flat', '1'],
  ['flatMap', (item, at, list) => [item, at, list.length]], ['flatMap', function () { return [typeof this, , [1]]; }, 'me'],
  ['flatMap', 1],
];
const shown = (value) => {
  if (!Array.isArray(value) && !(value && typeof value === 'object' && 'length' in value)) return String(value);
  const keys = Object.keys(value);
  return Array.isArray(value) + '/' + value.length + '/' + hash(keys.map((key) => {
    const item = value[key];
    return key + '=' + (Array.isArray(item) ? shown(item) : String(item));
  }).join());
};
";

#[test]
fn lists_of_each_kind_are_used_as_in_the_engine() {
    let body = r"
class Own extends Array {}
const makes = [
  () => [3, 1, 2, 3], () => [3, , 1, undefined, , 2], () => [1, [2, [3, [4, , 5]], ,], [[]]], () => Own.from([3, 1, 2]),
  () => ({length: 4, 0: 3, 2: 1}), () => ({length: '3', 0: 2, 1: 1}), () => ({get length() { uses.push('length'); return 3; }, 1: 3}),
  () => ({}), () => ({length: -1}), () => Object.freeze([3, 1, 2]), () => new Uint8Array([3, 1, 2]),
  () => (function () { return arguments; })(3, 1, 2), () => new String('312'),
  () => ({length: 2, 0: 1, 1: 2, [Symbol.isConcatSpreadable]: true}),
  () => Object.assign([2, 1], {[Symbol.isConcatSpreadable]: false}), () => Object.assign([2, 1], {[Symbol.isConcatSpreadable]: null}),
  () => Object.assign([2, 1], {constructor: {[Symbol.species]: function (length) { this.made = length; }}}),
];
for (const [at, make] of makes.entries())
  for (const [name, ...args] of calls)
    for (const watched of [false, true]) {
      const own = make();
      const list = watched ? noted('list', own) : own;
      trace(at + name, () => {
        const result = Array.prototype[name].apply(list, args);
        return (result === list) + shown(result === list ? own : result) + (result && result.constructor === Own);
      });
      lines.push(shown(own));
    }
for (const self of [null, undefined, 5, 'abc', Symbol('s')])
  for (const [name, ...args] of calls) note(name, () => shown(Array.prototype[name].apply(self, args)));
return lines.join('\n');";
    assert_same(&format!("{TOOLS}{NOTED}{CALLS}{body}"));
}

/// The longer lists have more places than fit into the memory of the engine.
#[test]
fn lists_with_many_empty_places_give_the_results_of_the_engine() {
    let body = r"
const made = (length) => { const list = []; list[length - 1] = 3; list[5] = 1; list[70] = undefined; list[length - 9] = [2, , 3]; return list; };
for (const length of [100, 600000]) {
  for (const [name, ...args] of calls) {
    const list = made(length);
    note(name, () => { const result = list[name](...args); return (result === list) + shown(result); });
    lines.push(shown(list));
  }
  const list = made(length);
  note('nested', () => shown([0, list, [list]].flat()));
  note('nested', () => shown([0, [[list]]].flat(3)));
  note('nested', () => shown([[list]].flat()[0]));
  note('made', () => shown([1, 2].flatMap((n) => n === 1 ? list : [list])));
  note('joined', () => shown([1].concat(list, [2], list)));
  note('own', () => shown([1].concat(Object.assign(made(length), {[Symbol.isConcatSpreadable]: false}))));
  let each = 0;
  list.forEach(() => each++);
  note('each', () => each + ' ' + String(list).length);
}
return lines.join('\n');";
    let body = format!("{TOOLS}{CALLS}{body}");
    assert_alike(both_with(8 * 1024 * 1024, &body));
}

/// A package can change the globals. The functions still do the same.
#[test]
fn other_globals_change_no_result() {
    let body = r"
const marks = 'a' + '\u0301\u0316\u0345\u0334'.repeat(3000), long = 'ab'.repeat(5000), part = 'ab'.repeat(60);
const list = [3, 1, , 2];
const works = [
  () => marks.normalize(), () => marks.normalize('NFKD'), () => marks.localeCompare('b'),
  () => long.includes(part), () => long.lastIndexOf(part), () => long.split(part).length, () => long.replace(part, '$&$$x'),
  () => long.replaceAll(part + 'a', () => 'x').length, () => long.trim().length, () => long.startsWith(part),
  () => list.includes(2), () => list.slice(1).length, () => list.concat([1], list).length, () => [[1], [2]].flat().length,
  () => { try { return long.includes(/a/); } catch (error) { return error.message; } },
  () => list.flatMap((n) => [n, n]).length,
];
const results = () => { const all = []; for (let i = 0; i < works.length; i++) all[i] = '' + works[i](); return all; };
const before = results();
const {defineProperty} = Object;
const wrong = () => { throw 'changed'; };
for (const name of ['exec', 'test', 'flags', 'global', 'unicode', 'source', Symbol.replace, Symbol.match, Symbol.split])
  if (name !== Symbol.match) defineProperty(RegExp.prototype, name, {get: wrong});
const others = [
  [[][Symbol.iterator]().__proto__, ['next']], [Map.prototype, ['get', 'set', 'has', 'keys']],
  [String.prototype, ['slice', 'indexOf', 'codePointAt', Symbol.iterator]],
  [globalThis, ['Map', 'Symbol', 'RegExp', 'Array', 'Proxy', 'Reflect', 'Math', 'Object', 'String']],
  [Array.prototype, ['sort', 'push', 'map', 'forEach', 'fill', 'keys', Symbol.iterator]],
];
for (let i = 0; i < others.length; i++)
  for (let j = 0; j < others[i][1].length; j++) defineProperty(others[i][0], others[i][1][j], {value: wrong});
const after = results();
for (let i = 0; i < before.length; i++) if (before[i] !== after[i]) return 'other ' + i;
return 'same ' + before.length;";
    let answer = session(body, Duration::from_secs(60)).call("{}", 0.0);
    assert_eq!(answer.unwrap(), "same 16");
}

#[test]
fn long_functions_end_at_the_limit() {
    let time = Duration::from_millis(100);
    for (texts, works) in [
        (
            "const t = 'a'.repeat(4e5), p = 'a'.repeat(2e5) + 'b';",
            SEARCHES,
        ),
        (
            "const t = '€' + 'a'.repeat(4e5), p = 'a'.repeat(2e5) + '€';",
            SEARCHES,
        ),
        (
            "const t = 'a' + '\\u0301\\u0316'.repeat(4e5);",
            &["t.normalize()", "t.localeCompare('a')"],
        ),
        (
            "const t = '€'.repeat(2e7);",
            &["t.includes('y')", "t.isWellFormed()"],
        ),
        (
            "const t = 'x'.repeat(8e6), u = (t + '€').slice(0, -1);",
            &["t.startsWith(u)", "u.endsWith(t)"],
        ),
        (
            "const p = Array(2e6).fill('b');",
            &["p.includes('c')", "p.lastIndexOf('c')", "p.fill('c')"],
        ),
        ("const b = new Uint8Array(5e7);", &["b.reverse()"]),
        (
            "const t = []; t[1e9] = 1;",
            &[
                "t.slice()",
                "t.concat()",
                "[].concat(t)",
                "t.flat()",
                "[t].flat()",
                "[0].flatMap(() => t)",
                "t.join('')",
                "t.reverse()",
                "t.sort()",
                "t.shift()",
                "t.unshift(0)",
                "t.splice(0, 1)",
                "t.copyWithin(0, 1)",
            ],
        ),
    ] {
        for work in works {
            // The engine asks once in this time, or more seldom.
            let body = format!("{texts} for (let i = 0; i < 9000; i++) {work}; return ''");
            let session = session(&body, time);
            let started = Instant::now();
            let answer = session.call("{}", 0.0);
            let took = started.elapsed();
            assert_eq!(answer, Err(Failure::Interrupted), "{work}");
            println!("{took:?} {work}");
            // A slow computer has some time too.
            assert!(took < Duration::from_secs(15), "{took:?} {work}");
        }
    }
}
const SEARCHES: &[&str] = &[
    "t.includes(p)",
    "t.indexOf(p)",
    "t.lastIndexOf(p)",
    "t.split(p)",
    "t.replace(p, '')",
    "t.replaceAll(p, '')",
];

/// JavaScript can catch the error of a function that had to stop.
#[test]
fn a_call_that_goes_on_after_its_limit_has_no_answer() {
    let body =
        "const t = 'x'.repeat(4e6) + '€'; try { for (;;) t.includes('y') } catch {} return 'late'";
    let answer = session(body, Duration::from_millis(50)).call("{}", 0.0);
    assert_eq!(answer, Err(Failure::Interrupted));
}
