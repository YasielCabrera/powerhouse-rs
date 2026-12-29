//! The methods of `src/methods.js` give the results of the engine, and end at
//! the limit of a call.
use ph_quickjs::{Budget, Failure, Limits, STACK, Session, system_random};
use rquickjs::{Context, Runtime};
use std::io::Write;
use std::time::{Duration, Instant};

const HEAP: usize = 64 * 1024 * 1024;

fn session(body: &str, time: Duration) -> Session {
    session_with(HEAP, body, time)
}
fn session_with(heap_bytes: usize, body: &str, time: Duration) -> Session {
    start(heap_bytes, body, Budget::Time(time)).unwrap()
}
fn start(heap_bytes: usize, body: &str, budget: Budget) -> Result<Session, Failure> {
    let bundle =
        format!("globalThis.PowerhouseCodeFirst = {{descriptions: '[]', call(line) {{ {body} }}}}");
    let limits = Limits {
        budget,
        heap_bytes,
        stack_bytes: STACK,
    };
    Ok(Session::start(&bundle, limits, system_random)?.0)
}
/// A slow computer needs more than a short limit for the start.
fn session_soon(heap_bytes: usize, body: &str, mut time: Duration) -> Session {
    loop {
        match start(heap_bytes, body, Budget::Time(time)) {
            Ok(session) => return session,
            Err(error) => assert!(time < Duration::from_secs(5), "{error:?}"),
        }
        time *= 2;
    }
}

/// The answer of this code here, and the one of the engine without `methods.js`.
fn both_with(heap: usize, body: &str) -> (String, String) {
    let ours = session_with(heap, body, Duration::from_secs(60)).call("{}", 0.0);
    (ours.unwrap(), engine(body))
}
fn engine(body: &str) -> String {
    let runtime = Runtime::new().unwrap();
    runtime.set_max_stack_size(STACK);
    let context = Context::full(&runtime).unwrap();
    let answer = context.with(|ctx| ctx.eval(format!("(() => {{ {body} }})()")));
    answer.unwrap()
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

#[test]
fn other_objects_and_iterators_are_used_as_in_the_engine() {
    let body = r"
const spreads = Symbol.isConcatSpreadable;
const throws = (name, own = {}) => Object.defineProperty(own, name, {enumerable: true, configurable: true, get() { uses.push('throws'); throw new RangeError(String(name)); }});
class Own extends Array {}
const objects = [
  () => ({}), () => ({length: 2, 0: 1, 1: 2}), () => ({length: 3, 0: 1, 2: '€', [spreads]: true}), () => ({length: '2', 0: 1, [spreads]: 1}),
  () => ({length: 2, 0: 1, [spreads]: false}), () => ({[spreads]: true}), () => ({length: -1, [spreads]: true}), () => throws(spreads),
  () => throws('length', {[spreads]: true}), () => throws(1, {length: 3, 0: 1, [spreads]: true}), () => ({length: 2 ** 53, get 0() { throw new EvalError('first'); }, [spreads]: true}),
  () => Object.create({length: 2, 1: 1, [spreads]: true}), () => Object.assign(() => 1, {[spreads]: true}), () => Object.assign(/a/, {[spreads]: true, length: 1, 0: 'a'}),
  () => Object.assign(new String('a€'), {[spreads]: true}), () => Object.assign(new Uint8Array(3), {[spreads]: true}),
  () => Object.create(noted('parent', {length: 1, 0: 5, [spreads]: true})), () => Object.create(noted('parent', {})), () => new Proxy([1, , 2], {}), () => Own.of(1, 2), () => null, () => 5n,
];
const items = (list) => Array.from(list, (item) => typeof item === 'object' && item !== null ? 'object' : String(item)).join();
const revoked = () => { const {proxy, revoke} = Proxy.revocable([], {}); revoke(); return proxy; };
for (const first of [1, throws(spreads), throws('length', {[spreads]: true})]) trace('revoked', () => [].concat(first, revoked()));
for (const [at, make] of objects.entries())
  for (const watched of [false, true]) {
    const own = make();
    const one = watched && own instanceof Object ? noted('one', own) : own;
    trace('concat' + at, () => { const all = [0].concat(one, [1, , 2], one); return Object.keys(all).join() + items(all) + all.indexOf(one) + all.length; });
    trace('self' + at, () => { const all = Array.prototype.concat.call(one, 3); return (all[0] === one) + items(all) + all.length; });
  }

const steps = (...all) => { let at = 0; return {next(...args) { uses.push('next' + args.length + (this === undefined)); return all[at++] ?? {done: true, value: 9}; }, return(...args) { uses.push('return' + args.length); return {}; }}; };
const step = (value) => ({value, done: false});
const fives = (left = 9) => ({next: () => left-- > 0 ? step(5) : {done: true}});
const iterators = [
  () => [1, , '€', NaN, -0, 5].values(), () => new Set([1, 5, '€']).values(), () => new Map([[1, 5]]).values(), () => 'a€\ud83d\ude00'[Symbol.iterator](), () => (function* () { try { yield 1; yield 5; yield 0; } finally { uses.push('end'); } })(),
  () => steps(step(1), step(5), step(0)), () => steps(step(1), 5), () => steps(step(1), {get done() { throw new EvalError('done'); }}), () => steps(step(1), {done: 0, get value() { throw new EvalError('value'); }}),
  () => ({}), () => ({next: 5}), () => throws('next'), () => throws('return', fives()), () => ({...fives(), return: 1}), () => ({...fives(), return: () => 1}), () => ({next() { throw new EvalError('next'); }}), () => 7, () => undefined,
  () => [1, 5, 6, 7].values().map((x) => x + 1), () => [1, 5].values().drop(1),
];
const works = [
  ['drop', 0], ['drop', 1], ['drop', 5000], ['drop', Infinity], ['drop', NaN], ['drop', -1], ['drop'], ['drop', {valueOf: () => 1}], ['drop', 1n], ['drop', '1'],
  ['includes', 5], ['includes', NaN], ['includes', 0], ['includes', undefined], ['includes', 9], ['includes', 5, 1], ['includes', 5, '1'], ['includes', 5, -1], ['includes', 5, 0.5], ['join'], ['join', '€'], ['join', ''], ['join', Symbol('s')], ['join', {toString() { throw new URIError('join'); }}],
];
for (const [at, make] of iterators.entries())
  for (const [name, ...args] of works)
    for (const watched of [false, true]) {
      const own = make();
      const one = watched && own instanceof Object ? noted('one', own) : own;
      trace(at + name, () => { const made = Iterator.prototype[name].apply(one, args); if (typeof made !== 'object') return made; const first = made.next(); return [first.value, first.done, made.return().done, made.next().done].map(String).join(); });
    }

const likes = [
  () => new Set([5, 1, '€']), () => new Map([[5, 1]]), () => ({size: 3, has: (x) => x === 5, keys: () => [5, , 7].values()}), () => ({size: 0, has: (...all) => all.length === 1, keys: (...all) => steps(step(all.length), step(5))}),
  () => ({size: NaN, has() {}, keys() {}}), () => ({has() {}, keys() {}}), () => ({size: 1, keys() {}}), () => ({size: 1, has() {}}), () => ({size: -1, has() {}, keys() {}}), () => ({size: 0, has() { return true; }, keys() {}}),
  () => ({size: 0, has() {}, keys: () => 5}), () => ({size: 0, has() { throw new EvalError('has'); }, keys() { throw new EvalError('keys'); }}), () => throws('size'), () => throws('keys', {size: 1, has() {}}), () => [5], () => 5, () => undefined,
  () => ({size: {valueOf: () => 0}, has() { return this.size !== 0; }, keys() { return [this.size].values(); }}), () => Object.assign(new Set([5]), {keys: () => [1].values()}), () => new Proxy(new Set([5]), {}),
];
for (const [at, make] of likes.entries())
  for (const name of ['difference', 'intersection', 'isDisjointFrom', 'isSubsetOf', 'isSupersetOf', 'symmetricDifference', 'union'])
    for (const self of [[], [5], [5, 1, undefined, 2]])
      for (const watched of [false, true]) {
        const own = make();
        const one = watched && own instanceof Object ? noted('one', own) : own;
        trace(at + name, () => { const made = new Set(self)[name](one); return made instanceof Set ? [...made].map(String).join() : made; });
      }
note('set', () => Set.prototype.union.call([], new Set()));

const numbers = [5, '5', ' 0x1f\n', '', 'a', '-7', '9'.repeat(5000), ' '.repeat(5000) + '1', 'z'.repeat(5000), 1.5, NaN, true, null, undefined, 7n, Symbol('s'), {}, [5], {valueOf: () => 3}, {toString: () => '4'}, throws('valueOf')];
for (const [at, value] of numbers.entries()) { note('big' + at, () => String(BigInt(value))); note('new' + at, () => new BigInt(value)); }
note('big', () => [BigInt.name, BigInt.length, typeof BigInt, (5n).constructor === BigInt, 5n instanceof BigInt, Object(5n) instanceof BigInt, String(BigInt), BigInt.asIntN(3, 7n), Object.getOwnPropertyNames(BigInt)].join());
for (const [own, name] of [[globalThis, 'BigInt'], [BigInt.prototype, 'constructor'], [JSON, 'stringify'], [RegExp.prototype, 'exec'], [RegExp.prototype, 'compile'], [Iterator.prototype, 'drop'], [Set.prototype, 'union']]) {
  const {value, enumerable, writable, configurable} = Object.getOwnPropertyDescriptor(own, name);
  lines.push([name, value.name, value.length, enumerable, writable, configurable].join());
}
return lines.join('\n');";
    assert_same(&format!("{TOOLS}{NOTED}{body}"));
}

/// An engine that still has an object cannot close, and ends the program.
#[test]
fn an_iterator_frees_what_it_drops() {
    let body = "return '' + [{}, {}, 'a'].values().drop(2).next().value";
    let answer = session(body, Duration::from_secs(60)).call("{}", 0.0);
    assert_eq!(answer.unwrap(), "a");
}

/// With a long list of names, the engine writes only the values themselves.
#[test]
fn json_with_many_names_is_the_one_of_the_engine() {
    let body = r"
const few = ['b', 'a', '', '€', 1, 0, -0, 1.5, 'length', 'toJSON', '__proto__', 'a', new String('c'), new Number(7), {toString: () => 'x'}, null, undefined, true, 5n, Symbol('s'), ['d'], '\ud800'];
const more = (count) => Array.from({length: count}, (_, i) => 'k' + i);
const throws = (name, own = {}) => Object.defineProperty(own, name, {enumerable: true, configurable: true, get() { uses.push('throws'); throw new RangeError(name); }});
class Own extends Array {}
const holes = [...few, ...more(200)]; delete holes[3]; delete holes[90];
const lists = [
  () => few, () => [...few, ...more(150)], () => [...more(150), ...few], () => Array(500).fill('a'), () => [...few, ...more(700)], () => holes, () => Own.from([...more(200), ...few]),
  () => noted('list', few), () => noted('list', [...more(140), ...few]), () => throws(150, more(200)), () => throws(2, [...few]), () => [...more(200), {__proto__: null}, Object.assign(new String('q'), {toString: () => 'b'})],
  () => new Proxy(few, {get: (of, key) => key === 'length' ? '7.5' : of[key]}), () => new Proxy(few, {get: (of, key) => key === 'length' ? 1n : of[key]}), () => { const {proxy, revoke} = Proxy.revocable([], {}); revoke(); return proxy; }, () => ({length: 1, 0: 'a'}),
];
const circle = {a: [1]}; circle.a.push({b: circle});
const again = {b: 1};
const values = [
  () => ({a: 1, z: 2, b: {b: [1, , undefined, () => 1, Symbol('s')], a: null}, '€': '€\ud800\n', 1: 'one', k5: true, k7: undefined, c: NaN, 7: -0}),
  () => [], () => ({}), () => [[], [{}], {k1: {}}], () => 'text', () => undefined, () => null, () => () => 1, () => Symbol('s'), () => 5n, () => ({a: 5n}), () => [,],
  () => new String('s€'), () => ({a: new Number(5), b: new Boolean(false), c: Object(5n)}), () => ({a: JSON.rawJSON('1e1000'), b: [JSON.rawJSON('2')]}),
  () => ({a: Object.assign(new String('x'), {toString: () => 'other'}), b: Object.assign(new Number(1), {valueOf: () => 2}), k3: new Date(0)}),
  () => circle, () => [again, again, {a: again}], () => ({toJSON(key) { uses.push('json' + key + typeof this); return {b: key, toJSON: 5}; }}), () => ({a: {toJSON(key) { return [key, this.b, {a: 1}]; }, b: 6}, b: {toJSON: () => undefined}, k1: [{toJSON: () => undefined}]}),
  () => throws('b', {a: 1, k1: 2}), () => throws('toJSON'), () => ({a: {b: throws('a')}}), () => Object.create({a: 1, b: 2, k3: 4}), () => noted('value', {a: 1, k2: [noted('item', {b: 2})]}), () => Object.create(noted('parent', {k4: 1})),
  () => noted('value', [1, {a: 2}]), () => new Uint8Array(2), () => new Map([['a', 1]]), () => Own.of({a: 1}), () => ({a: Object.assign(() => 1, {a: 1})}), () => { const {proxy, revoke} = Proxy.revocable({}, {}); revoke(); return {a: proxy}; },
];
const spaces = [undefined, 2, noted('space', new Number(2)), noted('space', new String('ab')), Object.assign(new Number(1), {valueOf: () => 1n}), Object.assign(new String('a'), {toString: () => Symbol('s')}), () => 1, '\t', '€-', 99, new Number(1.9), new String('ab'), {}, 'x'.repeat(20), throws('valueOf', new Number(1))];
for (const [i, list] of lists.entries())
  for (const [j, value] of values.entries())
    for (const [k, space] of spaces.entries()) {
      // Each pair has one space and the pairs together have all of them.
      if (k > 1 && (i + j) % spaces.length !== k) continue;
      trace([i, j, k].join(), () => JSON.stringify(value(), list(), space));
    }
BigInt.prototype.toJSON = function (key) { return key + typeof this + this; };
for (const list of lists.slice(0, 5)) note('big', () => JSON.stringify({a: 5n, b: Object(6n), k1: [7n]}, list()));
// With `__proto__`, the inner object has one level more.
note('deep', () => { let one = {}; for (let i = 0; i < 498; i++) one = i % 2 ? [one] : {a: one, b: i}; return JSON.stringify(one, more(150).concat(few), 1); });
// The object has a name only once a part before it was read.
const late = () => ({get k1() { this.k3 = 5; delete this.k4; return 1; }, k4: 2, k0: 3});
note('late', () => JSON.stringify(late(), more(200)));
Array.prototype.toJSON = function (key) { return {k1: this.length + key}; };
for (const space of [undefined, 2, '--']) note('lists', () => JSON.stringify({k1: [1, 2], k2: [[]]}, more(200), space));
return lines.join('\n').toWellFormed();";
    assert_same(&format!("{TOOLS}{NOTED}{body}"));
}

/// A Worker counts the work, and 40 million is what it has for two seconds.
#[test]
fn json_with_many_names_and_many_objects_costs_little_work() {
    let body = r"
const names = Array.from({length: 200}, (_, i) => 'k' + i);
return '' + JSON.stringify(Array(40000).fill({k1: 1, k7: 'a'}), names).length";
    let session = start(HEAP, body, Budget::Work(40_000_000)).unwrap();
    assert_eq!(session.call("{}", 0.0).unwrap(), "720001");
}

/// The indent alone needs more than the memory here.
#[test]
fn a_text_that_is_too_large_with_its_indent_ends_the_call() {
    let body = r"
let one = Array(20000).fill(1);
for (let i = 1; i < 500; i++) one = [one];
try { return '' + JSON.stringify(one, null, 10).length; } catch { return 'caught'; }";
    let session = start(HEAP, body, Budget::Time(Duration::from_secs(60))).unwrap();
    let answer = session.call("{}", 0.0);
    assert!(matches!(answer, Err(Failure::OutOfMemory)), "{answer:?}");
}

/// docs/packages.md promises these numbers. `tests/models.mjs` of `ph-worker` has
/// them for the engine in WebAssembly.
#[test]
fn functions_call_each_other_as_deep_as_promised() {
    let body = r"
const most = (works) => { let low = 0, high = 20000; while (low < high) { const middle = (low + high + 1) >> 1; try { works(middle); low = middle; } catch { high = middle - 1; } } return low; };
const chain = (depth) => { let one = {children: []}; for (let i = 1; i < depth; i++) one = {children: [one]}; return one; };
const call = (n) => n && 1 + call(n - 1);
const walk = (node) => { let count = 1; for (const child of node.children) count += walk(child); return count; };
const map = (node) => ({...node, children: node.children.map(map)});
const each = (node) => node.children.forEach((child) => each(child));
const sum = (node) => node.children.reduce((all, child) => all + sum(child), 1);
const parse = (depth) => JSON.parse('['.repeat(depth) + ']'.repeat(depth));
return [most(call), most(parse), ...[walk, map, each, sum].map((f) => most((depth) => f(chain(depth))))].join(' ');";
    // Less than the engine needs. The threads of a server have twice as much.
    let small = std::thread::Builder::new().stack_size(1 << 20);
    let run = || session(body, Duration::from_secs(60)).call("{}", 0.0);
    let depths = small.spawn(run).unwrap().join().unwrap().unwrap();
    // The log of a test that passes has this too.
    let report = format!("nested calls with a stack of {STACK} bytes: {depths}\n");
    std::io::stderr().write_all(report.as_bytes()).unwrap();
    let depths: Vec<usize> = depths.split(' ').map(|n| n.parse().unwrap()).collect();
    assert!(depths[0] >= 1000 && depths[1] >= 1000, "{report}");
    assert!(depths.iter().all(|depth| *depth >= 250), "{report}");
}

/// How many lists and objects in each other a function takes depends on the stack
/// that the engine needs for one, and so on the system. `JSON.stringify` has one
/// limit that is the same on each system, with and without many names.
#[test]
fn json_has_the_same_depth_on_each_system() {
    let tools = r"
const nest = (depth, list) => { let one = 1; for (let i = 0; i < depth; i++) one = list ? [one] : {a: one}; return one; };
const few = ['a'], many = ['a', ...Array.from({length: 200}, (_, i) => 'k' + i)];
const most = (works) => { let low = 0, high = 20000; while (low < high) { const middle = (low + high + 1) >> 1; try { works(middle); low = middle; } catch { high = middle - 1; } } return low; };
const depths = [];
for (const list of [false, true]) for (const names of [undefined, few, many, (key, value) => value]) for (const space of [undefined, new Number(2)]) depths.push(most((depth) => JSON.stringify(nest(depth, list), names, space)));";
    let body = format!("{tools} return depths.join(' ');");
    let ours = session(&body, Duration::from_secs(60)).call("{}", 0.0);
    // The indent makes the text of a deep value very long, so without one.
    let plain = engine(&format!(
        "{} const call = (n) => n && 1 + call(n - 1);
        return [...depths, most(call), most((depth) => JSON.parse('['.repeat(depth) + ']'.repeat(depth)))].join(' ');",
        tools.replace("[undefined, new Number(2)]", "[undefined]")
    ));
    // The log of a test that passes has this too.
    let report = format!("levels with a stack of {STACK} bytes: here {ours:?}, engine {plain}\n");
    std::io::stderr().write_all(report.as_bytes()).unwrap();
    assert_eq!(ours.unwrap(), ["500"; 16].join(" "), "{report}");
    for depth in plain.split(' ').take(8) {
        // The code around a call needs a part of the stack too.
        assert!(depth.parse::<usize>().unwrap() >= 750, "{report}");
    }
    let body = r"
const nest = (depth, end) => { for (let i = 0; i < depth; i++) end = {a: end}; return end; };
const texts = ['[{'.repeat(900), '\\\\\x22[{\\'.repeat(20000), '€\x22'.repeat(40000) + '['.repeat(600), '\\\\'.repeat(65535) + '\x22'];
for (const text of texts) for (const by of [undefined, null, ['a']]) note('text', () => JSON.stringify(nest(400, [text, text]), by));
for (const text of texts) note('one', () => JSON.stringify(text) + JSON.stringify([text]));
for (const space of [new Number(2), {}, new String(' '), '[', '{\x22', '\\', ' ]', new String('['), 99]) note('space', () => JSON.stringify([nest(300), 5, 'x'.repeat(5000)], null, space));
const marks = {a: [], b: {}, c: [[], {}], d: '[,:{\x22\\', e: ['\\\\', 'é€🚀\ud800', JSON.rawJSON('1e3')], '[:': {f: null, g: [undefined]}};
for (const space of [0, 1, 2, 10, 99, -1, 1.9, NaN, Infinity, '', '\t', '12345678901', '[', '{\x22', '\\', ',:]', 'é', '€', '🚀', '\ud83d', '\udc00', null, true, new Number(3), new String('ab')]) for (const value of [marks, [marks, [marks]], [], {}, 1, 'a', undefined, () => 1]) for (const by of [undefined, null, ['e', 'c', '1'], (key, value) => value]) note('gap', () => JSON.stringify(value, by, space));
note('long', () => JSON.stringify(Array(300).fill(marks).concat('🚀,'.repeat(40000)), null, ' ['));
note('wide', () => JSON.stringify(Array(3000).fill([[1], {a: {}}])));
return lines.join('\n');";
    assert_same(&format!("{TOOLS}{body}"));
}

#[test]
fn the_limit_of_a_stack_trace_is_as_in_the_engine() {
    let body = r"
const shape = (object) => { const {get, set, ...rest} = Object.getOwnPropertyDescriptor(object, 'stackTraceLimit') ?? {}; return [get?.name, set?.name, get?.length, set?.length, get && 'prototype' in get, JSON.stringify(rest)].join(); };
const count = () => { const deep = (n) => n ? deep(n - 1) : new Error('x').stack.split('\n').length; return Math.min(deep(20), 15); };
class Sub extends Error {}
note('shape', () => shape(Error));
note('first', () => Error.stackTraceLimit + typeof Error.stackTraceLimit + (count() > 9));
for (const value of [3, 0, -1, 2.7, '4', '', null, true, undefined, NaN, Infinity, 1e9, 7n, Symbol('s'), 'x', 5]) {
  note('set', () => { Error.stackTraceLimit = value; return Object.is(Error.stackTraceLimit, value) + String(count()); });
  note('sub', () => { Sub.stackTraceLimit = value; return Object.is(Sub.stackTraceLimit, value) + shape(Sub) + count(); });
  note('other', () => { const other = {}; return Reflect.set(Error, 'stackTraceLimit', value, other) + shape(other) + Object.is(Error.stackTraceLimit, value) + count(); });
}
const {get, set} = Object.getOwnPropertyDescriptor(Error, 'stackTraceLimit');
for (const self of [undefined, null, 5, {}]) { note('get', () => String(get.call(self))); note('call', () => set.call(self, 6) + count() + get.call(5)); }
note('other', () => { const other = {}; Error.stackTraceLimit = other; return Error.stackTraceLimit === other; });
note('own', () => { Object.defineProperty(Error, 'stackTraceLimit', {value: 2}); return shape(Error) + count(); });
note('none', () => delete Error.stackTraceLimit && String(Error.stackTraceLimit) + count());
return lines.join('\n');";
    assert_same(&format!("{TOOLS}{body}"));
    // The engine alone cannot close after this.
    let body =
        "for (const one of [{}, () => 1, [], {}]) Error.stackTraceLimit = one; return 'closes'";
    let answer = session(body, Duration::from_secs(60)).call("{}", 0.0);
    assert_eq!(answer.unwrap(), "closes");
}

/// The engine keeps no match to delete all of them.
#[test]
fn many_matches_are_deleted_in_little_memory() {
    let body = r"
const texts = {short: 'a b'.repeat(330000), wide: 'a €'.repeat(200000)};
for (const [name, text] of Object.entries(texts))
  for (const pattern of [/ /g, /a/gi, /\s+/gu, /(a)| /gy, /(a)\1*/g, / /, /x*/g]) {
    pattern.lastIndex = 7;
    note(name + pattern, () => text.replace(pattern, ''));
    note(name, () => pattern.lastIndex);
  }
const long = texts.short.slice(0, 9000);
class Sub extends RegExp { exec(text) { calls++; return super.exec(text); } }
let calls = 0;
note('sub', () => long.replace(new Sub('a', 'g'), '') + calls);
note('own', () => long.replace(Object.assign(/a/g, {exec: () => null}), ''));
note('own flags', () => long.replace(Object.defineProperty(/a/g, 'flags', {value: ''}), ''));
note('frozen', () => long.replace(Object.freeze(/a/g), ''));
note('object', () => / /g[Symbol.replace](new String(long), '') + / /g[Symbol.replace]({toString: () => long}, ''));
for (const self of [undefined, 5, {}, {flags: 'g', exec: () => null}]) note('self', () => RegExp.prototype[Symbol.replace].call(self, long, ''));
note('shape', () => { const {value, ...rest} = Object.getOwnPropertyDescriptor(RegExp.prototype, Symbol.replace); return [value.name, value.length, Object.values(rest)].join(); });
return lines.join('\n');";
    assert_same(&format!("{TOOLS}{body}"));
}

#[test]
fn back_references_in_long_texts_give_the_results_of_the_engine() {
    let body = r"
const patterns = [
  /(a+)b\1/, /(a+)b\1/g, /(a+)b\1/y, /(?<n>[ab]+)c\k<n>/g, /(?<n>[ab])\k<n>+/gd, /(b)?\1a/g, /\1(a)/g, /(a)|b\1/g, /(ab|c)(?:x|\1{2,3}?)c/gi,
  /(?<=\1(a))b/g, /(?<!(b)\1)c/g, /(?=(a+))\1b/g, /(?!(a)\1)[ab]c/g, /(.)\1/gsu, /(.)\1/gi, /(É|K)\1/giu, /(€|ab)c\1/gv, /([[ab]--[b]])\1/gv, /[\1](a)/g, /[\]\1](a)\1?/g,
  /\1/g, /\8(a)\9/g, /(a)\10/g, /(a)\01/g, /\k<n>/g, /k(?<k>a)\k<k>*/g, /(a)\\1/g, /\\\1(a)/g, /(a)(b)\2\1|(c)\3*(a)/g, /((a)|b)+\2/g, /(?:(a)|(b)|c\1\2)+?a/g, /^(.+?)c.{0,9}\1$/ms, /(?i:(a))\1/g, /(\/)\1/g,
  /(?<=\1(a))b/gi, /(?<=(a)\1)b/g, /(?<=(a|b).{0,9}\1{2,3}?)c/g, /(a)(?<=\1\1)/g, /(a)\1*?b/g, /(a)(?<!\1{2}b)c/gu, /(?<a>b)(?<=\k<a>+)a/g, /(a)\1234/g, /(a)\12+/g, /(a)\2+/g, /\k<a>+/g, /(?<a1>a)\k<a1>+/g, /[(](a)\2/g, /(?=(a))\1+/g,
  /ab/g, new RegExp('(a)\\1', 'g'), new RegExp('(a\n)\\1', 'g'),
];
const makes = [
  () => { let text = ''; while (text.length < 17000) text += 'abc€'[random(200) ? random(3) : 3]; return text; },
  () => { let text = ''; while (text.length < 17000) text += ['a', 'aa', 'b', 'c', 'É', 'é', 'K', 'k', '\u212a', '\n', '/', '\u0001', '\\'][random(13)]; return text; },
  () => { let text = ''; while (text.length < 16390) text += ['a', '\ud83d\ude00', '\ude00', 'k<n>', '\\1', '8a9', 'a0'][random(7)]; return text; },
];
const short = (text) => text.length + text.slice(0, 20) + text.slice(-20);
const shape = (match) => match && [match.index, match.length, match.map(String).map(short).join('|'), match.input.length, Object.keys(match).join(), JSON.stringify(match.groups)?.length, Object.getPrototypeOf(match.groups ?? {}) === null, match.indices && [match.indices.join('/'), JSON.stringify(match.indices.groups)]].join();
for (const [round, make] of makes.entries()) {
  const text = make();
  for (const [at, own] of patterns.entries()) {
    // Each expression has two of the texts.
    if (at % 3 === round) continue;
    const name = at + own.flags;
    for (const from of [0, 16384, 1e9, [-1, '7', NaN, {valueOf: () => 9}, {valueOf() { throw new EvalError('last'); }}][at % 5]]) {
      const pattern = new RegExp(own, own.flags);
      pattern.lastIndex = from;
      note(name, () => shape(pattern.exec(text)) + typeof pattern.lastIndex + String(typeof pattern.lastIndex === 'object' ? '' : pattern.lastIndex));
      note(name, () => shape(pattern.exec(text)) + pattern.test(text));
    }
    note(name, () => { own.lastIndex = 0; return (text.match(own) ?? []).map(String); });
    note(name, () => text.replace(own, (...all) => all.length + '$1'));
    note(name, () => text.replace(own, '<$1$&>'));
    note(name, () => text.split(own).map(String));
    note(name, () => text.search(own));
    if (own.global) note(name, () => [...text.matchAll(own)].map((match) => shape(match)));
    note(name, () => Object.freeze(new RegExp(own, own.flags)).exec(text)?.index);
  }
}
const long = 'ab'.repeat(9000) + '€';
class Sub extends RegExp { exec(text) { const match = super.exec(text); return match && Object.assign(match, {sub: true}); } }
note('sub', () => { const match = new Sub('(b)a\\1', 'g').exec(long); return [match.sub, match.index, long.replace(new Sub('(b)a\\1', 'g'), '-').length].join(); });
const one = /(a)b\1/g;
// The search needs most of the heap for this.
note('memory', () => /^(?:(a)\1)*$/.exec('a'.repeat(1000000)).length);
note('compile', () => [one.exec(long).index, one.compile('(b)a\\1', 'g') === one, one.exec(long).index, one.compile('x(y)\\1').exec(long), one.lastIndex].join());
const inside = (last) => { const own = /(a)b\1/, text = 'ab'.repeat(9000) + 'cdc'; own.exec(text); if (last) Object.defineProperty(own, 'lastIndex', {writable: false}); let error; try { own.compile({toString() { own.exec(text); return '(c)d\\1'; }}); } catch (caught) { error = caught.name; } return own.exec(text).index + String(error); };
note('inside', () => inside(false)); note('inside', () => inside(true));
for (const self of [null, undefined, 5, {}, RegExp.prototype, noted('self', /(a)\1/), Object.create(/a/)]) note('self', () => RegExp.prototype.exec.call(self, long));
for (const text of [long, 'abab', new String(long), {toString: () => long}, {toString() { throw new URIError('text'); }}, Symbol('s'), undefined, null, 5, ['undefined'.repeat(3000)]])
  for (const self of [/(a)b\1/, /un(d)?/, /(l)\1/, {}]) note('text', () => shape(RegExp.prototype.exec.call(self, text)));
note('none', () => shape(/un(d)?/.exec()));
return lines.join('\n');";
    assert_same(&format!("{TOOLS}{NOTED}{body}"));
}

/// A package can change the globals. The functions still do the same.
#[test]
fn other_globals_change_no_result() {
    let body = r"
const marks = 'a' + '\u0301\u0316\u0345\u0334'.repeat(3000), long = 'ab'.repeat(5000), part = 'ab'.repeat(60);
const list = [3, 1, , 2], twice = 'ab'.repeat(9000), like = {length: 3, 1: 1, [Symbol.isConcatSpreadable]: true};
const names = Array.from({length: 200}, (_, i) => 'k' + i), set = new Set(list), big = BigInt, json = JSON.stringify;
const {apply} = Reflect, {exec} = RegExp.prototype, {drop, includes, join} = Iterator.prototype;
const steps = () => { let left = 5; return {next: () => ({value: left, done: left-- === 0})}; };
const works = [
  () => marks.normalize(), () => marks.normalize('NFKD'), () => marks.localeCompare('b'),
  () => long.includes(part), () => long.lastIndexOf(part), () => long.split(part).length, () => long.replace(part, '$&$$x'),
  () => long.replaceAll(part + 'a', () => 'x').length, () => long.trim().length, () => long.startsWith(part),
  () => list.includes(2), () => list.slice(1).length, () => list.concat([1], list).length, () => [[1], [2]].flat().length,
  () => { try { return long.includes(/a/); } catch (error) { return error.message; } },
  () => list.flatMap((n) => [n, n]).length,
  () => list.concat(like).length, () => apply(includes, steps(), [2]), () => apply(join, steps(), ['-']),
  () => apply(drop, steps(), [5000]).next().done, () => set.isSupersetOf({size: 0, has() {}, keys: steps}), () => big(marks.length + ' '),
  () => json({k7: [1, 'x', {}], k150: marks.length}, names, 1), () => apply(exec, /(b)a\1/, [twice]).index,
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
  [globalThis, ['Map', 'Symbol', 'RegExp', 'Array', 'Proxy', 'Reflect', 'Math', 'Object', 'String', 'Set', 'WeakMap', 'TypeError', 'JSON', 'Number', 'Iterator']],
  [Set.prototype, ['add', 'has', 'delete']], [WeakMap.prototype, ['get', 'set', 'has', 'delete']], [JSON, ['stringify']], [Iterator.prototype, ['map', 'some']],
  [Array.prototype, ['sort', 'push', 'map', 'forEach', 'fill', 'keys', Symbol.iterator]],
];
for (let i = 0; i < others.length; i++)
  for (let j = 0; j < others[i][1].length; j++) defineProperty(others[i][0], others[i][1][j], {value: wrong});
const after = results();
for (let i = 0; i < before.length; i++) if (before[i] !== after[i]) return 'other ' + i;
return 'same ' + before.length;";
    let answer = session(body, Duration::from_secs(60)).call("{}", 0.0);
    assert_eq!(answer.unwrap(), "same 24");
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
                "new Set(t)",
                "t.values().drop(1e9).next()",
                "t.values().windows(1).drop(1e9).next()",
                "t.values().includes(5)",
                "t.values().join('')",
                "new Set([5]).union({size: 1, has() {}, keys: () => t.values()})",
                "new Set([5]).union(Object.assign(new Set([5]), {keys: () => t.values()}))",
                "new Set([5]).union(new (class extends Set { keys() { return t.values(); } })([5]))",
                "new Set([5]).isDisjointFrom({size: 0, has() {}, keys: () => t.values()})",
                "[].concat({length: 1e15, [Symbol.isConcatSpreadable]: true})",
                "JSON.stringify(1, t)",
            ],
        ),
        (
            "const t = new Set(Array(4e5).keys());",
            &["t.isSupersetOf(t)"],
        ),
        (
            "const t = ' '.repeat(8e6) + '1', p = '9'.repeat(3e5);",
            &["BigInt(t)", "BigInt(p)", "p == 1n"],
        ),
        (
            "const t = Array(1e6).fill('€'.repeat(2e6)), p = Array.from({length: 3e4}, (_, i) => i), o = Array(3e5).fill({});",
            &[
                "JSON.stringify(1, t)",
                "JSON.stringify(o, p)",
                "JSON.stringify(o, p.slice(0, 128))",
            ],
        ),
        (
            "const t = 'a'.repeat(2e6) + 'b' + 'a'.repeat(4e6), p = t + '€';",
            &[
                "/^(a+?)b.*?\\1c/.test(t)",
                "/^(a+?)b.*?\\1c/i.test(t)",
                "/^(?<n>a+?)b.*?\\k<n>c/iu.exec(p)",
                "p.replace(/^(a+?)b.*?\\1c/, '')",
                "/^(a+)b[^]*?(?<=\\1)x/.test(t)",
            ],
        ),
    ] {
        for work in works {
            // The engine asks once in this time, or more seldom.
            let body = format!("{texts} for (let i = 0; i < 9000; i++) {work}; return ''");
            let session = session_soon(HEAP, &body, time);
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
    let answer = session_soon(HEAP, body, Duration::from_millis(50)).call("{}", 0.0);
    assert_eq!(answer, Err(Failure::Interrupted));
}

/// The code of a package runs at the start too.
#[test]
fn a_start_ends_whatever_the_code_catches() {
    let (sender, done) = std::sync::mpsc::channel();
    let budgets = [
        Budget::Time(Duration::from_millis(500)),
        Budget::Work(50_000_000),
    ];
    for budget in budgets {
        let sender = sender.clone();
        std::thread::spawn(move || {
            let bundle = "const stop = {[Symbol.dispose]() { for (;;); }};
                for (;;) { try { using a = stop, b = stop; } catch {} }";
            let limits = Limits {
                budget,
                heap_bytes: HEAP,
                stack_bytes: STACK,
            };
            let ended = Session::start(bundle, limits, system_random).err();
            sender.send(ended).unwrap();
        });
    }
    for budget in budgets {
        let ended = done.recv_timeout(Duration::from_secs(60));
        assert_eq!(ended, Ok(Some(Failure::Interrupted)), "{budget:?}");
    }
}

/// Each of these catches what it can and goes on. A call still ends at its limit,
/// the engine closes, and it takes a next call as before.
#[test]
fn a_call_ends_whatever_the_code_catches() {
    let head = r"
const slow = {[Symbol.iterator]: () => ({next: () => ({value: 1, done: false}), return() { for (;;); }})};
const loops = function* () { try { for (;;) yield 1; } finally { for (;;); } };
const nested = (depth) => { try { for (const x of slow) { if (depth) nested(depth - 1); throw 1; } } finally { for (;;); } };
const keep = [], pad = '€'.repeat(2e5), names = Array.from({length: 200}, (_, i) => 'k' + i);
let last = null, count = 0;
const stop = {[Symbol.dispose]() { for (;;); }, toString() { for (;;); }}, one = () => 1;
const circle = () => { const a = {}, b = {a}; a.b = b; return Object.fromEntries(Object.entries({a, b})); };
const fill = () => { for (let size = 1e5; size >= 1; size = size / 10 | 0) try { for (;;) keep.push(new Uint8Array(size)); } catch {} };
if (line === 'next') { const deep = (n) => n && 1 + deep(n - 1); return 'next' + deep(50) + JSON.stringify([...[1, {}].values().drop(1)]); }
";
    let works = [
        "for (;;);",
        "for (const x of slow) throw 1;",
        "nested(20);",
        "for (const x of loops()) throw 1;",
        "loops().next().value.x.y;",
        "Error.prepareStackTrace = () => { for (;;); }; null.x;",
        "Error.prepareStackTrace = () => { for (;;) { try { for (;;); } catch {} } }; null.x;",
        "Error.prepareStackTrace = (error, sites) => { keep.push(sites); return sites; }; null.x;",
        // The engine asks at each second step here, which is always the same one.
        "Error.prepareStackTrace = () => { for (;;); }; for (;;) { try { null.x } catch {} }",
        "Error.stackTraceLimit = {valueOf() { for (;;); }}; null.x;",
        "(async () => { for (;;); })();",
        "(async () => { try { await 1; for (;;); } finally { for (;;); } })();",
        "(async function* () { try { yield 1; } finally { for (;;); } })().next();",
        "for (;;) last = {last};",
        "for (;;) keep.push({keep});",
        "fill(); for (;;) { try { for (;;) last = {last}; } catch { last = [last]; } }",
        "fill(); for (;;);",
        "for (;;) { try { const own = circle(); } catch {} if (count++ % 50 === 0) try { pad.includes('y'); } catch {} }",
        "new Promise(() => { for (;;); });",
        "Reflect.defineProperty(new Float64Array(1), '0', {value: {valueOf() { for (;;); }}});",
        "[3, {}, 1].sort(() => { for (;;); });",
        "'aaa'.replace(/a/g, () => { for (;;); });",
        "new Proxy({}, {get() { for (;;); }}).x;",
        // The engine drops the errors of these.
        "using a = stop, b = stop;",
        "using a = stop, b = stop, c = stop;",
        "using a = stop, b = stop, c = stop, d = stop, e = stop, f = stop, g = stop, h = stop;",
        "import(stop); import(stop); one();",
        "const stack = new DisposableStack(); for (let i = 0; i < 3000; i++) stack.use(stop); stack.dispose();",
        // The engine asks in a regular expression without a new count.
        "/(a+)+b/.test('a'.repeat(50));",
        "using a = {[Symbol.dispose]() { /(a+)+b/.test('a'.repeat(50)); }}, b = stop;",
    ];
    // With this, the code goes on for a while after a function had to stop.
    let after = r"
pad.includes('y'); JSON.stringify({k1: {k2: [1, {}]}}, names, 1); JSON.stringify([[pad]]); [5, {}, [1]].values().drop(1).toArray();
new Set([1, {}]).symmetricDifference(new Set([{}, 4])); new Set([1]).union({size: 1, has() {}, keys: () => [{}, 3].values()});
[].concat(new Proxy([1, {}], {}), {length: 1, 0: {}, [Symbol.isConcatSpreadable]: true}); /(a)b\1/g.exec(pad + 'aba'); (pad + 'a b').replace(/ /g, ''); BigInt('9'.repeat(5000));
(() => { class A extends Map { #x = {}; get x() { return this.#x; } } return new A([[1, {}]]).x; })(); Object.fromEntries(Object.entries({a: {}, b: [{}]})); [...loops().take(2)];";
    let budgets = [
        Budget::Time(Duration::from_millis(40)),
        Budget::Work(3_000_000),
    ];
    // Each program has its own thread, so that one without an end fails here.
    let (sender, done) = std::sync::mpsc::channel();
    let mut waiting = vec![];
    for (budget, heap) in [(0, HEAP), (1, HEAP), (0, 4 << 20), (1, 4 << 20)] {
        for work in works.into_iter().chain([after]) {
            let sender = sender.clone();
            let name = format!("{:?} {heap} {work}", budgets[budget]);
            waiting.push(name.clone());
            let body = format!("{head} for (;;) {{ try {{ {work} }} catch {{}} }}");
            let budget = budgets[budget];
            std::thread::Builder::new()
                .stack_size(4 << 20)
                .spawn(move || {
                    let session = match budget {
                        Budget::Time(time) => session_soon(heap, &body, time),
                        work => start(heap, &body, work).unwrap(),
                    };
                    // The limit can be short for a computer with so many threads.
                    let next = || {
                        let mut answers = (0..100).map(|_| session.call("next", 0.0));
                        let answer = answers.find(|answer| *answer != Err(Failure::Interrupted));
                        answer.unwrap_or(Err(Failure::Interrupted))
                    };
                    let work = || session.call("{}", 0.0);
                    let answers = [work(), next(), work(), next()];
                    drop(session);
                    sender.send((name, answers)).unwrap();
                })
                .unwrap();
        }
        // So many threads at a time are enough.
        while !waiting.is_empty() {
            let answer = done.recv_timeout(Duration::from_secs(60));
            let (name, answers) = answer.unwrap_or_else(|_| panic!("no end: {waiting:?}"));
            waiting.retain(|other| *other != name);
            let [first, next, again, last] = answers;
            for ended in [first, again] {
                let ended = ended.unwrap_err();
                let ends = matches!(ended, Failure::Interrupted | Failure::OutOfMemory);
                assert!(ends, "{ended:?} {name}");
            }
            for next in [next, last] {
                // The heap can still be full. A host takes a new engine then.
                let full = name.contains("4194304") || name.contains("async");
                if full && next == Err(Failure::OutOfMemory) {
                    continue;
                }
                assert_eq!(next.as_deref(), Ok("next50[{}]"), "{name}");
            }
        }
    }
}
