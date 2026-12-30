// The instances of QuickJS, which run the models in JavaScript. They are a
// second WebAssembly module of the Worker, because the platform compiles no
// module while it runs. crates/ph-quickjs/examples/quickjs.rs has its functions.

/** The memory that engines without a call may keep, in bytes. */
const KEPT = 24 * 2 ** 20;
/** The status for the host: this engine made room, and a new one can go on. */
const ENDED = 4;
/** The same status as the one of the module. */
const INTERRUPTED = 2;

/** The engines of one object. */
export class Engines {
  #module;
  /** The one with the last call comes last. */
  #open = new Set();

  constructor(module) {
    this.#module = module;
  }
  /** The memory of all of them, in bytes. */
  get size() {
    return [...this.#open].reduce((sum, engine) => sum + engine.size, 0);
  }
  open() {
    return new Engine(this.#module, this.#open);
  }
}

/** One engine with one bundle. */
class Engine {
  #exports;
  #open;

  constructor(module, open) {
    this.#open = open;
    const { exports } = new WebAssembly.Instance(module, {
      env: {
        random: (address, size) =>
          crypto.getRandomValues(
            new Uint8Array(exports.memory.buffer, address, size),
          ),
        // The engine starts its random numbers with it. The clock of the model
        // is another one.
        __rquickjs_host_now_us: () => Date.now() * 1000,
      },
    });
    this.#exports = exports;
  }

  start(bundle, work, heap, stack) {
    return this.#run(bundle, (it) => it.start(BigInt(work), heap, stack));
  }
  /** `part` is how much of the work of a call it may use, from 1 to 0. */
  call(request, time, part) {
    return this.#run(request, (it) => it.call(time, part));
  }
  /** What the last call left over. */
  left() {
    return this.#exports?.left() ?? 0;
  }
  #run(input, work) {
    const it = this.#exports;
    if (!it) return ENDED;
    this.#open.delete(this);
    this.#open.add(this);
    this.#room();
    try {
      // The memory can move with each call.
      const address = it.reserve(input.length);
      new Uint8Array(it.memory.buffer).set(input, address);
      return work(it);
    } catch (error) {
      // A trap leaves an instance that nobody may use again.
      this.close();
      // In the middle of its own C code, the engine can only stop like this.
      if (it.used_up()) return INTERRUPTED;
      throw error;
    }
  }
  /** The memory of an instance never shrinks, so the oldest ones end. */
  #room() {
    const others = [...this.#open].slice(0, -1);
    let kept = others.reduce((sum, other) => sum + other.size, 0);
    for (const other of others) {
      if (kept <= KEPT) return;
      kept -= other.size;
      other.close();
    }
  }
  get size() {
    return this.#exports.memory.buffer.byteLength;
  }
  output() {
    const it = this.#exports;
    if (!it) return new Uint8Array();
    return new Uint8Array(it.memory.buffer).slice(
      it.output(),
      it.output() + it.output_size(),
    );
  }
  close() {
    this.#exports = undefined;
    this.#open.delete(this);
  }
}
