// The base of a package's handle classes, one class per C ABI handle: the
// handle in the HANDLE slot, the pending waits in WAITS (wait.js), `drop()`
// and `Symbol.dispose`.
//
// One source in crates/js/shared/lib, copied into each package's lib/shared/
// (crates/js/shared/README.md); `../native.js` is the package's own addon.
import native from "../native.js";
import { WAITS, cancelWaits } from "./wait.js";

/** The slot of a handle object that holds its native handle. */
export const HANDLE = Symbol("weida.handle");
const dispose = Symbol.dispose ?? Symbol.for("Symbol.dispose");

/** The native handle of `value`, which must be a `Class`. */
export function handleOf(value, Class) {
  if (!(value instanceof Class)) {
    throw new TypeError(`expected a ${Class.name}`);
  }
  return value[HANDLE];
}

/** Makes `object` the owner of `handle`. */
export function init(object, handle) {
  object[HANDLE] = handle;
  object[WAITS] = new Set();
  return object;
}

/** An object of a class without a public constructor, around `handle`. */
export function adopt(Class, handle) {
  return init(Object.create(Class.prototype), handle);
}

/** The handle of `object` for a consuming call (R6), its waits ended. */
export function consume(object) {
  cancelWaits(object);
  return object[HANDLE];
}

/** The TypeError of a class without a public constructor. */
export function noConstructor(name, how) {
  throw new TypeError(`${name} has no public constructor; ${how} makes one`);
}

export class Handle {
  /** Releases the handle now, ending its pending waits with ECLOSED. */
  drop() {
    cancelWaits(this);
    native.drop(this[HANDLE]);
  }

  [dispose]() {
    this.drop();
  }
}
