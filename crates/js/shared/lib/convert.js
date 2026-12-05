// The argument conversions of a package's API: refused where they are
// written, naming the argument (TypeError for a value of the wrong kind,
// RangeError for one the protocol or the C types cannot hold), and the
// builders of C option handles.
//
// One source in crates/js/shared/lib, copied into each package's lib/shared/
// (crates/js/shared/README.md); `../native.js` is the package's own addon.
// Namespace imports, so the module still loads on a runtime that lacks one
// of the exports; the conversions that need it check at use.
import * as nodeCrypto from "node:crypto";
import * as os from "node:os";

import native from "../native.js";

const encoder = new TextEncoder();

export function describe(value) {
  return value === null ? "null" : typeof value === "string" ? "a string" : typeof value;
}

export function text(name, value) {
  if (typeof value !== "string") {
    throw new TypeError(`${name} is a string, not ${describe(value)}`);
  }
  if (value.includes("\0")) {
    throw new RangeError(`${name} holds a null byte`);
  }
  return value;
}

export function optionalText(name, value) {
  return value == null ? null : text(name, value);
}

/** Bytes as a Uint8Array: a Uint8Array (a Buffer is one) as it is, so a
 * payload read back is the array the caller gave, another ArrayBuffer view
 * or an ArrayBuffer viewed without a copy. A string is refused: a payload is
 * opaque bytes, and which encoding a text takes is the caller's choice. */
export function bytes(name, value) {
  if (value instanceof Uint8Array) {
    return value;
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  throw new TypeError(`${name} is bytes (a Uint8Array), not ${describe(value)}`);
}

export function optionalBytes(name, value) {
  return value == null ? null : bytes(name, value);
}

export function isBytes(value) {
  return value instanceof ArrayBuffer || ArrayBuffer.isView(value);
}

/** A duration in milliseconds as the C ABI takes it: rounded, not
 * truncated. */
export function millis(name, value) {
  if (typeof value !== "number") {
    throw new TypeError(`${name} is a number of milliseconds, not ${describe(value)}`);
  }
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name} must be a finite, non-negative number of milliseconds`);
  }
  const ms = Math.round(value);
  if (ms > Number.MAX_SAFE_INTEGER) {
    throw new RangeError(`${name} is too large`);
  }
  return ms;
}

/** `millis`, with null as the C ABI's none (-1, R7). */
export function optionalMillis(name, value) {
  return value == null ? -1 : millis(name, value);
}

/** A duration checked as `millis` checks it and kept as the caller wrote
 * it; null for none. */
export function duration(name, value) {
  if (value == null) {
    return null;
  }
  millis(name, value);
  return value;
}

/** An integer within a C type's range: a number, or a BigInt where the
 * type is wider than a safe integer. */
export function integer(name, value, max, min = 0) {
  if (typeof value === "bigint") {
    if (value < BigInt(min) || value > BigInt(max)) {
      throw new RangeError(`${name} is ${min} to ${max}, not ${value}`);
    }
    return value;
  }
  if (typeof value !== "number" || !Number.isInteger(value)) {
    throw new TypeError(`${name} is an integer, not ${describe(value)}`);
  }
  if (value < min || value > max) {
    throw new RangeError(`${name} is ${min} to ${max}, not ${value}`);
  }
  if (value > Number.MAX_SAFE_INTEGER) {
    throw new RangeError(`${name} is past Number.MAX_SAFE_INTEGER: pass a BigInt`);
  }
  return value;
}

export function optionalInteger(name, value, max, min = 0) {
  return value == null ? null : integer(name, value, max, min);
}

/** The options object of a constructor or call, its keys checked. */
export function optionsOf(value, known, what) {
  if (value == null) {
    return {};
  }
  if (typeof value !== "object") {
    throw new TypeError(`the options of ${what} are an object`);
  }
  for (const key of Object.keys(value)) {
    if (!known.includes(key)) {
      throw new TypeError(`unknown ${what} option: ${key}`);
    }
  }
  return value;
}

/** Whether `value` is an instance of `node:crypto`'s export `name`. */
export function isCrypto(value, name) {
  const Class = nodeCrypto[name];
  return typeof Class === "function" && value instanceof Class;
}

/** A C builder handle of `value` for the length of `use`. */
export function withBuilt(build, value, use) {
  const handle = build(value);
  try {
    return use(handle);
  } finally {
    native.drop(handle);
  }
}

/** Runs `settings(handle)`, dropping the handle when a setter fails. */
export function configured(handle, settings) {
  try {
    settings(handle);
  } catch (error) {
    native.drop(handle);
    throw error;
  }
  return handle;
}

export function isAnchor(value) {
  return (
    value instanceof Uint8Array ||
    typeof value === "string" ||
    value instanceof URL ||
    isCrypto(value, "X509Certificate")
  );
}

/** A certificate chain as PEM bytes: bytes, an X509Certificate or an array
 * of them. */
export function certPem(cert) {
  if (isCrypto(cert, "X509Certificate")) {
    return encoder.encode(cert.toString());
  }
  if (Array.isArray(cert) && cert.length > 0 && cert.every((c) => isCrypto(c, "X509Certificate"))) {
    return encoder.encode(cert.map((c) => c.toString()).join("\n"));
  }
  if (cert instanceof Uint8Array) {
    return cert;
  }
  throw new TypeError("identity.cert is PEM bytes, an X509Certificate or an array of them");
}

/** A private key as PEM bytes: bytes or a private KeyObject (as PKCS#8). */
export function keyPem(key) {
  if (isCrypto(key, "KeyObject")) {
    if (key.type !== "private") {
      throw new TypeError("identity.key is a private KeyObject");
    }
    return encoder.encode(key.export({ type: "pkcs8", format: "pem" }));
  }
  if (key instanceof Uint8Array) {
    return key;
  }
  throw new TypeError("identity.key is PEM bytes or a private KeyObject");
}

/** The default number of worker threads: one per core. */
export function defaultThreads() {
  const n = globalThis.navigator?.hardwareConcurrency;
  if (Number.isInteger(n) && n > 0) {
    return n;
  }
  try {
    return os.availableParallelism?.() ?? os.cpus().length ?? 1;
  } catch {
    return 1;
  }
}
