// The base of every weida package's error class (docs/c/README.md R9). A
// package derives its own class from it, adding the fields of its library's
// thread-local record, and registers that class with its addon
// (`native.setErrorClass`), which creates it with the message and sets
// `code`, `errno` and the record's fields from the call that failed.
//
// One source in crates/js/shared/lib, copied into each package's lib/shared/
// (crates/js/shared/README.md); `../native.js` is the package's own addon.
import native from "../native.js";

export class WeidaError extends Error {
  constructor(message) {
    super(message);
    this.name = "WeidaError";
    /** The R9 constant name, e.g. "WEIDA_EUNTRUSTED". */
    this.code = null;
    /** The positive status code. */
    this.errno = null;
  }
}

/** ECLOSED, one of the C ABI's own codes, the same in every library. */
const ECLOSED = 103;

/** The error a dropped, spent or consumed object fails with. */
export function closed() {
  return native.error(ECLOSED);
}
