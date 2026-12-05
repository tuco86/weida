// The one error class every failure of libweida_nng throws (docs/c/README.md
// R9, docs/libraries/nng-js.md section 3): the shared base's `code` and
// `errno`, the kind of failure it is, and NNG's name for it from
// libweida_nng's thread-local record, which the addon sets from the call
// that failed.
import native from "./native.js";
import { WeidaError } from "./shared/errors.js";

export class NngError extends WeidaError {
  constructor(message) {
    super(message);
    this.name = "NngError";
    /** What failed, as the Python package names its exception class, which
     * is NNG's errno: "ESTATE", "ETIMEDOUT", "ECLOSED", "EPEERAUTH", ...;
     * "InvalidArgument", "Closed" and "Panic" for the C ABI's own codes;
     * "NngError" for a code this package does not know. */
    this.kind = "NngError";
    /** NNG's name for the failure ("NNG_ESTATE"), when the library names
     * one; null for the ABI's own codes. */
    this.condition = null;
  }
}

native.setErrorClass(NngError);
