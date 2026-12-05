// The one error class every failure of libweida_http throws (docs/c/README.md
// R9, docs/libraries/http-js.md section 7): the shared base's `code` and
// `errno`, the kind of failure it is, and libweida_http's thread-local
// record, which the addon sets from the call that failed.
import native from "./native.js";
import { WeidaError } from "./shared/errors.js";

export class HttpError extends WeidaError {
  constructor(message) {
    super(message);
    this.name = "HttpError";
    /** What failed, as the Python package names its exception class: "Io",
     * "Timeout", "Reset", "TooLarge", "InvalidUrl", ...; "HttpError" for a
     * code this package does not know. */
    this.kind = "HttpError";
    /** What the library names beyond the message: the step of a "Timeout"
     * (`the TCP connect`, ...), the feature of an "Unsupported"
     * (`CONNECT`, ...). */
    this.condition = null;
    /** The raw OS error of an "Io" failure, when it carried one. */
    this.osCode = null;
    /** The error code of a "Reset": HTTP/2's RST_STREAM or HTTP/3's stream
     * reset code, saturated to a C int. */
    this.reasonCode = null;
    /** The cap of a "TooLarge", in bytes: a number, or a BigInt past
     * Number.MAX_SAFE_INTEGER. */
    this.max = null;
  }
}

native.setErrorClass(HttpError);
