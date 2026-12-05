// The one error class every failure of libweida throws (docs/c/README.md
// R9): the shared base's `code` and `errno`, and libweida's thread-local
// record, which the addon sets from the call that failed.
import native from "./native.js";
import { WeidaError as ErrorBase } from "./shared/errors.js";

export class WeidaError extends ErrorBase {
  constructor(message) {
    super(message);
    /** "WEIDA_LOSS_*" for WEIDA_ECONNECTION_LOST, otherwise null. */
    this.lossCause = null;
    /** The peer's fingerprint for WEIDA_EUNTRUSTED, otherwise null. */
    this.fingerprint = null;
    /** The connection's largest payload for WEIDA_ETOO_LARGE, otherwise null. */
    this.max = null;
    /** The raw OS error of WEIDA_EIO, when it carried one, otherwise null. */
    this.osCode = null;
  }
}

native.setErrorClass(WeidaError);
