// The one error class every failure of libweida_nats throws (docs/c/README.md
// R9, docs/libraries/nats-js.md section 3): the shared base's `code` and
// `errno`, the kind of failure it is, and libweida_nats's thread-local
// record, which the addon sets from the call that failed.
import native from "./native.js";
import { WeidaError } from "./shared/errors.js";

export class NatsError extends WeidaError {
  constructor(message) {
    super(message);
    this.name = "NatsError";
    /** What failed, as the Python package names its exception class:
     * "NoResponders", "RequestTimeout", "InvalidSubject", ...; "NatsError"
     * for a code this package does not know. */
    this.kind = "NatsError";
    /** The rule or step that failed, where the library names one: the rule
     * a subject broke (WEIDA_NATS_EINVALID_SUBJECT), the server's -ERR
     * sentence (WEIDA_NATS_ESERVER), the handshake step that was waiting
     * (WEIDA_NATS_EHANDSHAKE_TIMEOUT). */
    this.condition = null;
    /** The bound that was exceeded, where there is one: the server's
     * max_payload of WEIDA_NATS_EPAYLOAD_TOO_LARGE, the table of
     * WEIDA_NATS_ETOO_MANY_SUBSCRIPTIONS, ... */
    this.max = null;
    /** The raw OS error of WEIDA_NATS_EIO, when it carried one. */
    this.osCode = null;
  }
}

native.setErrorClass(NatsError);
