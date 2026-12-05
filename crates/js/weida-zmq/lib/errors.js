// The one error class every failure of libweida_zmq throws (docs/c/README.md
// R9, docs/libraries/zmq-js.md section 3): the shared base's `code` and
// `errno`, the kind of failure it is, and libweida_zmq's thread-local
// record, which the addon sets from the call that failed.
import native from "./native.js";
import { WeidaError } from "./shared/errors.js";

export class ZmqError extends WeidaError {
  constructor(message) {
    super(message);
    this.name = "ZmqError";
    /** What failed, as the Python package names its exception class: the
     * errno name for the library's own failures ("EAGAIN", "EFSM",
     * "EINVAL", ...), and "InvalidArgument", "Closed", "Panic" and
     * "Interrupted" for the C ABI's; "ZmqError" for a code this package
     * does not know. */
    this.kind = "ZmqError";
    /** libzmq's errno name of the failure, as the record carries it
     * (weida_zmq_last_error_errno): "EAGAIN" for the library's would-block,
     * null for a failure of the ABI's own and for a caller's own wait
     * giving up. */
    this.zmqErrno = null;
    /** Whether this is an EAGAIN of the caller's own wait giving up (the
     * call's `timeoutMs`), as opposed to the library's (ZMQ_SNDTIMEO,
     * ZMQ_RCVTIMEO, ZMQ_DONTWAIT). */
    this.expired = false;
  }
}

native.setErrorClass(ZmqError);
