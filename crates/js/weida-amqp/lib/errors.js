// The one error class every failure of libweida_amqp throws (docs/c/README.md
// R9, docs/libraries/amqp-js.md section 6): the shared base's `code` and
// `errno`, the kind of failure it is (the Python package's class name: one of
// the 17 client failures, the 28 AMQP conditions or the five ABI codes), and
// libweida_amqp's thread-local record, which the addon sets from the call
// that failed.
import native from "./native.js";
import { WeidaError } from "./shared/errors.js";

export class AmqpError extends WeidaError {
  constructor(message) {
    super(message);
    this.name = "AmqpError";
    /** What failed, as the Python package names its exception class: a
     * client failure ("HandshakeTimeout", "Configuration", "Io", ...), an
     * AMQP condition ("NotFound", "LinkStolen", ...) or an ABI code
     * ("Timeout", "HandleClosed", ...); "AmqpError" for a code this package
     * does not know. */
    this.kind = "AmqpError";
    /** The `amqp:...` symbol the peer or this client closed with, as it
     * appeared on the wire, or the step a handshake timed out in; null where
     * there is none. */
    this.condition = null;
    /** The SASL code of a refused authentication (kind "Sasl"), else null. */
    this.reasonCode = null;
    /** The raw OS error of kind "Io", when it carried one. */
    this.osCode = null;
  }
}

native.setErrorClass(AmqpError);

/** Every condition kind and the `amqp:...` symbol it stands for, frozen: a
 * broker's documentation is written in symbols. */
export const CONDITIONS = native.CONDITIONS;

/** An AmqpError of kind "Configuration" this package raises itself: a value
 * refused where it is configured, before anything starts. */
export function configuration(message) {
  return native.errorWith(native.CONSTANTS.WEIDA_AMQP_ECONFIGURATION, null, message, null, 0);
}
