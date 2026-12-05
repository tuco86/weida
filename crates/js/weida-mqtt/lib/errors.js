// The one error class every failure of libweida_mqtt throws (docs/c/README.md
// R9, docs/libraries/mqtt-js.md section 3): the shared base's `code` and
// `errno`, the kind of failure it is, and libweida_mqtt's thread-local
// record, which the addon sets from the call that failed (or from the event
// that ended the connection).
import native from "./native.js";
import { WeidaError } from "./shared/errors.js";

export class MqttError extends WeidaError {
  constructor(message) {
    super(message);
    this.name = "MqttError";
    /** What failed, as the Python package names its exception class:
     * "NotAuthorized", "Timeout", "InvalidTopic", ...; "MqttError" for a
     * code this package does not know. */
    this.kind = "MqttError";
    /** The MQTT reason code byte of `kind` (0x87 for "NotAuthorized"), null
     * for a failure MQTT gives no byte. */
    this.reasonCode = null;
    /** The rule or wait that failed, when the library names one: the broken
     * rule of WEIDA_MQTT_EINVALID_TOPIC, the wait of WEIDA_MQTT_ETIMEOUT,
     * the feature of WEIDA_MQTT_EUNAVAILABLE. */
    this.condition = null;
    /** The raw OS error of WEIDA_MQTT_EIO, when it carried one. */
    this.osCode = null;
  }
}

native.setErrorClass(MqttError);
