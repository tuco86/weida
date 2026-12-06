/*
 * What the shared NIF sources need of libweida_mqtt (crates/beam/shared/
 * README.md, "A NIF's C side"): its stub header, in place of weida_mqtt.h,
 * and its names.
 */
#ifndef WEIDA_MQTT_BEAM_GLUE_H
#define WEIDA_MQTT_BEAM_GLUE_H

#include "shared.h"

#include "weida_mqtt_dyn.h"

#include "kinds.h"

#define LIB_PREFIX weida_mqtt
#define LIBRARY_VERSION weida_mqtt_version
#define LIBRARY_STRERROR weida_mqtt_strerror
#define LIBRARY_LAST_ERROR_MESSAGE weida_mqtt_last_error_message
#define LOADER_LOAD weida_mqtt_dyn_load

_Static_assert(WEIDA_MQTT_EAGAIN == ABI_EAGAIN && WEIDA_MQTT_EINTR == ABI_EINTR &&
                   WEIDA_MQTT_EINVAL == ABI_EINVAL && WEIDA_MQTT_ECLOSED == ABI_ECLOSED &&
                   WEIDA_MQTT_EPANIC == ABI_EPANIC,
               "libweida_mqtt's own codes are the shared ABI codes");

/* The client TLS terms of the connect options (tls.h). */
#define TLS_VERIFY_PEER WEIDA_MQTT_TLS_VERIFY_PEER
#define TLS_VERIFY_NONE WEIDA_MQTT_TLS_VERIFY_NONE
#include "tls.h"

#endif
