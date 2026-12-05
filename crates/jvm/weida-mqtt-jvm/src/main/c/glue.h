/*
 * The JNI library over libweida_mqtt: what the shared machinery of
 * crates/jvm/shared/src (shared.c, waiter.c, load.c and the generated
 * kinds.c, whose contract shared.h states) needs of libweida_mqtt. Every
 * weida_mqtt_ function is a call through the table of the loader stub
 * weida_mqtt_dyn.h, filled when `load(path)` opens libweida_mqtt or
 * libweida_full.
 */
#ifndef WEIDA_MQTT_JVM_GLUE_H
#define WEIDA_MQTT_JVM_GLUE_H

#include "shared.h"

#include "weida_mqtt_dyn.h"

#define NATIVE_PREFIX Java_net_doodleshnookie_weida_mqtt_Native_
#define WAITER_POLL weida_mqtt_poll
#define WAITER_POLL_ITEM weida_mqtt_poll_item
#define WAITER_POLLIN WEIDA_MQTT_POLLIN
#define WAITER_EINTR WEIDA_MQTT_EINTR
#define WAITER_EIO WEIDA_MQTT_EIO
#define LOADER_LOAD weida_mqtt_dyn_load
#define LOADER_VERSION WEIDA_MQTT_DYN_EXPECTED_VERSION

_Static_assert(WEIDA_MQTT_EAGAIN == ABI_EAGAIN && WEIDA_MQTT_EINTR == ABI_EINTR &&
                   WEIDA_MQTT_EINVAL == ABI_EINVAL && WEIDA_MQTT_ECLOSED == ABI_ECLOSED &&
                   WEIDA_MQTT_EPANIC == ABI_EPANIC,
               "libweida_mqtt's own status codes are the shared ones");

#endif
