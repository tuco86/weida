/*
 * The JNI library over libweida_zmq: what the shared machinery of
 * crates/jvm/shared/src (shared.c, waiter.c, load.c and the generated
 * kinds.c, whose contract shared.h states) needs of libweida_zmq. Every
 * weida_zmq_ function is a call through the table of the loader stub
 * weida_zmq_dyn.h, filled when `load(path)` opens libweida_zmq or
 * libweida_full.
 */
#ifndef WEIDA_ZMQ_JVM_GLUE_H
#define WEIDA_ZMQ_JVM_GLUE_H

#include "shared.h"

#include "weida_zmq_dyn.h"

#define NATIVE_PREFIX Java_net_doodleshnookie_weida_zmq_Native_
#define WAITER_POLL weida_zmq_poll
#define WAITER_POLL_ITEM weida_zmq_poll_item
#define WAITER_POLLIN WEIDA_ZMQ_POLLIN
#define WAITER_EINTR WEIDA_ZMQ_EINTR
#define WAITER_EIO WEIDA_ZMQ_EIO
#define LOADER_LOAD weida_zmq_dyn_load
#define LOADER_VERSION WEIDA_ZMQ_DYN_EXPECTED_VERSION

_Static_assert(WEIDA_ZMQ_EAGAIN == ABI_EAGAIN && WEIDA_ZMQ_EINTR == ABI_EINTR &&
                   WEIDA_ZMQ_EINVAL == ABI_EINVAL && WEIDA_ZMQ_ECLOSED == ABI_ECLOSED &&
                   WEIDA_ZMQ_EPANIC == ABI_EPANIC,
               "libweida_zmq's own status codes are the shared ones");

#endif
