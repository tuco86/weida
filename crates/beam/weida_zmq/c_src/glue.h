/*
 * What the shared NIF sources need of libweida_zmq (crates/beam/shared/
 * README.md, "A NIF's C side"): its stub header, in place of weida_zmq.h,
 * and its names. ZeroMQ has no TLS (CURVE instead), so tls.h is not
 * included.
 */
#ifndef WEIDA_ZMQ_BEAM_GLUE_H
#define WEIDA_ZMQ_BEAM_GLUE_H

#include "shared.h"

#include "weida_zmq_dyn.h"

#include "kinds.h"

#define LIB_PREFIX weida_zmq
#define LIBRARY_VERSION weida_zmq_version
#define LIBRARY_STRERROR weida_zmq_strerror
#define LIBRARY_LAST_ERROR_MESSAGE weida_zmq_last_error_message
#define LOADER_LOAD weida_zmq_dyn_load

_Static_assert(WEIDA_ZMQ_EAGAIN == ABI_EAGAIN && WEIDA_ZMQ_EINTR == ABI_EINTR &&
                   WEIDA_ZMQ_EINVAL == ABI_EINVAL && WEIDA_ZMQ_ECLOSED == ABI_ECLOSED &&
                   WEIDA_ZMQ_EPANIC == ABI_EPANIC,
               "libweida_zmq's own codes are the shared ABI codes");

#endif
