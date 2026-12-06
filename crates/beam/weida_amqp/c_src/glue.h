/*
 * What the shared NIF sources need of libweida_amqp (crates/beam/shared/
 * README.md, "A NIF's C side"): its stub header, in place of weida_amqp.h,
 * and its names.
 */
#ifndef WEIDA_AMQP_BEAM_GLUE_H
#define WEIDA_AMQP_BEAM_GLUE_H

#include "shared.h"

#include "weida_amqp_dyn.h"

#include "kinds.h"

#define LIB_PREFIX weida_amqp
#define LIBRARY_VERSION weida_amqp_version
#define LIBRARY_STRERROR weida_amqp_strerror
#define LIBRARY_LAST_ERROR_MESSAGE weida_amqp_last_error_message
#define LOADER_LOAD weida_amqp_dyn_load

_Static_assert(WEIDA_AMQP_EAGAIN == ABI_EAGAIN && WEIDA_AMQP_EINTR == ABI_EINTR &&
                   WEIDA_AMQP_EINVAL == ABI_EINVAL && WEIDA_AMQP_ECLOSED == ABI_ECLOSED &&
                   WEIDA_AMQP_EPANIC == ABI_EPANIC,
               "libweida_amqp's own codes are the shared ABI codes");

/* The client TLS terms of the connection options (tls.h); the TLS mode,
 * layered or direct, is an option of their own. */
#define TLS_VERIFY_PEER WEIDA_AMQP_TLS_VERIFY_PEER
#define TLS_VERIFY_NONE WEIDA_AMQP_TLS_VERIFY_NONE
#include "tls.h"

#endif
