/*
 * What the shared NIF sources need of libweida_nats (crates/beam/shared/
 * README.md, "A NIF's C side"): its stub header, in place of weida_nats.h,
 * its names, and its client TLS terms (tls.h).
 */
#ifndef WEIDA_NATS_BEAM_GLUE_H
#define WEIDA_NATS_BEAM_GLUE_H

#include "shared.h"

#include "weida_nats_dyn.h"

#include "kinds.h"

#define LIB_PREFIX weida_nats
#define LIBRARY_VERSION weida_nats_version
#define LIBRARY_STRERROR weida_nats_strerror
#define LIBRARY_LAST_ERROR_MESSAGE weida_nats_last_error_message
#define LOADER_LOAD weida_nats_dyn_load

_Static_assert(WEIDA_NATS_EAGAIN == ABI_EAGAIN && WEIDA_NATS_EINTR == ABI_EINTR &&
                   WEIDA_NATS_EINVAL == ABI_EINVAL && WEIDA_NATS_ECLOSED == ABI_ECLOSED &&
                   WEIDA_NATS_EPANIC == ABI_EPANIC,
               "libweida_nats's own codes are the shared ABI codes");

/* The client TLS terms of weida_nats_connection_connect_tls (tls.h). */
#define TLS_VERIFY_PEER WEIDA_NATS_TLS_VERIFY_PEER
#define TLS_VERIFY_NONE WEIDA_NATS_TLS_VERIFY_NONE
#include "tls.h"

#endif
