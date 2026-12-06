/*
 * What the shared NIF sources need of libweida_nng (crates/beam/shared/
 * README.md, "A NIF's C side"): its stub header, in place of weida_nng.h,
 * and its names.
 */
#ifndef WEIDA_NNG_BEAM_GLUE_H
#define WEIDA_NNG_BEAM_GLUE_H

#include "shared.h"

#include "weida_nng_dyn.h"

#include "kinds.h"

#define LIB_PREFIX weida_nng
#define LIBRARY_VERSION weida_nng_version
#define LIBRARY_STRERROR weida_nng_strerror
#define LIBRARY_LAST_ERROR_MESSAGE weida_nng_last_error_message
#define LOADER_LOAD weida_nng_dyn_load

_Static_assert(WEIDA_NNG_EAGAIN == ABI_EAGAIN && WEIDA_NNG_EINTR == ABI_EINTR &&
                   WEIDA_NNG_EINVAL == ABI_EINVAL && WEIDA_NNG_ECLOSED == ABI_ECLOSED &&
                   WEIDA_NNG_EPANIC == ABI_EPANIC,
               "libweida_nng's own codes are the shared ABI codes");

#endif
