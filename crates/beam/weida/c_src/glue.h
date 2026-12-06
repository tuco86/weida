/*
 * What the shared NIF sources need of libweida (crates/beam/shared/README.md,
 * "A NIF's C side"): its stub header, in place of weida.h, and its names.
 */
#ifndef WEIDA_BEAM_GLUE_H
#define WEIDA_BEAM_GLUE_H

#include "shared.h"

#include "weida_dyn.h"

#include "kinds.h"

#define LIB_PREFIX weida
#define LIBRARY_VERSION weida_version
#define LIBRARY_STRERROR weida_strerror
#define LIBRARY_LAST_ERROR_MESSAGE weida_last_error_message
#define LOADER_LOAD weida_dyn_load

_Static_assert(WEIDA_EAGAIN == ABI_EAGAIN && WEIDA_EINTR == ABI_EINTR &&
                   WEIDA_EINVAL == ABI_EINVAL && WEIDA_ECLOSED == ABI_ECLOSED &&
                   WEIDA_EPANIC == ABI_EPANIC,
               "libweida's own codes are the shared ABI codes");

#endif
