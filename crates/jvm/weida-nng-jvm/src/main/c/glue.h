/*
 * The JNI library over libweida_nng: what the shared machinery of
 * crates/jvm/shared/src (shared.c, waiter.c, load.c and the generated
 * kinds.c, whose contract shared.h states) needs of libweida_nng. Every
 * weida_nng_ function is a call through the table of the loader stub
 * weida_nng_dyn.h, filled when `load(path)` opens libweida_nng or
 * libweida_full.
 */
#ifndef WEIDA_NNG_JVM_GLUE_H
#define WEIDA_NNG_JVM_GLUE_H

#include "shared.h"

#include "weida_nng_dyn.h"

#define NATIVE_PREFIX Java_net_doodleshnookie_weida_nng_Native_
#define WAITER_POLL weida_nng_poll
#define WAITER_POLL_ITEM weida_nng_poll_item
#define WAITER_POLLIN WEIDA_NNG_POLLIN
#define WAITER_EINTR WEIDA_NNG_EINTR
/* libweida_nng has no I/O code of its own: a wake pipe that cannot be made
 * is the operating system failing, ESYSERR. */
#define WAITER_EIO WEIDA_NNG_ESYSERR
#define LOADER_LOAD weida_nng_dyn_load
#define LOADER_VERSION WEIDA_NNG_DYN_EXPECTED_VERSION

_Static_assert(WEIDA_NNG_EAGAIN == ABI_EAGAIN && WEIDA_NNG_EINTR == ABI_EINTR &&
                   WEIDA_NNG_EINVAL == ABI_EINVAL && WEIDA_NNG_ECLOSED == ABI_ECLOSED &&
                   WEIDA_NNG_EPANIC == ABI_EPANIC,
               "libweida_nng's own status codes are the shared ones");

#endif
