/*
 * The JNI library over libweida_http: what the shared machinery of
 * crates/jvm/shared/src (shared.c, waiter.c, load.c and the generated
 * kinds.c, whose contract shared.h states) needs of libweida_http. Every
 * weida_http_ function is a call through the table of the loader stub
 * weida_http_dyn.h, filled when `load(path)` opens libweida_http or
 * libweida_full.
 */
#ifndef WEIDA_HTTP_JVM_GLUE_H
#define WEIDA_HTTP_JVM_GLUE_H

#include "shared.h"

#include "weida_http_dyn.h"

#define NATIVE_PREFIX Java_net_doodleshnookie_weida_http_Native_
#define WAITER_POLL weida_http_poll
#define WAITER_POLL_ITEM weida_http_poll_item
#define WAITER_POLLIN WEIDA_HTTP_POLLIN
#define WAITER_EINTR WEIDA_HTTP_EINTR
#define WAITER_EIO WEIDA_HTTP_EIO
#define LOADER_LOAD weida_http_dyn_load
#define LOADER_VERSION WEIDA_HTTP_DYN_EXPECTED_VERSION

_Static_assert(WEIDA_HTTP_EAGAIN == ABI_EAGAIN && WEIDA_HTTP_EINTR == ABI_EINTR &&
                   WEIDA_HTTP_EINVAL == ABI_EINVAL && WEIDA_HTTP_ECLOSED == ABI_ECLOSED &&
                   WEIDA_HTTP_EPANIC == ABI_EPANIC,
               "libweida_http's own status codes are the shared ones");

#endif
