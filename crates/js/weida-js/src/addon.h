/*
 * The Node-API addon over libweida: what the shared machinery of
 * crates/js/shared/src (waiter.c, load.c, shared.c, whose contract shared.h
 * states) needs of libweida. Every weida_ function is a call through the
 * table of the loader stub weida_dyn.h, filled when `load(path)` opens
 * libweida or libweida_full.
 */
#ifndef WEIDA_JS_ADDON_H
#define WEIDA_JS_ADDON_H

#include "shared.h"

#include "weida_dyn.h"

#define WAITER_POLL weida_poll
#define WAITER_POLL_ITEM weida_poll_item
#define WAITER_POLLIN WEIDA_POLLIN
#define WAITER_EINTR WEIDA_EINTR
#define LOADER_LOAD weida_dyn_load
#define LOADER_VERSION WEIDA_DYN_EXPECTED_VERSION

_Static_assert(WEIDA_EAGAIN == ABI_EAGAIN && WEIDA_EINTR == ABI_EINTR &&
                   WEIDA_EINVAL == ABI_EINVAL && WEIDA_ECLOSED == ABI_ECLOSED &&
                   WEIDA_EPANIC == ABI_EPANIC,
               "libweida's own status codes are the shared ones");

#endif
