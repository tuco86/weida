/*
 * The Node-API addon over libweida_nats: what the shared machinery of
 * crates/js/shared/src (waiter.c, load.c, shared.c, whose contract shared.h
 * states) needs of libweida_nats. Every weida_nats_ function is a call
 * through the table of the loader stub weida_nats_dyn.h, filled when
 * `load(path)` opens libweida_nats or libweida_full.
 */
#ifndef WEIDA_NATS_JS_ADDON_H
#define WEIDA_NATS_JS_ADDON_H

#include "shared.h"

#include "weida_nats_dyn.h"

#define WAITER_POLL weida_nats_poll
#define WAITER_POLL_ITEM weida_nats_poll_item
#define WAITER_POLLIN WEIDA_NATS_POLLIN
#define WAITER_EINTR WEIDA_NATS_EINTR
#define LOADER_LOAD weida_nats_dyn_load
#define LOADER_VERSION WEIDA_NATS_DYN_EXPECTED_VERSION

_Static_assert(WEIDA_NATS_EAGAIN == ABI_EAGAIN && WEIDA_NATS_EINTR == ABI_EINTR &&
                   WEIDA_NATS_EINVAL == ABI_EINVAL && WEIDA_NATS_ECLOSED == ABI_ECLOSED &&
                   WEIDA_NATS_EPANIC == ABI_EPANIC,
               "libweida_nats's own status codes are the shared ones");

#endif
