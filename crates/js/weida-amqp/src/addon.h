/*
 * The Node-API addon over libweida_amqp: what the shared machinery of
 * crates/js/shared/src (waiter.c, load.c, shared.c, whose contract shared.h
 * states) needs of libweida_amqp. Every weida_amqp_ function is a call
 * through the table of the loader stub weida_amqp_dyn.h, filled when
 * `load(path)` opens libweida_amqp or libweida_full.
 */
#ifndef WEIDA_AMQP_JS_ADDON_H
#define WEIDA_AMQP_JS_ADDON_H

#include "shared.h"

#include "weida_amqp_dyn.h"

#define WAITER_POLL weida_amqp_poll
#define WAITER_POLL_ITEM weida_amqp_poll_item
#define WAITER_POLLIN WEIDA_AMQP_POLLIN
#define WAITER_EINTR WEIDA_AMQP_EINTR
#define LOADER_LOAD weida_amqp_dyn_load
#define LOADER_VERSION WEIDA_AMQP_DYN_EXPECTED_VERSION

_Static_assert(WEIDA_AMQP_EAGAIN == ABI_EAGAIN && WEIDA_AMQP_EINTR == ABI_EINTR &&
                   WEIDA_AMQP_EINVAL == ABI_EINVAL && WEIDA_AMQP_ECLOSED == ABI_ECLOSED &&
                   WEIDA_AMQP_EPANIC == ABI_EPANIC,
               "libweida_amqp's own status codes are the shared ones");

#endif
