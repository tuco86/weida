/*
 * The Node-API addon over libweida: state shared by addon.c (one function
 * per weida.h function) and the waiter and loader of crates/js/shared/src
 * (waiter.c, load.c, whose contract shared.h states). Every weida_ function
 * is a call through the table of the loader stub weida_dyn.h, filled when
 * `load(path)` opens libweida or libweida_full.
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

/* The instance data of one napi_env. It has two owners: the env's instance
 * data finalizer and, once the waiter started, the env cleanup hook that
 * stops it. The last of the two to run frees it; both run on the JS thread. */
struct addon {
    napi_ref error_class;
    napi_ref again;
    int owners;
    struct waiter waiter;
};

/* Throws the error a failed C call returned (`rc` negative), with the
 * thread-local record; returns NULL for the caller to return. */
napi_value throw_rc(napi_env env, int rc);

#endif
