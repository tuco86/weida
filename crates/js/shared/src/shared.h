/*
 * What every Node-API addon in crates/js shares (crates/js/shared/README.md):
 * the headers in the order they need; the waiter (waiter.c), one thread per
 * napi_env that waits on the readiness descriptors (R11) of every pending JS
 * wait; and the loader (load.c), which opens the addon's library by path at
 * run time. build.sh (build.ps1) compiles the files of this directory into
 * each addon, with the loader stub of the library's C crate
 * (src/<library>_dyn.c), and on Windows win32.c.
 *
 * A package's src/addon.h includes this header first, then its library's
 * stub header (<library>_dyn.h, in place of <library>.h), and provides what
 * waiter.c and load.c use (both include "addon.h"):
 *   WAITER_POLL       the library's poll function, e.g. weida_poll
 *   WAITER_POLL_ITEM  its poll item type, e.g. weida_poll_item
 *   WAITER_POLLIN     its readable flag, e.g. WEIDA_POLLIN
 *   WAITER_EINTR      its interrupted code, e.g. WEIDA_EINTR
 *   LOADER_LOAD       the stub's load function, e.g. weida_dyn_load
 *   LOADER_VERSION    the version the stub expects, e.g.
 *                     WEIDA_DYN_EXPECTED_VERSION (build.sh defines it)
 *   struct addon      the instance data of one napi_env, holding an
 *                     `int owners` and the `struct waiter waiter`
 *   addon_of, addon_release, throw_napi, throw_type (declared below)
 */
#ifndef WEIDA_JS_SHARED_H
#define WEIDA_JS_SHARED_H

#define _POSIX_C_SOURCE 200809L
#define NAPI_VERSION 8
#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <winsock2.h>
#else
#include <pthread.h>
#endif
#include <node_api.h>

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/* One watched descriptor; the waiter thread reads these under `lock`. */
struct registration {
    uint32_t id;
    int64_t fd;
};

/* The JS callback of one watch; touched on the JS thread only. */
struct callback {
    uint32_t id;
    napi_ref fn;
    /* A weak watch is reported like any other but keeps no process alive. */
    bool weak;
};

struct waiter {
    /* Guarded by `lock`: the registrations and the stop flag. */
#ifdef _WIN32
    SRWLOCK lock;
    SOCKET wake;   /* a UDP socket on 127.0.0.1 connected to itself */
    HANDLE thread;
#else
    pthread_mutex_t lock;
    int wake[2];   /* the wake pipe: [0] polled, [1] written */
    pthread_t thread;
#endif
    struct registration *regs;
    size_t nregs, capregs;
    bool stop;

    /* Set on the first watch and cleared by waiter_stop, on the JS thread. */
    bool started;
    napi_threadsafe_function tsfn;

    /* JS thread only. */
    struct callback *cbs;
    size_t ncbs, capcbs;
    /* The pending callbacks that are not weak: they keep the process alive. */
    size_t nstrong;
    uint32_t next_id;
};

void waiter_init(struct waiter *w);
/* Stops and joins the thread and closes the wake pipe or socket; idempotent. */
void waiter_stop(struct waiter *w);
/* Frees what waiter_init and the watches allocated; after waiter_stop. */
void waiter_free(struct waiter *w);
/* `watch(fd, callback, weak?) -> id` and `unwatch(id) -> boolean`. */
napi_value waiter_watch(napi_env env, napi_callback_info info);
napi_value waiter_unwatch(napi_env env, napi_callback_info info);

/* Defines `load(path)` and `VERSION` on `exports` (load.c); false with a
 * Node-API failure pending. */
bool loader_define(napi_env env, napi_value exports);

/* Provided by the package's addon.c. */
struct addon;
struct addon *addon_of(napi_env env);
/* Releases one owner of `a`, freeing it with the last. */
void addon_release(struct addon *a);
/* Throws a TypeError, or the Node-API failure that is pending; both return
 * NULL. */
napi_value throw_type(napi_env env, const char *message);
napi_value throw_napi(napi_env env);

#endif
