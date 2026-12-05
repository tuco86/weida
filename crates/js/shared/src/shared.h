/*
 * What every Node-API addon in crates/js shares (crates/js/shared/README.md):
 * the headers in the order they need; the waiter (waiter.c), one thread per
 * napi_env that waits on the readiness descriptors (R11) of every pending JS
 * wait; the loader (load.c), which opens the addon's library by path at run
 * time; and the rest of an addon's machinery (shared.c): the instance data
 * and the exports every addon has, the handle wrapper, the error object and
 * the conversions of values in and out. build.sh (build.ps1) compiles the
 * files of this directory into each addon, with the loader stub of the
 * library's C crate (src/<library>_dyn.c), and on Windows win32.c.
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
 * Its addon.c defines make_error (declared below: its library's error
 * record) and calls addon_init first in its module init.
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

/* Every name below stays inside the addon: two addons in one process each
 * have their own, and none binds to a symbol of the runtime's executable. */
#if defined(__GNUC__) && !defined(_WIN32)
#pragma GCC visibility push(hidden)
#endif

/* The C ABI's own status codes, the same in every library (docs/c/README.md
 * R9); each package checks its header's against these. */
#define ABI_EAGAIN 100
#define ABI_EINTR 101
#define ABI_EINVAL 102
#define ABI_ECLOSED 103
#define ABI_EPANIC 104

/* ---- the waiter (waiter.c) ---- */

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

/* ---- the loader (load.c) ---- */

/* Defines `load(path)` and `VERSION` on `exports`; false with a Node-API
 * failure pending. */
bool loader_define(napi_env env, napi_value exports);

/* ---- the instance data and the module (shared.c) ---- */

/* The instance data of one napi_env. It has two owners: the env's instance
 * data finalizer and, once the waiter started, the env cleanup hook that
 * stops it. The last of the two to run frees it; both run on the JS thread. */
struct addon {
    /* The class setErrorClass registered, or NULL. */
    napi_ref error_class;
    /* The frozen AGAIN object. */
    napi_ref again;
    int owners;
    struct waiter waiter;
};

struct addon *addon_of(napi_env env);
/* Releases one owner of `a`, freeing it with the last. */
void addon_release(struct addon *a);
/* Creates the instance data and defines on `exports` what every addon
 * exports: `AGAIN`, `error(code)`, `setErrorClass(cls)`, `drop(handle)`,
 * `watch`, `unwatch`, `load` and `VERSION`. Calls nothing of the library.
 * False with an exception pending. */
bool addon_init(napi_env env, napi_value exports);

/* A property descriptor of a function for napi_define_properties. */
#define FN(js, c) {js, NULL, c, NULL, NULL, NULL, napi_enumerable, NULL}

/* The first `n` arguments of a callback as `argv` (missing ones undefined). */
#define ARGS(n) \
    napi_value argv[n]; \
    do { \
        size_t argc = n; \
        if (napi_get_cb_info(env, info, &argc, argv, NULL, NULL) != napi_ok) \
            return throw_napi(env); \
    } while (0)

/* ---- handles ---- */

/* The release function of a kind of handle, e.g. a wrapper around
 * weida_runtime_drop. It also names the kind. */
typedef void (*drop_fn)(void *);

/* A C pointer as a type-tagged napi_external whose finalizer releases it
 * with `drop`, unless `drop(handle)` or a consuming call (take) cleared it
 * first; on failure `ptr` is released and an exception thrown (NULL). */
napi_value wrap(napi_env env, void *ptr, drop_fn drop);
/* The live pointer of a handle of the kind `drop` releases; NULL with a
 * TypeError (not a handle, or one of another kind) or ECLOSED (cleared)
 * thrown. */
void *live(napi_env env, napi_value v, drop_fn drop);
/* The pointer of a handle a consuming function (R6) is given, the wrapper
 * cleared before C runs, so it is spent on every path; NULL as live. */
void *take(napi_env env, napi_value v, drop_fn drop);
/* An optional handle: null and undefined are NULL (R7 defaults). False with
 * an exception thrown. */
bool optional(napi_env env, napi_value v, drop_fn drop, void **out);

/* ---- errors ---- */

/* Provided by the package: the error object of `code` (positive), built
 * with error_new; with `record`, from the thread-local record of the call
 * that just failed on this thread, read before anything else runs. NULL
 * with an exception pending. */
napi_value make_error(napi_env env, int code, bool record);

/* One property of an error object beyond `code` and `errno`. */
struct field {
    const char *key;
    napi_value value;
};

/* An instance of the class setErrorClass registered (an Error before one
 * is) made with `message`, then `code` (`name`, the R9 constant name, or
 * null) and `errno` (`code`), then the `n` `fields`. Every value is made
 * before this is called, so no JS (the class's constructor) runs between a
 * failing call and the reading of its record. NULL with an exception
 * pending, also when a value is NULL. */
napi_value error_new(napi_env env, int code, const char *name, napi_value message,
                     const struct field *fields, size_t n);
/* Throws the error a failed C call returned (`rc` negative), with its
 * record; returns NULL for the caller to return. */
napi_value throw_rc(napi_env env, int rc);
/* Throws the error of `code` (positive) that no C call reported, so
 * without a record; returns NULL. */
napi_value throw_code(napi_env env, int code);
/* Throws a TypeError or a RangeError; return NULL. */
napi_value throw_type(napi_env env, const char *message);
napi_value throw_range(napi_env env, const char *message);
/* Throws the Node-API failure, unless an exception is already pending;
 * returns NULL. */
napi_value throw_napi(napi_env env);
/* The frozen AGAIN object a try or op wait returns when it would block. */
napi_value again(napi_env env);
/* What a try or op wait returned: AGAIN for -ABI_EAGAIN, the error for
 * another negative `rc`, else `value(env, out)` (true when `value` is
 * NULL). Call the library in a statement of its own and pass its `rc`: in
 * `outcome(env, f(&out), value, out)` the order in which C evaluates the
 * arguments is unspecified, and gcc on x86-64 reads `out` before `f` has
 * written it. */
napi_value outcome(napi_env env, int rc, napi_value (*value)(napi_env, void *), void *out);

/* ---- values ---- */

napi_value js_null(napi_env env);
napi_value js_undefined(napi_env env);
napi_value js_bool(napi_env env, bool b);
/* `len` bytes of UTF-8 at `s` (NAPI_AUTO_LENGTH: up to the NUL); null for
 * NULL. */
napi_value js_string(napi_env env, const char *s, size_t len);
napi_value js_int64(napi_env env, int64_t n);
/* A BigInt when `present` is 1, else null. */
napi_value optional_u64(napi_env env, int present, uint64_t n);
/* A number when `present` is 1, else null. */
napi_value optional_u32(napi_env env, int present, uint32_t n);
/* A new Uint8Array holding a copy of `len` bytes at `data`. */
napi_value bytes_value(napi_env env, const uint8_t *data, size_t len);
/* `bytes_value`, or null for NULL (a getter's R7 none). */
napi_value optional_bytes(napi_env env, const uint8_t *data, size_t len);
/* A 64-bit count: a number while it is a safe integer, else a BigInt. */
napi_value u64_value(napi_env env, uint64_t n);
/* A new object, or NULL with an exception pending. */
napi_value new_object(napi_env env);
/* A new array of length `n`, filled with `push`; NULL with an exception
 * pending. */
napi_value new_array(napi_env env, size_t n);
/* `arr[i] = v`; false with an exception pending (also when `v` is NULL, the
 * failure that made it so). */
bool push(napi_env env, napi_value arr, size_t i, napi_value v);
/* `obj[key] = v`; `obj`, or NULL with an exception pending (also when `v`
 * is NULL, the failure that made it so). */
napi_value set(napi_env env, napi_value obj, const char *key, napi_value v);

/* A NUL-terminated copy of a JS string (R7) the caller frees, or NULL with a
 * TypeError (not a string) or EINVAL (an interior NUL) thrown. */
char *get_string(napi_env env, napi_value v);
/* get_string, or NULL in `*out` for null and undefined (R7 none); false
 * with an exception thrown. */
bool get_optional_string(napi_env env, napi_value v, char **out);
/* The length of a JS array; false with a TypeError saying `what` (not an
 * array) or the Node-API failure thrown. */
bool array_length(napi_env env, napi_value v, uint32_t *n, const char *what);
/* The bytes of a Uint8Array (a Buffer is one), without a copy, never NULL
 * (an empty one is an empty value, R7); false with a TypeError thrown. */
bool get_bytes(napi_env env, napi_value v, const uint8_t **data, size_t *len);
/* A non-negative integer up to `max`, from a number or a BigInt. */
bool get_u64(napi_env env, napi_value v, uint64_t max, uint64_t *out);
/* An integer from a number (a safe integer) or a BigInt within int64_t; a
 * negative one is R7's none for an optional duration. */
bool get_i64(napi_env env, napi_value v, int64_t *out);
/* An integer number within INT32_MIN..INT32_MAX. */
bool get_i32(napi_env env, napi_value v, int32_t *out);
/* A boolean, as an R7 flag. */
bool get_flag(napi_env env, napi_value v, int *out);

#if defined(__GNUC__) && !defined(_WIN32)
#pragma GCC visibility pop
#endif

#endif
