/*
 * What every NIF in crates/beam shares (crates/beam/shared/README.md, "A
 * NIF's C side"): the headers in the order they need; the NIF callbacks and
 * the functions every NIF module has (shared.c: load, version/0, strerror/1,
 * drop/1, library_path/0, load_error/0; waiting.c: select/3,
 * select_cancel/2, keep/2, take_kept/1, attach/2, attached/1); the handle
 * resource; and the helpers a package's glue uses: the error term, the
 * status checks, the conversions of values in and out, and the shapes of the
 * functions most C functions map to. The shared build (build.sh) compiles
 * the files of this directory into each NIF, with the loader stub of the
 * library's C crate (src/<library>_dyn.c) and the kind tables it generates
 * from the package's c_src/kinds.txt (kinds.h: the K_<type> constants;
 * kinds.c: kind_drop, kind_fd, kind_name).
 *
 * A package's c_src/glue.h includes this header first, then its library's
 * stub header (<library>_dyn.h, in place of <library>.h), and defines what
 * the shared files use (each includes "glue.h"):
 *   LIB_PREFIX         the library's prefix, e.g. weida or weida_mqtt
 *   LIBRARY_VERSION    its version function, e.g. weida_version
 *   LIBRARY_STRERROR   its strerror, e.g. weida_strerror
 *   LIBRARY_LAST_ERROR_MESSAGE  its record's message, e.g.
 *                      weida_last_error_message
 *   LOADER_LOAD        the stub's load function, e.g. weida_dyn_load (the
 *                      build defines <LIBRARY>_DYN_EXPECTED_VERSION)
 * with a static assertion that its library's own codes are the shared
 * ABI_E*. Its glue defines GLUE_CODES, GLUE_NCODES, glue_record and
 * glue_load (declared below), one NIF per C function it maps, its function
 * table starting with SHARED_FUNCS, and SHARED_INIT(<module>, <table>).
 */
#ifndef WEIDA_BEAM_SHARED_H
#define WEIDA_BEAM_SHARED_H

#define _POSIX_C_SOURCE 200809L

#include <erl_nif.h>

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/* Every name below stays inside the NIF: two NIFs in one process each have
 * their own, and none binds to another's. erl_nif.h is included first, so
 * the VM's functions keep their visibility; ERL_NIF_INIT exports nif_init. */
#if defined(__GNUC__)
#pragma GCC visibility push(hidden)
#endif

/* The C ABI's own status codes, the same in every library (docs/c/README.md
 * R9); each package checks its header's against these. */
#define ABI_EAGAIN 100
#define ABI_EINTR 101
#define ABI_EINVAL 102
#define ABI_ECLOSED 103
#define ABI_EPANIC 104

#define UNUSED __attribute__((unused))

#define SHARED_CAT_(a, b) a##b
#define SHARED_CAT(a, b) SHARED_CAT_(a, b)
/* The library's name of a function or type: LIB(_runtime_drop) is
 * weida_runtime_drop for LIB_PREFIX weida. */
#define LIB(suffix) SHARED_CAT(LIB_PREFIX, suffix)

/* One NIF function. */
#define NIF(name) \
    static ERL_NIF_TERM name(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[] UNUSED)

/* ---- provided by the package (its glue) ---- */

struct code_name {
    int code;
    const char *name;
};

/* Its library's own status codes (1 up to the first ABI code) with their
 * snake_case atoms, e.g. {WEIDA_EUNTRUSTED, "untrusted"}; the shared ones,
 * again, intr, inval, closed and panic, are added here. */
extern const struct code_name GLUE_CODES[];
extern const size_t GLUE_NCODES;

/* Adds the fields of its library's thread-local record, beyond the message,
 * to the error map *map, for the C call that just failed on this thread
 * (weida's loss_cause, fingerprint, max, os_code). */
void glue_record(ErlNifEnv *env, ERL_NIF_TERM *map);

/* Makes its atoms; called from the load callback once the library is open.
 * False fails the load. */
bool glue_load(ErlNifEnv *env);

/* ---- provided by the generated kinds.c (and kinds.h: enum kind, K_*) ---- */

/* Releases a handle of `kind`; an unknown kind is left alone. */
void kind_drop(int kind, void *ptr);

/* The readiness descriptor of a handle of `kind` (its `_fd`, else its
 * `_recv_fd`, else its `_events_fd`): false for a kind without one; else
 * true with the library's status in *rc and the descriptor in *fd. */
bool kind_fd(int kind, const void *ptr, int *rc, int64_t *fd);

/* Whether a handle of `kind` has a readiness descriptor (kind_fd answers). */
bool kind_has_fd(int kind);

/* The C type of `kind` without the prefix, e.g. "runtime". */
const char *kind_name(int kind);

/* ---- atoms (shared.c), made at load ---- */

extern ERL_NIF_TERM A_ok, A_error, A_again, A_eof, A_none, A_ready, A_undefined, A_true, A_false,
    A_code, A_message, A_enomem;

/* An atom made at load (the shared ones above, or a package's own). */
ERL_NIF_TERM atom(ErlNifEnv *env, const char *name);

/* ---- handles (waiting.c) ---- */

/* A process waiting on a handle (select/3). */
struct waiter;
/* A result given back to a handle (keep/2). */
struct kept;

/* Every C handle a NIF hands out lives in one resource of this type,
 * tagged with its kind. drop/1 and the consuming functions (R6) clear its
 * pointer, so a later call returns the `closed` error without calling C;
 * the destructor drops a pointer still set. Its attachment (attach/2) is a
 * term that lives as long as it, whose handles are dropped with it. */
struct handle {
    int kind;
    ErlNifMutex *mu; /* guards everything below */
    void *ptr;       /* NULL once dropped or consumed */
    int ev;          /* the VM's duplicate of the descriptor while selected, else -1 */
    struct waiter *head, *tail;
    struct kept *kept; /* results given back, the next one first */
    ErlNifEnv *att_env; /* holds `att`, the attachment (attach/2); NULL for none */
    ERL_NIF_TERM att;
};

/* A new handle of `kind` over `ptr`, which it now owns, in *out: false when
 * memory ran out, and then `ptr` is dropped. For a handle inside a larger
 * term; a NIF that returns one returns ok_handle. */
bool new_handle(ErlNifEnv *env, int kind, void *ptr, ERL_NIF_TERM *out);

/* {ok, H}: new_handle, raising enomem when memory runs out. */
ERL_NIF_TERM ok_handle(ErlNifEnv *env, int kind, void *ptr);

/* Opens the handle resource type (waiting.c), from the load callback. */
bool open_handle_type(ErlNifEnv *env);

/* The handle `t` names, of kind `kind` (any kind for a negative one), or
 * NULL. */
struct handle *handle_arg(ErlNifEnv *env, ERL_NIF_TERM t, int kind);

/* Locks `h` and returns true when it is live; false, unlocked, when it was
 * dropped or consumed. Unlock with unlock(h). */
bool lock_live(struct handle *h);
void unlock(struct handle *h);

/* Locks every handle of `hs` (NULL entries and repeats allowed) in address
 * order, so two calls that lock the same handles never deadlock: true when
 * all are live; false, none locked, when one was dropped or consumed. */
bool lock_all(struct handle *const *hs, size_t n);
void unlock_all(struct handle *const *hs, size_t n);

/* Takes the pointer out of `h` for a consuming function (R6): every wait on
 * it ends with `closed`, its kept results are released, and the handles of
 * its attachment are dropped. NULL when it was dropped or consumed already. */
void *take_ptr(ErlNifEnv *env, struct handle *h);

/* ---- errors (shared.c) ---- */

/* The atom of `code` (positive): GLUE_CODES or the shared five, else the
 * integer. */
ERL_NIF_TERM code_term(ErlNifEnv *env, int code);

/* {error, #{code => Atom, message => Binary, ...}} for `code` (positive).
 * With `record`, the library's thread-local record of the C call that just
 * failed on this thread fills it (its message and glue_record's fields),
 * read in this NIF call, before anything else runs on this scheduler
 * thread; else the library's text for `code`. */
ERL_NIF_TERM error_tuple(ErlNifEnv *env, int code, bool record);

/* What a failed call (`rc` negative) returns: `again` for -EAGAIN, else
 * error_tuple with the record. */
ERL_NIF_TERM fail(ErlNifEnv *env, int rc);

/* The `closed` error of a dropped or consumed handle; no C call made. */
ERL_NIF_TERM closed(ErlNifEnv *env);

ERL_NIF_TERM ok_tuple(ErlNifEnv *env, ERL_NIF_TERM value);

/* ---- values in (shared.c) ---- */

/* A NUL-terminated copy (enif_alloc; free with enif_free) of a binary or
 * iolist (R7 strings): false when `t` is neither or holds a NUL. */
bool get_text(ErlNifEnv *env, ERL_NIF_TERM t, char **out);

/* get_text, with `undefined` as NULL (R7: none). */
bool get_optional_text(ErlNifEnv *env, ERL_NIF_TERM t, char **out);

/* A list of texts: `*n` copies in an enif_alloc'd array, freed with
 * free_texts; false when the list or an element is not one. */
bool get_texts(ErlNifEnv *env, ERL_NIF_TERM t, char ***out, unsigned *n);
void free_texts(char **texts, unsigned n);

/* The bytes of a binary or iolist, valid until the NIF returns: any number
 * of them may be held for one C call, which copies what it keeps (R7).
 * False when `t` is neither. */
bool get_bytes(ErlNifEnv *env, ERL_NIF_TERM t, ErlNifBinary *out);

/* get_bytes, with `undefined` as none: out->data NULL and out->size 0 (R7:
 * NULL). An empty binary stays a non-NULL pointer of length 0. */
bool get_optional_bytes(ErlNifEnv *env, ERL_NIF_TERM t, ErlNifBinary *out);

/* A list of handles of `kind`: an enif_alloc'd array of `*n` (free with
 * enif_free), to lock with lock_all; false when the list or an element is
 * not one. */
bool get_handles(ErlNifEnv *env, ERL_NIF_TERM t, int kind, struct handle ***out, unsigned *n);

/* `true` or `false` as 1 or 0. */
bool get_bool(ErlNifEnv *env, ERL_NIF_TERM t, int *out);

/* Integers into the C types the C ABI takes; false out of range. */
bool get_u8(ErlNifEnv *env, ERL_NIF_TERM t, uint8_t *out);
bool get_u16(ErlNifEnv *env, ERL_NIF_TERM t, uint16_t *out);
bool get_u32(ErlNifEnv *env, ERL_NIF_TERM t, uint32_t *out);
bool get_u64(ErlNifEnv *env, ERL_NIF_TERM t, uint64_t *out);
bool get_i64(ErlNifEnv *env, ERL_NIF_TERM t, int64_t *out);
bool get_size(ErlNifEnv *env, ERL_NIF_TERM t, size_t *out);

/* An integer or a float as a double. */
bool get_number(ErlNifEnv *env, ERL_NIF_TERM t, double *out);

/* ---- values out (shared.c) ---- */

/* `len` bytes at `s` as a binary; `undefined` for NULL (R7 strings and
 * bytes out: NULL is none). */
ERL_NIF_TERM text_out(ErlNifEnv *env, const char *s, size_t len);
ERL_NIF_TERM bytes_out(ErlNifEnv *env, const uint8_t *data, size_t len);

/* `len` bytes at `data` as a binary, empty for NULL: for a value the C ABI
 * always has (a payload, a PEM document), where NULL only means no bytes. */
ERL_NIF_TERM binary_out(ErlNifEnv *env, const uint8_t *data, size_t len);

/* text_out up to the NUL. */
ERL_NIF_TERM text0_out(ErlNifEnv *env, const char *s);

/* An optional value of the C ABI, whose getter returns 1 when present and
 * 0 when absent: `value` or `undefined`. */
ERL_NIF_TERM optional_out(int present, ERL_NIF_TERM value);

ERL_NIF_TERM bool_out(int b);

/* Puts `key` => `value` into the map *map. */
void put(ErlNifEnv *env, ERL_NIF_TERM *map, ERL_NIF_TERM key, ERL_NIF_TERM value);

/* ---- the shared functions and the init (shared.c, waiting.c) ---- */

ERL_NIF_TERM shared_version(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]);
ERL_NIF_TERM shared_strerror(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]);
ERL_NIF_TERM shared_library_path(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]);
ERL_NIF_TERM shared_load_error(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]);
ERL_NIF_TERM shared_drop(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]);
ERL_NIF_TERM shared_select(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]);
ERL_NIF_TERM shared_select_cancel(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]);
ERL_NIF_TERM shared_keep(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]);
ERL_NIF_TERM shared_take_kept(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]);
ERL_NIF_TERM shared_attach(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]);
ERL_NIF_TERM shared_attached(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]);

/* The entries of every NIF's function table, first in it; weida_core
 * calls them (its README, "The NIF module"). */
#define SHARED_FUNCS \
    {"version", 0, shared_version, 0}, \
    {"strerror", 1, shared_strerror, 0}, \
    {"library_path", 0, shared_library_path, 0}, \
    {"load_error", 0, shared_load_error, 0}, \
    {"drop", 1, shared_drop, 0}, \
    {"select", 3, shared_select, 0}, \
    {"select_cancel", 2, shared_select_cancel, 0}, \
    {"keep", 2, shared_keep, 0}, \
    {"take_kept", 1, shared_take_kept, 0}, \
    {"attach", 2, shared_attach, 0}, \
    {"attached", 1, shared_attached, 0}

/* The load callback: opens the resource type, makes the shared atoms, opens
 * the C library at the path the load_info names (weida_core's loader rule)
 * through the stub, and calls glue_load. A library the stub refuses (another
 * version, a missing function, no such file) does not fail the load: the
 * stub's message is kept for load_error/0, which the module's on_load reads
 * and returns as its failure, so the message reaches the log. */
int shared_load(ErlNifEnv *env, void **priv, ERL_NIF_TERM info);

/* Used once in the glue, after its function table. */
#define SHARED_INIT(module, funcs) ERL_NIF_INIT(module, funcs, shared_load, NULL, NULL, NULL)

/* ---- the shapes of the C functions (the glue's NIFs) ----
 *
 * Each calls its C function with timeout 0 where it has one, in a statement
 * of its own, checks the status, then reads what it wrote: in one argument
 * list (`g(f(&out), out)`) C leaves the order unspecified, and gcc on
 * x86-64 reads `out` before `f` wrote it. `t` is the C type without the
 * prefix (a K_<t> of kinds.txt). */

/* `<t>_wait(Op) -> ok | again | {error, _}`: an op's wait without value. */
#define OP_WAIT0(name, t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = LIB(_##t##_wait)(h->ptr, 0); \
        unlock(h); \
        return rc < 0 ? fail(env, rc) : A_ok; \
    }

/* `<t>_wait(Op) -> {ok, H} | again | {error, _}`: an op's wait yielding a
 * handle of kind `out`. */
#define OP_WAIT_HANDLE(name, t, out) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        LIB(_##out) *o = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = LIB(_##t##_wait)(h->ptr, 0, &o); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_handle(env, K_##out, o); \
    }

/* `<t>_<x>(H) -> binary() | undefined`: a text accessor (R7 strings out). */
#define TEXT_GETTER(name, t, x) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##t); \
        size_t len = 0; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        const char *s = LIB(_##t##_##x)(h->ptr, &len); \
        ERL_NIF_TERM v = text_out(env, s, len); \
        unlock(h); \
        return v; \
    }

/* `<name>() -> {ok, H}`: a constructor `c(&out)` of kind `t`. */
#define CTOR0(name, t, c) \
    NIF(name) { \
        LIB(_##t) *o = NULL; \
        int rc = c(&o); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_handle(env, K_##t, o); \
    }

/* `<name>(H) -> {ok, Out}`: `c(h, &out)` on a handle of kind `in`, making
 * one of kind `t`. */
#define FROM1(name, in, c, t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##in); \
        LIB(_##t) *o = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = c(h->ptr, &o); \
        unlock(h); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_handle(env, K_##t, o); \
    }

/* A consuming function (R6) `<name>(H) -> {ok, Out}`: the handle is spent
 * on every path. */
#define CONSUME1(name, in, c, t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##in); \
        LIB(_##t) *o = NULL; \
        if (!h) \
            return enif_make_badarg(env); \
        void *p = take_ptr(env, h); \
        if (!p) \
            return closed(env); \
        int rc = c(p, &o); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_handle(env, K_##t, o); \
    }

/* `<name>(H, Text) -> {ok, Out}`: `c(h, text, &out)`. */
#define FROM_TEXT(name, in, c, t) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##in); \
        char *s = NULL; \
        LIB(_##t) *o = NULL; \
        if (!h || !get_text(env, argv[1], &s)) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) { \
            enif_free(s); \
            return closed(env); \
        } \
        int rc = c(h->ptr, s, &o); \
        unlock(h); \
        enif_free(s); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_handle(env, K_##t, o); \
    }

/* `<name>(A, B) -> {ok, Out}`: `c(a, b, &out)` on two handles. */
#define FROM2(name, ka, kb, c, t) \
    NIF(name) { \
        struct handle *hs[2] = {handle_arg(env, argv[0], K_##ka), handle_arg(env, argv[1], K_##kb)}; \
        LIB(_##t) *o = NULL; \
        if (!hs[0] || !hs[1]) \
            return enif_make_badarg(env); \
        if (!lock_all(hs, 2)) \
            return closed(env); \
        int rc = c(hs[0]->ptr, hs[1]->ptr, &o); \
        unlock_all(hs, 2); \
        if (rc < 0) \
            return fail(env, rc); \
        return ok_handle(env, K_##t, o); \
    }

/* `<name>(H) -> ok`: `c(h)`. */
#define ACT1(name, k, c) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##k); \
        if (!h) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = c(h->ptr); \
        unlock(h); \
        return rc < 0 ? fail(env, rc) : A_ok; \
    }

/* `<name>(A, B) -> ok`: `c(a, b)` on two handles. */
#define ACT2(name, ka, kb, c) \
    NIF(name) { \
        struct handle *hs[2] = {handle_arg(env, argv[0], K_##ka), handle_arg(env, argv[1], K_##kb)}; \
        if (!hs[0] || !hs[1]) \
            return enif_make_badarg(env); \
        if (!lock_all(hs, 2)) \
            return closed(env); \
        int rc = c(hs[0]->ptr, hs[1]->ptr); \
        unlock_all(hs, 2); \
        return rc < 0 ? fail(env, rc) : A_ok; \
    }

/* `<name>(H, Text) -> ok`: `c(h, text)`. */
#define ACT_TEXT(name, k, c) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##k); \
        char *s = NULL; \
        if (!h || !get_text(env, argv[1], &s)) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) { \
            enif_free(s); \
            return closed(env); \
        } \
        int rc = c(h->ptr, s); \
        unlock(h); \
        enif_free(s); \
        return rc < 0 ? fail(env, rc) : A_ok; \
    }

/* `<name>(H, Bytes) -> ok`: `c(h, data, len)`. */
#define ACT_BYTES(name, k, c) \
    NIF(name) { \
        struct handle *h = handle_arg(env, argv[0], K_##k); \
        ErlNifBinary b; \
        if (!h || !get_bytes(env, argv[1], &b)) \
            return enif_make_badarg(env); \
        if (!lock_live(h)) \
            return closed(env); \
        int rc = c(h->ptr, b.data, b.size); \
        unlock(h); \
        return rc < 0 ? fail(env, rc) : A_ok; \
    }

/* ---- options: a map turned into a C value by its setters ----
 *
 * A NIF that takes a map of options (`#{keep_alive_ms => 30000, will =>
 * Will}`) and fills a C value with its setters (int <type>_set_<x>(const
 * <type> *, V)) lists them as an X-macro, each entry X(KIND, key, setter),
 * or X(HANDLE, key, setter, K_<kind>) for a setter that takes a handle:
 *
 *   #define CONNECT_OPTIONS(X) \
 *       X(U64, keep_alive_ms, weida_mqtt_connect_options_set_keep_alive_ms) \
 *       X(BOOL, clean_start, weida_mqtt_connect_options_set_clean_start) \
 *       X(TEXT, client_id, weida_mqtt_connect_options_set_client_id) \
 *       X(HANDLE, will, weida_mqtt_connect_options_set_will, K_will)
 *   APPLY_OPTIONS(apply_connect_options, weida_mqtt_connect_options, CONNECT_OPTIONS)
 *
 * which defines `static int apply_connect_options(env, Map, target)`: 0 once
 * every key was set, OPTIONS_BADARG for a key the list does not name or a
 * value of the wrong type, a dropped handle included, or the first setter's
 * negative status (fail/2 it). The kinds and the Erlang values they take:
 * TEXT and OPTIONAL_TEXT (`undefined` is NULL) iodata without NUL, BYTES
 * iodata, BOOL `true` or `false` (as 1 or 0), INT, U8, U16, U32, U64, I64,
 * SIZE integers in range, DOUBLE an integer or a float, HANDLE a handle of
 * the kind given, locked for the call. */
#define OPTIONS_BADARG 1

#define APPLY_OPTIONS(fname, type, LIST) \
    static int fname(ErlNifEnv *env, ERL_NIF_TERM options, const type *target) { \
        ErlNifMapIterator it_; \
        ERL_NIF_TERM k_, v_; \
        int rc = 0; \
        if (!enif_is_map(env, options) || \
            !enif_map_iterator_create(env, options, &it_, ERL_NIF_MAP_ITERATOR_FIRST)) \
            return OPTIONS_BADARG; \
        while (rc == 0 && enif_map_iterator_get_pair(env, &it_, &k_, &v_)) { \
            if (0) { \
            } \
            LIST(OPTION_CASE) \
            else rc = OPTIONS_BADARG; \
            enif_map_iterator_next(env, &it_); \
        } \
        enif_map_iterator_destroy(env, &it_); \
        return rc; \
    }

#define OPTION_CASE(kind, key, setter, ...) \
    else if (enif_is_identical(k_, enif_make_atom(env, #key))) { \
        OPTION_##kind(setter, __VA_ARGS__) \
    }

/* A setter's status as the loop takes it: 0 for any success. */
static inline int option_rc(int rc) {
    return rc > 0 ? 0 : rc;
}

#define OPTION_TEXT(setter, ...) \
    char *s_ = NULL; \
    if (!get_text(env, v_, &s_)) { \
        rc = OPTIONS_BADARG; \
    } else { \
        rc = option_rc(setter(target, s_)); \
        enif_free(s_); \
    }
#define OPTION_OPTIONAL_TEXT(setter, ...) \
    char *s_ = NULL; \
    if (!get_optional_text(env, v_, &s_)) { \
        rc = OPTIONS_BADARG; \
    } else { \
        rc = option_rc(setter(target, s_)); \
        enif_free(s_); \
    }
#define OPTION_BYTES(setter, ...) \
    ErlNifBinary b_; \
    rc = get_bytes(env, v_, &b_) ? option_rc(setter(target, b_.data, b_.size)) : OPTIONS_BADARG;
#define OPTION_SCALAR_(setter, ctype, get) \
    ctype n_; \
    rc = get(env, v_, &n_) ? option_rc(setter(target, n_)) : OPTIONS_BADARG;
#define OPTION_BOOL(setter, ...) OPTION_SCALAR_(setter, int, get_bool)
#define OPTION_INT(setter, ...) OPTION_SCALAR_(setter, int, enif_get_int)
#define OPTION_U8(setter, ...) OPTION_SCALAR_(setter, uint8_t, get_u8)
#define OPTION_U16(setter, ...) OPTION_SCALAR_(setter, uint16_t, get_u16)
#define OPTION_U32(setter, ...) OPTION_SCALAR_(setter, uint32_t, get_u32)
#define OPTION_U64(setter, ...) OPTION_SCALAR_(setter, uint64_t, get_u64)
#define OPTION_I64(setter, ...) OPTION_SCALAR_(setter, int64_t, get_i64)
#define OPTION_SIZE(setter, ...) OPTION_SCALAR_(setter, size_t, get_size)
#define OPTION_DOUBLE(setter, ...) OPTION_SCALAR_(setter, double, get_number)
#define OPTION_HANDLE(setter, kind) \
    struct handle *h_ = handle_arg(env, v_, kind); \
    if (!h_ || !lock_live(h_)) { \
        rc = OPTIONS_BADARG; \
    } else { \
        rc = option_rc(setter(target, h_->ptr)); \
        unlock(h_); \
    }

#if defined(__GNUC__)
#pragma GCC visibility pop
#endif

#endif
