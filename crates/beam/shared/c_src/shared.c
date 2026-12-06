/*
 * The load callback, the shared NIF functions that need no waiting, the
 * error term and the conversions of values (shared.h). Compiled into every
 * NIF of crates/beam by the shared build.
 */
#include "glue.h"

#include <stdio.h>
#include <string.h>

ERL_NIF_TERM A_ok, A_error, A_again, A_eof, A_none, A_ready, A_undefined, A_true, A_false, A_code,
    A_message, A_enomem;

/* The C ABI's own codes (docs/c/README.md R9), the same in every library. */
static const struct code_name ABI_CODES[] = {
    {ABI_EAGAIN, "again"},
    {ABI_EINTR, "intr"},
    {ABI_EINVAL, "inval"},
    {ABI_ECLOSED, "closed"},
    {ABI_EPANIC, "panic"},
};
#define NABI (sizeof ABI_CODES / sizeof ABI_CODES[0])
static ERL_NIF_TERM ABI_ATOMS[NABI];
/* GLUE_CODES' atoms, made at load. */
static ERL_NIF_TERM *glue_atoms;

/* What load opened (library_path/0), or why it could not (load_error/0). */
static char loaded_path[4096];
static char load_failure[1024];

ERL_NIF_TERM atom(ErlNifEnv *env, const char *name) {
    return enif_make_atom(env, name);
}

/* ---- errors ---- */

ERL_NIF_TERM code_term(ErlNifEnv *env, int code) {
    for (size_t i = 0; i < GLUE_NCODES; i++)
        if (GLUE_CODES[i].code == code)
            return glue_atoms[i];
    for (size_t i = 0; i < NABI; i++)
        if (ABI_CODES[i].code == code)
            return ABI_ATOMS[i];
    return enif_make_int(env, code);
}

void put(ErlNifEnv *env, ERL_NIF_TERM *map, ERL_NIF_TERM key, ERL_NIF_TERM value) {
    enif_make_map_put(env, *map, key, value, map);
}

ERL_NIF_TERM error_tuple(ErlNifEnv *env, int code, bool record) {
    ERL_NIF_TERM m = enif_make_new_map(env);
    const char *message = NULL;
    put(env, &m, A_code, code_term(env, code));
    if (record) {
        message = LIBRARY_LAST_ERROR_MESSAGE();
        glue_record(env, &m);
    }
    if (!message)
        message = LIBRARY_STRERROR(code);
    put(env, &m, A_message, text0_out(env, message));
    return enif_make_tuple2(env, A_error, m);
}

ERL_NIF_TERM fail(ErlNifEnv *env, int rc) {
    return rc == -ABI_EAGAIN ? A_again : error_tuple(env, -rc, true);
}

ERL_NIF_TERM closed(ErlNifEnv *env) {
    return error_tuple(env, ABI_ECLOSED, false);
}

ERL_NIF_TERM ok_tuple(ErlNifEnv *env, ERL_NIF_TERM value) {
    return enif_make_tuple2(env, A_ok, value);
}

/* ---- values in ---- */

bool get_text(ErlNifEnv *env, ERL_NIF_TERM t, char **out) {
    ErlNifBinary b;
    if (!enif_inspect_iolist_as_binary(env, t, &b) || (b.size && memchr(b.data, 0, b.size)))
        return false;
    char *s = enif_alloc(b.size + 1);
    if (!s)
        return false;
    if (b.size)
        memcpy(s, b.data, b.size);
    s[b.size] = 0;
    *out = s;
    return true;
}

bool get_optional_text(ErlNifEnv *env, ERL_NIF_TERM t, char **out) {
    if (enif_is_identical(t, A_undefined)) {
        *out = NULL;
        return true;
    }
    return get_text(env, t, out);
}

void free_texts(char **texts, unsigned n) {
    if (!texts)
        return;
    for (unsigned i = 0; i < n; i++)
        enif_free(texts[i]);
    enif_free(texts);
}

bool get_texts(ErlNifEnv *env, ERL_NIF_TERM t, char ***out, unsigned *n) {
    unsigned len = 0;
    if (!enif_get_list_length(env, t, &len))
        return false;
    char **texts = enif_alloc(sizeof *texts * (len ? len : 1));
    if (!texts)
        return false;
    unsigned got = 0;
    ERL_NIF_TERM head, list = t;
    while (got < len && enif_get_list_cell(env, list, &head, &list) &&
           get_text(env, head, &texts[got]))
        got++;
    if (got < len) {
        free_texts(texts, got);
        return false;
    }
    *out = texts;
    *n = len;
    return true;
}

bool get_bytes(ErlNifEnv *env, ERL_NIF_TERM t, ErlNifBinary *out) {
    return enif_inspect_iolist_as_binary(env, t, out);
}

bool get_optional_bytes(ErlNifEnv *env, ERL_NIF_TERM t, ErlNifBinary *out) {
    if (enif_is_identical(t, A_undefined)) {
        out->data = NULL;
        out->size = 0;
        return true;
    }
    if (!enif_inspect_iolist_as_binary(env, t, out))
        return false;
    /* A non-NULL pointer for an empty binary: R7 tells none from empty. */
    if (!out->data)
        out->data = (unsigned char *)"";
    return true;
}

bool get_handles(ErlNifEnv *env, ERL_NIF_TERM t, int kind, struct handle ***out, unsigned *n) {
    unsigned len = 0;
    if (!enif_get_list_length(env, t, &len))
        return false;
    struct handle **hs = enif_alloc(sizeof *hs * (len ? len : 1));
    if (!hs)
        return false;
    ERL_NIF_TERM head, list = t;
    for (unsigned i = 0; i < len; i++) {
        if (!enif_get_list_cell(env, list, &head, &list) || !(hs[i] = handle_arg(env, head, kind))) {
            enif_free(hs);
            return false;
        }
    }
    *out = hs;
    *n = len;
    return true;
}

bool get_bool(ErlNifEnv *env, ERL_NIF_TERM t, int *out) {
    (void)env;
    if (enif_is_identical(t, A_true))
        *out = 1;
    else if (enif_is_identical(t, A_false))
        *out = 0;
    else
        return false;
    return true;
}

bool get_u8(ErlNifEnv *env, ERL_NIF_TERM t, uint8_t *out) {
    unsigned int v;
    if (!enif_get_uint(env, t, &v) || v > UINT8_MAX)
        return false;
    *out = (uint8_t)v;
    return true;
}

bool get_u16(ErlNifEnv *env, ERL_NIF_TERM t, uint16_t *out) {
    unsigned int v;
    if (!enif_get_uint(env, t, &v) || v > UINT16_MAX)
        return false;
    *out = (uint16_t)v;
    return true;
}

bool get_u32(ErlNifEnv *env, ERL_NIF_TERM t, uint32_t *out) {
    ErlNifUInt64 v;
    if (!enif_get_uint64(env, t, &v) || v > UINT32_MAX)
        return false;
    *out = (uint32_t)v;
    return true;
}

bool get_u64(ErlNifEnv *env, ERL_NIF_TERM t, uint64_t *out) {
    ErlNifUInt64 v;
    if (!enif_get_uint64(env, t, &v))
        return false;
    *out = (uint64_t)v;
    return true;
}

bool get_i64(ErlNifEnv *env, ERL_NIF_TERM t, int64_t *out) {
    ErlNifSInt64 v;
    if (!enif_get_int64(env, t, &v))
        return false;
    *out = (int64_t)v;
    return true;
}

bool get_size(ErlNifEnv *env, ERL_NIF_TERM t, size_t *out) {
    ErlNifUInt64 v;
    if (!enif_get_uint64(env, t, &v) || v > SIZE_MAX)
        return false;
    *out = (size_t)v;
    return true;
}

bool get_number(ErlNifEnv *env, ERL_NIF_TERM t, double *out) {
    ErlNifSInt64 i;
    if (enif_get_double(env, t, out))
        return true;
    if (!enif_get_int64(env, t, &i))
        return false;
    *out = (double)i;
    return true;
}

/* ---- values out ---- */

ERL_NIF_TERM binary_out(ErlNifEnv *env, const uint8_t *data, size_t len) {
    ERL_NIF_TERM t;
    unsigned char *d = enif_make_new_binary(env, data ? len : 0, &t);
    if (data && len)
        memcpy(d, data, len);
    return t;
}

ERL_NIF_TERM bytes_out(ErlNifEnv *env, const uint8_t *data, size_t len) {
    return data ? binary_out(env, data, len) : A_undefined;
}

ERL_NIF_TERM text_out(ErlNifEnv *env, const char *s, size_t len) {
    return bytes_out(env, (const uint8_t *)s, len);
}

ERL_NIF_TERM text0_out(ErlNifEnv *env, const char *s) {
    return s ? text_out(env, s, strlen(s)) : A_undefined;
}

ERL_NIF_TERM optional_out(int present, ERL_NIF_TERM value) {
    return present == 1 ? value : A_undefined;
}

ERL_NIF_TERM bool_out(int b) {
    return b ? A_true : A_false;
}

/* ---- the shared functions ---- */

/* version() -> binary(): the loaded library's <prefix>_version(). */
ERL_NIF_TERM shared_version(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[] UNUSED) {
    return text0_out(env, LIBRARY_VERSION());
}

/* strerror(Code) -> binary(): Code an integer of either sign or a code atom. */
ERL_NIF_TERM shared_strerror(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[]) {
    int code = 0;
    if (!enif_get_int(env, argv[0], &code)) {
        bool found = false;
        for (size_t i = 0; !found && i < GLUE_NCODES; i++)
            if (enif_is_identical(argv[0], glue_atoms[i])) {
                code = GLUE_CODES[i].code;
                found = true;
            }
        for (size_t i = 0; !found && i < NABI; i++)
            if (enif_is_identical(argv[0], ABI_ATOMS[i])) {
                code = ABI_CODES[i].code;
                found = true;
            }
        if (!found)
            return enif_make_badarg(env);
    }
    return text0_out(env, LIBRARY_STRERROR(code));
}

/* library_path() -> binary(): the file the stub opened. */
ERL_NIF_TERM shared_library_path(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[] UNUSED) {
    return text0_out(env, loaded_path);
}

/* load_error() -> undefined | binary(): why the library did not open. */
ERL_NIF_TERM shared_load_error(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[] UNUSED) {
    return load_failure[0] ? text0_out(env, load_failure) : A_undefined;
}

/* ---- the load callback ---- */

int shared_load(ErlNifEnv *env, void **priv, ERL_NIF_TERM info) {
    (void)priv;
    if (!open_handle_type(env))
        return 1;
    A_ok = atom(env, "ok");
    A_error = atom(env, "error");
    A_again = atom(env, "again");
    A_eof = atom(env, "eof");
    A_none = atom(env, "none");
    A_ready = atom(env, "ready");
    A_undefined = atom(env, "undefined");
    A_true = atom(env, "true");
    A_false = atom(env, "false");
    A_code = atom(env, "code");
    A_message = atom(env, "message");
    A_enomem = atom(env, "enomem");
    for (size_t i = 0; i < NABI; i++)
        ABI_ATOMS[i] = atom(env, ABI_CODES[i].name);
    glue_atoms = enif_alloc(sizeof *glue_atoms * (GLUE_NCODES ? GLUE_NCODES : 1));
    if (!glue_atoms)
        return 1;
    for (size_t i = 0; i < GLUE_NCODES; i++)
        glue_atoms[i] = atom(env, GLUE_CODES[i].name);

    char *path = NULL;
    if (!get_text(env, info, &path)) {
        snprintf(load_failure, sizeof load_failure,
                 "the load_info of erlang:load_nif/2 is no library path");
        return 0;
    }
    char err[sizeof load_failure];
    int rc = LOADER_LOAD(path, err, sizeof err);
    if (rc != 0) {
        snprintf(load_failure, sizeof load_failure, "%s", err);
    } else if (strlen(path) >= sizeof loaded_path) {
        snprintf(load_failure, sizeof load_failure, "the library path is longer than %zu bytes",
                 sizeof loaded_path - 1);
    } else {
        memcpy(loaded_path, path, strlen(path) + 1);
    }
    enif_free(path);
    if (load_failure[0])
        return 0;
    return glue_load(env) ? 0 : 1;
}
