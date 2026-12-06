/*
 * A second consumer of a weida library, for the combination
 * (crates/beam/shared/combine.sh, README.md "The combination"): opens a
 * library by path with dlopen(RTLD_NOW | RTLD_LOCAL), as a NIF's loader stub
 * does, and calls its `const char *<name>(void)` functions by name
 * (<prefix>_version, <prefix>_last_error_message), so a combination program
 * can see whether it reached the instance another NIF opened. It also
 * resolves paths and, on darwin, lists the images dyld loaded (Linux has
 * /proc/self/maps). Test code: combine.sh builds it; never in a package.
 */
/* realpath is XSI: glibc declares it only with _XOPEN_SOURCE. */
#define _XOPEN_SOURCE 700
#define _DARWIN_C_SOURCE

#include <erl_nif.h>

#include <dlfcn.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>

#ifdef __APPLE__
#include <mach-o/dyld.h>
#endif

static void *lib;

static ERL_NIF_TERM text(ErlNifEnv *env, const char *s) {
    ERL_NIF_TERM t;
    if (!s)
        return enif_make_atom(env, "undefined");
    size_t len = strlen(s);
    unsigned char *d = enif_make_new_binary(env, len, &t);
    memcpy(d, s, len);
    return t;
}

/* A NUL-terminated copy of a binary (enif_free it), or NULL. */
static char *cstring(ErlNifEnv *env, ERL_NIF_TERM t) {
    ErlNifBinary b;
    if (!enif_inspect_iolist_as_binary(env, t, &b) || memchr(b.data, 0, b.size))
        return NULL;
    char *s = enif_alloc(b.size + 1);
    if (!s)
        return NULL;
    memcpy(s, b.data, b.size);
    s[b.size] = 0;
    return s;
}

/* open(Path) -> ok | {error, Message} */
static ERL_NIF_TERM nif_open(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]) {
    (void)argc;
    char *path = cstring(env, argv[0]);
    if (!path || lib)
        return enif_make_badarg(env);
    lib = dlopen(path, RTLD_NOW | RTLD_LOCAL);
    enif_free(path);
    if (!lib)
        return enif_make_tuple2(env, enif_make_atom(env, "error"), text(env, dlerror()));
    return enif_make_atom(env, "ok");
}

/* call_text(Name) -> binary() | undefined: Name's `const char *(void)`. */
static ERL_NIF_TERM nif_call_text(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]) {
    (void)argc;
    char *name = cstring(env, argv[0]);
    if (!name || !lib) {
        enif_free(name);
        return enif_make_badarg(env);
    }
    void *f = dlsym(lib, name);
    enif_free(name);
    if (!f)
        return enif_make_badarg(env);
    const char *(*call)(void);
    memcpy(&call, &f, sizeof call);
    return text(env, call());
}

/* real_path(Path) -> binary() | undefined */
static ERL_NIF_TERM nif_real_path(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]) {
    (void)argc;
    char *path = cstring(env, argv[0]);
    char real[PATH_MAX];
    if (!path)
        return enif_make_badarg(env);
    const char *resolved = realpath(path, real);
    enif_free(path);
    return text(env, resolved);
}

/* images() -> [binary()] on darwin, undefined elsewhere. */
static ERL_NIF_TERM nif_images(ErlNifEnv *env, int argc, const ERL_NIF_TERM argv[]) {
    (void)argc;
    (void)argv;
#ifdef __APPLE__
    ERL_NIF_TERM list = enif_make_list(env, 0);
    uint32_t n = _dyld_image_count();
    for (uint32_t i = 0; i < n; i++) {
        const char *name = _dyld_get_image_name(i);
        if (name)
            list = enif_make_list_cell(env, text(env, name), list);
    }
    return list;
#else
    return enif_make_atom(env, "undefined");
#endif
}

static ErlNifFunc funcs[] = {
    {"open", 1, nif_open, 0},
    {"call_text", 1, nif_call_text, 0},
    {"real_path", 1, nif_real_path, 0},
    {"images", 0, nif_images, 0},
};

ERL_NIF_INIT(weida_consumer, funcs, NULL, NULL, NULL, NULL)
