/*
 * A library's client TLS terms built from a map (tls.h). Compiled into every
 * NIF by the shared build; it builds terms only for a package whose glue.h
 * includes tls.h (GLUE_TLS_CLIENT).
 */
#include "glue.h"

#ifdef GLUE_TLS_CLIENT

/* One trust anchor: {pem, Bytes} or {path, File}. */
static int add_anchor(ErlNifEnv *env, const TLS_CLIENT_TYPE *b, ERL_NIF_TERM t) {
    const ERL_NIF_TERM *pair;
    int n = 0;
    if (!enif_get_tuple(env, t, &n, &pair) || n != 2)
        return OPTIONS_BADARG;
    if (enif_is_identical(pair[0], atom(env, "pem"))) {
        ErlNifBinary pem;
        if (!get_bytes(env, pair[1], &pem))
            return OPTIONS_BADARG;
        return option_rc(TLS_CLIENT_ADD_ANCHORS_PEM(b, pem.data, pem.size));
    }
    if (enif_is_identical(pair[0], atom(env, "path"))) {
        char *path = NULL;
        if (!get_text(env, pair[1], &path))
            return OPTIONS_BADARG;
        int rc = option_rc(TLS_CLIENT_ADD_ANCHORS_PATH(b, path));
        enif_free(path);
        return rc;
    }
    return OPTIONS_BADARG;
}

int tls_client_build(ErlNifEnv *env, ERL_NIF_TERM map, TLS_CLIENT_TYPE **out) {
    TLS_CLIENT_TYPE *b = NULL;
    ERL_NIF_TERM v, head, list;
    *out = NULL;
    if (!enif_is_map(env, map))
        return OPTIONS_BADARG;
    int rc = TLS_CLIENT_NEW(&b);
    if (rc < 0)
        return rc;
    rc = 0;
    if (enif_get_map_value(env, map, atom(env, "ca"), &list)) {
        if (!enif_is_list(env, list))
            rc = OPTIONS_BADARG;
        while (rc == 0 && enif_get_list_cell(env, list, &head, &list))
            rc = add_anchor(env, b, head);
    }
    if (rc == 0 && enif_get_map_value(env, map, atom(env, "identity"), &v)) {
        const ERL_NIF_TERM *pair;
        int n = 0;
        ErlNifBinary chain, key;
        if (!enif_get_tuple(env, v, &n, &pair) || n != 2 || !get_bytes(env, pair[0], &chain) ||
            !get_bytes(env, pair[1], &key))
            rc = OPTIONS_BADARG;
        else
            rc = option_rc(TLS_CLIENT_SET_IDENTITY_PEM(b, chain.data, chain.size, key.data, key.size));
    }
    if (rc == 0 && enif_get_map_value(env, map, atom(env, "server_name"), &v)) {
#ifdef TLS_CLIENT_WITHOUT_SERVER_NAME
        rc = OPTIONS_BADARG;
#else
        char *name = NULL;
        if (!get_text(env, v, &name)) {
            rc = OPTIONS_BADARG;
        } else {
            rc = option_rc(TLS_CLIENT_SET_SERVER_NAME(b, name));
            enif_free(name);
        }
#endif
    }
    if (rc == 0 && enif_get_map_value(env, map, atom(env, "verify"), &v)) {
        int verify = 1;
        if (!get_bool(env, v, &verify))
            rc = OPTIONS_BADARG;
        else
            rc = option_rc(TLS_CLIENT_SET_VERIFY(b, verify ? TLS_VERIFY_PEER : TLS_VERIFY_NONE));
    }
    if (rc != 0) {
        TLS_CLIENT_DROP(b);
        return rc;
    }
    *out = b;
    return 0;
}

#endif
