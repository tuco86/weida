/*
 * A library's client TLS terms built from a map (crates/beam/shared/README.md,
 * "A NIF's C side"): the core's client TLS builder (docs/c/implementing.md,
 * "TLS values"), the same functions in every library that has one
 * (<lib>_tls_client_new, _add_anchors_pem, _add_anchors_path,
 * _set_identity_pem, _set_server_name, _set_verify, _drop). tls.c builds the
 * terms; weida_core_tls:terms/1 is the Erlang side that checks and
 * normalizes the map first.
 *
 * A package whose library has client TLS terms includes this header at the
 * end of its glue.h, after LIB_PREFIX, with TLS_VERIFY_PEER and
 * TLS_VERIFY_NONE defined to its library's TLS_VERIFY_* constants. The
 * function names default to LIB(_tls_client_*); a library whose functions
 * are named otherwise defines TLS_CLIENT_TYPE, TLS_CLIENT_NEW,
 * TLS_CLIENT_ADD_ANCHORS_PEM, TLS_CLIENT_ADD_ANCHORS_PATH,
 * TLS_CLIENT_SET_IDENTITY_PEM, TLS_CLIENT_SET_SERVER_NAME,
 * TLS_CLIENT_SET_VERIFY or TLS_CLIENT_DROP first, and one without a
 * server-name setter on its terms (libweida_http, which takes the name
 * elsewhere) defines TLS_CLIENT_WITHOUT_SERVER_NAME. A library's other TLS
 * (amqp's mode, http's server terms) stays in its glue.
 */
#ifndef WEIDA_BEAM_TLS_H
#define WEIDA_BEAM_TLS_H

#if !defined(TLS_VERIFY_PEER) || !defined(TLS_VERIFY_NONE)
#error "glue.h defines TLS_VERIFY_PEER and TLS_VERIFY_NONE before it includes tls.h"
#endif

/* tls.c builds the terms only where this is defined. */
#define GLUE_TLS_CLIENT 1

#ifndef TLS_CLIENT_TYPE
#define TLS_CLIENT_TYPE LIB(_tls_client)
#endif
#ifndef TLS_CLIENT_NEW
#define TLS_CLIENT_NEW LIB(_tls_client_new)
#endif
#ifndef TLS_CLIENT_ADD_ANCHORS_PEM
#define TLS_CLIENT_ADD_ANCHORS_PEM LIB(_tls_client_add_anchors_pem)
#endif
#ifndef TLS_CLIENT_ADD_ANCHORS_PATH
#define TLS_CLIENT_ADD_ANCHORS_PATH LIB(_tls_client_add_anchors_path)
#endif
#ifndef TLS_CLIENT_SET_IDENTITY_PEM
#define TLS_CLIENT_SET_IDENTITY_PEM LIB(_tls_client_set_identity_pem)
#endif
#if !defined(TLS_CLIENT_WITHOUT_SERVER_NAME) && !defined(TLS_CLIENT_SET_SERVER_NAME)
#define TLS_CLIENT_SET_SERVER_NAME LIB(_tls_client_set_server_name)
#endif
#ifndef TLS_CLIENT_SET_VERIFY
#define TLS_CLIENT_SET_VERIFY LIB(_tls_client_set_verify)
#endif
#ifndef TLS_CLIENT_DROP
#define TLS_CLIENT_DROP LIB(_tls_client_drop)
#endif

#if defined(__GNUC__)
#pragma GCC visibility push(hidden)
#endif

/* The terms of `map`, a map weida_core_tls:terms/1 normalized: #{ca =>
 * [{pem, Bytes} | {path, File}], identity => {ChainPem, KeyPem},
 * server_name => Text, verify => Boolean}, every key optional, anchors
 * added in order. 0 with *out set (the caller drops it with
 * TLS_CLIENT_DROP); OPTIONS_BADARG for a term of the wrong shape (a
 * `server_name` too where the library has no setter for it); or the
 * negative status of the library call that refused, whose record is this
 * thread's. *out is NULL unless 0. */
int tls_client_build(ErlNifEnv *env, ERL_NIF_TERM map, TLS_CLIENT_TYPE **out);

/* The APPLY_OPTIONS kind of a setter taking the terms (shared.h, "options"):
 * X(TLS_CLIENT, tls, <lib>_connect_options_set_tls). The terms are built,
 * set and dropped. */
#define OPTION_TLS_CLIENT(setter, ...) \
    TLS_CLIENT_TYPE *t_ = NULL; \
    rc = tls_client_build(env, v_, &t_); \
    if (rc == 0) { \
        rc = option_rc(setter(target, t_)); \
        TLS_CLIENT_DROP(t_); \
    }

#if defined(__GNUC__)
#pragma GCC visibility pop
#endif

#endif
