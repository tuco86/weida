/*
 * What the shared NIF sources need of libweida_http (crates/beam/shared/
 * README.md, "A NIF's C side"): its stub header, in place of weida_http.h,
 * and its names.
 */
#ifndef WEIDA_HTTP_BEAM_GLUE_H
#define WEIDA_HTTP_BEAM_GLUE_H

#include "shared.h"

#include "weida_http_dyn.h"

#include "kinds.h"

#define LIB_PREFIX weida_http
#define LIBRARY_VERSION weida_http_version
#define LIBRARY_STRERROR weida_http_strerror
#define LIBRARY_LAST_ERROR_MESSAGE weida_http_last_error_message
#define LOADER_LOAD weida_http_dyn_load

_Static_assert(WEIDA_HTTP_EAGAIN == ABI_EAGAIN && WEIDA_HTTP_EINTR == ABI_EINTR &&
                   WEIDA_HTTP_EINVAL == ABI_EINVAL && WEIDA_HTTP_ECLOSED == ABI_ECLOSED &&
                   WEIDA_HTTP_EPANIC == ABI_EPANIC,
               "libweida_http's own codes are the shared ABI codes");

/* The client TLS terms of the client options (tls.h); the name the
 * server's certificate must carry is the host of each URL, so the terms have
 * no server name. The server's terms are the glue's own. */
#define TLS_VERIFY_PEER WEIDA_HTTP_TLS_VERIFY_PEER
#define TLS_VERIFY_NONE WEIDA_HTTP_TLS_VERIFY_NONE
#define TLS_CLIENT_WITHOUT_SERVER_NAME 1
#include "tls.h"

#endif
