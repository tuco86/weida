/*
 * The C smoke of libweida_nng: the two ends of each pattern in one process,
 * over loopback TCP, through the C ABI alone. A REP socket listens and a REQ
 * socket dials it: one request, one reply. A PUB socket listens and a SUB
 * socket, subscribed to a prefix, dials it: a publication that matches
 * arrives and one that does not is counted as discarded. The REQ receive is
 * waited on through `weida_nng_poll`, the pattern a binding's event loop
 * uses.
 *
 * No peer is started: the library is its own other end.
 *
 * Usage: smoke. Prints "c nng smoke: ok" and exits 0.
 */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "weida_nng.h"

#define CHECK(call)                                                           \
    do {                                                                      \
        int rc_ = (call);                                                     \
        if (rc_ < 0) {                                                        \
            fprintf(stderr, "%s:%d: %s failed with %d: %s\n", __FILE__,       \
                    __LINE__, #call, rc_, weida_nng_last_error_message());    \
            exit(1);                                                          \
        }                                                                     \
    } while (0)

#define EXPECT(cond)                                                          \
    do {                                                                      \
        if (!(cond)) {                                                        \
            fprintf(stderr, "%s:%d: expected %s\n", __FILE__, __LINE__,       \
                    #cond);                                                   \
            exit(1);                                                          \
        }                                                                     \
    } while (0)

/* Blocks until `fd` is readable: the contract of every `_fd` (R11). */
static void wait_readable(int64_t fd) {
    weida_nng_poll_item item = {fd, WEIDA_NNG_POLLIN, 0};
    int ready;
    do {
        ready = weida_nng_poll(&item, 1, -1);
    } while (ready == -WEIDA_NNG_EINTR);
    EXPECT(ready == 1);
}

/* The body of a message, compared with `expected`, and the message released. */
static void expect_body(weida_nng_message *message, const char *expected) {
    size_t len;
    const uint8_t *body = weida_nng_message_body(message, &len);
    EXPECT(len == strlen(expected));
    EXPECT(memcmp(body, expected, len) == 0);
    weida_nng_message_drop(message);
}

/* The URL a listener is actually bound to, copied: the port behind a `:0`. */
static void bound_url(const weida_nng_listener *listener, char *out, size_t cap) {
    size_t len;
    const char *url = weida_nng_listener_url(listener, &len);
    EXPECT(url != NULL && len < cap);
    memcpy(out, url, len + 1);
}

static void request_and_reply(weida_nng_context *ctx) {
    weida_nng_rep_socket *rep;
    weida_nng_req_socket *req;
    weida_nng_rep_socket_listen_op *listen;
    weida_nng_req_socket_dial_op *dial;
    weida_nng_req_socket_send_op *request;
    weida_nng_rep_socket_send_op *reply;
    weida_nng_listener *listener;
    weida_nng_dialer *dialer;
    weida_nng_message *message;
    char url[128];
    int64_t fd;
    int rc;

    CHECK(weida_nng_rep_socket_new(ctx, NULL, &rep));
    CHECK(weida_nng_rep_socket_listen(rep, "tcp://127.0.0.1:0", &listen));
    CHECK(weida_nng_rep_socket_listen_op_wait(listen, -1, &listener));
    bound_url(listener, url, sizeof url);
    weida_nng_rep_socket_listen_op_drop(listen);
    EXPECT(strncmp(url, "tcp://127.0.0.1:", 16) == 0);

    CHECK(weida_nng_req_socket_new(ctx, NULL, &req));
    CHECK(weida_nng_req_socket_dial(req, url, &dial));
    CHECK(weida_nng_req_socket_dial_op_wait(dial, -1, &dialer));
    weida_nng_req_socket_dial_op_drop(dial);

    CHECK(weida_nng_req_socket_send(req, (const uint8_t *)"ping", 4, &request));
    CHECK(weida_nng_req_socket_send_op_wait(request, -1));
    weida_nng_req_socket_send_op_drop(request);

    CHECK(weida_nng_rep_socket_recv(rep, -1, &message));
    expect_body(message, "ping");
    CHECK(weida_nng_rep_socket_send(rep, (const uint8_t *)"pong", 4, &reply));
    CHECK(weida_nng_rep_socket_send_op_wait(reply, -1));
    weida_nng_rep_socket_send_op_drop(reply);

    /* Take the reply without blocking, and wait on the descriptor between
     * tries: the contract of a try handle (R11). */
    CHECK(weida_nng_req_socket_recv_fd(req, &fd));
    for (;;) {
        rc = weida_nng_req_socket_recv(req, 0, &message);
        if (rc == 0) {
            break;
        }
        EXPECT(rc == -WEIDA_NNG_EAGAIN);
        wait_readable(fd);
    }
    expect_body(message, "pong");

    EXPECT(weida_nng_req_socket_pipe_count(req) == 1);
    EXPECT(weida_nng_rep_socket_pipe_count(rep) == 1);

    weida_nng_dialer_drop(dialer);
    weida_nng_listener_drop(listener);
    weida_nng_req_socket_drop(req);
    weida_nng_rep_socket_drop(rep);
}

static void publish_and_subscribe(weida_nng_context *ctx) {
    weida_nng_pub_socket *pub;
    weida_nng_sub_socket *sub;
    weida_nng_pub_socket_listen_op *listen;
    weida_nng_sub_socket_dial_op *dial;
    weida_nng_listener *listener;
    weida_nng_dialer *dialer;
    weida_nng_message *message;
    size_t queued, dropped;
    char url[128];
    int rc;

    CHECK(weida_nng_pub_socket_new(ctx, NULL, &pub));
    CHECK(weida_nng_pub_socket_listen(pub, "tcp://127.0.0.1:0", &listen));
    CHECK(weida_nng_pub_socket_listen_op_wait(listen, -1, &listener));
    bound_url(listener, url, sizeof url);
    weida_nng_pub_socket_listen_op_drop(listen);

    CHECK(weida_nng_sub_socket_new(ctx, NULL, &sub));
    CHECK(weida_nng_sub_socket_subscribe(sub, (const uint8_t *)"weather.", 8));
    CHECK(weida_nng_sub_socket_dial(sub, url, &dial));
    CHECK(weida_nng_sub_socket_dial_op_wait(dial, -1, &dialer));
    weida_nng_sub_socket_dial_op_drop(dial);

    /* The publisher admits the subscriber's pipe a moment after the
     * subscriber's dial returns, and a publication with no pipe goes
     * nowhere: publish until one arrives, waiting on the receive. */
    for (;;) {
        CHECK(weida_nng_pub_socket_send(pub, (const uint8_t *)"sports.score", 12,
                                        &queued, &dropped));
        CHECK(weida_nng_pub_socket_send(pub, (const uint8_t *)"weather.sunny", 13,
                                        &queued, &dropped));
        rc = weida_nng_sub_socket_recv(sub, 50, &message);
        if (rc == 0) {
            break;
        }
        EXPECT(rc == -WEIDA_NNG_EAGAIN);
    }
    expect_body(message, "weather.sunny");
    EXPECT(weida_nng_sub_socket_discarded(sub) >= 1);

    weida_nng_dialer_drop(dialer);
    weida_nng_listener_drop(listener);
    weida_nng_sub_socket_drop(sub);
    weida_nng_pub_socket_drop(pub);
}

int main(void) {
    weida_nng_context *ctx;

    EXPECT(weida_nng_version() != NULL);
    CHECK(weida_nng_context_owned(1, &ctx));
    request_and_reply(ctx);
    publish_and_subscribe(ctx);
    weida_nng_context_drop(ctx);
    puts("c nng smoke: ok");
    return 0;
}
