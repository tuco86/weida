/*
 * The C smoke of libweida_zmq: ZeroMQ over loopback, through the C ABI alone.
 * The library's own sockets talk to each other (request-reply over TCP,
 * publish-subscribe over inproc, a split pair), and a REQ socket talks to a
 * REP socket of the independent zeromq crate (zmq.rs) whose port smoke.sh
 * passes as argv[1]: it reaches the other implementation over ZMTP, which no
 * test of the library's own can. Prints "c zmq smoke: ok".
 *
 * Built by smoke.sh against include/weida_zmq.h with -Wall -Wextra -Werror.
 */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "weida_zmq.h"

#define CHECK(call)                                                           \
    do {                                                                      \
        int rc_ = (call);                                                     \
        if (rc_ < 0) {                                                        \
            fprintf(stderr, "%s:%d: %s failed with %d: %s\n", __FILE__,       \
                    __LINE__, #call, rc_, weida_zmq_last_error_message());    \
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

#define WAIT_MS 10000

/* A message of one frame holding `text`. */
static weida_zmq_message *text_message(const char *text) {
    weida_zmq_message *m;
    CHECK(weida_zmq_message_single((const uint8_t *)text, strlen(text), &m));
    return m;
}

/* Whether frame `index` of `m` is exactly `text`. */
static int frame_is(const weida_zmq_message *m, size_t index, const char *text) {
    size_t len = 0;
    const uint8_t *data = weida_zmq_message_frame_data(m, index, &len);
    return data != NULL && len == strlen(text) && memcmp(data, text, len) == 0;
}

/* Sends one message through a socket's send op (R3b) and waits for it. */
#define SEND_TEXT(prefix, socket, text)                                       \
    do {                                                                      \
        weida_zmq_message *m_ = text_message(text);                           \
        prefix##_send_op *op_;                                                \
        CHECK(prefix##_send(socket, m_, &op_));                               \
        CHECK(prefix##_send_op_wait(op_, WAIT_MS));                           \
        prefix##_send_op_drop(op_);                                           \
        weida_zmq_message_drop(m_);                                           \
    } while (0)

/* Binds a socket to a wildcard TCP port and returns the port. */
static int bind_wildcard(weida_zmq_rep_socket *socket) {
    weida_zmq_rep_socket_bind_op *op;
    weida_zmq_endpoint *endpoint;
    CHECK(weida_zmq_rep_socket_bind(socket, "tcp://127.0.0.1:*", &op));
    CHECK(weida_zmq_rep_socket_bind_op_wait(op, WAIT_MS, &endpoint));
    weida_zmq_rep_socket_bind_op_drop(op);
    EXPECT(weida_zmq_endpoint_has_wildcard_port(endpoint) == 0);
    int port = weida_zmq_endpoint_tcp_port(endpoint);
    EXPECT(port > 0);
    weida_zmq_endpoint_drop(endpoint);
    return port;
}

/* Request and reply between the library's own sockets, over TCP. */
static void request_reply(weida_zmq_context *ctx) {
    weida_zmq_rep_socket *rep;
    weida_zmq_req_socket *req;
    CHECK(weida_zmq_rep_socket_new(ctx, NULL, &rep));
    CHECK(weida_zmq_req_socket_new(ctx, NULL, &req));
    int port = bind_wildcard(rep);
    char endpoint[64];
    snprintf(endpoint, sizeof endpoint, "tcp://127.0.0.1:%d", port);
    CHECK(weida_zmq_req_socket_connect(req, endpoint));

    SEND_TEXT(weida_zmq_req_socket, req, "ping");
    weida_zmq_message *request;
    CHECK(weida_zmq_rep_socket_recv(rep, WAIT_MS, &request));
    EXPECT(weida_zmq_message_len(request) == 1 && frame_is(request, 0, "ping"));
    weida_zmq_message_drop(request);

    /* A REP socket reports what became of a reply: queued or dropped. */
    weida_zmq_message *reply = text_message("pong");
    weida_zmq_rep_socket_send_op *op;
    CHECK(weida_zmq_rep_socket_send(rep, reply, &op));
    int sent = -1;
    CHECK(weida_zmq_rep_socket_send_op_wait(op, WAIT_MS, &sent));
    EXPECT(sent == WEIDA_ZMQ_SENT_QUEUED);
    weida_zmq_rep_socket_send_op_drop(op);
    weida_zmq_message_drop(reply);

    weida_zmq_message *answer;
    CHECK(weida_zmq_req_socket_recv(req, WAIT_MS, &answer));
    EXPECT(frame_is(answer, 0, "pong"));
    weida_zmq_message_drop(answer);

    /* Nothing is owed: a receive now is the state machine's refusal, with
     * libzmq's errno name. */
    weida_zmq_message *none = NULL;
    EXPECT(weida_zmq_req_socket_recv(req, 0, &none) == -WEIDA_ZMQ_EFSM);
    EXPECT(none == NULL);
    EXPECT(strcmp(weida_zmq_last_error_errno(), "EFSM") == 0);

    weida_zmq_req_socket_drop(req);
    weida_zmq_rep_socket_drop(rep);
}

/* A subscription is a prefix; a publisher drops what nobody asked for. */
static void publish_subscribe(weida_zmq_context *ctx) {
    weida_zmq_pub_socket *pub;
    weida_zmq_sub_socket *sub;
    CHECK(weida_zmq_pub_socket_new(ctx, NULL, &pub));
    CHECK(weida_zmq_sub_socket_new(ctx, NULL, &sub));
    weida_zmq_pub_socket_bind_op *bind;
    weida_zmq_endpoint *bound;
    CHECK(weida_zmq_pub_socket_bind(pub, "inproc://weather", &bind));
    CHECK(weida_zmq_pub_socket_bind_op_wait(bind, WAIT_MS, &bound));
    weida_zmq_pub_socket_bind_op_drop(bind);
    weida_zmq_endpoint_drop(bound);
    CHECK(weida_zmq_sub_socket_connect(sub, "inproc://weather"));
    CHECK(weida_zmq_sub_socket_subscribe(sub, (const uint8_t *)"weather", 7));

    /* Publish until the subscription has arrived: it is a message in flight,
     * and a subscriber that is not there yet gets nothing. */
    weida_zmq_message *update = NULL;
    CHECK(weida_zmq_message_single((const uint8_t *)"weather.eu", 10, &update));
    CHECK(weida_zmq_message_add_frame(update, (const uint8_t *)"20C", 3));
    weida_zmq_message *got = NULL;
    for (int tries = 0; tries < 200 && got == NULL; tries++) {
        weida_zmq_published published;
        CHECK(weida_zmq_pub_socket_publish(pub, update, &published));
        if (weida_zmq_sub_socket_recv(sub, 50, &got) != 0) got = NULL;
    }
    EXPECT(got != NULL);
    EXPECT(weida_zmq_message_len(got) == 2);
    EXPECT(frame_is(got, 0, "weather.eu") && frame_is(got, 1, "20C"));
    weida_zmq_message_drop(got);
    weida_zmq_message_drop(update);
    weida_zmq_sub_socket_drop(sub);
    weida_zmq_pub_socket_drop(pub);
}

/* A split pair receives on one thread's behalf while the other half sends. */
static void split_pair(weida_zmq_context *ctx) {
    weida_zmq_pair_socket *a, *b;
    CHECK(weida_zmq_pair_socket_new(ctx, NULL, &a));
    CHECK(weida_zmq_pair_socket_new(ctx, NULL, &b));
    weida_zmq_pair_socket_bind_op *bind;
    weida_zmq_endpoint *bound;
    CHECK(weida_zmq_pair_socket_bind(a, "inproc://pair", &bind));
    CHECK(weida_zmq_pair_socket_bind_op_wait(bind, WAIT_MS, &bound));
    weida_zmq_pair_socket_bind_op_drop(bind);
    weida_zmq_endpoint_drop(bound);
    CHECK(weida_zmq_pair_socket_connect(b, "inproc://pair"));

    weida_zmq_pair_send *send;
    weida_zmq_pair_recv *recv;
    CHECK(weida_zmq_pair_socket_split(a, &send, &recv));

    /* The receiving half has nothing yet and the sending half is not held up
     * by it. */
    weida_zmq_message *none = NULL;
    EXPECT(weida_zmq_pair_recv_recv(recv, 0, &none) == -WEIDA_ZMQ_EAGAIN);
    SEND_TEXT(weida_zmq_pair_send, send, "out");
    weida_zmq_message *out;
    CHECK(weida_zmq_pair_socket_recv(b, WAIT_MS, &out));
    EXPECT(frame_is(out, 0, "out"));
    weida_zmq_message_drop(out);
    SEND_TEXT(weida_zmq_pair_socket, b, "in");
    weida_zmq_message *in;
    CHECK(weida_zmq_pair_recv_recv(recv, WAIT_MS, &in));
    EXPECT(frame_is(in, 0, "in"));
    weida_zmq_message_drop(in);

    weida_zmq_pair_send_drop(send);
    weida_zmq_pair_recv_drop(recv);
    weida_zmq_pair_socket_drop(b);
}

/* One request to the independent implementation, over ZMTP. */
static void against_zmq_rs(weida_zmq_context *ctx, const char *port) {
    weida_zmq_req_socket *req;
    CHECK(weida_zmq_req_socket_new(ctx, NULL, &req));
    char endpoint[64];
    snprintf(endpoint, sizeof endpoint, "tcp://127.0.0.1:%s", port);
    CHECK(weida_zmq_req_socket_connect(req, endpoint));
    SEND_TEXT(weida_zmq_req_socket, req, "hello");
    weida_zmq_message *answer;
    CHECK(weida_zmq_req_socket_recv(req, WAIT_MS, &answer));
    EXPECT(frame_is(answer, 0, "echo: hello"));
    weida_zmq_message_drop(answer);
    weida_zmq_req_socket_drop(req);
}

int main(int argc, char **argv) {
    if (argc != 2) {
        fprintf(stderr, "usage: %s <port of the zmq.rs REP peer>\n", argv[0]);
        return 2;
    }
    EXPECT(strlen(weida_zmq_version()) > 0);

    weida_zmq_context *ctx;
    CHECK(weida_zmq_context_owned(NULL, &ctx));
    request_reply(ctx);
    publish_subscribe(ctx);
    split_pair(ctx);
    against_zmq_rs(ctx, argv[1]);
    weida_zmq_context_drop(ctx);

    puts("c zmq smoke: ok");
    return 0;
}
