/*
 * The C smoke of libweida_amqp: one AMQP 1.0 connection over loopback,
 * through the C ABI alone, against the peer `smoke.sh` starts
 * (examples/smoke_peer.rs, a foreign implementation). It connects, begins a
 * session, sends a message on a link and waits for its outcome (accepted),
 * then attaches a receiving link, grants credit, waits on the link's
 * descriptor for the message the peer sends, reads it, accepts it and closes.
 *
 * Usage: smoke <port>. Prints "c amqp smoke: ok" and exits 0.
 */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "weida_amqp.h"

#define CHECK(call)                                                           \
    do {                                                                      \
        int rc_ = (call);                                                     \
        if (rc_ < 0) {                                                        \
            fprintf(stderr, "%s:%d: %s failed with %d: %s\n", __FILE__,       \
                    __LINE__, #call, rc_, weida_amqp_last_error_message());   \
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
    weida_amqp_poll_item item = {fd, WEIDA_AMQP_POLLIN, 0};
    int ready;
    do {
        ready = weida_amqp_poll(&item, 1, -1);
    } while (ready == -WEIDA_AMQP_EINTR);
    EXPECT(ready == 1);
}

/* Attaches a link with `options` and returns it. */
static weida_amqp_link *attach(weida_amqp_session *session,
                               weida_amqp_link_options *options) {
    weida_amqp_session_attach_op *op;
    weida_amqp_link *link;
    int64_t fd;

    CHECK(weida_amqp_session_attach(session, options, &op));
    CHECK(weida_amqp_session_attach_op_fd(op, &fd));
    wait_readable(fd);
    CHECK(weida_amqp_session_attach_op_wait(op, 0, &link));
    weida_amqp_session_attach_op_drop(op);
    weida_amqp_link_options_drop(options);
    return link;
}

/* Waits for a unit op's descriptor and its result. */
#define FINISH(op, name)                                                      \
    do {                                                                      \
        int64_t fd_;                                                          \
        CHECK(name##_op_fd(op, &fd_));                                        \
        wait_readable(fd_);                                                   \
        CHECK(name##_op_wait(op, 0));                                         \
        name##_op_drop(op);                                                   \
    } while (0)

static void send_and_settle(weida_amqp_session *session) {
    weida_amqp_target *target;
    weida_amqp_link_options *options;
    weida_amqp_message *message;
    weida_amqp_link_send_op *send;
    weida_amqp_link_settled_op *settled;
    weida_amqp_sent *sent;
    weida_amqp_outcome *outcome;
    weida_amqp_link *link;
    int64_t fd;
    /* The canonical encoding of the string "hello": str8 (0xa1), length, bytes. */
    const uint8_t value[] = {0xa1, 5, 'h', 'e', 'l', 'l', 'o'};

    CHECK(weida_amqp_target_at("smoke-queue", &target));
    CHECK(weida_amqp_link_options_sender("smoke-out", target, &options));
    weida_amqp_target_drop(target);
    link = attach(session, options);

    CHECK(weida_amqp_message_new_value(value, sizeof value, &message));
    CHECK(weida_amqp_message_set_subject(message, "c smoke"));
    CHECK(weida_amqp_message_set_property_long(message, "n", 7));
    CHECK(weida_amqp_link_send(link, message, &send));
    CHECK(weida_amqp_link_send_op_fd(send, &fd));
    wait_readable(fd);
    CHECK(weida_amqp_link_send_op_wait(send, 0, &sent));
    weida_amqp_link_send_op_drop(send);

    CHECK(weida_amqp_link_settled(link, weida_amqp_sent_delivery_id(sent),
                                  &settled));
    CHECK(weida_amqp_link_settled_op_fd(settled, &fd));
    wait_readable(fd);
    CHECK(weida_amqp_link_settled_op_wait(settled, 0, &outcome));
    EXPECT(weida_amqp_outcome_kind(outcome) == WEIDA_AMQP_OUTCOME_ACCEPTED);
    weida_amqp_outcome_drop(outcome);
    weida_amqp_link_settled_op_drop(settled);
    weida_amqp_sent_drop(sent);
    weida_amqp_message_drop(message);
    weida_amqp_link_drop(link);
}

static void receive(weida_amqp_session *session) {
    weida_amqp_source *source;
    weida_amqp_link_options *options;
    weida_amqp_link *link;
    weida_amqp_link_grant_credit_op *grant;
    weida_amqp_link_accept_op *accept;
    weida_amqp_delivery *delivery;
    weida_amqp_message *message;
    int64_t fd;
    size_t len = 0;
    const char *body;

    CHECK(weida_amqp_source_at("smoke-queue", &source));
    CHECK(weida_amqp_link_options_receiver("smoke-in", source, &options));
    weida_amqp_source_drop(source);
    link = attach(session, options);

    /* Ask for the descriptor first: a take that is still waiting yields to
     * the grant that makes the message come. */
    CHECK(weida_amqp_link_events_fd(link, &fd));
    CHECK(weida_amqp_link_grant_credit(link, 1, &grant));
    FINISH(grant, weida_amqp_link_grant_credit);

    for (;;) {
        int rc = weida_amqp_link_next_delivery(link, 0, &delivery);
        if (rc == -WEIDA_AMQP_EAGAIN) {
            wait_readable(fd);
            continue;
        }
        CHECK(rc);
        break;
    }
    EXPECT(delivery != NULL);
    CHECK(weida_amqp_delivery_message(delivery, &message, NULL, NULL, NULL));
    EXPECT(weida_amqp_message_body_kind(message) == WEIDA_AMQP_BODY_VALUE);
    body = weida_amqp_message_body_value_string(message, &len);
    EXPECT(body != NULL && len == strlen("from the peer") &&
           strcmp(body, "from the peer") == 0);
    weida_amqp_message_drop(message);

    CHECK(weida_amqp_link_accept(link, weida_amqp_delivery_id(delivery),
                                 &accept));
    FINISH(accept, weida_amqp_link_accept);
    weida_amqp_delivery_drop(delivery);
    weida_amqp_link_drop(link);
}

int main(int argc, char **argv) {
    weida_amqp_context *ctx;
    weida_amqp_connection_options *options;
    weida_amqp_connection_connect_op *connect_op;
    weida_amqp_connection *conn;
    weida_amqp_connection_begin_op *begin_op;
    weida_amqp_session *session;
    weida_amqp_connection_close_op *close_op;
    int64_t fd;

    if (argc != 2) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 2;
    }
    EXPECT(strcmp(weida_amqp_version(), "") != 0);
    CHECK(weida_amqp_context_owned(1, &ctx));

    CHECK(weida_amqp_connection_options_new("c-smoke", &options));
    /* The peer sends no idle time-out; ours would start a clock nothing
     * resets. */
    CHECK(weida_amqp_connection_options_set_idle_time_out_ms(options, -1));
    CHECK(weida_amqp_connection_connect(ctx, "127.0.0.1",
                                        (uint16_t)atoi(argv[1]), options,
                                        &connect_op));
    CHECK(weida_amqp_connection_connect_op_fd(connect_op, &fd));
    wait_readable(fd);
    CHECK(weida_amqp_connection_connect_op_wait(connect_op, 0, &conn));
    weida_amqp_connection_connect_op_drop(connect_op);
    weida_amqp_connection_options_drop(options);

    CHECK(weida_amqp_connection_begin(conn, NULL, &begin_op));
    CHECK(weida_amqp_connection_begin_op_fd(begin_op, &fd));
    wait_readable(fd);
    CHECK(weida_amqp_connection_begin_op_wait(begin_op, 0, &session));
    weida_amqp_connection_begin_op_drop(begin_op);

    send_and_settle(session);
    receive(session);

    weida_amqp_session_drop(session);
    CHECK(weida_amqp_connection_close(conn, NULL, NULL, &close_op));
    FINISH(close_op, weida_amqp_connection_close);
    weida_amqp_connection_drop(conn);
    weida_amqp_context_drop(ctx);
    printf("c amqp smoke: ok\n");
    return 0;
}
