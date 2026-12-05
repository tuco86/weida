/*
 * The C smoke of libweida_nats: one Core NATS session over loopback, through
 * the C ABI alone. It connects, publishes with headers to a wildcard
 * subscription and reads the message back, answers its own request through a
 * second subscription, and connects once more with an NKey, signing the
 * server's nonce from the application. Run by smoke.sh against the loopback
 * server of examples/smoke_server.rs; the port is the one argument. Prints
 * "c nats smoke: ok" and exits 0, or says what failed and exits 1.
 */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "weida_nats.h"

#define CHECK(call)                                                           \
    do {                                                                      \
        int rc_ = (call);                                                     \
        if (rc_ < 0) {                                                        \
            fprintf(stderr, "%s:%d: %s failed with %d: %s\n", __FILE__,       \
                    __LINE__, #call, rc_, weida_nats_last_error_message());   \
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
    weida_nats_poll_item item = {fd, WEIDA_NATS_POLLIN, 0};
    int ready = weida_nats_poll(&item, 1, -1);
    EXPECT(ready == 1);
    EXPECT(item.revents == WEIDA_NATS_POLLIN);
}

/* Takes the next message of `sub`, waiting on its descriptor. */
static weida_nats_message *next_message(weida_nats_subscription *sub) {
    int64_t fd;
    CHECK(weida_nats_subscription_fd(sub, &fd));
    for (;;) {
        weida_nats_message *message = NULL;
        int rc = weida_nats_subscription_next(sub, 0, &message);
        if (rc == 0) {
            EXPECT(message != NULL);
            return message;
        }
        EXPECT(rc == -WEIDA_NATS_EAGAIN);
        wait_readable(fd);
    }
}

static int same(const char *text, size_t len, const char *expected) {
    return text != NULL && len == strlen(expected) &&
           memcmp(text, expected, len) == 0;
}

/* Connects with `options` and, for credentials that sign, `nonce`. */
static weida_nats_connection *connect_to(
    weida_nats_context *ctx, uint16_t port,
    const weida_nats_connection_options *options,
    const weida_nats_nonce_queue *nonce) {
    weida_nats_connection_connect_op *op;
    CHECK(weida_nats_connection_connect(ctx, "127.0.0.1", port, options, nonce,
                                        &op));
    int64_t op_fd;
    CHECK(weida_nats_connection_connect_op_fd(op, &op_fd));

    /* The op and, when there is one, the queue are served in one set: a
     * caller that only waited on the op would deadlock until the bound
     * refused the nonce request. */
    int64_t queue_fd = -1;
    if (nonce != NULL) {
        CHECK(weida_nats_nonce_queue_fd(nonce, &queue_fd));
    }
    for (;;) {
        weida_nats_poll_item items[2] = {
            {op_fd, WEIDA_NATS_POLLIN, 0},
            {queue_fd, WEIDA_NATS_POLLIN, 0},
        };
        int ready = weida_nats_poll(items, 2, -1);
        EXPECT(ready > 0);
        if (items[1].revents != 0) {
            weida_nats_nonce_request *request;
            /* A descriptor stays readable after a take (R11), so a try may
             * find the queue empty: that is a stale wake, not a failure. */
            int rc = weida_nats_nonce_queue_recv(nonce, 0, &request);
            if (rc == 0) {
                size_t len;
                const char *challenge =
                    weida_nats_nonce_request_nonce(request, &len);
                EXPECT(len > 0 && challenge != NULL);
                /* The application's own signature of the nonce, and its
                 * public key. */
                CHECK(weida_nats_nonce_request_answer(request, "c2lnbmVk",
                                                      "UPUB"));
                weida_nats_nonce_request_drop(request);
            } else {
                EXPECT(rc == -WEIDA_NATS_EAGAIN);
            }
        }
        if (items[0].revents != 0) {
            break;
        }
    }
    weida_nats_connection *connection;
    CHECK(weida_nats_connection_connect_op_wait(op, -1, &connection));
    weida_nats_connection_connect_op_drop(op);
    return connection;
}

static weida_nats_subscription *subscribe(weida_nats_connection *connection,
                                           const char *subject) {
    weida_nats_connection_subscribe_op *op;
    CHECK(weida_nats_connection_subscribe(connection, subject, &op));
    weida_nats_subscription *sub;
    CHECK(weida_nats_connection_subscribe_op_wait(op, -1, &sub));
    weida_nats_connection_subscribe_op_drop(op);
    return sub;
}

static void flush(weida_nats_connection *connection) {
    weida_nats_connection_flush_op *op;
    CHECK(weida_nats_connection_flush(connection, &op));
    CHECK(weida_nats_connection_flush_op_wait(op, -1));
    weida_nats_connection_flush_op_drop(op);
}

/* A publication with headers comes back through its wildcard subscription. */
static void publish_and_receive(weida_nats_connection *connection) {
    weida_nats_subscription *sub = subscribe(connection, "smoke.>");

    weida_nats_headers *headers;
    CHECK(weida_nats_headers_new(&headers));
    CHECK(weida_nats_headers_push(headers, "Nats-Msg-Id", "42"));

    const char payload[] = "hello";
    weida_nats_connection_publish_op *publish;
    CHECK(weida_nats_connection_publish_with(connection, "smoke.greeting",
                                             NULL, headers,
                                             (const uint8_t *)payload,
                                             sizeof payload - 1, &publish));
    CHECK(weida_nats_connection_publish_op_wait(publish, -1));
    weida_nats_connection_publish_op_drop(publish);
    weida_nats_headers_drop(headers);

    weida_nats_message *message = next_message(sub);
    size_t len;
    const char *subject = weida_nats_message_subject(message, &len);
    EXPECT(same(subject, len, "smoke.greeting"));
    const uint8_t *body = weida_nats_message_payload(message, &len);
    EXPECT(len == sizeof payload - 1 && memcmp(body, payload, len) == 0);

    weida_nats_header_block *block;
    EXPECT(weida_nats_message_headers(message, &block) == 1);
    size_t at;
    EXPECT(weida_nats_header_block_find(block, "Nats-Msg-Id", 0, &at) == 1);
    const char *value = weida_nats_header_block_value_at(block, at, &len);
    EXPECT(same(value, len, "42"));
    weida_nats_header_block_drop(block);
    weida_nats_message_drop(message);

    flush(connection);
    weida_nats_subscription_drop(sub);
}

/* A request is answered by a second subscription of the same connection:
 * the application takes the request, publishes to its reply subject, and
 * the request op finishes with the reply. */
static void request_and_reply(weida_nats_connection *connection) {
    weida_nats_subscription *service = subscribe(connection, "smoke.echo");
    flush(connection);

    const char question[] = "ping";
    weida_nats_connection_request_op *request;
    CHECK(weida_nats_connection_request(connection, "smoke.echo",
                                        (const uint8_t *)question,
                                        sizeof question - 1, 10000, &request));

    weida_nats_message *asked = next_message(service);
    size_t len;
    const char *reply_to = weida_nats_message_reply_to(asked, &len);
    EXPECT(reply_to != NULL && len > 0);
    weida_nats_connection_publish_op *answer;
    CHECK(weida_nats_connection_publish(connection, reply_to,
                                        (const uint8_t *)"pong", 4, &answer));
    CHECK(weida_nats_connection_publish_op_wait(answer, -1));
    weida_nats_connection_publish_op_drop(answer);
    weida_nats_message_drop(asked);

    weida_nats_message *reply;
    CHECK(weida_nats_connection_request_op_wait(request, -1, &reply));
    weida_nats_connection_request_op_drop(request);
    const uint8_t *body = weida_nats_message_payload(reply, &len);
    EXPECT(len == 4 && memcmp(body, "pong", 4) == 0);
    weida_nats_message_drop(reply);

    /* Nobody is subscribed: the answer is a fact of its own, not a timeout. */
    weida_nats_connection_request_op *nobody;
    CHECK(weida_nats_connection_request(connection, "smoke.nobody", NULL, 0,
                                        10000, &nobody));
    weida_nats_message *none = NULL;
    int rc = weida_nats_connection_request_op_wait(nobody, -1, &none);
    EXPECT(rc == -WEIDA_NATS_ENO_RESPONDERS);
    EXPECT(none == NULL);
    weida_nats_connection_request_op_drop(nobody);

    weida_nats_subscription_drop(service);
}

static void close_connection(weida_nats_connection *connection) {
    weida_nats_connection_close_op *op;
    CHECK(weida_nats_connection_close(connection, &op));
    CHECK(weida_nats_connection_close_op_wait(op, -1));
    weida_nats_connection_close_op_drop(op);
    weida_nats_connection_drop(connection);
}

int main(int argc, char **argv) {
    EXPECT(argc == 2);
    uint16_t port = (uint16_t)atoi(argv[1]);

    weida_nats_context *ctx;
    CHECK(weida_nats_context_owned(1, &ctx));

    weida_nats_connection *connection = connect_to(ctx, port, NULL, NULL);
    publish_and_receive(connection);
    request_and_reply(connection);
    close_connection(connection);

    /* Credentials that sign: the application answers the nonce. */
    weida_nats_connection_options *options;
    CHECK(weida_nats_connection_options_new(&options));
    CHECK(weida_nats_connection_options_set_credentials_nkey(options));
    weida_nats_nonce_queue *nonce;
    CHECK(weida_nats_nonce_queue_new(30000, &nonce));
    connection = connect_to(ctx, port, options, nonce);
    close_connection(connection);
    weida_nats_nonce_queue_drop(nonce);
    weida_nats_connection_options_drop(options);

    weida_nats_context_drop(ctx);
    puts("c nats smoke: ok");
    return 0;
}
