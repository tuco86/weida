/*
 * The C smoke of libweida_mqtt: one MQTT 5.0 session over loopback, through
 * the C ABI alone, against the broker `smoke.sh` starts
 * (examples/smoke_broker.rs). It connects, subscribes, publishes at QoS 1,
 * reads the message back, says goodbye, and then connects a second time
 * through enhanced authentication, serving the authentication queue in the
 * same `weida_mqtt_poll` set as the connect op: the callback-as-queue
 * pattern of docs/c/implementing.md as a C caller writes it.
 *
 * Usage: smoke <port>. Prints "c mqtt smoke: ok" and exits 0.
 */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "weida_mqtt.h"

#define CHECK(call)                                                           \
    do {                                                                      \
        int rc_ = (call);                                                     \
        if (rc_ < 0) {                                                        \
            fprintf(stderr, "%s:%d: %s failed with %d: %s\n", __FILE__,       \
                    __LINE__, #call, rc_, weida_mqtt_last_error_message());   \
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
    weida_mqtt_poll_item item = {fd, WEIDA_MQTT_POLLIN, 0};
    int ready;
    do {
        ready = weida_mqtt_poll(&item, 1, -1);
    } while (ready == -WEIDA_MQTT_EINTR);
    EXPECT(ready == 1);
}

/* Connects without authentication and waits for the CONNACK. */
static void connect_plain(weida_mqtt_context *ctx, const char *address,
                          weida_mqtt_client **client,
                          weida_mqtt_events **events) {
    weida_mqtt_connect_options *options;
    weida_mqtt_client_connect_op *op;
    int64_t fd;

    CHECK(weida_mqtt_connect_options_new("c-smoke", &options));
    CHECK(weida_mqtt_client_connect(ctx, address, options, &op));
    CHECK(weida_mqtt_client_connect_op_fd(op, &fd));
    wait_readable(fd);
    CHECK(weida_mqtt_client_connect_op_wait(op, 0, client, events));
    weida_mqtt_client_connect_op_drop(op);
    weida_mqtt_connect_options_drop(options);
}

static void round_trip(weida_mqtt_client *client, weida_mqtt_events *events) {
    static const char payload[] = "hello from c";
    weida_mqtt_subscription *subscription;
    const weida_mqtt_subscription *subscriptions[1];
    weida_mqtt_client_subscribe_op *subscribe;
    weida_mqtt_reason_codes *codes;

    /* Subscribe at QoS 1: one reason code per filter, in order. */
    CHECK(weida_mqtt_subscription_new("smoke/#",
                                      WEIDA_MQTT_QOS_AT_LEAST_ONCE,
                                      &subscription));
    subscriptions[0] = subscription;
    CHECK(weida_mqtt_client_subscribe(client, subscriptions, 1, &subscribe));
    CHECK(weida_mqtt_client_subscribe_op_wait(subscribe, -1, &codes));
    EXPECT(weida_mqtt_reason_codes_len(codes) == 1);
    EXPECT(weida_mqtt_reason_codes_at(codes, 0) ==
           WEIDA_MQTT_SUBACK_GRANTED_QOS_1);
    weida_mqtt_reason_codes_drop(codes);
    weida_mqtt_client_subscribe_op_drop(subscribe);
    weida_mqtt_subscription_drop(subscription);

    /* Publish at QoS 1: the op ends with the broker's PUBACK. */
    {
        weida_mqtt_message *message;
        weida_mqtt_client_publish_op *publish;
        int kind, reason;

        CHECK(weida_mqtt_message_new("smoke/hello", (const uint8_t *)payload,
                                     sizeof payload - 1, &message));
        CHECK(weida_mqtt_message_set_qos(message,
                                         WEIDA_MQTT_QOS_AT_LEAST_ONCE));
        CHECK(weida_mqtt_client_publish(client, message, &publish));
        CHECK(weida_mqtt_client_publish_op_wait(publish, -1, &kind, &reason));
        EXPECT(kind == WEIDA_MQTT_COMPLETION_ACKNOWLEDGED);
        EXPECT(reason == WEIDA_MQTT_PUBACK_SUCCESS);
        EXPECT(!weida_mqtt_completion_is_error(reason));
        weida_mqtt_client_publish_op_drop(publish);
        weida_mqtt_message_drop(message);
    }

    /* The broker delivers it to our own subscription. */
    {
        weida_mqtt_event *event;
        weida_mqtt_delivery *delivery;
        size_t len;
        const char *topic;
        const uint8_t *data;

        CHECK(weida_mqtt_events_next(events, -1, &event));
        EXPECT(event != NULL);
        EXPECT(weida_mqtt_event_kind(event) == WEIDA_MQTT_EVENT_DELIVERED);
        CHECK(weida_mqtt_event_take_delivery(event, &delivery));
        weida_mqtt_event_drop(event);

        topic = weida_mqtt_delivery_topic(delivery, &len);
        EXPECT(len == strlen("smoke/hello") &&
               memcmp(topic, "smoke/hello", len) == 0);
        data = weida_mqtt_delivery_payload(delivery, &len);
        EXPECT(len == sizeof payload - 1 && memcmp(data, payload, len) == 0);
        EXPECT(weida_mqtt_delivery_qos(delivery) ==
               WEIDA_MQTT_QOS_AT_LEAST_ONCE);
        weida_mqtt_delivery_drop(delivery);
    }
}

/* Says goodbye and reads the stream to its end. */
static void disconnect(weida_mqtt_client *client, weida_mqtt_events *events) {
    weida_mqtt_client_disconnect_op *op;
    weida_mqtt_event *event;

    CHECK(weida_mqtt_client_disconnect(
        client, WEIDA_MQTT_DISCONNECT_NORMAL_DISCONNECTION, &op));
    CHECK(weida_mqtt_client_disconnect_op_wait(op, -1));
    weida_mqtt_client_disconnect_op_drop(op);

    /* The last event says why the connection ended; then the stream ends. */
    CHECK(weida_mqtt_events_next(events, -1, &event));
    EXPECT(event != NULL);
    EXPECT(weida_mqtt_event_kind(event) == WEIDA_MQTT_EVENT_DISCONNECTED);
    weida_mqtt_event_drop(event);
    CHECK(weida_mqtt_events_next(events, -1, &event));
    EXPECT(event == NULL);

    weida_mqtt_events_drop(events);
    weida_mqtt_client_drop(client);
}

/* Enhanced authentication: the server's challenge and proof reach the
 * application as requests of a queue, which this thread serves while the
 * connect op runs. */
static void connect_with_authentication(weida_mqtt_context *ctx,
                                        const char *address) {
    weida_mqtt_connect_options *options;
    weida_mqtt_auth_queue *queue;
    weida_mqtt_client_connect_op *op;
    weida_mqtt_client *client;
    weida_mqtt_events *events;
    weida_mqtt_poll_item items[2];
    int challenges = 0, proofs = 0, done = 0;

    CHECK(weida_mqtt_connect_options_new("c-smoke-auth", &options));
    CHECK(weida_mqtt_connect_options_set_authentication_method(options,
                                                               "X-SMOKE"));
    CHECK(weida_mqtt_auth_queue_new(30000, &queue));
    CHECK(weida_mqtt_client_connect_with(ctx, address, options, queue, &op));

    items[0].events = WEIDA_MQTT_POLLIN;
    items[1].events = WEIDA_MQTT_POLLIN;
    CHECK(weida_mqtt_client_connect_op_fd(op, &items[0].fd));
    CHECK(weida_mqtt_auth_queue_fd(queue, &items[1].fd));

    while (!done) {
        int ready = weida_mqtt_poll(items, 2, -1);
        if (ready == -WEIDA_MQTT_EINTR) {
            continue;
        }
        CHECK(ready);
        if (items[1].revents) {
            weida_mqtt_auth_request *request;
            /* A wake that found no request is the stale one R11 allows. */
            if (weida_mqtt_auth_queue_recv(queue, 0, &request) == 0) {
                if (weida_mqtt_auth_request_kind(request) ==
                    WEIDA_MQTT_AUTH_CHALLENGE) {
                    CHECK(weida_mqtt_auth_request_answer(
                        request, (const uint8_t *)"answer-1", 8));
                    challenges++;
                } else {
                    /* The server's proof: any answer accepts it. */
                    CHECK(weida_mqtt_auth_request_answer(request, NULL, 0));
                    proofs++;
                }
                weida_mqtt_auth_request_drop(request);
            }
        }
        done = items[0].revents != 0;
    }
    EXPECT(challenges == 1 && proofs == 1);
    CHECK(weida_mqtt_client_connect_op_wait(op, 0, &client, &events));
    weida_mqtt_client_connect_op_drop(op);

    disconnect(client, events);
    weida_mqtt_auth_queue_drop(queue);
    weida_mqtt_connect_options_drop(options);
}

int main(int argc, char **argv) {
    weida_mqtt_context *ctx;
    weida_mqtt_client *client;
    weida_mqtt_events *events;
    char address[64];

    if (argc != 2) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 2;
    }
    snprintf(address, sizeof address, "127.0.0.1:%s", argv[1]);
    EXPECT(strcmp(weida_mqtt_strerror(WEIDA_MQTT_EAGAIN),
                  "nothing was ready within the timeout") == 0);

    CHECK(weida_mqtt_context_owned(1, &ctx));
    connect_plain(ctx, address, &client, &events);
    round_trip(client, events);
    disconnect(client, events);
    connect_with_authentication(ctx, address);
    weida_mqtt_context_drop(ctx);

    printf("c mqtt smoke: ok\n");
    return 0;
}
